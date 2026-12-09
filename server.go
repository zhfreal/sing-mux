package mux

import (
	"context"
	"net"
	"time"

	"github.com/metacubex/sing/common/bufio"
	"github.com/metacubex/sing/common/debug"
	E "github.com/metacubex/sing/common/exceptions"
	"github.com/metacubex/sing/common/logger"
	M "github.com/metacubex/sing/common/metadata"
	N "github.com/metacubex/sing/common/network"
	"github.com/metacubex/sing/common/task"
	"github.com/metacubex/yamux"
)

type ServiceHandler interface {
	N.TCPConnectionHandler
	N.UDPConnectionHandler
}

const defaultMaxConcurrentStreamsPerSession = 1024

type Service struct {
	newStreamContext    func(context.Context, net.Conn) context.Context
	logger              logger.ContextLogger
	handler             ServiceHandler
	padding             bool
	brutal              BrutalOptions
	h2MuxIdleTimeout    time.Duration
	maxReceiveBuffer    int
	maxStreamBuffer     int
	maxStreamWindowSize uint32
	maxStreams          int
}

type ServiceOptions struct {
	NewStreamContext    func(context.Context, net.Conn) context.Context
	Logger              logger.ContextLogger
	Handler             ServiceHandler
	Padding             bool
	Brutal              BrutalOptions
	H2MuxIdleTimeout    time.Duration
	MaxReceiveBuffer    any
	MaxStreamBuffer     any
	MaxStreamWindowSize any
	MaxStreams          int
}

func NewService(options ServiceOptions) (*Service, error) {
	if options.Brutal.Enabled && !BrutalAvailable && !debug.Enabled {
		return nil, E.New("TCP Brutal is only supported on Linux")
	}
	h2MuxIdleTimeout := options.H2MuxIdleTimeout
	if h2MuxIdleTimeout <= 0 {
		h2MuxIdleTimeout = DefaultH2MuxIdleTimeout
	}
	return &Service{
		newStreamContext:    options.NewStreamContext,
		logger:              options.Logger,
		handler:             options.Handler,
		padding:             options.Padding,
		brutal:              options.Brutal,
		h2MuxIdleTimeout:    h2MuxIdleTimeout,
		maxReceiveBuffer:    ParseBytes(options.MaxReceiveBuffer),
		maxStreamBuffer:     ParseBytes(options.MaxStreamBuffer),
		maxStreamWindowSize: clampUint32(ParseBytes(options.MaxStreamWindowSize)),
		maxStreams:          options.MaxStreams,
	}, nil
}

func (s *Service) NewConnection(ctx context.Context, conn net.Conn, metadata M.Metadata) error {
	request, err := ReadRequest(conn)
	if err != nil {
		return err
	}
	if request.Padding {
		conn = newPaddingConn(conn)
	} else if s.padding {
		return E.New("non-padded connection rejected")
	}
	session, err := newServerSession(conn, request.Protocol, s.h2MuxIdleTimeout, s.maxReceiveBuffer, s.maxStreamBuffer, s.maxStreamWindowSize)
	if err != nil {
		return err
	}
	maxStreams := s.maxStreams
	if maxStreams <= 0 {
		maxStreams = defaultMaxConcurrentStreamsPerSession
	}
	streamSem := make(chan struct{}, maxStreams)
	var group task.Group
	group.Append0(func(_ context.Context) error {
		for {
			stream, aErr := session.Accept()
			if aErr != nil {
				return aErr
			}
			select {
			case streamSem <- struct{}{}:
			default:
				_ = stream.Close()
				if s.logger != nil {
					s.logger.WarnContext(ctx, "sing-mux: concurrent stream limit reached (", maxStreams, "), rejecting stream")
				}
				continue
			}
			streamCtx := ctx
			if s.newStreamContext != nil {
				streamCtx = s.newStreamContext(ctx, stream)
			}
			go func() {
				defer func() { <-streamSem }()
				hErr := s.newConnection(streamCtx, request.Protocol, conn, stream, metadata)
				if hErr != nil && s.logger != nil {
					s.logger.ErrorContext(streamCtx, E.Cause(hErr, "handle connection"))
				}
			}()
		}
	})
	group.Cleanup(func() {
		session.Close()
	})
	return group.Run(ctx)
}

func (s *Service) newConnection(ctx context.Context, protocol byte, sessionConn net.Conn, stream net.Conn, metadata M.Metadata) error {
	if yamuxStream, ok := stream.(*yamux.Stream); ok {
		stream = &yamuxWrapStream{yamuxStream}
	} else {
		stream = &wrapStream{Conn: stream}
	}
	_ = stream.SetReadDeadline(time.Now().Add(DefaultTCPTimeout))
	handshakeTimer := time.AfterFunc(DefaultTCPTimeout, func() {
		_ = stream.Close()
	})
	request, err := ReadStreamRequest(stream)
	handshakeTimer.Stop()
	if err != nil {
		_ = stream.Close()
		return E.Cause(err, "read multiplex stream request")
	}
	_ = stream.SetReadDeadline(time.Time{})
	defer stream.Close()
	metadata.Destination = request.Destination
	if request.Network == N.NetworkTCP {
		sc := &serverConn{ExtendedConn: bufio.NewExtendedConn(stream)}
		if request.Destination.Fqdn == BrutalExchangeDomain {
			_ = stream.SetDeadline(time.Now().Add(DefaultTCPTimeout))
			exchangeTimer := time.AfterFunc(DefaultTCPTimeout, func() {
				_ = stream.Close()
			})
			defer exchangeTimer.Stop()
			isV2 := request.Destination.Port == BrutalExchangePortV2
			req, err := ReadBrutalRequest(sc)
			if err != nil {
				return E.Cause(err, "read brutal request")
			}
			if !s.brutal.Enabled {
				err = WriteBrutalResponse(sc, BrutalExchangeResponse{}, false, "brutal is not enabled by the server")
				if err != nil {
					return E.Cause(err, "write brutal response")
				}
				return nil
			}
			clientReceiveBPS := req.ReceiveBPS
			sendBPS := s.brutal.SendBPS
			if clientReceiveBPS > 0 && (sendBPS == 0 || clientReceiveBPS < sendBPS) {
				sendBPS = clientReceiveBPS
			}
			var groupID uint64
			if s.brutal.GroupID > 0 {
				groupID = s.brutal.GroupID
			} else if s.brutal.AllowClientGroupID && isV2 {
				userTenant := ""
				if metadata.Source.Addr.IsValid() {
					userTenant = metadata.Source.Addr.String()
				} else if metadata.Source.Fqdn != "" {
					userTenant = metadata.Source.Fqdn
				}
				if userTenant == "" && sessionConn != nil && sessionConn.RemoteAddr() != nil {
					if tAddr, ok := sessionConn.RemoteAddr().(*net.TCPAddr); ok && len(tAddr.IP) > 0 {
						userTenant = tAddr.IP.String()
					} else if host, _, err := net.SplitHostPort(sessionConn.RemoteAddr().String()); err == nil {
						userTenant = host
					} else {
						userTenant = sessionConn.RemoteAddr().String()
					}
				}
				if userTenant != "" || req.GroupID > 0 {
					groupID = deriveTenantGroupID(userTenant, req.GroupID)
				}
			}
			gain := s.brutal.CwndGain
			if gain == 0 {
				gain = uint32(req.CwndGain)
			}
			if gain == 0 {
				gain = BrutalDefaultGain
			}
			err = SetBrutalOptions(sessionConn, sendBPS, groupID, gain)
			if err != nil {
				// ignore error in test
				if !debug.Enabled {
					err = WriteBrutalResponse(sc, BrutalExchangeResponse{}, false, E.Cause(err, "enable TCP Brutal").Error())
					if err != nil {
						return E.Cause(err, "write brutal response")
					}
					return nil
				}
				if s.logger != nil {
					s.logger.ErrorContext(ctx, E.Cause(err, "failed to enable TCP Brutal on server socket"))
				}
			} else if s.logger != nil {
				if isV2 {
					s.logger.DebugContext(ctx, "inbound brutal v2 negotiated: sendBPS=", sendBPS, " groupID=", groupID, " gain=", gain)
				} else {
					s.logger.DebugContext(ctx, "inbound brutal v1 negotiated: sendBPS=", sendBPS)
				}
			}
			err = WriteBrutalResponse(sc, BrutalExchangeResponse{
				ReceiveBPS: s.brutal.ReceiveBPS,
				GroupID:    groupID,
				CwndGain:   gain,
				IsV2:       isV2,
			}, true, "")
			if err != nil {
				return E.Cause(err, "write brutal response")
			}
			return nil
		}
		var handlerConn net.Conn = sc
		// Only yamux supports true server-side CloseWrite half-close; smux lacks half-close
		// and h2mux server http.ResponseWriter only sends END_STREAM when ServeHTTP returns on Close().
		if protocol == ProtocolYAMux {
			handlerConn = &serverConnWithCloseWrite{serverConn: sc}
		}
		if s.logger != nil {
			s.logger.InfoContext(ctx, "inbound multiplex connection to ", metadata.Destination)
		}
		s.handler.NewConnection(ctx, handlerConn, metadata)
	} else {
		var packetConn N.PacketConn
		if !request.PacketAddr {
			if s.logger != nil {
				s.logger.InfoContext(ctx, "inbound multiplex packet connection to ", metadata.Destination)
			}
			packetConn = &serverPacketConn{ExtendedConn: bufio.NewExtendedConn(stream), destination: request.Destination}
		} else {
			if s.logger != nil {
				s.logger.InfoContext(ctx, "inbound multiplex packet connection")
			}
			packetConn = &serverPacketAddrConn{ExtendedConn: bufio.NewExtendedConn(stream)}
		}
		s.handler.NewPacketConnection(ctx, packetConn, metadata)
	}
	return nil
}
