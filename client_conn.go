package mux

import (
	"context"
	"encoding/binary"
	"io"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/metacubex/sing/common"
	"github.com/metacubex/sing/common/buf"
	E "github.com/metacubex/sing/common/exceptions"
	M "github.com/metacubex/sing/common/metadata"
	N "github.com/metacubex/sing/common/network"
)

// Legacy aliases – removed; canonical constants are in client.go.

func (c *clientConn) getMaxHandshakeBufferCapacity() int {
	if c.client != nil && c.client.maxHandshakeBufferCapacity > 0 {
		return c.client.maxHandshakeBufferCapacity
	}
	return DefaultMaxHandshakeBufferCapacity
}

func (c *clientConn) getMaxStreamSwapRetries() int {
	if c.client != nil && c.client.maxStreamSwapRetries > 0 {
		return c.client.maxStreamSwapRetries
	}
	return MaxStreamSwapRetries
}

func (c *clientConn) getStreamSwapDialTimeout() time.Duration {
	if c.client != nil && c.client.streamSwapDialTimeout > 0 {
		return c.client.streamSwapDialTimeout
	}
	return DefaultStreamSwapDialTimeout
}

type clientConn struct {
	connMu sync.RWMutex
	conn   net.Conn
	closed bool // Prevents swapping if connection is closed during dial

	dialMu sync.Mutex // Serializes network dials

	stateMu          sync.Mutex // Protects concurrent access to handshake variables
	requestWriteCond *sync.Cond
	requestWriting   bool
	responseReadCond *sync.Cond
	responseReading  bool
	retryCond        *sync.Cond
	retrying         bool
	destination      M.Socksaddr
	requestWritten       bool
	responseRead         bool
	requestWrittenAtomic atomic.Bool
	responseReadAtomic   atomic.Bool
	closedAtomic         atomic.Bool

	client           *Client
	ctx              context.Context
	firstWriteBuffer []byte
	retryCount       int
}

func (c *clientConn) getConn() net.Conn {
	c.connMu.RLock()
	defer c.connMu.RUnlock()
	return c.conn
}

func (c *clientConn) lazyInit() {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.requestWriteCond == nil {
		c.requestWriteCond = sync.NewCond(&c.stateMu)
		c.responseReadCond = sync.NewCond(&c.stateMu)
		c.retryCond = sync.NewCond(&c.stateMu)
	}
}

func (c *clientConn) NeedHandshake() bool {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return !c.requestWritten
}

func (c *clientConn) readResponse(conn net.Conn) error {
	if conn == nil {
		conn = c.getConn()
	}
	response, err := ReadStreamResponse(conn)
	if err != nil {
		return err
	}
	if response.Status == statusError {
		return E.New("remote error: ", response.Message)
	}
	return nil
}

func (c *clientConn) trySwapConnection(failedConn net.Conn) (swapped bool, ok bool) {
	c.connMu.RLock()
	if c.closed {
		c.connMu.RUnlock()
		return false, false
	}
	if c.conn != failedConn {
		c.connMu.RUnlock()
		return false, true
	}
	c.connMu.RUnlock()

	c.dialMu.Lock()
	defer c.dialMu.Unlock()

	c.connMu.RLock()
	if c.closed {
		c.connMu.RUnlock()
		return false, false
	}
	if c.conn != failedConn {
		c.connMu.RUnlock()
		return false, true
	}
	c.connMu.RUnlock()

	c.stateMu.Lock()
	if c.client == nil || c.retryCount >= c.getMaxStreamSwapRetries() || c.responseRead {
		c.client = nil
		c.ctx = nil
		c.firstWriteBuffer = nil
		c.stateMu.Unlock()
		return false, false
	}
	c.retryCount++
	c.requestWritten = false
	c.requestWrittenAtomic.Store(false)
	c.retrying = true
	client := c.client
	dialTimeout := c.getStreamSwapDialTimeout()
	c.stateMu.Unlock()

	if sess := getSessionFromConn(failedConn); sess != nil {
		client.CloseSession(sess)
	}

	ctx, cancel := context.WithTimeout(context.Background(), dialTimeout)
	defer cancel()
	newStream, err := client.openStream(ctx)
	if err != nil {
		c.stateMu.Lock()
		c.retrying = false
		if c.retryCount >= c.getMaxStreamSwapRetries() {
			c.client = nil
			c.ctx = nil
			c.firstWriteBuffer = nil
		}
		c.retryCond.Broadcast()
		c.stateMu.Unlock()
		return false, false
	}

	c.connMu.Lock()
	if c.closed {
		c.connMu.Unlock()
		newStream.Close()
		c.stateMu.Lock()
		c.retrying = false
		c.client = nil
		c.ctx = nil
		c.firstWriteBuffer = nil
		c.retryCond.Broadcast()
		c.stateMu.Unlock()
		return false, false
	}
	c.conn.Close()
	c.conn = newStream
	c.connMu.Unlock()
	return true, true
}

func (c *clientConn) Read(b []byte) (n int, err error) {
	if c.responseReadAtomic.Load() {
		if c.closedAtomic.Load() {
			return 0, net.ErrClosed
		}
		return c.getConn().Read(b)
	}
	c.lazyInit()
	for {
		c.stateMu.Lock()
		for c.retrying {
			c.retryCond.Wait()
		}
		c.connMu.RLock()
		if c.closed {
			c.connMu.RUnlock()
			c.stateMu.Unlock()
			return 0, net.ErrClosed
		}
		c.connMu.RUnlock()
		for !c.responseRead && c.responseReading {
			c.responseReadCond.Wait()
		}
		if c.responseRead {
			c.stateMu.Unlock()
			return c.getConn().Read(b)
		}
		c.responseReading = true
		c.stateMu.Unlock()

		readConn := c.getConn()
		err = c.readResponse(readConn)

		c.stateMu.Lock()
		c.responseReading = false
		c.responseReadCond.Broadcast()
		if err == nil {
			c.responseRead = true
			c.responseReadAtomic.Store(true)
			c.firstWriteBuffer = nil
			c.client = nil
			c.ctx = nil
			c.stateMu.Unlock()
			return readConn.Read(b)
		}
		c.stateMu.Unlock()

		swapped, ok := c.trySwapConnection(readConn)
		if ok {
			if swapped {
				c.stateMu.Lock()
				writeBuf := append([]byte(nil), c.firstWriteBuffer...)
				c.stateMu.Unlock()

				_, writeErr := c.write(writeBuf, true)
				c.stateMu.Lock()
				c.retrying = false
				c.retryCond.Broadcast()
				c.stateMu.Unlock()
				if writeErr == nil {
					continue
				}
			} else {
				// Another goroutine (e.g. a concurrent Write) already swapped the
				// connection and replayed firstWriteBuffer. Wait for any in-flight
				// retry/replay or response read to finish. If responseRead is still
				// false and the underlying connection changed, loop back so this Read
				// consumes the handshake response on the new connection.
				c.stateMu.Lock()
				for c.retrying {
					c.retryCond.Wait()
				}
				for !c.responseRead && c.responseReading {
					c.responseReadCond.Wait()
				}
				responseRead := c.responseRead
				c.stateMu.Unlock()
				connChanged := c.getConn() != readConn
				if responseRead {
					return c.getConn().Read(b)
				}
				if connChanged {
					continue
				}
			}
		}
		return 0, err
	}
}

func (c *clientConn) Write(b []byte) (n int, err error) {
	return c.write(b, false)
}

func (c *clientConn) write(b []byte, isReplay bool) (n int, err error) {
	if !isReplay && c.responseReadAtomic.Load() && c.requestWrittenAtomic.Load() {
		if c.closedAtomic.Load() {
			return 0, net.ErrClosed
		}
		return c.getConn().Write(b)
	}
	c.lazyInit()
	writeBuf := b
	for {
		c.stateMu.Lock()
		for {
			c.connMu.RLock()
			closed := c.closed
			c.connMu.RUnlock()
			if closed {
				c.stateMu.Unlock()
				return 0, net.ErrClosed
			}
			if c.retrying && !isReplay {
				c.retryCond.Wait()
				continue
			}
			if !c.requestWritten && c.requestWriting {
				c.requestWriteCond.Wait()
				continue
			}
			break
		}
		if !isReplay {
			if !c.responseRead && c.client != nil && c.retryCount < c.getMaxStreamSwapRetries() {
				if len(c.firstWriteBuffer)+len(b) <= c.getMaxHandshakeBufferCapacity() {
					c.firstWriteBuffer = append(c.firstWriteBuffer, b...)
				} else {
					c.client = nil
					c.ctx = nil
					c.firstWriteBuffer = nil
				}
			}
			writeBuf = b
		}
		if c.requestWritten {
			c.stateMu.Unlock()
			currentConn := c.getConn()
			n, err = currentConn.Write(writeBuf)
			if err != nil {
				swapped, ok := c.trySwapConnection(currentConn)
				if ok {
					if swapped {
						c.stateMu.Lock()
						writeBuf = append([]byte(nil), c.firstWriteBuffer...)
						c.stateMu.Unlock()
						isReplay = true
						continue
					} else {
						// The connection was swapped and firstWriteBuffer was already replayed
						// by the swapping thread. Return len(b), nil directly to prevent writing b twice.
						return len(b), nil
					}
				}
			}
			return n, err
		}
		c.requestWriting = true
		c.stateMu.Unlock()

		currentConn := c.getConn()
		request := StreamRequest{
			Network:     N.NetworkTCP,
			Destination: c.destination,
		}
		buffer := buf.NewSize(streamRequestLen(request) + len(writeBuf))
		err = EncodeStreamRequest(request, buffer)
		if err != nil {
			buffer.Release()
			c.stateMu.Lock()
			c.requestWriting = false
			c.requestWriteCond.Broadcast()
			if isReplay {
				c.retrying = false
				c.retryCond.Broadcast()
			}
			c.stateMu.Unlock()
			return 0, err
		}
		buffer.Write(writeBuf)
		_, err = currentConn.Write(buffer.Bytes())
		buffer.Release()

		c.stateMu.Lock()
		c.requestWriting = false
		c.requestWriteCond.Broadcast()
		if err == nil {
			c.requestWritten = true
			c.requestWrittenAtomic.Store(true)
			if isReplay {
				c.retrying = false
				c.retryCond.Broadcast()
			}
			c.stateMu.Unlock()
			return len(b), nil
		}
		if isReplay {
			c.retrying = false
			c.retryCond.Broadcast()
		}
		c.stateMu.Unlock()

		swapped, ok := c.trySwapConnection(currentConn)
		if ok {
			if swapped {
				c.stateMu.Lock()
				writeBuf = append([]byte(nil), c.firstWriteBuffer...)
				c.stateMu.Unlock()
				isReplay = true
				continue
			} else {
				// The connection was swapped and firstWriteBuffer was already replayed
				// by the swapping thread. Return len(b), nil directly to prevent writing b twice.
				return len(b), nil
			}
		}
		return 0, err
	}
}

func (c *clientConn) Close() error {
	c.connMu.Lock()
	if c.closed {
		c.connMu.Unlock()
		return nil
	}
	c.closed = true
	c.closedAtomic.Store(true)
	conn := c.conn
	c.connMu.Unlock()

	c.stateMu.Lock()
	c.client = nil
	c.ctx = nil
	c.firstWriteBuffer = nil
	if c.retryCond != nil {
		c.retryCond.Broadcast()
	}
	if c.requestWriteCond != nil {
		c.requestWriteCond.Broadcast()
	}
	if c.responseReadCond != nil {
		c.responseReadCond.Broadcast()
	}
	c.stateMu.Unlock()

	if conn != nil {
		return conn.Close()
	}
	return nil
}

func (c *clientConn) LocalAddr() net.Addr {
	conn := c.getConn()
	if conn != nil {
		return conn.LocalAddr()
	}
	return nil
}

func (c *clientConn) RemoteAddr() net.Addr {
	return c.destination.TCPAddr()
}

func (c *clientConn) ReaderReplaceable() bool {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return c.responseRead
}

func (c *clientConn) WriterReplaceable() bool {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return c.requestWritten
}

func (c *clientConn) NeedAdditionalReadDeadline() bool {
	return true
}

func (c *clientConn) SetDeadline(t time.Time) error {
	conn := c.getConn()
	if conn != nil {
		return conn.SetDeadline(t)
	}
	return net.ErrClosed
}

func (c *clientConn) SetReadDeadline(t time.Time) error {
	conn := c.getConn()
	if conn != nil {
		return conn.SetReadDeadline(t)
	}
	return net.ErrClosed
}

func (c *clientConn) SetWriteDeadline(t time.Time) error {
	conn := c.getConn()
	if conn != nil {
		return conn.SetWriteDeadline(t)
	}
	return net.ErrClosed
}

func (c *clientConn) SyscallConn() (syscall.RawConn, error) {
	conn := c.getConn()
	if sc, ok := conn.(syscall.Conn); ok {
		return sc.SyscallConn()
	}
	return nil, syscall.ENOTSUP
}

type clientConnWithCloseWrite struct {
	*clientConn
}

func (c *clientConnWithCloseWrite) CloseWrite() error {
	return N.CloseWrite(c.getConn())
}

var _ N.NetPacketConn = (*clientPacketConn)(nil)

type clientPacketConn struct {
	N.AbstractConn
	conn            N.ExtendedConn
	access          sync.Mutex
	readAccess      sync.Mutex
	destination     M.Socksaddr
	requestWritten  bool
	responseRead    bool
	readWaitOptions N.ReadWaitOptions
}

func (c *clientPacketConn) NeedHandshake() bool {
	c.access.Lock()
	defer c.access.Unlock()
	return !c.requestWritten
}

func (c *clientPacketConn) readResponse() error {
	response, err := ReadStreamResponse(c.conn)
	if err != nil {
		return err
	}
	if response.Status == statusError {
		return E.New("remote error: ", response.Message)
	}
	return nil
}

func (c *clientPacketConn) Read(b []byte) (n int, err error) {
	c.readAccess.Lock()
	defer c.readAccess.Unlock()
	if !c.responseRead {
		err = c.readResponse()
		if err != nil {
			return
		}
		c.responseRead = true
	}
	length, err := readUint16(c.conn)
	if err != nil {
		return
	}
	if len(b) < int(length) {
		_, _ = io.CopyN(io.Discard, c.conn, int64(length))
		return 0, io.ErrShortBuffer
	}
	return io.ReadFull(c.conn, b[:length])
}

func (c *clientPacketConn) writeRequest(payload []byte) (n int, err error) {
	if len(payload) > math.MaxUint16 {
		return 0, io.ErrShortWrite
	}
	request := StreamRequest{
		Network:     N.NetworkUDP,
		Destination: c.destination,
	}
	rLen := streamRequestLen(request)
	if len(payload) > 0 {
		rLen += PacketLengthHeaderLen + len(payload)
	}
	buffer := buf.NewSize(rLen)
	defer buffer.Release()
	err = EncodeStreamRequest(request, buffer)
	if err != nil {
		return
	}
	if len(payload) > 0 {
		binary.BigEndian.PutUint16(buffer.Extend(PacketLengthHeaderLen), uint16(len(payload)))
		common.Must1(buffer.Write(payload))
	}
	_, err = c.conn.Write(buffer.Bytes())
	if err != nil {
		return
	}
	c.requestWritten = true
	return len(payload), nil
}

func (c *clientPacketConn) Write(b []byte) (n int, err error) {
	if len(b) > math.MaxUint16 {
		return 0, io.ErrShortWrite
	}
	c.access.Lock()
	defer c.access.Unlock()
	if !c.requestWritten {
		return c.writeRequest(b)
	}
	needed := PacketLengthHeaderLen + len(b)
	buffer := buf.NewSize(needed)
	defer buffer.Release()
	binary.BigEndian.PutUint16(buffer.Extend(PacketLengthHeaderLen), uint16(len(b)))
	common.Must1(buffer.Write(b))
	_, err = c.conn.Write(buffer.Bytes())
	if err != nil {
		return 0, err
	}
	return len(b), nil
}

func (c *clientPacketConn) ReadBuffer(buffer *buf.Buffer) (err error) {
	c.readAccess.Lock()
	defer c.readAccess.Unlock()
	if !c.responseRead {
		err = c.readResponse()
		if err != nil {
			return
		}
		c.responseRead = true
	}
	length, err := readUint16(c.conn)
	if err != nil {
		return
	}
	if buffer.FreeLen() < int(length) {
		_, _ = io.CopyN(io.Discard, c.conn, int64(length))
		return io.ErrShortBuffer
	}
	_, err = buffer.ReadFullFrom(c.conn, int(length))
	return
}

func (c *clientPacketConn) WriteBuffer(buffer *buf.Buffer) error {
	if buffer.Len() > math.MaxUint16 {
		buffer.Release()
		return io.ErrShortWrite
	}
	c.access.Lock()
	defer c.access.Unlock()
	if !c.requestWritten {
		defer buffer.Release()
		return common.Error(c.writeRequest(buffer.Bytes()))
	}
	needed := PacketLengthHeaderLen
	if buffer.Start() < needed {
		newBuf := buf.NewSize(buffer.Len() + needed)
		newBuf.Resize(needed, 0)
		common.Must1(newBuf.Write(buffer.Bytes()))
		buffer.Release()
		buffer = newBuf
	}
	bLen := buffer.Len()
	binary.BigEndian.PutUint16(buffer.ExtendHeader(PacketLengthHeaderLen), uint16(bLen))
	return c.conn.WriteBuffer(buffer)
}

func (c *clientPacketConn) FrontHeadroom() int {
	return PacketLengthHeaderLen
}

func (c *clientPacketConn) ReadFrom(p []byte) (n int, addr net.Addr, err error) {
	c.readAccess.Lock()
	defer c.readAccess.Unlock()
	if !c.responseRead {
		err = c.readResponse()
		if err != nil {
			return
		}
		c.responseRead = true
	}
	length, err := readUint16(c.conn)
	if err != nil {
		return
	}
	if len(p) < int(length) {
		_, _ = io.CopyN(io.Discard, c.conn, int64(length))
		return 0, nil, io.ErrShortBuffer
	}
	n, err = io.ReadFull(c.conn, p[:length])
	return
}

func (c *clientPacketConn) WriteTo(p []byte, addr net.Addr) (n int, err error) {
	if len(p) > math.MaxUint16 {
		return 0, io.ErrShortWrite
	}
	c.access.Lock()
	defer c.access.Unlock()
	if !c.requestWritten {
		return c.writeRequest(p)
	}
	needed := PacketLengthHeaderLen + len(p)
	buffer := buf.NewSize(needed)
	defer buffer.Release()
	binary.BigEndian.PutUint16(buffer.Extend(PacketLengthHeaderLen), uint16(len(p)))
	common.Must1(buffer.Write(p))
	_, err = c.conn.Write(buffer.Bytes())
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *clientPacketConn) ReadPacket(buffer *buf.Buffer) (destination M.Socksaddr, err error) {
	err = c.ReadBuffer(buffer)
	return
}

func (c *clientPacketConn) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	return c.WriteBuffer(buffer)
}

func (c *clientPacketConn) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

func (c *clientPacketConn) RemoteAddr() net.Addr {
	return c.destination.UDPAddr()
}

func (c *clientPacketConn) NeedAdditionalReadDeadline() bool {
	return true
}

func (c *clientPacketConn) Upstream() any {
	return c.conn
}

var _ N.NetPacketConn = (*clientPacketAddrConn)(nil)

type clientPacketAddrConn struct {
	N.AbstractConn
	conn            N.ExtendedConn
	access          sync.Mutex
	readAccess      sync.Mutex
	destination     M.Socksaddr
	requestWritten  bool
	responseRead    bool
	readWaitOptions N.ReadWaitOptions
}

func (c *clientPacketAddrConn) NeedHandshake() bool {
	c.access.Lock()
	defer c.access.Unlock()
	return !c.requestWritten
}

func (c *clientPacketAddrConn) readResponse() error {
	response, err := ReadStreamResponse(c.conn)
	if err != nil {
		return err
	}
	if response.Status == statusError {
		return E.New("remote error: ", response.Message)
	}
	return nil
}

func (c *clientPacketAddrConn) ReadFrom(p []byte) (n int, addr net.Addr, err error) {
	c.readAccess.Lock()
	defer c.readAccess.Unlock()
	if !c.responseRead {
		err = c.readResponse()
		if err != nil {
			return
		}
		c.responseRead = true
	}
	destination, err := M.SocksaddrSerializer.ReadAddrPort(c.conn)
	if err != nil {
		return
	}
	if destination.IsFqdn() {
		addr = destination
	} else {
		addr = destination.UDPAddr()
	}
	length, err := readUint16(c.conn)
	if err != nil {
		return
	}
	if len(p) < int(length) {
		_, _ = io.CopyN(io.Discard, c.conn, int64(length))
		return 0, nil, io.ErrShortBuffer
	}
	n, err = io.ReadFull(c.conn, p[:length])
	return
}

func (c *clientPacketAddrConn) writeRequest(payload []byte, destination M.Socksaddr) (n int, err error) {
	if len(payload) > math.MaxUint16 {
		return 0, io.ErrShortWrite
	}
	request := StreamRequest{
		Network:     N.NetworkUDP,
		Destination: c.destination,
		PacketAddr:  true,
	}
	rLen := streamRequestLen(request)
	if len(payload) > 0 {
		rLen += M.SocksaddrSerializer.AddrPortLen(destination) + PacketLengthHeaderLen + len(payload)
	}
	buffer := buf.NewSize(rLen)
	defer buffer.Release()
	err = EncodeStreamRequest(request, buffer)
	if err != nil {
		return
	}
	if len(payload) > 0 {
		err = M.SocksaddrSerializer.WriteAddrPort(buffer, destination)
		if err != nil {
			return
		}
		binary.BigEndian.PutUint16(buffer.Extend(PacketLengthHeaderLen), uint16(len(payload)))
		common.Must1(buffer.Write(payload))
	}
	_, err = c.conn.Write(buffer.Bytes())
	if err != nil {
		return
	}
	c.requestWritten = true
	return len(payload), nil
}

func (c *clientPacketAddrConn) WriteTo(p []byte, addr net.Addr) (n int, err error) {
	if len(p) > math.MaxUint16 {
		return 0, io.ErrShortWrite
	}
	c.access.Lock()
	defer c.access.Unlock()
	destination := M.SocksaddrFromNet(addr)
	if !c.requestWritten {
		return c.writeRequest(p, destination)
	}
	addrPortLen := M.SocksaddrSerializer.AddrPortLen(destination)
	needed := PacketLengthHeaderLen + addrPortLen + len(p)
	buffer := buf.NewSize(needed)
	defer buffer.Release()
	err = M.SocksaddrSerializer.WriteAddrPort(buffer, destination)
	if err != nil {
		return 0, err
	}
	binary.BigEndian.PutUint16(buffer.Extend(PacketLengthHeaderLen), uint16(len(p)))
	common.Must1(buffer.Write(p))
	_, err = c.conn.Write(buffer.Bytes())
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *clientPacketAddrConn) ReadPacket(buffer *buf.Buffer) (destination M.Socksaddr, err error) {
	c.readAccess.Lock()
	defer c.readAccess.Unlock()
	if !c.responseRead {
		err = c.readResponse()
		if err != nil {
			return
		}
		c.responseRead = true
	}
	destination, err = M.SocksaddrSerializer.ReadAddrPort(c.conn)
	if err != nil {
		return
	}
	length, err := readUint16(c.conn)
	if err != nil {
		return
	}
	if buffer.FreeLen() < int(length) {
		_, _ = io.CopyN(io.Discard, c.conn, int64(length))
		return M.Socksaddr{}, io.ErrShortBuffer
	}
	_, err = buffer.ReadFullFrom(c.conn, int(length))
	return
}

func (c *clientPacketAddrConn) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	if buffer.Len() > math.MaxUint16 {
		buffer.Release()
		return io.ErrShortWrite
	}
	c.access.Lock()
	defer c.access.Unlock()
	if !c.requestWritten {
		defer buffer.Release()
		return common.Error(c.writeRequest(buffer.Bytes(), destination))
	}
	addrPortLen := M.SocksaddrSerializer.AddrPortLen(destination)
	needed := PacketLengthHeaderLen + addrPortLen
	if buffer.Start() < needed {
		newBuf := buf.NewSize(buffer.Len() + needed)
		newBuf.Resize(needed, 0)
		common.Must1(newBuf.Write(buffer.Bytes()))
		buffer.Release()
		buffer = newBuf
	}
	bLen := buffer.Len()
	header := buf.With(buffer.ExtendHeader(addrPortLen + PacketLengthHeaderLen))
	err := M.SocksaddrSerializer.WriteAddrPort(header, destination)
	if err != nil {
		buffer.Release()
		return err
	}
	binary.BigEndian.PutUint16(header.Extend(PacketLengthHeaderLen), uint16(bLen))
	return c.conn.WriteBuffer(buffer)
}

func (c *clientPacketAddrConn) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

func (c *clientPacketAddrConn) FrontHeadroom() int {
	return PacketLengthHeaderLen + M.MaxSocksaddrLength
}

func (c *clientPacketAddrConn) NeedAdditionalReadDeadline() bool {
	return true
}

func (c *clientPacketAddrConn) Upstream() any {
	return c.conn
}

func getSessionFromConn(conn net.Conn) abstractSession {
	curr := any(conn)
	for depth := 0; curr != nil && depth < 32; depth++ {
		if s, ok := curr.(interface{ Session() abstractSession }); ok {
			if sess := s.Session(); sess != nil {
				return sess
			}
		}
		var next any
		if u, ok := curr.(interface{ Upstream() any }); ok {
			next = u.Upstream()
		} else if u, ok := curr.(interface{ NetConn() net.Conn }); ok {
			next = u.NetConn()
		}
		if next == nil || next == curr {
			break
		}
		curr = next
	}
	return nil
}

