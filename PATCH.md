# Codebase Change Statement: sing-mux

**Current Codebase:** `zhfreal/sing-mux` (`main-patched`)  
**Original Upstream Baseline:** `MetaCubeX/sing-mux` (Release `v0.3.12`, Git Commit `714fc2e099f227b7b4bc5a62880bcb5d3c8d5b2f`)  
**Repository Location:** `./sing-mux-mine`

---

### Executive Summary

This document specifies the complete delta between `zhfreal/sing-mux` and the original upstream baseline (`MetaCubeX/sing-mux v0.3.12`, commit `714fc2e099f227b7b4bc5a62880bcb5d3c8d5b2f`).

The modifications are structured into two top-level groups:
1. **New Features**:
   - Centralized default constants (`DefaultSmuxMaxReceiveBuffer = 16 MiB`, `DefaultSmuxMaxStreamBuffer = 2 MiB`, `DefaultYamuxMaxStreamWindowSize = 2 MiB`, `DefaultTCPTimeout = 15s`, `DefaultMaxDrainRetries = 60`, `DefaultDrainRetryInterval = 500ms`).
   - User-tunable session-level and stream-level buffer and window sizes (`MaxReceiveBuffer`, `MaxStreamBuffer`, `MaxStreamWindowSize`) with flexible parsing (`ParseBytes`) supporting bytes, KB/KiB, MB/MiB, GB/GiB, and JSON float64 values.
   - Make-before-break proactive lane replenishment (`replenishLane`), smooth soft-fallback routing during session retirement, and extended drain grace windows.
   - XMUX-style periodic session retirement (`HMaxReusableSecs`, `HMaxRequestTimes`, `CMaxReuseTimes`) with lock-free atomic CAS quota consumption and graceful active-stream draining.
   - TCP Brutal v2 protocol negotiation (`BrutalExchangePortV2 = 23302` / `BrutalMagicV2 = 0x42525502`, `TCP_BRUTAL_PARAMS_V2`) with backward-compatible v1 fallback and FNV-1a multi-tenant `GroupID` isolation.
   - Transparent pre-response stream failover (`firstWriteBuffer` handshake replay and targeted `Client.CloseSession` eviction).
   - Configurable client and service operational tunables (`MaxDrainRetries`, `DrainRetryInterval`, `MaxStreamSwapRetries`, `StreamSwapDialTimeout`, `MaxHandshakeBufferCapacity`, `StreamOpenRetries`, `H2MuxIdleTimeout`, `MaxStreams`).
2. **Bugfixes**:
   - Defensive front/rear headroom reallocation preventing buffer-overflow panics on zero-headroom packet and padding buffers.
   - Slice bounds fixes (`len(p) < int(length)` instead of `cap(p) < int(length)`) and unread payload draining on `io.ErrShortBuffer` across client and server UDP packet `Read`, `ReadFrom`, `ReadPacket`, and `WaitReadPacket` paths.
   - Separate read/write mutexes (`readAccess`, `access`, `writeAccess`), serialized initial protocol handshake framing in `protocolConn` / `vectorisedProtocolConn`, and single-buffer packet write coalescing.
   - HTTP/2 request pipe leak elimination, closed-wrapper `buf.Buffer` release, ordered `h2MuxConnWrapper.Close()` teardown, bounded control-plane deadlines, and prompt release of `firstWriteBuffer`, `client`, and `ctx` references on `clientConn`.
   - Zero-allocation stack integer helpers, bounded varint error-message reading (`MaxErrorMessageLen = 4096`), bounded wrapper unwrapping, single-pass linked-list session selection, and lock-free atomic SplitMix64 PRNG (`fastRandIntn`).
   - Dependency alignment (`go 1.26.0`, `golang.org/x/net v0.62.0`, `golang.org/x/sys v0.50.0`, and replacements for `sing`, `smux`, and `yamux`).

---

## New Features

### 1. XMUX-Style Periodic Session Retirement & Graceful Draining (`session.go`, `client.go`, `error.go`)
* **Session Lifecycle Wrapper (`sessionWrapper`)**:
  - Wraps `abstractSession` to enforce randomized (`Range{Min, Max}`) or fixed session retirement thresholds:
    - `HMaxReusableSecs`: Hard reuse deadline (`unreusableAt = now + HMaxReusableSecs`), paired with a retirement timer (`time.AfterFunc`) invoking `retireAndReplenish`.
    - `HMaxRequestTimes`: Decrementing stream request quota (`leftRequests`).
    - `CMaxReuseTimes`: Decrementing session reuse quota (`leftReuseTimes`).
* **Lock-Free Compare-and-Swap (CAS) Quota Consumption**:
  - `ConsumeRequest()` and `ConsumeReuse()` use atomic CAS loops on `leftRequests` and `leftReuseTimes`, preventing concurrent underflow from `0` to `-1` (the unlimited sentinel).
* **Graceful Active Stream Draining**:
  - `Client.offer()` excludes retired sessions from taking new streams and immediately closes/evicts retired sessions whose hard quota is exhausted and `activeStreams.Load() <= 0 && NumStreams() <= 0`.
  - Existing in-flight streams on retired sessions continue serving traffic until closed; each stream's `wrapStream.onClose` callback decrements `activeStreams` and triggers `maybeCloseSession()` to evict and close the session once active streams drain.

### 2. TCP Brutal v2 Protocol Negotiation & Multi-Tenant Isolation (`brutal.go`, `brutal_linux.go`, `brutal_stub.go`, `client.go`, `server.go`)
* **Protocol Version 2 Negotiation**:
  - Supports TCP Brutal Version 2 (port `BrutalExchangePortV2 = 23302`, magic `BrutalMagicV2 = 0x42525502`, kernel setsockopt `TCP_BRUTAL_PARAMS` with 20-byte `tcp_brutal_params_v2` struct `{rate, cwnd_gain, group_id}` when kernel reports `TCP_BRUTAL_VERSION >= 0x020000`).
  - Maintains automatic fallback to Version 1 (port `0`, 12-byte `tcp_brutal_params`) when the peer or kernel only supports v1.
* **Wire Protocol Framing & Parameter Clamping**:
  - Transmits an 8-byte request frame (`BrutalRequestLen = 8`) and parses 9-byte v1 (`BrutalV1ResponseLen`) or 25-byte v2 (`BrutalV2ResponseLen`) success responses.
  - Clamps pacing rate to `[BrutalMinSpeedBPS (65536), BrutalMaxSpeedBPS (125000000000)]` and congestion window gain to `[BrutalMinCwndGain (5), BrutalMaxCwndGain (80)]` (default `BrutalDefaultGain = 20`).
* **Multi-Tenant Group ID Isolation**:
  - `deriveTenantGroupID(userUUID, clientGroupID)` hashes the authenticated user/source tenant identifier with the client-supplied group ID via 64-bit FNV-1a (`FNV64Offset`, `FNV64Prime`) when `AllowClientGroupID` is enabled on the server.
  - Extracts `*net.TCPAddr` IP bytes directly via `tAddr.IP.String()` when deriving fallback source tenant identity, avoiding `RemoteAddr().String()` + `net.SplitHostPort` allocations when possible.
* **Multi-Wrapper Socket Unwrapping & Kernel Probing (`brutal_linux.go`)**:
  - `unwrapBrutalSyscallConn` traverses `RawConn() net.Conn`, `NetConn() net.Conn`, and `Upstream() any` wrappers up to 32 levels with cycle detection before falling back to `common.Cast[syscall.Conn](conn)` so `setsockopt` reaches the underlying OS socket across wrappers.
  - Caches detected kernel Brutal version in `cachedBrutalVersion` only when `ver > 0`, and tolerates `EPERM` when kernel policy locks are active.

### 3. Transparent Stream Swapping & Pre-Response Buffering (`client.go`, `client_conn.go`, `error.go`)
* **Enforced Wrapper Control (Omission of `Upstream() any`)**:
  - Deliberately omits `Upstream() any` from `clientConn` and `clientConnWithCloseWrite` so external relay loops route I/O through `clientConn.Read()` and `Write()` rather than unwrapping directly to the underlying `smux`/`yamux`/`h2mux` stream.
* **Initial Handshake Buffering & Transparent Stream Swapping**:
  - `clientConn` buffers initial outbound payload bytes up to `MaxHandshakeBufferCapacity` (default 4096 bytes) in `firstWriteBuffer` until the server's stream response header is received.
  - If a write or initial response read fails before `responseRead` becomes true, `trySwapConnection` evicts the failed session via `Client.CloseSession`, opens a fresh stream within `StreamSwapDialTimeout` (default 1s) up to `MaxStreamSwapRetries` (default 2), and replays `firstWriteBuffer`.
  - Synchronizes concurrent readers and writers across handshakes and stream swaps using `stateMu` and lazy-initialized condition variables (`requestWriteCond`, `responseReadCond`, `retryCond`).
* **Prompt Handshake Buffer & Reference Release**:
  - Immediately clears `firstWriteBuffer = nil`, `client = nil`, and `ctx = nil` once the initial stream response is read (`responseRead = true`), when write payload exceeds `MaxHandshakeBufferCapacity`, when stream swap retries are exhausted, or when `Close()` is called.
  - `Client.DialContext` does not store the caller's dial `context.Context` on `clientConn`.
* **Thread-Safe Half-Close Delegation (`clientConnWithCloseWrite`)**:
  - `clientConnWithCloseWrite.CloseWrite()` delegates via `N.CloseWrite(c.getConn())` so half-close operates safely even if `c.conn` was swapped during initial handshake retry.

### 4. User-Tunable Buffer & Window Sizes (`session.go`, `client.go`, `server.go`)
* **Exported Centralized Constants**:
  - `DefaultSmuxMaxReceiveBuffer = 16 * 1024 * 1024` (16 MiB session shared receive buffer pool).
  - `DefaultSmuxMaxStreamBuffer = 2 * 1024 * 1024` (2 MiB per-stream receive buffer).
  - `DefaultYamuxMaxStreamWindowSize = 2 * 1024 * 1024` (2 MiB stream sliding window ceiling).
* **Flexible Unit String & Numeric Parser (`ParseBytes`)**:
  - Implemented exported `ParseBytes(v any) int` accepting integer types (`int`, `int32`, `int64`, `uint`, `uint32`, `uint64`) with `math.MaxInt` saturation, float types (`float64`, `float32`), pointers, stringers, and case-insensitive unit strings (`"16MB"`, `"16 MiB"`, `"2M"`, `"64KB"`, `"64k"`, `"1GB"`, `"1.5MB"`).
* **Plumbing through Client & Service**:
  - Added `MaxReceiveBuffer`, `MaxStreamBuffer`, and `MaxStreamWindowSize` to `Options`, `Client`, `ServiceOptions`, and `Service`, plus `MaxStreams` on `ServiceOptions`/`Service` (`defaultMaxConcurrentStreamsPerSession = 1024`).
  - Dynamically configured `smux.Config` (`MaxReceiveBuffer`, `MaxStreamBuffer`) and `yamux.Config` (`MaxStreamWindowSize`) across `newClientSession` and `newServerSession`, automatically falling back to exported constants when values are zero or omitted.

### 5. Make-Before-Break Lane Migration & Background Pre-Warming (`client.go`)
* **Proactive Lane Replenishment (`replenishLane`)**:
  - When sessions retire or session counts drop below `maxConnections`, launches asynchronous background pre-warming of replacement sessions (`replenishLane`) protected by `dialingCount` to establish fresh lanes before existing sessions expire.
* **Smooth Soft Fallback**:
  - In `Client.offer()`, if all active sessions are retired due to `hMaxReusableSecs` while unclosed sessions with remaining request/reuse quota exist, permits them as soft fallbacks so concurrent requests do not stall waiting for a cold underlay dial during lane rotation.
* **Extended Draining Window**:
  - Increased `DefaultTCPTimeout` to 15s, `DefaultMaxDrainRetries` to 60, and `DefaultDrainRetryInterval` to 500ms (30s grace window) with a make-before-break guard ensuring at least one replacement session is established before draining retired sessions.

---

## Bugfixes

### 1. Slice Bounds (`len(p)` vs `cap(p)`) & Short-Buffer Draining (`client_conn.go`, `client_conn_wait.go`, `server_conn.go`)
* Replaced all `cap(p) < int(length)` checks with `len(p) < int(length)` in `clientPacketConn.Read`, `clientPacketConn.ReadFrom`, `clientPacketAddrConn.ReadFrom`, `serverPacketConn.ReadFrom`, and `serverPacketAddrConn.ReadFrom`, preventing writes past `len(p)` on sub-sliced buffers.
* Drained unread `length` payload bytes via `io.CopyN(io.Discard, conn, int64(length))` before returning `io.ErrShortBuffer` in `Read`, `ReadFrom`, `ReadPacket`, and `WaitReadPacket` (`clientPacketConn`, `clientPacketAddrConn`, `serverPacketConn`, `serverPacketAddrConn`) when the caller buffer is smaller than the incoming packet length, preventing frame header desynchronization.

### 2. Defensive Front/Rear Headroom Reallocation (`client_conn.go`, `server_conn.go`, `padding.go`)
* In `serverConn.WriteBuffer`, `serverPacketConn.WritePacket`, `serverPacketAddrConn.WritePacket`, `clientPacketConn.WriteBuffer`, and `clientPacketAddrConn.WritePacket`, checks `if buffer.Start() < needed` before calling `buffer.ExtendHeader(needed)` and reallocates a replacement `*buf.Buffer` when front headroom is insufficient.
* In `paddingConn.WriteBuffer`, checks `if buffer.Start() < PaddingHeaderLength || buffer.FreeLen() < paddingLen` and reallocates safely when either front headroom or tail capacity is insufficient.
* Releases `buffer` on address serialization errors or `> math.MaxUint16` length checks in `clientPacketConn.WriteBuffer`, `clientPacketAddrConn.WritePacket`, `serverPacketConn.WritePacket`, and `serverPacketAddrConn.WritePacket`.

### 3. Mutex Separation, Wire Framing Serialization & Packet Coalescing (`client_conn.go`, `client_conn_wait.go`, `server_conn.go`, `protocol_conn.go`, `padding.go`)
* Added separate `readAccess sync.Mutex` and `access sync.Mutex` on `clientPacketConn`, `clientPacketAddrConn`, `serverPacketConn`, and `serverPacketAddrConn` to serialize concurrent readers independently of writers.
* Added `writeAccess sync.Mutex` on `paddingConn` to serialize the first `kFirstPaddings` (16) padded writes across `write()`, `WriteBuffer()`, and `WriteVectorised()`.
* Synchronized `protocolConn.Write` and `vectorisedProtocolConn.WriteVectorised` under `c.access.Lock()` across encoding and writing the initial session `Request` header, setting `c.requestWritten` only after the write succeeds, and fixed `protocolConn.Write(p)` to return exact `len(p)` instead of `n - 1`.
* Coalesced status byte, destination address, 2-byte length prefix, and UDP payload into a single `buf.Buffer` write across `clientPacketConn.Write`/`WriteTo`, `clientPacketAddrConn.WriteTo`, `serverPacketConn.WriteTo`, and `serverPacketAddrConn.WriteTo`.

### 4. HTTP/2 Stream & Session Lifecycle Fixes (`h2mux.go`, `server.go`, `client.go`)
* Replaced the per-stream timeout goroutine and channel in `h2MuxClientSession.Open` with `time.AfterFunc(tcpTimeout, cancel)` (guarded by `tcpTimeout > 0` and stopped upon `RoundTrip` return), and closed `pipeInWriter.CloseWithError(...)` (and `response.Body.Close()` on non-200 status) immediately on failure.
* Updated `h2MuxConnWrapper.WriteBuffer` to call `buffer.Release()` before returning `net.ErrClosed` when closed, guarded `h2MuxConnWrapper.Close` against duplicate closes and completed `w.ExtendedConn.Close()` before closing `w.done`, and added `<-request.Context().Done()` handling in `h2MuxServerSession.ServeHTTP`.
* Enforced bounded `DefaultTCPTimeout` handshake deadlines and concurrent stream caps (`streamSem`, default `1024`) in `Service.NewConnection` / `Service.newConnection`, plus `stream.SetDeadline` + fallback `time.AfterFunc` close timers on Brutal exchange streams in `Client.brutalExchange` and `Service.newConnection`.
* Added `serverConnWithCloseWrite` delegating `CloseWrite()` via `N.CloseWrite(c.ExtendedConn)` and enabled it on `Service.newConnection` exclusively for `ProtocolYAMux` (leaving `ProtocolSmux`, which lacks half-close, and `ProtocolH2Mux`, whose server `http.ResponseWriter` only sends `END_STREAM` when `ServeHTTP` returns on `Close()`, on plain `*serverConn`).
* Added closed guards on `Client.retireAndReplenish` and pruned idle timer-retired sessions in `Client.offer()` whenever valid replacement sessions exist (`validSessionCount > 0`), preventing retired idle sessions from accumulating in `c.connections`.
* Updated `Client.openStream` to exit on `ctx.Err() != nil` and evict dead sessions via `CloseSession`, and guarded `Client.maybeCloseSession` on `c.closed` and `s.draining` races.

### 5. Zero-Data Padding Frames, Bounded Error Strings, Stack Helpers & Lock-Free PRNG (`padding.go`, `protocol.go`, `brutal.go`, `session.go`, `client_conn.go`)
* Updated `paddingConn.Read` and `ReadBuffer` to loop past padded frames with `originalDataSize == 0`, and moved `c.writePaddingDone.Store(true)` after the 16th write completes under `c.writeAccess`.
* Added `readVStringBounded(reader, MaxErrorMessageLen)` (4096-byte cap) in `ReadStreamResponse` and `ReadBrutalResponse` to prevent oversized/negative varint allocations from untrusted error responses.
* Replaced reflection-based `encoding/binary.Read`/`Write` with stack-backed `readUint16`/`writeUint16` and `binary.BigEndian.PutUint16`, cleared padding buffers explicitly, read the 2-byte `Request` header in one `io.ReadFull` call, and fixed `streamRequestLen` accounting.
* Traversed `c.connections` in a single linked-list pass in `Client.offer()`, bounded `getSessionFromConn` wrapper traversal to 32 levels with cycle detection, replaced global `math/rand.Intn` with lock-free atomic SplitMix64 `fastRandIntn`, and added `clampUint32` and `Range.Rand`/`ParseBytes` bounds guards.

---

### Modified and Added Files Matrix

| File Path | Status | Category | Summary of Delta Relative to Upstream `v0.3.12` (`714fc2e0`) |
| :--- | :--- | :--- | :--- |
| `brutal.go` | **Modified** | New Feature & Bugfix | Brutal v2 port `23302` / magic `0x42525502`, request/response wire framing, bounded error response reading, FNV-1a `deriveTenantGroupID`, `packBrutalParamsV1`/`V2`, rate/gain clamping, and named constants. |
| `brutal_linux.go` | **Modified** | New Feature & Bugfix | Kernel `tcp_brutal_params_v2` support, 32-depth cycle-safe `unwrapBrutalSyscallConn`, positive-only `cachedBrutalVersion`, `EPERM` tolerance, and portable `unix.SetsockoptString` in `setsockoptRaw` for Linux 386/all-arch `setsockopt` compatibility. |
| `brutal_stub.go` | **Modified** | New Feature (Portability) | Updated `SetBrutalOptions` signature (`sendBPS, groupID, cwndGain...`) for non-Linux targets. |
| `client.go` | **Modified** | New Feature & Bugfix | XMUX retirement options, Brutal v2 negotiation, tunable buffers, `replenishLane`, soft fallback routing, `CloseSession`, single-pass `offer()` with idle retired session pruning, `openStream` cancellation checks, closed guards in `retireAndReplenish`, and `maybeCloseSession` draining guards. |
| `client_conn.go` | **Modified** | New Feature & Bugfix | Omission of `Upstream() any`, `firstWriteBuffer` handshake replay and prompt reference release, `readAccess`/`access` mutexes, `len(p)` bounds + short-buffer draining in `Read`/`ReadFrom`/`ReadPacket`, zero-headroom reallocation, coalesced packet writes, and bounded `getSessionFromConn`. |
| `client_conn_wait.go` | **Modified** | Bugfix | `readAccess` mutex synchronization, `readUint16` stack decoding, and short-buffer draining in `WaitReadPacket`. |
| `error.go` | **Modified** | New Feature & Bugfix | Added `closeOnce`, `onClose` callback, `session` tracking, and `CloseWrite()` on `wrapStream`. |
| `h2mux.go` | **Modified** | New Feature & Bugfix | Configurable `idleTimeout`, immediate `pipeInWriter.CloseWithError` and `response.Body.Close` on error/non-200 status, `time.AfterFunc` timeout timer, `buffer.Release()` on closed `WriteBuffer`, ordered `h2MuxConnWrapper.Close()`, and `request.Context().Done()` handling. |
| `padding.go` | **Modified** | Bugfix | `writeAccess` mutex serialization, zero-data padding frame skipping, front/rear headroom reallocation in `WriteBuffer`, explicit `clear()`, pre-sized vectorised assembly, and lock-free `fastRandIntn`. |
| `protocol.go` | **Modified** | Bugfix | `readUint16`/`writeUint16` helpers, `readVStringBounded` (`MaxErrorMessageLen`), coalesced 2-byte `ReadRequest` header read, exact `streamRequestLen`, and named constants. |
| `protocol_conn.go` | **Modified** | Bugfix | `c.access.Lock()` synchronization across initial handshake writes in `Write` and `WriteVectorised`, and exact `len(p)` write return accounting. |
| `server.go` | **Modified** | New Feature & Bugfix | Brutal v2 server negotiation and tenant group ID derivation, `MaxStreams` semaphore limit, `H2MuxIdleTimeout`, tunable buffers, timer-backed stream/Brutal deadlines, nil-safe logger checks, deferred stream closure, and `ProtocolYAMux`-only `serverConnWithCloseWrite` wrapping. |
| `server_conn.go` | **Modified** | Bugfix | Defensive front headroom reallocation, `readAccess`/`access` mutex synchronization, `len(p)` bounds and short-buffer draining across `ReadFrom`/`ReadPacket`, coalesced packet writes, and `serverConnWithCloseWrite`. |
| `session.go` | **Modified** | New Feature & Bugfix | Exported buffer/window defaults, `ParseBytes` with 32-bit `int64` saturation, `smuxConfig`/`yaMuxConfig` wiring, `sessionWrapper` retirement and CAS quotas, `parseRange`/`Range.Rand`, lock-free `fastRandIntn`, and `h2MuxIdleTimeout` plumbing. |
| `yamux_halfclose_test.go` | **Modified** | Testing | Updated `yaMuxConfig(0)` signature in existing half-close test. |
| `brutal_test.go` | **Added** | Testing | Unit tests for Brutal v1/v2 wire serialization, fallback, corrupt/truncated responses, tenant group ID hashing, and closed-client drain behavior. |
| `client_conn_test.go` | **Added** | Testing | Unit tests for `clientConnWithCloseWrite`, zero-headroom packet writes, closed-connection behavior, coalesced UDP writes, and handshake buffer/reference release. |
| `client_test.go` | **Added** | Testing | Unit tests for `parseRange`, `sessionWrapper` retirement rollover, `wrapStream` close callbacks, and `CloseSession` isolation. |
| `padding_test.go` | **Added** | Testing | Unit tests verifying `paddingConn.Read` and `ReadBuffer` skip zero-data padded frames cleanly. |
| `security_test.go` | **Added** | Testing | Regression tests for zeroed padding, bounded error vstrings, concurrent write/swap, `MaxStreams` cap, `ReadPacket`/`WaitReadPacket` short-buffer draining, protocol-gated server `CloseWrite`, and `smux` retired session draining/eviction. |
| `server_conn_test.go` | **Added** | Testing | Unit tests for server packet zero-headroom reallocation, nil-flusher HTTP/2 wrapper writes, and `len(p)` vs `cap(p)` short-buffer safety. |
| `session_test.go` | **Added** | Testing | Unit tests for `ParseBytes`, `smuxConfig` and `yaMuxConfig` defaults/overrides, and `NewClient`/`NewService` buffer option parsing. |
| `go.mod` / `go.sum` | **Modified** | Dependencies | Updated `go 1.26.0`, `golang.org/x/net v0.62.0`, `golang.org/x/sys v0.50.0`, and online replacements to `zhfreal/sing` (`v0.5.10-0.20261205021448-33160977955a`), `zhfreal/smux` (`v1.5.51-0.20261209152105-29a94bc808d1`), and `zhfreal/yamux` (`v0.0.0-20261205022417-cca366a29eb5`). |
