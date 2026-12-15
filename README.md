# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**English** | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

`zqic` implements QUIC v1 for Go clients and servers. Use a reliable bidirectional stream for a request and its reply. On the same connection, send a player’s position in a DATAGRAM when each update replaces the last.

On Linux, `Service` shares one UDP socket across connections. A single goroutine runs the [urex](https://pkg.go.dev/code.hybscloud.com/urex) event loop. It handles TLS 1.3 handshakes, packet I/O, deadlines, and your callbacks. Blocking a callback delays every connection on the loop.

## Installation

```sh
go get code.hybscloud.com/zqic
```

Use Go 1.27 or later. The service requires Linux 6.18 or later with io_uring enabled on amd64, arm64, riscv64, or loong64. The default arm64 build requires FEAT_LSE2. Allow 64 MiB of locked memory for the default ring.

## Accept one connection on urex

This server accepts one connection on `127.0.0.1:4433`, prints the negotiated application protocol, and exits. The next two blocks form the body of `func serve(ctx context.Context, cert tls.Certificate) error`. Supply an ECDSA or Ed25519 certificate with its private key.

Register `svc.Middleware()` once. Bind a UDP socket with [sock](https://pkg.go.dev/code.hybscloud.com/sock) and pass its descriptor to `BindFD`. On success, the service owns the socket and closes it at shutdown. Call all service methods, including `Wake`, on the event-loop goroutine.

```go
runCtx, fail := context.WithCancelCause(ctx)
defer fail(nil)

svc, err := zqic.NewService(zqic.ServiceConfig{
	EndpointConfig: zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 8},
	OnError:        func(_ zqic.ConnRef, err error) { fail(err) },
})
if err != nil {
	return err
}
handler := urex.Apply(urex.NoopHandler{}, svc.Middleware())
rt, err := urex.NewRuntime(handler, urex.DefaultRuntimeOptions())
if err != nil {
	return err
}
defer rt.Shutdown()

socket, err := sock.NewNetUDPSocket(false)
if err != nil {
	return err
}
if err := socket.Bind(sock.NewSockaddrInet4([4]byte{127, 0, 0, 1}, 4433)); err != nil {
	_ = socket.Close()
	return err
}
if err := svc.BindFD(socket.FD().Raw()); err != nil {
	_ = socket.Close()
	return err
}
```

Prepare the TLS handshake before starting the loop. A successful `Accept` reserves a connection slot and transfers ownership of `opening` to the service. If it fails, the caller can retry or close `opening`. The handshake runs in `rt.Run`.

```go
var protocol string
opening, err := zqic.PrepareOpening(zqic.OpeningConfig{
	Role: zqic.ServerRole,
	TLS: &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"example/1"},
	},
	OnEstablished: func(ref zqic.ConnRef, state zqic.PeerState) {
		protocol = state.NegotiatedProtocol
		rt.Stop()
	},
})
if err != nil {
	return err
}
if _, err := svc.Accept(opening); err != nil {
	_ = opening.Close()
	return err
}
if err := rt.Run(runCtx); err != nil {
	if err == runCtx.Err() {
		return context.Cause(runCtx)
	}
	return errors.Join(err, context.Cause(runCtx))
}
fmt.Println(protocol)
return nil
```

Configure the client with the server name, a pool of trusted roots, and `example/1` in its ALPN list. The server prints `example/1` on success. If the client offers only `different/1`, `OnError` cancels the loop and `serve` returns the TLS error.

Here `rt.Stop()` requests shutdown of the entire runtime. Once the callback returns, `rt.Run` drives shutdown. To serve multiple clients, keep the loop running and call `PrepareOpening` for each `Accept`. Pending accepts and active connections share `Capacity`.

In `OnError`, use `ConnRef` to handle a failed handshake without disconnecting other clients. A zero reference signals a terminal UDP error. On normal shutdown, each pending opening reports `urex.ErrClosed` with its own reference. [Closing a connection or the service](transport.md#closing-a-connection-or-the-service)

Clients use `ClientRole` with `Dial`. Use `Adopt` to take over an authenticated connection. [Client and server setup](transport.md#running-on-urex)

## Write a reply under backpressure

To send a reply, replace `rt.Stop()` in `OnEstablished` with `flight, ok := ref.Flight()`. If `ok` is `true`, open a unidirectional stream with `func openReply(flight *zqic.ApplicationFlight) (zqic.StreamWriter, error)`.

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

The reply starts with a four-byte big-endian length followed by `"ok"`. On the event loop, create `msg := &reply{allowed: true}` and call `msg.send(svc, w)` with the writer `w` returned by `openReply`. The service checks `grant` before each write attempt.

```go
type reply struct {
	allowed            bool
	accepted           int
	writeErr, closeErr error
}

func (r *reply) send(svc *zqic.Service, w zqic.StreamWriter) error {
	data := []byte{0, 0, 0, 2, 'o', 'k'}
	grant := func(zqic.StreamWriter) bool { return r.allowed }
	done := func(n int, err error) {
		r.accepted, r.writeErr = n, err
		if err == nil || err == zqic.ErrAppendDenied {
			r.closeErr = w.CloseWrite()
		}
	}
	return svc.Append(w, data, grant, done)
}
```

If `Append` returns `nil`, the service has queued the request. Keep `data` unchanged until `done` runs. With `OpeningConfig.StreamSendBufferSize` set to `4`, the header fills the send buffer.

| After the header | Completion | Bytes accepted locally |
| --- | --- | --- |
| An acknowledgment (ACK) frees space and the reply is still allowed. | `done(6, nil)` | Header and `"ok"` |
| The event loop sets `msg.allowed` to `false` and calls `svc.Wake()` while the payload is waiting. | `done(4, zqic.ErrAppendDenied)` | Header only |

In `done`, `n` counts bytes accepted locally. The callback can report success before the peer receives the payload.

Here `w.CloseWrite()` sets the final offset to `n`. Revoking permission still allows the header to reach the peer. Send the next reply on a new stream so its bytes cannot complete the abandoned message.

The retry depends on which call returned `iox.ErrWouldBlock`.

- `Append` refused the entire request because the writer was busy or the queue was full. The service won’t call `done`. Retry the request on `w` when space is available.
- If `w.Write(data)` accepted `n` bytes, retry only `data[n:]` in `OnWritable`.

[Guarded writes](transport.md#guarded-stream-writes) · [Resuming a write with iox](transport.md#resuming-a-write-with-iox)

## Read a length-prefixed message

QUIC preserves byte order within a stream. The application defines message boundaries. In `OpeningConfig.OnReadable`, pass the reader to `func readLength(r zqic.StreamReader) (uint32, error)`. On success, the helper consumes exactly four bytes, even when the header spans both slices returned by `Peek`.

```go
if err := r.Readable(4); err != nil {
	return 0, err
}
first, second, err := r.Peek()
if err != nil {
	return 0, err
}
var header [4]byte
n := copy(header[:], first)
copy(header[n:], second)
return binary.BigEndian.Uint32(header[:]), r.Consume(4)
```

If `Readable(4)` returns `iox.ErrWouldBlock`, return to the event loop. Retry in `OnReadable` when the header is complete or the stream ends. Waiting grants no credit. Both the stream and the connection need enough credit for the four bytes.

Track the remaining payload length (`2` bytes here) for each stream. Call `Peek` immediately. The payload may already be available. Decode or copy only the bytes of this message from the borrowed, read-only slices, then call `Consume(n)` for the bytes used.

Keep reading until the stream ends or you get `iox.ErrWouldBlock`. If reading the payload would block, save the remaining count and resume in `OnReadable`.

If `io.EOF` arrives before the header or payload is complete, consume any remaining bytes and discard the message. The header-only reply above ends this way. [Reading a stream](transport.md#receive-grants-and-stream-retirement)

## Limit concurrent streams

### Outgoing streams

If `OpenUniStream` returns `zqic.ErrStreamLimit`, call [`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream). Retry immediately on `nil`. On `iox.ErrWouldBlock`, retry in `wake` when the peer raises the limit. The wait reserves no stream ID.

### Incoming streams

To accept one unidirectional stream at a time, start with `p := zqic.DefaultTransportParams()`. Leave `InitialMaxStreamsUni` at zero and set `InitialMaxStreamDataUni` and `InitialMaxData` to at least four bytes for the header. Pass `&p` in `OpeningConfig.Params`.

In `OnEstablished`, call [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams). Holding the final byte after FIN delays the next stream. Reducing the window preserves credit already granted.

## Send a DATAGRAM

Each QUIC DATAGRAM carries one message. QUIC does not retransmit lost DATAGRAMs.

- To receive them, set `MaxDatagramFrameSize` to a positive value in `OpeningConfig.Params`. Supplying `Params` replaces the opening defaults, so set the stream and byte limits too.
- To send one, check `limit, ok := flight.MaxDatagramPayload()`. If `ok` is `true` and `len(data) <= limit`, call `flight.QueueDatagram(data)`. On success, the queue holds a copy, so you can reuse the buffer immediately.

[DATAGRAM limits and queue results](transport.md#unreliable-datagrams)

## Run the examples and tests

Run these commands from the repository root.

1. Run the [socket example](example_linux_test.go) and guarded write tests. `TestServiceFramedAppend` checks that the peer receives only the header on the first stream and the complete reply on the next.
2. Check [mutual TLS, streams, and DATAGRAMs](service_opening_linux_test.go) over IPv4 and IPv6.
3. Check [stream credit](service_linux_test.go) with an idle socket and with a reader holding the final byte.
4. Test shutdown and submission limits. In `TestServiceRuntimeStopAfterAppend`, the writer accepts four bytes and the completion callback stops the runtime. The peer receives none.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(Guarded|Framed)Append)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(RuntimeStopAfterAppend|OpeningShutdown|SubmissionCapacity)$' .
```

[Verification](agents/verification.md) · [Benchmarks](agents/verification.md#hosted-benchmarks) · [Packet protection](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
