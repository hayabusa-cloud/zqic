# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**English** | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

`zqic` runs QUIC v1 clients and servers on the [urex](https://pkg.go.dev/code.hybscloud.com/urex) event loop. One goroutine handles TLS 1.3, packet I/O, and deadlines for many connections on one UDP socket. Use a reliable stream for a request and its reply. On the same connection, send a player’s latest position in a QUIC DATAGRAM when the next update can replace it.

## Installation

```sh
go get code.hybscloud.com/zqic
```

Use Go 1.27 or later. The urex service runs on Linux 6.18 or later with io_uring enabled (amd64, arm64, riscv64, and loong64). The default arm64 build requires FEAT_LSE2. Allow 64 MiB of locked memory for the default ring.

## Accept one connection on urex

This server listens on `127.0.0.1:4433`, prints the negotiated application protocol, and exits. The two blocks below form the body of `func serve(ctx context.Context, cert tls.Certificate) error`. Pass an ECDSA or Ed25519 certificate with its private key.

Mount `svc.Middleware()` once and use [sock](https://pkg.go.dev/code.hybscloud.com/sock) to bind a UDP socket. After `BindFD` succeeds, the service owns the socket until shutdown completes. Make all service calls, including `Wake`, on the goroutine that drives urex.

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

Prepare the handshake before starting the loop. `Accept` takes ownership of the preparation on success and reserves one connection slot. `rt.Run` drives the handshake.

```go
var protocol string
opening, err := zqic.PrepareOpening(zqic.OpeningConfig{
	Role: zqic.ServerRole,
	TLS: &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"example/1"},
	},
	OnEstablished: func(_ zqic.ConnRef, state zqic.PeerState) {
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

Configure the client with the server name, a trusted root pool, and `example/1` in its ALPN list. On success, the server prints `example/1`. If the client offers only `different/1`, `OnError` cancels the run and `serve` returns the TLS error.

For a shared server, keep the loop running and call `Accept` with a fresh preparation for each client. Pending accepts and active connections share `Capacity`. Use the `ConnRef` passed to `OnError` to handle one connection’s failure. A zero reference signals a terminal UDP host error. Clients use `ClientRole` and `Dial`. Use `Adopt` for an already authenticated connection. [Client and server setup](transport.md#running-on-urex)

## Write a reply under backpressure

In the server above, use `ref` as the first parameter name in `OnEstablished` and replace `rt.Stop()` with `flight, ok := ref.Flight()`. If `ok` is `true`, use this helper on the event loop to open a unidirectional reply stream. It returns `(zqic.StreamWriter, error)`.

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

Use the returned writer `w` to send `"ok"` with a four-byte big-endian length prefix. The event loop owns the application state `session`. Start with `session.mayReply` set to `true`. The service checks it before each write attempt.

```go
data := []byte{0, 0, 0, 2, 'o', 'k'}
grant := func(zqic.StreamWriter) bool { return session.mayReply }
done := func(n int, err error) {
	session.accepted, session.writeErr = n, err
	if err == nil || err == zqic.ErrAppendDenied {
		session.closeErr = w.CloseWrite()
	}
}
return svc.Append(w, data, grant, done)
```

If `Append` returns `nil`, keep the bytes unchanged until `done` runs. With `OpeningConfig.StreamSendBufferSize` set to `4`, the header fills the empty buffer.

- If permission holds, an acknowledgment (ACK) frees space for `"ok"` and the service calls `done(6, nil)`.
- To revoke permission while the payload is waiting, set `session.mayReply` to `false` on the event loop and call `svc.Wake()`. The service calls `done(4, zqic.ErrAppendDenied)`. The peer can still receive the header.

`n` counts the bytes accepted locally, including the header. In both cases `w.CloseWrite()` ends the stream at that offset. Start the next reply on a new stream so its bytes cannot complete an abandoned message.

If the writer is busy or the queue is full, `Append` returns `iox.ErrWouldBlock` without calling `done`. Retry the whole request on `w` when space opens. If `w.Write(data)` returns `n, iox.ErrWouldBlock`, retry only `data[n:]`. [Guarded writes](transport.md#guarded-stream-writes) · [Resuming a write with iox](transport.md#resuming-a-write-with-iox)

## Read a length-prefixed message

QUIC delivers bytes in order within each stream. In `OpeningConfig.OnReadable`, pass the reader to `func readLength(r zqic.StreamReader) (uint32, error)`. If the four-byte header wraps around the receive ring, the helper reads it from both slices returned by `Peek`.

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

If `Readable(4)` returns `iox.ErrWouldBlock`, return to the loop. Retry in `OnReadable` when the header is complete or the stream ends. The wait grants no credit. The stream and connection must both have room for the four bytes.

Save the payload length (`2` here) and call `Peek` right away. The payload may already be available. Decode or copy each fragment from the borrowed read-only slices, then call `Consume(n)` for the bytes used. Read until `iox.ErrWouldBlock` or the end of the stream. If `io.EOF` cuts the header or payload short, consume any remaining bytes and discard the message. [Reading a stream](transport.md#receive-grants-and-stream-retirement)

## Limit concurrent streams

- If `OpenUniStream` returns `zqic.ErrStreamLimit`, check [`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream). Retry immediately on `nil`. On `iox.ErrWouldBlock`, retry in `wake` when the peer raises the limit.
- To admit one incoming unidirectional stream at a time, start with `p := zqic.DefaultTransportParams()`. Leave `InitialMaxStreamsUni` at zero and set `InitialMaxStreamDataUni` and `InitialMaxData` to cover the header. Pass `&p` in `OpeningConfig.Params`, then call [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams) in `OnEstablished`. Holding the last byte after FIN delays the next stream. Reducing the window preserves credit already granted.

## Send a DATAGRAM

Each DATAGRAM carries one message and can be lost. To receive DATAGRAMs, set a positive `MaxDatagramFrameSize` in `OpeningConfig.Params`. Supplying `Params` replaces the default transport parameters, so set your stream and byte limits too. Before sending, check `limit, ok := flight.MaxDatagramPayload()`. A successful `flight.QueueDatagram(data)` copies the payload, so you can reuse the buffer immediately. [DATAGRAM limits and queue results](transport.md#unreliable-datagrams)

## Run the examples and tests

From the repository root, run the [socket example](example_linux_test.go) and the guarded write tests. `TestServiceFramedAppend` checks that the peer receives only the header on the first stream and the complete message on the next. The second command checks [mutual TLS, streams, and DATAGRAMs](service_opening_linux_test.go) over IPv4 and IPv6. The last command checks [stream credit](service_linux_test.go) when the socket is idle and when a reader holds the final byte.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(Guarded|Framed)Append)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
```

[Verification](agents/verification.md) · [Benchmarks](agents/verification.md#hosted-benchmarks) · [Packet protection](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
