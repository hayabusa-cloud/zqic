# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**English** | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

`zqic` runs QUIC clients and servers on the `urex` event loop. One Linux UDP socket can serve many connections through io_uring. Use a reliable stream for a request and its reply, or a QUIC DATAGRAM for a position update that the next update can replace. [urex runtime](https://pkg.go.dev/code.hybscloud.com/urex)

## A QUIC server on urex

The next two blocks form the body of `func serve(ctx context.Context, serverTLS *tls.Config) error`. Give `serverTLS` a static ECDSA or Ed25519 certificate and set `NextProtos` to `[]string{"example/1"}`. First, mount the service on a runtime and bind a loopback socket using `code.hybscloud.com/sock`.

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

After `BindFD` succeeds, the service owns the socket until the runtime shuts down. Call `PrepareOpening` before entering the event loop. `Accept` reserves a slot for the next client, and `rt.Run` drives the TLS handshake.

```go
var protocol string
opening, err := zqic.PrepareOpening(zqic.OpeningConfig{
	Role: zqic.ServerRole,
	TLS:  serverTLS,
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

Connect a client to `127.0.0.1:4433` with the server’s certificate authority, the matching server name, and `example/1` in its ALPN list. On success the server prints `example/1` and exits. If the client offers only `different/1`, `OnError` cancels the run context and `serve` returns the TLS error.

A shared server can keep other connections running after one opening fails. Use the `ConnRef` passed to `OnError` to identify that opening, size `Capacity` for concurrent connections, and arm one `Accept` per new client. A zero reference reports a terminal error from the UDP host. Clients use `ClientRole` and `Dial` with the local and peer addresses. Use `Adopt` to take over an independently authenticated connection. [Client and server setup](transport.md#running-on-urex)

## Sending a reply under backpressure

For a server that keeps running after the handshake, get `flight, ok := ref.Flight()` in `OnEstablished`. When `ok` is true, this helper opens a unidirectional reply stream and returns its writer.

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

If the helper returns `zqic.ErrStreamLimit`, use [`StreamAvailable`](transport.md#waiting-for-a-stream) to retry when the peer grants another unidirectional stream. On the receiving side, [`SetPeerStreamWindow`](transport.md#limiting-incoming-streams) lets the owner admit one stream at a time.

Keep the returned writer as `w`. To send `abcdef`, start with `session.mayReply` set to `true`. The owner checks it before each write attempt.

```go
grant := func(zqic.StreamWriter) bool { return session.mayReply }
done := func(n int, err error) {
	session.accepted, session.writeErr = n, err
}
return svc.Append(w, []byte("abcdef"), grant, done)
```

If `Append` returns `nil`, the service keeps the request. Keep its bytes unchanged until `done` runs. With `OpeningConfig.StreamSendBufferSize` set to `4`, the first attempt can accept `abcd`. If the grant still holds when space opens, `done` records six accepted bytes and a nil error. If the application revokes the grant after four bytes, call `svc.Wake()` on the owner. `done` then reports `4` and `zqic.ErrAppendDenied`.

The count measures bytes accepted locally. A busy writer or a full append queue makes `Append` return `iox.ErrWouldBlock` immediately. Retry the whole request on `w` when capacity is available. Only an admitted request receives `done`. When calling `w.Write` directly, use the returned count and retry only `data[n:]`. [Guarded append](service_write_linux.go) · [Resuming a write with iox](transport.md#resuming-a-write-with-iox)

## Receiving messages

A stream carries ordered bytes. The application chooses how to frame its `sess` messages. For example, prefix each message with its byte length. `StreamReader.Peek` exposes available bytes in up to two slices. Decode or copy the bytes you use, call `Consume(n)` for that prefix, and resume the receiving role once the whole message is available. An application that needs confirmation of processing can wait for the peer’s reply. [Reading a stream](transport.md#receive-grants-and-stream-retirement)

If you abandon a length-prefixed message after writing part of it, call `w.CloseWrite()` and send the next message on a fresh stream. On the same stream, the receiver could read the next message’s bytes as part of the first. At FIN, discard any incomplete message.

A DATAGRAM preserves one message boundary and delivery is best effort. When the peer advertises `MaxDatagramFrameSize`, check `flight.MaxDatagramPayload()` and send a complete update with `flight.QueueDatagram(data)`. A successful call copies the payload, so the sender can reuse the buffer immediately. [DATAGRAM limits and queue results](transport.md#unreliable-datagrams)

## Installation and examples

The module requires Go 1.27 or later. The urex service runs on Linux 6.18 or later with io_uring enabled. The default arm64 build requires FEAT_LSE2. Allow 64 MiB of locked memory for the default ring in this example.

```sh
go get code.hybscloud.com/zqic
```

From a `zqic` checkout, the first command runs the socket example and both outcomes of the guarded write. The second checks mutual TLS, streams, and DATAGRAMs over IPv4 and IPv6. It also checks that a shared server can reject one client’s ALPN and accept the next client on the same socket. [Socket example](example_linux_test.go) · [Client and server tests](service_opening_linux_test.go)

```sh
go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestServiceGuardedAppend)$' .
go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
```

[Verification](agents/verification.md) · [Reproduce the benchmarks](agents/verification.md#hosted-benchmarks) · [Packet protection](protection.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
