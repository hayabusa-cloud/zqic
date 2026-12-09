# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://img.shields.io/badge/coverage-CI_artifacts-blue)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**English** | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

`zqic` runs QUIC connections on the `urex` event loop. A Go client or server can use one UDP socket for many connections through Linux io_uring. Use a reliable stream for a request that needs an answer, or a QUIC DATAGRAM for a position update that the next one can replace. Both roles import `code.hybscloud.com/zqic`.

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

addr := &sock.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 4433}
socket, err := sock.ListenUDP("udp4", addr)
if err != nil {
	return err
}
if err := svc.BindFD(socket.FD().Raw()); err != nil {
	_ = socket.Close()
	return err
}
```

After `BindFD` succeeds, the service owns the socket and the runtime closes it at shutdown. Prepare TLS before entering the event loop, then call `Accept` once for the next client. `PrepareOpening` requires a stack compiler with `crypto/tls.QUICConn.PrepareOwner`.

```go
var protocol string
opening, err := zqic.PrepareOpening(zqic.OpeningConfig{
	Role: zqic.ServerRole,
	TLS:  serverTLS,
	OnEstablished: func(_ zqic.ConnRef, state tls.ConnectionState) {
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

In `OnEstablished`, the connection reference gives you `flight, ok := ref.Flight()`. When `ok` is true, use `flight.OpenUniStream()` to open a stream for the reply. The following code writes six bytes on that stream. The application’s `session.mayReply` flag starts out true, and the owner reads it again each time the write resumes.

```go
w, err := flight.StreamWriter(stream.ID)
if err != nil {
	return err
}
grant := func(zqic.StreamWriter) bool { return session.mayReply }
done := func(n int, err error) {
	session.accepted, session.writeErr = n, err
}
return svc.Append(w, []byte("abcdef"), grant, done)
```

If `Append` returns `nil`, the service keeps the request. Keep its bytes unchanged until `done` runs. With `OpeningConfig.StreamSendBufferSize` set to `4`, the first attempt can accept `abcd`. If the grant still holds when space opens, `done` records six accepted bytes and a nil error. If the application revokes the grant after four bytes, call `svc.Wake()` on the owner. `done` then reports `4` and `zqic.ErrAppendDenied`.

The count measures bytes accepted locally. A busy writer or a full append queue makes `Append` return `iox.ErrWouldBlock` immediately. The caller keeps the whole request and can retry it later. Only an admitted request receives `done`. When calling `w.Write` directly, use the returned count and retry only `data[n:]`. [Guarded append](service_write_linux.go) · [Resuming a write with iox](transport.md#resuming-a-write-with-iox)

## Receiving messages

A stream carries ordered bytes. The application chooses how to frame its `sess` messages. For example, prefix each message with its byte length. `StreamReader.Peek` exposes available bytes in up to two slices. Decode or copy the bytes you use, call `Consume(n)` for that prefix, and resume the receiving role once the whole message is available. An application that needs confirmation of processing can wait for the peer’s reply. [Reading a stream](transport.md#receive-grants-and-stream-retirement)

If you abandon a length-prefixed message after writing part of it, call `w.CloseWrite()` and send the next message on a fresh stream. On the same stream, the receiver could read the next message’s bytes as part of the first. At FIN, discard any incomplete message.

A DATAGRAM preserves one message boundary and delivery is best effort. When the peer advertises `MaxDatagramFrameSize`, check `flight.MaxDatagramPayload()` and send a complete update with `flight.QueueDatagram(data)`. A successful call copies the payload, so the sender can reuse the buffer immediately. [DATAGRAM limits and queue results](transport.md#unreliable-datagrams)

## Installation and examples

The module requires Go 1.27 or later. Run the `urex` service on Linux 6.18 or later with io_uring enabled. Allow 64 MiB of locked memory for the default ring used above.

```sh
go get code.hybscloud.com/zqic
```

From a `zqic` checkout, the first command runs the socket example and both outcomes of the guarded write. The second checks mutual TLS, streams, and DATAGRAMs over IPv4 and IPv6. It also checks that a shared server can reject one client’s ALPN and accept the next client on the same socket. [Socket example](example_linux_test.go) · [Client and server tests](service_opening_linux_test.go)

```sh
go test -v -run '^(ExampleService_BindFD|TestServiceGuardedAppend)$' .
ZQIC_REQUIRE_OWNER_TLS=1 go test -v -count=1 -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
```

[Verification](agents/verification.md) · [Packet protection](protection.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
