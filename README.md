# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**English** | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

`zqic` implements QUIC v1 for Go clients and servers. Its Linux service runs on [urex](https://pkg.go.dev/code.hybscloud.com/urex), which uses `io_uring` to send and receive UDP packets.

The API is designed for **local reasoning**. Each send operation specifies how much data it accepts, when the caller can reuse the buffer, and who retries. With these guarantees and a shared application protocol, developers and [AI coding agents](AGENTS.md) can implement and check each endpoint independently.

A telemetry server, for example, can confirm a subscription over a reliable stream and send live readings as unreliable DATAGRAMs on the same connection. If the subscription expires during the exchange, the server can stop writing the reply. Bytes it has already written may still reach the client.

## Installation

```sh
go get code.hybscloud.com/zqic
```

Use Go 1.27 or later. The service requires Linux 6.18 or later with `io_uring` enabled on amd64, arm64, riscv64, or loong64. The default arm64 build requires FEAT_LSE2. Allow 64 MiB of locked memory for the default ring.

## Run a server on urex

A `Service` shares one UDP socket across connections. One goroutine runs the urex event loop and handles TLS 1.3 handshakes, packet I/O, deadlines, and callbacks. Call all service methods, including `Wake`, on that goroutine. A blocking callback delays every connection on the loop.

The server below accepts one connection on `127.0.0.1:4433`, prints the negotiated application protocol, and exits. The two code blocks form the body of `func serve(ctx context.Context, cert tls.Certificate) error`. Pass an ECDSA or Ed25519 certificate with its private key.

### Bind the UDP socket

Register `svc.Middleware()` once when creating the runtime. Bind the socket with [sock](https://pkg.go.dev/code.hybscloud.com/sock) and pass its descriptor to `BindFD`. On success, the service takes ownership of the socket and closes it at shutdown.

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

### Accept a connection

Prepare the TLS handshake and pass `opening` to `Accept`. On success, the service reserves a connection slot and takes ownership of `opening`. On failure, you can retry or close it. The event loop drives the handshake during `rt.Run`.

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

On the client, use `ClientRole` with `Dial`. Configure the server name and trusted roots, then include `example/1` in the ALPN list. The server prints `example/1` on success. If the client offers only `different/1`, `OnError` cancels the loop and `serve` returns the TLS error.

For an already authenticated connection, use `Adopt`. [Client and server setup](transport.md#running-on-urex)

### Serve multiple clients

In this example, `rt.Stop()` requests shutdown of the entire runtime. `rt.Run` begins shutdown when the callback returns. To serve more clients, keep the loop running and call `PrepareOpening` for each `Accept`. Pending accepts and active connections share `Capacity`.

Handle each failed handshake separately using the `ConnRef` passed to `OnError`. A zero reference signals a terminal UDP error. During normal shutdown, each pending opening reports `urex.ErrClosed` with its own reference. [Closing a connection or the service](transport.md#closing-a-connection-or-the-service)

## Write a reply under backpressure

To confirm an existing subscription after the handshake, replace `rt.Stop()` in `OnEstablished` with `flight, ok := ref.Flight()`. If `ok` is `true`, open a new unidirectional stream. The following code is the body of `func openReply(flight *zqic.ApplicationFlight) (zqic.StreamWriter, error)`.

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

The reply consists of a four-byte big-endian length followed by the two bytes of `"ok"`. On the event loop, create `msg := &reply{allowed: true}` and call `msg.send(svc, w)` with the writer `w` returned by `openReply`.

Pass two callbacks to `Service.Append`. Before each write attempt, `grant` checks `msg.allowed` to see whether the subscription is still active. When the request ends, `done` records the result and closes the write side of the stream on success or denial.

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

If `Append` returns `nil`, the service has queued the request and will handle retries. Keep `data` unchanged until `done` runs. If `Append` returns an error, the caller retains the request and `done` will never run for it.

### How a guarded write resumes

The [service](service_write_linux.go) represents each write attempt as a [kont](https://pkg.go.dev/code.hybscloud.com/kont) operation. With `OpeningConfig.StreamSendBufferSize` set to `4`, the first internal write fills the buffer with the header and returns `(4, iox.ErrWouldBlock)`. Following the [iox](https://pkg.go.dev/code.hybscloud.com/iox) contract, the service counts all four bytes before waiting for space.

The [tempo](https://pkg.go.dev/code.hybscloud.com/tempo) residual for this write is the total number of bytes accepted. That count determines where to resume. Even if QUIC retransmits the header, the next write starts at `data[4:]`.

An acknowledgment (ACK) can free buffer space. The application decides whether the service may write `"ok"`. The service evaluates `grant` with [cove](https://pkg.go.dev/code.hybscloud.com/cove) on the same event loop that performs the write.

| Event after the header | Completion | Bytes accepted locally |
| --- | --- | --- |
| An ACK frees space while the subscription is active. | `done(6, nil)` | Header and `"ok"` |
| The subscription expires. The application sets `msg.allowed` to `false` and calls `svc.Wake()` on the event loop. | `done(4, zqic.ErrAppendDenied)` | Header only |

To test a change to the expiration policy, try both values of `msg.allowed` after the header and check `n` and `err` in `done`. The count `n` covers all bytes accepted for this reply across all attempts.

Here `w.CloseWrite()` sets the final offset to `n`. Revoking permission cannot retract the header. Use a new stream for the next reply so its bytes cannot complete the abandoned message.

## Read a length-prefixed message

`done(6, nil)` can run before the client receives the payload. QUIC preserves byte order within a stream. The client uses the length prefix to determine when the full reply has arrived.

In `OpeningConfig.OnReadable`, pass the reader to `func readLength(r zqic.StreamReader) (uint32, error)`. On success, it consumes exactly four bytes, even if the header spans both slices returned by `Peek`.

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

If `Readable(4)` returns `iox.ErrWouldBlock`, yield to the event loop. Retry in `OnReadable` when the header is complete or the stream ends. Waiting does not increase receive credit. Both the stream and the connection need credit for at least four bytes.

Track the remaining payload length per stream (`2` bytes here). The payload may already be available, so call `Peek` immediately. Decode or copy only this message’s bytes from the borrowed, read-only slices and release them with `Consume(n)`.

Read until the stream ends. If a read returns `iox.ErrWouldBlock`, save the remaining byte count and resume in `OnReadable`.

If `io.EOF` arrives early, consume any remaining bytes and discard the incomplete message. [Reading a stream](transport.md#receive-grants-and-stream-retirement)

If you use [sess](https://pkg.go.dev/code.hybscloud.com/sess) to describe the receiver’s role, keep its [receive operation](transport.md#guarded-stream-writes) pending while decoding the payload. Resume it once with the complete value `"ok"`. If the stream ends after the header, discard that operation and start a new one for the next stream.

### What the client can infer

Suppose the subscription expires after the writer accepts all six bytes but before the client reads them. The client sees the same `"ok"` as it would for an active subscription. If the client must enforce expiration, the application protocol can include an expiration time and specify how to account for clock skew.

## Limit concurrent streams

With one stream per reply, the peer’s stream limit determines when you can open the next stream.

### Outgoing streams

If `OpenUniStream` returns `zqic.ErrStreamLimit`, call [`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream). Retry immediately on `nil`. On `iox.ErrWouldBlock`, retry in `wake` when the peer raises the limit. Waiting reserves no stream ID.

### Incoming streams

To accept one unidirectional stream at a time, start with `p := zqic.DefaultTransportParams()`. Leave `InitialMaxStreamsUni` at zero and set `InitialMaxStreamDataUni` and `InitialMaxData` to at least four bytes for the header. Pass `&p` in `OpeningConfig.Params`.

In `OnEstablished`, call [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams). Holding the final byte after FIN delays the next stream. Reducing the window preserves credit already granted.

## Send a DATAGRAM

When only the latest reading matters, send each sample as a single QUIC DATAGRAM. Each DATAGRAM preserves the message boundary without a stream or an application-level length prefix. QUIC does not retransmit lost DATAGRAMs.

- To receive DATAGRAMs, set `MaxDatagramFrameSize` to a positive value in `OpeningConfig.Params`. Supplying `Params` replaces the opening defaults, so set the stream and byte limits too.
- To send one, check `limit, ok := flight.MaxDatagramPayload()`. If `ok` is `true` and `len(data) <= limit`, call `flight.QueueDatagram(data)`. On success, the queue holds a copy, so you can reuse the buffer immediately.

## Retry a blocked send

When a send returns `iox.ErrWouldBlock`, first account for any progress. For example, if `w.Write(data)` returns `(4, iox.ErrWouldBlock)`, resume with `data[4:]` in `OnWritable`.

| Call | Local result | Next step |
| --- | --- | --- |
| [`w.Write(data)`](transport.md#resuming-a-write-with-iox) | The writer accepted `n` bytes. | Retry only `data[n:]` in the configured `OnWritable` callback. |
| [`svc.Append(w, data, grant, done)`](transport.md#guarded-stream-writes) | The writer was busy or the queue was full. No request was queued. | Retry the entire request on `w` when space is available. |
| [`flight.QueueDatagram(data)`](transport.md#unreliable-datagrams) | The queue was full. No bytes were copied. | When a slot opens, retry the whole sample or send a newer one. |

## Run the examples and tests

Run the following checks from the repository root. The [Go source map](agents/source.md) links each operation to its implementation.

1. Run the [socket example](example_linux_test.go) and guarded write tests. In `TestServiceFramedAppend`, the peer receives only the header on the first stream and the complete reply on the next.
2. Verify [mutual TLS, streams, and DATAGRAMs](service_opening_linux_test.go) over IPv4 and IPv6.
3. Check [stream credit](service_linux_test.go) with an idle socket and with a reader holding the final byte.
4. Check shutdown and submission limits. In `TestServiceRuntimeStopAfterAppend`, the callback stops the runtime after the writer accepts four bytes. The peer receives none.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(Guarded|Framed)Append)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(RuntimeStopAfterAppend|OpeningShutdown|SubmissionCapacity)$' .
```

[Verification](agents/verification.md) · [Benchmarks](agents/verification.md#hosted-benchmarks) · [Packet protection](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
