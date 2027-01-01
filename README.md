# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**English** | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

QUIC v1 in Go, backed by [urex](https://pkg.go.dev/code.hybscloud.com/urex) and `io_uring` on Linux.

## Overview

`zqic` is a QUIC v1 transport for Go clients and servers. A single connection can carry reliable byte streams and best-effort QUIC DATAGRAMs. On Linux, the urex event loop drives TLS, UDP I/O and protocol deadlines.

For example, a telemetry server can confirm a subscription on a stream and send each live reading in a separate DATAGRAM. If the subscription expires midway through the reply, the server can stop writing. The client may still receive the bytes the writer has already accepted.

The server uses the accepted byte count to determine where to resume and the subscription state to decide whether to continue. The client uses a length prefix to recognize a complete reply. This **local reasoning** lets developers and [AI coding agents](AGENTS.md) implement and test either endpoint against the agreed message format without tracing the other’s callbacks.

## Installation

```sh
go get code.hybscloud.com/zqic
```

Use Go 1.27 or later. The service requires Linux 6.18 or later with `io_uring` enabled on amd64, arm64, riscv64, or loong64. The default arm64 build requires FEAT_LSE2.

Each default ring registers 64 MiB of buffers. To allow for kernel queues, start with 80 MiB per default ring when sizing `RLIMIT_MEMLOCK`. Include all rings running under the same account. See the [urex sizing examples](https://github.com/hayabusa-cloud/urex/blob/v0.3.0/docs/performance.md#locked-memory).

## Run a server on urex

From the repository root, try a [client and server on loopback](service_opening_linux_test.go). The test creates its own certificates. Like the server below, it calls [`PrepareOpening`](transport.md#opening-a-connection), which returns an error in Go’s FIPS 140 mode.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestServiceDirectOpening$' .
```

Expect `PASS` for both `udp4` and `udp6`. In each case the peers authenticate each other, exchange DATAGRAMs and deliver `"ordered"` on a stream.

A `Service` shares one UDP socket across connections. One goroutine runs the urex event loop and handles TLS 1.3 handshakes, packet I/O, deadlines, and callbacks. Call all service methods, including `Wake`, on that goroutine. A blocking callback delays every connection on the loop.

Start with a server that accepts one connection on `127.0.0.1:4433`, prints the negotiated application protocol, and exits. The next two code blocks form the body of `func serve(ctx context.Context, cert tls.Certificate) error`. Pass an ECDSA or Ed25519 certificate with its private key.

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

With the socket bound, call `PrepareOpening` once per incoming connection. A successful `Accept` reserves a connection slot and transfers ownership of `opening` to the service. If `Accept` fails, retry with the same `opening` or close it. The event loop drives the TLS handshake during `rt.Run`.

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

If the connection is already authenticated, use [`Adopt`](transport.md#adopting-an-established-connection) to attach it to the service.

### Serve multiple clients

In this example, `rt.Stop()` requests shutdown of the entire runtime. `rt.Run` begins shutdown when the callback returns. To serve more clients, keep the loop running and call `PrepareOpening` for each `Accept`. Pending accepts and active connections share `Capacity`.

Use the `ConnRef` passed to `OnError` to handle each failed handshake independently. A zero reference signals a terminal UDP error. During [normal shutdown](transport.md#closing-a-connection-or-the-service), the service reports `urex.ErrClosed` for each pending opening with its own reference.

## Write a reply under backpressure

Once the handshake completes, the telemetry server can confirm an existing subscription. In `OnEstablished`, replace `rt.Stop()` with `flight, ok := ref.Flight()`. If `ok` is `true`, call `openReply(flight)` to open a unidirectional stream.

The following code forms the body of `func openReply(flight *zqic.ApplicationFlight) (zqic.StreamWriter, error)`.

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

To let the client recognize a complete reply, the server prefixes the two bytes of `"ok"` with a four-byte big-endian length.

The subscription can expire between writes, so the server passes two callbacks to `Service.Append`. Before each attempt, `grant` checks `msg.allowed`. When the request ends, `done` records the accepted byte count and the final error. It also closes the write side if the write succeeds or the application revokes permission.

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

To send the reply, use the writer `w` returned by `openReply`. On the event loop, create `msg := &reply{allowed: true}` and check the error returned by `msg.send(svc, w)`.

If `Append` returns `nil`, the service has queued the request and will handle retries. Keep `data` unchanged until `done` runs. If `Append` returns an error, the caller retains the request and the service will not call `done`.

### How a guarded write resumes

For each [write attempt](service_write_linux.go), the service uses [kont](https://pkg.go.dev/code.hybscloud.com/kont) to describe the operation and [takt](https://pkg.go.dev/code.hybscloud.com/takt) to run it on the urex owner.

For example, with `OpeningConfig.StreamSendBufferSize` set to `4`, only the header fits. The first internal write returns `(4, iox.ErrWouldBlock)`.

This [iox](https://pkg.go.dev/code.hybscloud.com/iox) result reports progress and backpressure together. The service records the running total of accepted bytes in a [tempo](https://pkg.go.dev/code.hybscloud.com/tempo) residual. That count determines **where to resume**. Even if QUIC retransmits the header, the next write starts at `data[4:]`.

An acknowledgment (ACK) can free space for the remaining two bytes. The subscription still determines **whether the write may continue**. Before each retry, the service calls `grant`, a [`cove.Req`](https://pkg.go.dev/code.hybscloud.com/cove#Req) predicate, on the same event loop.

| Event after the header | Completion callback | Bytes accepted locally |
| --- | --- | --- |
| An ACK frees space while the subscription is active. | `done(6, nil)` | Header and `"ok"` |
| The subscription expires before the next write. | `done(4, zqic.ErrAppendDenied)` | Header only |

When the subscription expires, set `msg.allowed` to `false` on the event loop and check the result of `svc.Wake()`. A successful call schedules a check of all pending grants, even on an idle socket.

To test a change to the expiration policy, vary `msg.allowed` after the header and compare the arguments to `done` with the two outcomes above.

In both cases, `w.CloseWrite()` requests FIN at offset `n`, the total byte count reported to `done`. Sending the next reply on a fresh stream prevents its bytes from completing a truncated message.

## Read a length-prefixed message

Even after `done(6, nil)` runs on the server, the client application may not have read a single byte. QUIC delivers bytes in order within a stream, so the client can read the length prefix first and then decode the payload.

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

If `Readable(4)` returns `iox.ErrWouldBlock`, yield to the event loop. Retry `readLength` in `OnReadable` when the header is complete or the stream ends. Waiting grants no additional receive credit. Both the stream and the connection need at least four bytes of credit.

For example, if the stream ends after just three bytes of the header, `readLength` returns `io.EOF` without consuming them. Use `Peek` to inspect those bytes and `Consume(3)` to release them, then discard the incomplete message.

After a complete header, track the remaining payload length per stream (`2` bytes here). Call `Peek` immediately because the payload may already be available. Decode or copy only the bytes for this message from the borrowed, read-only slices, then release those bytes with `Consume(n)`.

[Read until the stream ends](transport.md#receive-grants-and-stream-retirement). On `iox.ErrWouldBlock`, save the remaining byte count and resume in `OnReadable`. If `io.EOF` arrives before the payload is complete, discard the partial message.

For a client using [sess](https://pkg.go.dev/code.hybscloud.com/sess), the entire reply corresponds to one [receive operation](agents/host/retries.md#deliver-a-typed-result). Keep it pending until the application decodes the complete value, then resume it once with `"ok"`. If the stream ends early, discard the pending receive and start a new one for the next stream.

### What the client can infer

FIN can reach the client ahead of the bytes it covers. Suppose the client has consumed the four-byte header and received FIN, but neither payload byte has arrived. The final offset distinguishes a truncated reply from a gap in delivery.

| `r.FinalSize()` | Error from `r.Peek()` | Client action |
| --- | --- | --- |
| `(4, true)` | `io.EOF` | The stream ended at the header. Discard the incomplete reply. |
| `(6, true)` | `iox.ErrWouldBlock` | Two bytes are missing. Resume in `OnReadable`. |

Once the client decodes `"ok"`, it knows the server confirmed the subscription. The subscription may have expired in the meantime. If the client must check validity at the time of use, include an expiration time in the reply and specify how to handle clock skew.

## Limit concurrent streams

In this example, the server opens a new unidirectional stream for each reply. The client sets the limit on incoming streams, so the server may need to wait before opening the next one.

### Outgoing streams

If `OpenUniStream` returns `zqic.ErrStreamLimit`, call [`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream). Retry immediately on `nil`. On `iox.ErrWouldBlock`, retry in `wake` when the peer raises the limit. Waiting reserves no stream ID.

### Incoming streams

For example, the client can allow one incoming unidirectional stream at a time. Start with `p := zqic.DefaultTransportParams()`. Leave `InitialMaxStreamsUni` at zero and set `InitialMaxStreamDataUni` and `InitialMaxData` to at least four bytes for the header. Pass `&p` in `OpeningConfig.Params`.

Then call [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams) in `OnEstablished`. Holding the final byte after FIN delays the next stream. Reducing the window preserves credit already granted.

## Send a DATAGRAM

The server can send live readings over the same connection without opening additional streams. When only the latest reading matters, use one QUIC DATAGRAM per sample. Each DATAGRAM preserves the message boundary, so the application can omit the length prefix. QUIC does not retransmit lost DATAGRAMs.

- To receive DATAGRAMs, set `MaxDatagramFrameSize` to a positive value in `OpeningConfig.Params`. Supplying `Params` replaces the opening defaults, so set the stream and byte limits too.
- To send one, check `limit, ok := flight.MaxDatagramPayload()`. If `ok` is `true` and `len(data) <= limit`, call `flight.QueueDatagram(data)`. On success, the queue holds a copy, so you can reuse the buffer immediately.

## Retry a blocked send

When a stream write or a DATAGRAM send returns `iox.ErrWouldBlock`, first account for any data the call accepted. For example, if `w.Write(data)` returns `(4, iox.ErrWouldBlock)`, the caller can reuse the first four bytes and must retain `data[4:]` for `OnWritable`.

| Call | Local result | Retry |
| --- | --- | --- |
| [`w.Write(data)`](transport.md#resuming-a-write-with-iox) | The writer copied the first `n` bytes. | Write only `data[n:]` in the configured `OnWritable` callback. |
| [`svc.Append(w, data, grant, done)`](transport.md#guarded-stream-writes) | The writer was busy or the queue was full. No request was queued. | If `w` is busy, retry the whole request from the previous append’s `done`. If the service queue is full, retry when a completion frees a slot. |
| [`flight.QueueDatagram(data)`](transport.md#unreliable-datagrams) | The queue was full, so nothing was copied. No callback signals a free slot. | Send the next sample, or retry the whole sample on the event loop when a timer fires or another application event arrives. |

Only a blocked `Write` or `Writable` requests `OnWritable`. Once `Append` succeeds, the service handles retries and leaves any existing wait intact. See [who retries each operation](agents/host/retries.md).

## Run the examples and tests

To verify these behaviors, run the following checks from the repository root. The [Go source map](agents/source.md) links each operation to its implementation.

1. Run the [socket example](example_linux_test.go) and guarded write tests. In `TestServiceFramedAppend`, the peer receives only the header on the first stream and the complete reply on the next.
2. Verify [mutual TLS, streams, and DATAGRAMs](service_opening_linux_test.go) over IPv4 and IPv6.
3. Check [stream credit](service_linux_test.go) with an idle socket and with a reader holding the final byte.
4. Check shutdown and submission limits. In `TestServiceRuntimeStopAfterAppend`, the callback stops the runtime after the writer accepts four bytes. The peer receives none.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(GuardedAppend|FramedAppend|AppendWritable))$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(RuntimeStopAfterAppend|OpeningShutdown|SubmissionCapacity)$' .
```

[Verification](agents/verification.md) · [Benchmarks](agents/verification.md#hosted-benchmarks) · [Packet protection](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
