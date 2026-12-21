# zqic

## Package role

`code.hybscloud.com/zqic` implements QUIC v1 for Go clients and servers. On Linux, [mount `Service` on urex](README.md#run-a-server-on-urex), bind a UDP socket and pass one prepared opening to `Dial` or `Accept`. The owner drives TLS, packet I/O and deadlines. In `OnEstablished`, use `ref.Flight()` for streams and negotiated DATAGRAMs.

| Caller task | Guide |
| --- | --- |
| Open or adopt a connection | [Opening](transport.md#opening-a-connection) · [Handoff](transport.md#adopting-an-established-connection) |
| Decide who retries a write | [Stream and DATAGRAM retries](agents/host/retries.md) |
| Manage packet keys, buffers and paths | [Packet protection](protection.md) · [Connection lifecycle](transport.md) |
| Build an HTTP/3 exchange | [Requests, pushes and priorities](http3.md) |

## Caller contracts

- Make service calls, including `Wake`, on the `urex` owner. Keep callbacks nonblocking.
- If `Service.Append` returns an error, you retain the request and no callback follows. If it returns `nil`, the service retries only the unwritten suffix. Keep the input unchanged until `done(n, err)`. Count `n` even on error.
- Keep the UDP boundary, path and packet-number space with each incoming packet. Use extensions only as negotiated. Copy borrowed bytes before reuse. Packet construction, socket publication, buffer release and peer acknowledgment are separate events.

## Follow a guarded reply

The [six-byte reply](README.md#how-a-guarded-write-resumes) shows how the service and application divide the work.

- [`iox`](https://code.hybscloud.com/iox) reports both the accepted byte count and why the write stopped.
- [`kont`](https://code.hybscloud.com/kont) represents one attempt to write the remaining suffix.
- [`tempo`](https://code.hybscloud.com/tempo) tracks the cumulative count that selects the next byte.
- [`cove`](https://code.hybscloud.com/cove) checks the current grant before each attempt.
- [`takt`](https://code.hybscloud.com/takt) runs that attempt on the owner.
- Use [`sess`](https://code.hybscloud.com/sess) for a typed application exchange and resume the receive once the entire message is decoded.

For complex protocols, use [Koto](https://code.hybscloud.com/Koto) as a reasoning language and intermediate representation to verify endpoint behavior and compile supported parts to Go.

## Verification

With Go 1.27+ and the [Linux prerequisites](agents/verification.md), run the focused checks from the module root.

```sh
GOWORK=off go test -count=1 -run '^TestService(GuardedAppend|FramedAppend|AppendWritable)$' .
```

Revoking the grant after four bytes yields one `done(4, zqic.ErrAppendDenied)`. The next message starts on a fresh stream.

[All module checks](agents/verification.md) · [Caller guides](agents/INDEX.md) · [Contributing](agents/contributing/INDEX.md) · [Source map](agents/source.md) · [Package rules](rules/INDEX.md)
