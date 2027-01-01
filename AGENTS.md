# zqic

Use `code.hybscloud.com/zqic` for QUIC v1 clients and servers. On [Linux 6.18+ with io_uring](README.md#installation), [run a service on urex](agents/skills/run-service.md) to drive TLS, UDP and deadlines on one owner. If your application already drives packet I/O, [choose the matching API](agents/skills/INDEX.md).

## Caller contracts

- Serialize service calls, including `Wake`, on the urex owner. Keep callbacks nonblocking. Finish processing a packet before delivering another to the same connection.
- `BindFD` takes the bound socket on success. `Dial` and `Accept` each take one prepared opening on success. In `OnEstablished`, check `flight, ok := ref.Flight()` before using the flight. Use an application reply to confirm request processing.
- [Read ordered bytes](agents/skills/read-stream.md) according to your application framing. Copy borrowed bytes before their lifetime ends. A known final size can include gaps.
- [Choose one retry owner](agents/host/retries.md). A refused `Service.Append` leaves the whole request with you and schedules no callback. After admission, keep the input unchanged until `done(n, err)`. The service retries only the unwritten suffix. Call `svc.Wake()` when an external grant changes. Count `n` even on error.
- When [driving packets directly](agents/host/driving.md), preserve the UDP boundary, path and packet-number space. Use extensions only as negotiated. Track host admission, buffer release and peer acknowledgment separately.

## Composing operations

Use only the roles needed to explain progress, ownership and the next valid action. [Follow one guarded reply](agents/host/dependencies.md).

- [`iox`](https://code.hybscloud.com/iox) separates the returned count or value from the control outcome.
- [`kont`](https://code.hybscloud.com/kont) represents suspended work that can resume at most once.
- [`tempo`](https://code.hybscloud.com/tempo) tracks what remains due after observed events.
- [`cove.Req`](https://code.hybscloud.com/cove) is the optional predicate that `Service.Append` checks before each write attempt.
- [`takt`](https://code.hybscloud.com/takt) dispatches effects and routes completions on the owner.
- [`sess`](https://code.hybscloud.com/sess) specifies the order of typed actions between peers.

For complex protocols, use [Koto](https://code.hybscloud.com/Koto) as a reasoning language and intermediate representation to verify endpoint behavior and compile supported parts to Go.

## Verification

From the module root with Go 1.27+, check the [receiver](stream_reply_test.go) without opening a socket. Keep the receive pending across a gap. Discard it on early EOF. Deliver `"ok"` once both payload bytes arrive, even if FIN comes later.

```sh
GOWORK=off go test -timeout=120s -count=1 -run '^TestStreamReaderFramedReply$' .
```

With the [Linux prerequisites](agents/verification.md), check the [guarded sender](agents/host/retries.md#finish-one-message).

```sh
GOWORK=off go test -timeout=120s -count=1 -run '^TestService(AppendRefusal|GuardedAppend|FramedAppend|AppendWritable)$' .
```

Revocation after four of six bytes produces one `done(4, zqic.ErrAppendDenied)`. The [framed example](service_linux_test.go) ends that stream before sending a new message.

[Caller guides](agents/INDEX.md) · [HTTP/3](http3.md) · [Executable examples](agents/refs/go-executable-examples.md) · [Contributing](agents/contributing/INDEX.md) · [Package rules](rules/INDEX.md)
