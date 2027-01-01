# Following a guarded reply

The application submits a [six-byte reply](../../README.md#how-a-guarded-write-resumes) on the urex owner. A four-byte length header precedes `"ok"`. The stream’s four-byte send buffer fits only the header. A refused `Service.Append` leaves all six with the caller and schedules no callback. After admission, the service owns the retry.

| Step | Role |
| --- | --- |
| Check the current grant | Before each attempt, the service calls the supplied `cove.Req[StreamWriter]` with the writer. A nil grant permits the write. |
| Write the remaining bytes | `kont` describes one attempt and `takt` runs it on the owner. |
| Record progress | The inner write returns `(4, iox.ErrWouldBlock)`. `tempo` tracks the cumulative count, so the next attempt starts at byte offset four. |
| Resume or stop | An ACK that frees writer space or an explicit `svc.Wake()` prompts a new grant check. If permission ends here, the application receives one `done(4, zqic.ErrAppendDenied)`. |
| Decode the message | The receiving application supplies the framing. With [`sess`](retries.md#deliver-a-typed-result), resume the receive once with the complete value or discard it at a premature end. |

The sender needs an application reply to confirm peer processing. [Compare both outcomes](retries.md#finish-one-message) · [Run the checks](retries.md#check-the-retry-owner) · [Append implementation](../../service_write_linux.go)

## Optional grants in adapters

Pass `nil` to `Service.Append` for an unconditional write. If an adapter checks the grant itself, use `grant != nil && !grant(writer)` to detect denial. [`cove.Need` in v0.3.0](https://github.com/hayabusa-cloud/cove/blob/v0.3.0/req.go#L11-L22) panics on a nil predicate.

If your application also uses HTTP/3, avoid pairing `zh3 v0.1.1` with `cove v0.3.0`. The [HTTP/3 writer](https://github.com/hayabusa-cloud/zh3/blob/v0.1.1/writer_linux.go#L45) calls `cove.Need` even when sending headers without a grant. Use a `zh3` revision that checks for nil first.

## Socket and runtime

`sock` and `iofd` identify the bound socket's address family and scope before handoff. `urex` handles addressed UDP, buffer loans, physical send results and owner deadlines. `uring` handles Linux I/O submission and completion. `zcall` supplies system calls below the socket and ring layers. [Runtime responsibilities](../refs/runtime-boundary.md) · [Module manifest](../../go.mod)
