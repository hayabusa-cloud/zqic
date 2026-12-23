# When to retry

On the [urex owner](../skills/run-service.md), check how much the call accepted and who owns the next attempt. Return to the event loop while waiting.

## Wait for a stream

Use `flight.OpenStream()` for a bidirectional stream or `flight.OpenUniStream()` to send in one direction. On `zqic.ErrStreamLimit`, check [`flight.StreamAvailable(kind, wake)`](../../transport.md#waiting-for-a-stream) with `StreamBidi` or `StreamUni`.

| Check result | Next action |
| --- | --- |
| `nil` | Retry the open now. The check reserves no stream ID. |
| `iox.ErrWouldBlock` | A non-nil `wake` runs once when the limit increases. Retry there. Each kind has one wait, replaced on registration and cancelled by a nil callback. |
| `zqic.ErrStreamLimit` | The stream IDs for that kind are exhausted. Waiting for credit cannot help. |
| `zqic.ErrInvalidTransition` | Check the stream kind and whether the connection is closing. This call registered no wait. |

Keep any queue of waiting requests in the application. [Connection close](../skills/run-service.md#choose-what-to-close) retires both waits without calling them.

## Choose the write path

For a reliable stream, check `w, err := flight.StreamWriter(stream.ID)`. The writer owns offsets for that direction. If you manage offsets yourself, use [`SendStream`](../../transport.md#writing-a-reliable-stream) exclusively.

- Use `w.Write` when you can retain the suffix. Configure `OnWritable` before opening the connection. Release any pending suffix on `OnStopSending` or `OnConnectionClose`.
- Use `svc.Append` to let the service retry. Supply a completion callback and an optional grant checked before each attempt.
- For a sample that can be lost, check `limit, ok := flight.MaxDatagramPayload()`. Queue one [DATAGRAM](../../transport.md#unreliable-datagrams) when `ok` and `len(data) <= limit`.

| Observation | Next action |
| --- | --- |
| `w.Write(data)` returns `(n, iox.ErrWouldBlock)` | The writer copied `data[:n]`. Keep `data[n:]` for the configured `OnWritable` callback. |
| `svc.Append(w, data, grant, done)` returns `iox.ErrWouldBlock` | No bytes were taken and no callback follows. If `w` is busy, retry the whole request from the earlier append’s `done`. If the service queue is full, retry when a completion frees a slot. |
| `Append` returns another error | Handle it at the call site. You still own the data. |
| `Append` returns `nil` | Leave `data` unchanged until the single `done(n, err)`. The service retries the suffix when space opens. Account for `n` even on error. |
| `flight.QueueDatagram(data)` returns `iox.ErrWouldBlock` | Nothing was queued. No callback signals a free slot. Send the next sample, or retry the original in full on the owner when a timer fires or another application event arrives. |
| `flight.QueueDatagram(data)` returns `nil` | The queue holds a copy. You can reuse `data` immediately. |

Copies of `w` share one outstanding append. The service frees its slot before `done`, so that callback can queue the next request. Serialize other writes on this stream to keep a message contiguous. Only a blocked `Write` or `Writable` requests `OnWritable`. An append leaves an existing wait intact.

`done` is final even if the error wraps `iox.ErrWouldBlock`. A parked append ends with `io.ErrClosedPipe` on writer close or reset, or the first close cause on connection close. A service that stops before completion supplies its own error. [Append contract](../../service_write_linux.go)

## Finish one message

For example, the [subscription reply](../../README.md#write-a-reply-under-backpressure) carries a four-byte length followed by `"ok"`. With four bytes of send space, the first attempt accepts the header. If permission changes, update the grant on the owner and check the return from `svc.Wake()`. A successful wake schedules a check of all pending grants even on an idle socket.

| While the writer stays open | Sender | Receiver |
| --- | --- | --- |
| An ACK frees space and the grant holds | The service writes only `"ok"` and reports `done(6, nil)`. | Wait for both payload bytes before completing the receive. |
| The grant is revoked before the retry | `done(4, zqic.ErrAppendDenied)` leaves the header in the stream. | At EOF after the header, discard this incomplete message. |

In this example, call `w.CloseWrite()` in `done` on success or denial and check its error. The next message starts on a fresh stream. If you reuse streams, count the entire message prefix, including bytes accepted by earlier writes. Appending a new message after an abandoned prefix could complete the old payload.

The receiver can [read the header incrementally](../skills/read-stream.md#read-incrementally). With FIN at offset six and only the header received, wait for the missing bytes. [Read the result at FIN](../../README.md#what-the-client-can-infer) · [How the service dispatches a retry](dependencies.md)

### Deliver a typed result

If your application uses [`sess`](https://code.hybscloud.com/sess), start one receive per expected message. Keep the returned pointer with the decoder for that stream on the owner.

```go
_, pending := sess.Step(kont.ExprPerform(sess.Recv[string]{}))
```

Keep `pending` across `iox.ErrWouldBlock`. Once the decoder has checked the length and read both bytes into `payload`, resume the receive once.

```go
value, next := pending.Resume(string(payload[:]))
```

For this single receive, expect `value == "ok"` and `next == nil`. If the stream ends early, call `pending.Discard()`. Clear the spent handle in either case. A fresh stream gets a fresh receive. [Check the decoder with early and late FIN](../skills/read-stream.md#check-the-reader)

## Drive packets directly

Only bytes from the same packet can complete a partial frame. A frame still incomplete at the packet boundary is malformed. When an output buffer fills, provide more space or drive output that can release it.

`Conn.NextDeadline` gives the owner a wake-up time. If an ACK is due but the host cannot send, wait for writability and use `Conn.LossDeadline` for loss or path retirement that can still be serviced. Recheck the pending ACK when output becomes possible. [Owner deadlines](../../transport.md#owner-deadlines)

## Check the retry owner

From the module root with the [Linux prerequisites](../verification.md), check that refused appends schedule no callback, `Wake` rechecks a changed grant on an idle service and an admitted append leaves a direct writer's wait intact.

```sh
GOWORK=off go test -timeout=120s -count=1 -run '^TestStreamAvailable(LastNumber)?$' .
GOWORK=off go test -timeout=120s -count=1 -run '^TestService(StreamAvailableFromIdle|AppendRefusal|GuardedAppend|FramedAppend|AppendWritable|BlockedAppendWaitsForGrantWake)$' .
```
