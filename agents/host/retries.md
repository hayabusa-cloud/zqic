# When to retry

Run these operations on the [`urex` owner](../../transport.md#running-on-urex). A retry needs an event that can change the result. Keep the pending work with one owner and return to the event loop while waiting.

## Choose the write path

Use `StreamWriter.Write` when the caller manages the remaining bytes. Use `Service.Append` to let the service check a grant and retry a reliable write. Use a DATAGRAM for a sample that can be lost.

| Observation | Next action |
| --- | --- |
| `w.Write(data)` returns `(n, iox.ErrWouldBlock)` | The writer copied `data[:n]`. Keep `data[n:]` for the configured `OnWritable` callback. |
| `svc.Append(w, data, grant, done)` returns `iox.ErrWouldBlock` | No bytes were taken and no callback follows. If `w` is busy, retry the whole request from its pending completion. If the service queue is full, retry when a completion frees a slot. |
| `Append` returns another error | Handle it at the call site. You still own the data. |
| `Append` returns `nil` | Leave `data` unchanged until the single `done(n, err)`. The service retries the suffix when space opens. Account for `n` even on error. |
| `flight.QueueDatagram(data)` returns `iox.ErrWouldBlock` | Nothing was queued. No callback signals a free slot. Send the next sample, or retry the original in full on the owner when a timer fires or another application event arrives. |
| `flight.QueueDatagram(data)` returns `nil` | The queue holds a copy. You can reuse `data` immediately. |

Copies of `w` share one outstanding append. The service frees its slot before `done`, so that callback can queue the next request. Serialize other writes on this stream to keep a message contiguous. Only a blocked `Write` or `Writable` requests `OnWritable`. An append leaves an existing wait intact.

## Finish one message

For example, the [subscription reply](../../README.md#write-a-reply-under-backpressure) carries a four-byte length followed by `"ok"`. With four bytes of send space, the first attempt accepts the header. If permission changes, update the grant on the owner and check the return from `svc.Wake()`. This schedules a check even on an idle socket.

| While the writer stays open | Sender | Receiver |
| --- | --- | --- |
| An ACK frees space and the grant holds | The service writes only `"ok"` and reports `done(6, nil)`. | Wait for both payload bytes before completing the receive. |
| The grant is revoked before the retry | `done(4, zqic.ErrAppendDenied)` leaves the header in the stream. | At EOF after the header, discard this incomplete message. |

For this one-message stream, call `w.CloseWrite()` in `done` on success or denial and check its error. Use a fresh stream for the next message. Otherwise its first bytes could complete the previous payload. An ACK establishes transport progress. To confirm application processing, define a peer reply.

On the receiver, `r.Readable(4)` can wait for the header without consuming bytes or granting credit. On `iox.ErrWouldBlock`, return to the owner. In `OnReadable`, check again, then decode or copy the spans from `Peek` before `Consume`. A known final size of six with only four bytes available still leaves a gap. [Read the result at FIN](../../README.md#what-the-client-can-infer)

### Deliver a typed result

If your application uses [`sess`](https://code.hybscloud.com/sess), start a receive for this message before decoding the stream. Keep the suspension with its stream on the owner.

```go
_, pending := sess.Step(kont.ExprPerform(sess.Recv[string]{}))
```

Keep `pending` across `iox.ErrWouldBlock`. Once the length prefix and both payload bytes are present, resume it with the decoded value.

```go
value, next := pending.Resume(string(payload))
```

For this single receive, expect `value == "ok"` and `next == nil`. If the stream ends early, call `pending.Discard()` instead. A fresh stream gets a fresh receive.

## Wait for a stream

After `OpenUniStream` returns `zqic.ErrStreamLimit`, call [`flight.StreamAvailable(zqic.StreamUni, wake)`](../../transport.md#waiting-for-a-stream). Retry immediately on `nil`. On `iox.ErrWouldBlock`, retry in `wake`. Each stream type has one wait. Registering again replaces it, and closing the connection retires it. A wait reserves no stream ID.

## Drive packets directly

Only bytes from the same packet can complete a partial frame. A frame still incomplete at the packet boundary is malformed. When an output buffer fills, provide more space or drive output that can release it.

`Conn.NextDeadline` gives the owner a wake-up time. If an ACK is due but the host cannot send, wait for writability and use `Conn.LossDeadline` for loss or path retirement that can still be serviced. Recheck the pending ACK when output becomes possible. [Owner deadlines](../../transport.md#owner-deadlines)
