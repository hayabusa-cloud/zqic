# Nonblocking results

A `nil` error means the operation completed the step its API describes. Check the returned value or byte count as well. For example, an empty DATAGRAM payload is valid when the frame-size grant covers its header.

On `iox.ErrWouldBlock`, identify the event that can change the result.

| Operation | What can make progress |
| --- | --- |
| [`StreamReader.Readable(n)`](../skills/read-stream.md#wait-for-a-field) | `OnReadable` runs when a contiguous prefix reaches the requested end or a shorter terminal prefix is ready. Recheck in the callback because reader copies share the cursor. |
| [`StreamAvailable`](../host/retries.md#wait-for-a-stream) with a callback | A higher stream count wakes the callback for that kind. |
| [`StreamWriter.Write`](../host/retries.md#choose-the-write-path) | An ACK frees writer space. Retry only the suffix in the configured `OnWritable` callback. |
| [`Service.Append`](../host/retries.md#choose-the-write-path) | Admission failed. Retry the entire request when the busy writer or a service slot becomes available. No callback follows for the refusal. |
| [`Prepare`](../host/driving.md#send-a-protected-datagram) | A larger draft, new input, a send result or a deadline can let the owner prepare a packet. |

`ParseFrame` and `RingBuffer.NextMessage` return `iox.ErrWouldBlock` for incomplete input. For a stream message, keep the ring and retry after more stream bytes arrive. For a QUIC frame, only bytes from the same packet can complete it. A frame still incomplete at the end of an authenticated packet is malformed. [QUIC frames](https://www.rfc-editor.org/rfc/rfc9000.html#section-12.4)

When `Conn.QueueDatagram` finds the queue full, freeing a slot triggers no callback. Retry the whole payload after driving output or [send a newer sample](../host/retries.md#choose-the-write-path).

In a stack API that returns `iox.ErrMore`, the operation has a further result to deliver. Keep its state until that result arrives. For other errors, apply the recovery or close behavior documented for the affected operation. [Connection and stream lifetimes](../transport/results.md)
