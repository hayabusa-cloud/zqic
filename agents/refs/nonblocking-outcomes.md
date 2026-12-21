# Nonblocking results

A `nil` error means the operation completed the step its API describes. Check the returned value or byte count as well. For example, an empty DATAGRAM payload is valid when the frame-size grant covers its header.

`ParseFrame` and `RingBuffer.NextMessage` return `iox.ErrWouldBlock` for incomplete input. For a stream message, keep the ring and retry after more stream bytes arrive. For a QUIC frame, only bytes from the same packet can complete it. A frame still incomplete at the end of an authenticated packet is malformed. [QUIC frames](https://www.rfc-editor.org/rfc/rfc9000.html#section-12.4)

`Conn.QueueDatagram` returns `iox.ErrWouldBlock` when its queue is full. Freeing a slot triggers no callback. If you drive packet output directly, retry the whole payload after output frees a slot. On urex, [retry on an application event or timer](../host/retries.md#choose-the-write-path) or send a newer sample.

In a stack API that returns `iox.ErrMore`, the operation has a further result to deliver. Keep its state until that result arrives. For other errors, apply the recovery or close behavior documented for the affected operation. [Connection and stream lifetimes](../transport/results.md)
