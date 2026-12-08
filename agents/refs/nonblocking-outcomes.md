# Nonblocking results

A `nil` error means the operation completed the step its API describes. Check the returned value or byte count as well. For example, an empty DATAGRAM payload is valid when the frame-size grant covers its header.

`ParseFrame` and `RingBuffer.NextMessage` return `iox.ErrWouldBlock` for incomplete input. For a stream message, keep the ring and retry after more stream bytes arrive. For a QUIC frame, only bytes from the same packet can complete it. A frame still incomplete at the end of an authenticated packet is malformed. `Conn.QueueDatagram` uses the same retry result when its slots are full. There the event to wait for is an available slot. [QUIC frames](https://www.rfc-editor.org/rfc/rfc9000.html#section-12.4)

In a stack API that returns `iox.ErrMore`, the operation has a further result to deliver. Keep its state until that result arrives. For other errors, apply the recovery or close behavior documented for the affected operation. [Connection and stream lifetimes](../transport/results.md)
