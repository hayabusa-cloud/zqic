# Stream reads and message framing

For `OnReadable`, follow the [`StreamReader` guide](../skills/read-stream.md). The operations below apply to a standalone [`RingBuffer`](../../example_test.go).

QUIC delivers ordered bytes. The ring exposes only the contiguous range starting at its read offset. A later range can already be buffered behind a gap. When that gap fills, `PeekVec` exposes the prefix without allocating a new buffer, including when it wraps. `Peek` uses preallocated scratch on wrap. [Stream reassembly](../transport/streams.md)

`NextMessage` reads one application message with a four-byte big-endian payload length. If bytes are missing from the prefix or from a payload that fits, it returns `iox.ErrWouldBlock`. A declared length larger than the ring capacity minus four returns `ErrFrameTruncated`. Both errors leave the cursor in place. A successful read consumes the prefix and the payload, including an empty payload.

The returned slice borrows contiguous payload bytes directly from the ring, even when the header or a later message crosses the physical end. A payload that crosses the end uses the ring's scratch. The slice has exactly the capacity of the payload. Treat it as read-only and consume or copy it before the next `Peek`, `NextMessage`, `Insert` or `Advance`. [Go implementation](../../ringbuf.go)
