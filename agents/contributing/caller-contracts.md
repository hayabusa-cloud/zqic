# Choosing the caller contract

Describe the smallest operation a caller can observe. A frame parser consumes wire bytes and reports a frame and a length. A stream reader can receive bytes only up to the first gap. The scheduler decides what fits in the caller's packet buffer. Its queue representation is an implementation choice.

For example, the connection copies a payload accepted by `QueueDatagram`. Its caller can reuse the input immediately, even when the next packet is too small. A standalone scheduler borrows the payload accepted by `EnqueueDatagram` until its builder consumes the entry or `Reset` clears it. If a PING fills the packet, that scheduler can drop the borrowed DATAGRAM. [Runnable examples](../refs/go-executable-examples.md) · [Go caller guide](../../transport.md#unreliable-datagrams)
