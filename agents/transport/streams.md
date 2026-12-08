# Stream reassembly

`RingBuffer` stores bytes at absolute stream offsets in a power-of-two buffer. `ReadOffset` names the next unread byte. `WriteOffset` gives the highest end offset seen. A gap between them can leave the reader with nothing to consume.

`Insert` accepts nonempty data within the current window, compares bytes already present and fills the missing positions. A matching duplicate changes nothing. A conflict returns `ErrOverlap` before changing the accepted bytes. A range outside the window returns `ErrOutOfWindow`. The connection handles retransmissions across the read cursor separately. It compares old bytes while they are still retained and passes only the unread suffix to the ring. A stream's receive ring has a preallocated bitmap for cases that exceed the inline gap table. A standalone ring returns `ErrGapOverflow` if it cannot represent another gap. [Ring implementation](../../ringbuf.go) · [Stream construction](../../stream.go)

`PeekVec` returns the contiguous prefix as one or two borrowed slices. On wrap, `Peek` copies that prefix into preallocated scratch for callers that need one slice. Consume the slices before reusing the ring and call `Advance` only for contiguous bytes already consumed. FIN fixes the final size. Missing ranges still have to arrive before delivery can finish. [Framed messages](../refs/stream-reassembly.md)
