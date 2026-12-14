# Stream reassembly

`RingBuffer` maps absolute stream offsets into a power-of-two window. `ReadOffset` names the next unread byte. `WriteOffset` gives the highest end offset seen. A gap between them can leave the reader with nothing to consume.

`Insert` validates the entire overlap before filling any gap. A conflict returns `ErrOverlap`. Nonempty input outside the window returns `ErrOutOfWindow`. A matching duplicate needs no payload or gap update. For a partial overlap, the ring copies from the first missing byte through the last, including any new tail. That interval can include matching bytes between holes. It occupies at most two physical spans.

The connection checks a retransmission's consumed prefix separately and passes the unread suffix to the ring. An old byte remains comparable until another byte takes its slot. For example, in a 128-byte ring, receiving offset 129 replaces offset 1. If 128 is missing, offset 0 still occupies its slot.

The ring keeps up to eight gaps inline. If a jump or split needs a ninth gap, STREAM and CRYPTO receive windows switch to a preallocated bitmap. Only missing positions have a set bit. Consuming a readable prefix leaves those bits unchanged, even on wrap. Filling the last gap restores the inline representation immediately. A standalone ring returns `ErrGapOverflow` when a gap no longer fits. [Ring implementation](../../ringbuf.go) · [STREAM](../../stream.go) · [CRYPTO](../../crypto.go)

On an application flight, peer-initiated streams deliver bytes through `OnStreamData` or `StreamReader.Peek`. Both can use two spans. While the final size is unknown, the flight reserves a payload array and gap storage at opening or on the first positive grant. A locally opened bidirectional stream exposes its ring, as does a standalone connection's stream map. These rings also reserve scratch for single-slice reads on wrap. [Storage checks](../../stream_receive_test.go)

When the first use of a peer stream is a STREAM frame with FIN, the final size fits the initial grant. No byte can wrap. At offset zero, `OnStreamData` can borrow the entire payload directly. A retained reader needs a copy. At a positive offset, even an empty FIN leaves a missing prefix. The flight reserves bytes through the final size and tracks the gaps. The original window still determines the slot of a consumed byte when checking a retransmission. [First FIN](../../connection_stream_receive.go)

When a reset first names a peer stream with no existing record, the flight charges the final size and keeps a cursor for `OnStream`. RESET_STREAM and RESET_STREAM_AT with reliable size zero need no payload array or gap bitmap. A bidirectional stream can still send a reply.

With a positive reliable size, the flight reserves storage through the validated final size. While the promised prefix is incomplete, later STREAM frames can overlap anywhere below that limit. For example, if the peer promises two bytes and declares a final size of 21, the receiver still checks for conflicting bytes at offset 20. Only the first two bytes reach the application. [Reset handling](../../connection_stream_receive.go) · [Reliable reset draft 08 §5](https://www.ietf.org/archive/id/draft-ietf-quic-reliable-stream-reset-08.html#section-5)

When `StopRead` first uses an [implicit stream](../../stream_window_test.go), its initial grant bounds every byte that can still arrive. Reserve gap storage for that grant and skip payload storage. For an existing reader, keep its current coverage because an outstanding grant can still take effect. In either case the first admitted peer frame naming the stream must reach `OnStream` before retirement. [Stopped reads](../../stream_stop.go)

`PeekVec` returns the contiguous prefix as one or two borrowed slices. On wrap, `Peek` copies that prefix into preallocated scratch for callers that need one slice. Consume the slices before reusing the ring and call `Advance` only for contiguous bytes already consumed. FIN fixes the final size. Missing ranges still have to arrive before delivery can finish. [Framed messages](../refs/stream-reassembly.md)
