# Stream reassembly

`RingBuffer` maps absolute stream offsets into a power-of-two window. `ReadOffset` names the next unread byte. `WriteOffset` gives the highest end offset written. A gap between them can leave the reader with nothing to consume.

`Insert` validates the entire overlap before filling any gap. A conflict returns `ErrOverlap`. Nonempty input outside the window returns `ErrOutOfWindow`. A matching duplicate needs no payload or gap update. For a partial overlap, the ring copies from the first missing byte through the last, including any new tail. That interval can include matching bytes between holes. It occupies at most two physical spans.

The connection checks a retransmission's consumed prefix separately and passes the unread suffix to the ring. An old byte remains comparable until another byte takes its slot. For example, in a 128-byte ring, receiving offset 129 replaces offset 1. If 128 is missing, offset 0 still occupies its slot.

The ring stores up to eight gaps as 16 ordered boundaries. Crossing a boundary switches between received and missing bytes. A standalone ring returns `ErrGapOverflow` without changing the gaps if a jump or split needs a ninth gap. [Gap tracking](../../gaps.go) · [Ring implementation](../../ringbuf.go)

STREAM and CRYPTO receivers switch to a bitmap on the ninth gap. The same 16 words hold bits for up to 1,024 positions. Larger bitmaps use separate storage reserved with the window. Only missing slots have a set bit. Consuming a readable prefix leaves those bits unchanged, even on wrap. Filling the last gap restores the interval table. [STREAM](../../stream.go) · [CRYPTO](../../crypto.go)

On an application flight, a peer stream and its private receive cursor share one allocation. Looking up a reader or writer, waiting for bytes or handling a control frame can create that record without reserving receive buffers. A control frame can also trigger `OnStream`. Preserve the cursor, any wait and the reply writer when input arrives.

Check both credit limits before creating a peer stream for a STREAM or reset. An empty STREAM without FIN can raise `RecvCredit` while `WriteOffset` stays at zero. For offsets 4, 6, 6 and 2 the connection pays six bytes in total. A final size below six is an error. No payload or gap storage is needed yet. [Offset and allocation checks](../../stream_receive_test.go)

While storage is undecided, the first nonempty STREAM without FIN or an explicit window increase reserves the full receive capacity. Delivery through `OnStreamData` or `StreamReader.Peek` can use two spans.

A locally opened stream exposes its ring, as does a standalone connection's stream map. Keep these rings separate so callers can retain a ring without keeping the writer alive. Rings that can receive bytes also reserve scratch for single-slice reads on wrap. [Storage checks](../../stream_receive_test.go)

If FIN arrives while the receive window still has only a cursor, the final size fits the initial grant. No byte can wrap. At offset zero, `OnStreamData` can borrow the entire payload directly. A retained reader needs a copy. At a positive offset, even an empty FIN leaves a missing prefix. [First FIN](../../connection_stream_receive.go)

The flight reserves payload through the final size. Only the missing prefix needs gap tracking. Even with an empty FIN, the last byte can never be a gap because a gap needs a received byte after it. An empty FIN at offset 1,025 therefore needs at most 1,024 bits. Retransmissions must still agree with the entire stored suffix. The original window determines the slot of a consumed byte.

When a reset arrives before the first payload, the flight charges only the increase up to the final size. RESET_STREAM and RESET_STREAM_AT with reliable size zero need no payload array or gap bitmap. A bidirectional stream can still send a reply.

If a reset triggers `OnStream`, the flight has already charged the final size. With positive initial credit, raising the window in the callback queues a grant without reserving more space. An increase from zero still reserves the full capacity. After the callback, the reset withdraws any queued stream grant. [Receive windows](../../flow.go)

With a positive reliable size and only a cursor, wait for the first nonempty STREAM frame. If it covers the promise, eager delivery borrows the prefix and a retained reader copies only that prefix. If it leaves a hole in the promise, reserve through the final size. For example, if the peer promises two bytes and declares a final size of 21, the receiver still checks for conflicting bytes at offset 20 while either promised byte is missing. [Reset handling](../../connection_stream_receive.go) · [Reliable reset draft 08 §5](https://www.ietf.org/archive/id/draft-ietf-quic-reliable-stream-reset-08.html#section-5)

Returned credit can fund another stream while both rings remain live. With eight bytes of connection credit, a reset with final size eight and a one-byte promise can return seven bytes. Once the grant settles, a second stream can charge seven bytes. In reverse order the first stream still holds one byte, so an eight-byte charge fails. [Credit reuse and overlaps](../../stream_receive_test.go)

When `StopRead` finds only a cursor on an [implicit stream](../../stream_window_test.go), reserve gap storage for the initial grant and skip payload storage. A reliable reset narrows the required coverage to its promised prefix. Check the full frame against the final size before clipping coverage to that prefix. If buffers already exist, keep their coverage. The first admitted peer frame naming the stream must reach `OnStream` before retirement. [Stopped reads](../../stream_stop.go)

`PeekVec` returns the contiguous prefix as one or two borrowed slices. On wrap, `Peek` copies that prefix into preallocated scratch for callers that need one slice. Consume the slices before reusing the ring and call `Advance` only for contiguous bytes already consumed. FIN fixes the final size. Missing ranges still have to arrive before delivery can finish. [Framed messages](../refs/stream-reassembly.md)
