# HTTP/3 exchanges

Use the HTTP/3 connection state to process requests, responses, push and priority updates. QUIC stream admission and packet construction are described in [driving a connection](transport.md).

## Requests and responses

`H3FrameSize(frameType, payloadLen)` gives the exact number of bytes to reserve for `EncodeH3Frame`, including the type and length fields. A result of `-1` means the type, payload length or total size is out of range. The encoder accepts overlapping storage and returns zero without writing if the frame does not fit.

`QpackEncoder.EncodeFieldSection` writes a complete field section. A short destination returns zero and preserves its contents for a retry.

With static QPACK, the Required Insert Count is zero. A negative [Base](https://www.rfc-editor.org/rfc/rfc9204.html#section-4.5.1.2) causes `QpackDecompressionFailed` before a client accepts response headers or records a push promise.

A client passes wire frames to `H3ConnState.ProcessRequestStreamFrame`. Each informational or final response must begin with `:status` as its only pseudo-header. Trailers may contain only ordinary fields. A violation returns `H3MessageError` without advancing the stream. [HTTP/3 pseudo-headers](https://www.rfc-editor.org/rfc/rfc9114.html#section-4.3)

If you decode fields yourself, check the same rules before calling `ProcessResponseHeaders(streamID, status)`. Pass the decoded status or zero for trailers. DATA before the final response headers or after trailers returns `H3FrameUnexpected`. [HTTP/3 messages](https://www.rfc-editor.org/rfc/rfc9114.html#section-4.1)

[204 No Content](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.3.5) and [304 Not Modified](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.4.5) end at the header section. With either decoder, subsequent DATA or trailers on that stream return `H3MessageError`.

## Server push

Servers use `EncodePushPromise` for stateful output. A successful write records the ordered, decoded field names and values. A live push can be promised on another request only with the same fields in the same order. Static and literal QPACK fields, including Huffman literals, are supported. The caller retains the encoded bytes through QUIC admission and publication. After client GOAWAY the server can repeat an existing promise below the cutoff. [PUSH_PROMISE](https://www.rfc-editor.org/rfc/rfc9114.html#section-7.2.5) · [Graceful shutdown](https://www.rfc-editor.org/rfc/rfc9114.html#section-5.2)

Each endpoint tracks up to 32 live pushes. `EncodePushStreamHeader` binds a push to a server unidirectional stream. For a bound stream, `Conn` completes the push when FIN and its data are acknowledged, or cancels it when a reset and any reliable prefix are acknowledged. An owner driving completion itself calls `FinishPush(id)`. Use `EncodeCancelPush` to send cancellation on the control stream. Completion and cancellation release a slot. `PushCanceled` also reports a cancellation that reached the client before its promise. Graceful drain finishes after the last accepted request and push settle. [Push cancellation](https://www.rfc-editor.org/rfc/rfc9114.html#section-7.2.3)

## Priorities and settings

If a complete SETTINGS frame ends partway through an identifier or value, `OnSettingsFrame` returns `H3FrameError` and leaves the peer settings unchanged. [Frame layout](https://www.rfc-editor.org/rfc/rfc9114.html#section-7.1)

The four HTTP/2 frame types reserved by HTTP/3 produce `H3FrameUnexpected` on request streams and on a control stream after SETTINGS. Other unknown extension frames are ignored there. The H3_DATAGRAM setting accepts zero or one. An invalid value returns `H3SettingsError` before the peer settings take effect. [RFC 9114 §7.2.8](https://www.rfc-editor.org/rfc/rfc9114.html#section-7.2.8) · [RFC 9297 §2.1.1](https://www.rfc-editor.org/rfc/rfc9297.html#section-2.1.1)

A PRIORITY_UPDATE carries a Structured Fields dictionary. For example, `u=5, i` sets urgency 5 and enables incremental delivery. Unknown members and unusable values take no effect. A malformed dictionary leaves the exchange's current priority in place. [HTTP priorities](https://www.rfc-editor.org/rfc/rfc9218.html#section-4)

The stream priority table holds up to 32 hints, including updates that arrive before their requests. When driving `H3ConnState` directly, call `StreamClosedID(id)` as each request finishes. It releases that request's slot and ignores later updates for the same ID. An attached `Conn` handles completion automatically.

You can marshal the priority field into a buffer and pass the same buffer to `EncodeH3PriorityUpdate`. If the frame does not fit, the encoder returns zero and preserves the field for a retry. On input, pass one frame's payload to `ParseH3PriorityUpdate`. The returned priority bytes borrow that payload, and appending to them preserves the next frame in the buffer.

`PushPriority` takes a push ID and `StreamPriority` takes a QUIC stream ID. The scheduler reads the current urgency when emitting queued stream data. For a zero maximum field-section size, set `HasMaxFieldSectionSize`. The zero-value settings struct omits the limit. [Priority updates](https://www.rfc-editor.org/rfc/rfc9218.html#section-7.2)

## WebTransport streams and datagrams

The HTTP/3 owner negotiates the WebTransport version and its required extensions. `H3Settings.EnableWebTransport` represents the earlier Boolean setting `0x2b603742`. A peer value above one produces `H3SettingsError` on the control stream. [Historical setting](https://www.ietf.org/archive/id/draft-ietf-webtrans-http3-02.html#section-3.1) · [Version negotiation](https://www.ietf.org/archive/id/draft-ietf-webtrans-http3-17.html#section-7.1)

Create a `WTSession` with the extended CONNECT request's stream ID and call `Open` after the request succeeds. Route each data stream to its session and register it once with `AddBidiStream` or `AddUniStream`. Each positive constructor limit caps the number of active streams in that direction. `RemoveStream` frees its slot. `Drain` stops local admission while existing streams can finish, and `Close` clears the associations. [WebTransport stream association](https://www.ietf.org/archive/id/draft-ietf-webtrans-http3-17.html#section-4)

`EncodeWTUniStreamHeader` writes the stream type and the full session ID. On input, consume the entire stream-type varint before calling `ParseWTUniStreamHeader`. For session 256 the header is `40 54 41 00` in hex. Its datagram prefix is `40 40`, the quarter-stream ID 64. Pass one complete QUIC DATAGRAM payload to `ParseWTDatagram`. The returned bytes borrow that payload through its end. [Unidirectional streams](https://www.ietf.org/archive/id/draft-ietf-webtrans-http3-17.html#section-4.2) · [HTTP/3 datagrams](https://www.rfc-editor.org/rfc/rfc9297.html#section-2.1)
