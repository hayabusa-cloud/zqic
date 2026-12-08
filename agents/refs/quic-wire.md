# QUIC and HTTP/3 wire references

QUIC v1 defines the wire transport, TLS packet protection, loss detection and congestion control. The header parser also recognizes v2 packet layouts. [Transport](https://www.rfc-editor.org/rfc/rfc9000.html) · [Packet protection](https://www.rfc-editor.org/rfc/rfc9001.html) · [Recovery](https://www.rfc-editor.org/rfc/rfc9002.html) · [QUIC v2](https://www.rfc-editor.org/rfc/rfc9369.html) · [Compatible version negotiation](https://www.rfc-editor.org/rfc/rfc9368.html)

## QUIC frames and limits

- A STREAM or CRYPTO offset plus its data length must fit in a QUIC variable-length integer, whose largest value is 2⁶² − 1. An excessive STREAM end offset is a FRAME_ENCODING_ERROR. For CRYPTO, the RFC permits FRAME_ENCODING_ERROR or CRYPTO_BUFFER_EXCEEDED for that overflow. A receiver that cannot buffer the CRYPTO data can report CRYPTO_BUFFER_EXCEEDED. [CRYPTO](https://www.rfc-editor.org/rfc/rfc9000.html#section-19.6) · [STREAM](https://www.rfc-editor.org/rfc/rfc9000.html#section-19.8)
- The low two stream-ID bits identify the initiator and direction. Values zero through three mean client bidirectional, server bidirectional, client unidirectional and server unidirectional, respectively. Receiving STOP_SENDING or MAX_STREAM_DATA on a receive-only stream or a locally initiated stream that has not been created is a STREAM_STATE_ERROR. [Stream types](https://www.rfc-editor.org/rfc/rfc9000.html#section-2.1)
- MAX_STREAMS and STREAMS_BLOCKED can advertise at most 2⁶⁰ streams. A larger MAX_STREAMS is a FRAME_ENCODING_ERROR. For an excessive STREAMS_BLOCKED value the RFC permits STREAM_LIMIT_ERROR or FRAME_ENCODING_ERROR. Only a server sends NEW_TOKEN or HANDSHAKE_DONE. A server receiving either reports PROTOCOL_VIOLATION. [Frame definitions](https://www.rfc-editor.org/rfc/rfc9000.html#section-19)
- DATAGRAM permission is directional. The negotiated maximum covers the frame header and payload together. [QUIC DATAGRAM](https://www.rfc-editor.org/rfc/rfc9221.html)

## HTTP/3 and WebTransport

SETTINGS must be the first control-stream frame. Any other first frame, including an unknown type, gives H3_MISSING_SETTINGS. A second SETTINGS gives H3_FRAME_UNEXPECTED. A request starts with HEADERS. DATA before the initial headers or after trailers is a frame-order error. A malformed HTTP message in an otherwise valid frame sequence gives H3_MESSAGE_ERROR. QPACK defines the field encoding. HTTP priorities use Structured Fields. [HTTP/3](https://www.rfc-editor.org/rfc/rfc9114.html) · [QPACK](https://www.rfc-editor.org/rfc/rfc9204.html) · [HTTP priorities](https://www.rfc-editor.org/rfc/rfc9218.html)

The WebTransport stream helpers use the client-initiated bidirectional CONNECT stream ID as the session ID. Its low two bits are zero. An HTTP Datagram carries that ID divided by four, so the largest valid Quarter Stream ID is 2⁶⁰ − 1. The helpers reject invalid IDs during encoding or parsing. An endpoint receiving a session ID with the wrong stream type closes the HTTP/3 connection with H3_ID_ERROR. [WebTransport draft 17 §4](https://www.ietf.org/archive/id/draft-ietf-webtrans-http3-17.html#section-4) · [HTTP Datagrams](https://www.rfc-editor.org/rfc/rfc9297.html#section-2.1)

`H3Settings.EnableWebTransport` represents the Boolean setting `0x2b603742` from draft 02. A value above one produces `H3SettingsError`. The HTTP/3 owner negotiates the version and required extensions before using the session helpers. [Historical setting](https://www.ietf.org/archive/id/draft-ietf-webtrans-http3-02.html#section-3.1) · [Caller guide](../../http3.md#webtransport-streams-and-datagrams)

## Draft profiles

The Go sources identify ACK Frequency draft 14, reliable stream reset draft 08, multipath draft 21 and address discovery draft 00. Check each extension's codepoints, parameters and negotiation rules against the revision being implemented. [ACK Frequency and reliable reset](../../ackfreq.go) · [Transport parameters](../../params.go) · [Multipath codecs](../../multipath.go) · [Observed addresses](../../observed.go)
