# Writing style

Write in ordinary technical English. Name the caller or component, the condition and the visible result. For example, “If a plaintext tick writes MAX_DATA and has no room for MAX_STREAM_DATA, the connection raises only its connection limit.”

Use the spelling from Go or the protocol for identifiers such as `Conn.Tick`, `iox.ErrWouldBlock` and `PATH_RESPONSE`. Use code blocks for commands, runnable code and wire data.

The socket sends and receives UDP datagrams. One UDP datagram can contain several QUIC packets. A packet contains frames. A QUIC DATAGRAM frame carries one unreliable application payload. Use “stream” for ordered QUIC bytes and identify the send or receive direction when it matters.

Describe implemented behavior in the present tense. When citing a test or an allocation measurement, name the operation and inputs it exercised.
