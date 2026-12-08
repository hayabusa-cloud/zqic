# Implementation constraints

The connection owner supplies time, authenticated input and output opportunities. The transport helpers keep protocol state. An operation that needs more input or packet space returns control to its caller. Preserve the pending work and the reason to retry. [Nonblocking results](../agents/refs/nonblocking-outcomes.md)

Reliable streams deliver bytes in offset order. FIN declares a final size. Gaps below that size must still be filled, and delivered bytes must be consumed before their receive storage can be reused. Charge flow control for increases in each stream's highest accepted offset. A matching retransmission adds no charge. Keep reliable data that could not fit in a packet. DATAGRAM has its own admission, size and loss rules. [Receive and send contracts](../agents/transport/packets.md)

Keep borrowed slices within the lifetime of their backing storage. State the operation, setup and inputs covered by an allocation result. For example, wrapped stream delivery uses the two slices from `PeekVec`, while `Peek` uses scratch storage allocated with the ring. [Buffer ownership](../agents/refs/resource-ownership.md)

The native host needs the local address, peer address, path and UDP datagram boundary. Changes to a draft extension must preserve its negotiation rules and use tests for the revision implemented. The caller guide identifies which layer negotiates each extension. [Wire references](../agents/refs/quic-wire.md) · [WebTransport sessions](../http3.md#webtransport-streams-and-datagrams)
