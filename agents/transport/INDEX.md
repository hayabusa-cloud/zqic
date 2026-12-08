# Transport behavior

The Go caller drives the connection through received packets, application writes and timed output. For the public calls and their buffer lifetimes, see [driving a connection](../../transport.md) and [packet protection](../../protection.md).

| Question | Read |
| --- | --- |
| Which operations and state does the caller own? | [Overview](behavior.md), [Go operations](operations.md), [state ownership](ownership.md) and [terms](terms.md) |
| What happens when a packet arrives? | [Packet processing](packet-processing.md) and [packet, path and credit rules](packets.md) |
| When can the application read data or release a buffer? | [Stream reassembly](streams.md), [buffer lifetimes](buffers.md) and [operation results](results.md) |
| What fits in the next packet and what survives loss? | [Packet scheduling](scheduling.md) and [properties to preserve](invariants.md) |

The [host guide](../host/INDEX.md) covers time, readiness and the addressed packet boundary. The [protocol references](../refs/quic-wire.md) identify the RFCs and draft revisions.
