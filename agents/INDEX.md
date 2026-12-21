# Building with zqic

Start with the [server example](../README.md#run-a-server-on-urex) and the [owner and buffer contracts](../AGENTS.md#caller-contracts). Choose a guide by the decision your application needs to make.

| Caller decision | Guide |
| --- | --- |
| Open a connection or attach one authenticated elsewhere | [Client and server setup](../transport.md#opening-a-connection) · [Handoff](../transport.md#adopting-an-established-connection) |
| Wait for a stream, resume a write or drop a sample | [Who retries](host/retries.md) · [Nonblocking results](refs/nonblocking-outcomes.md) |
| Interpret a short reply at FIN | [Message boundaries](host/retries.md#finish-one-message) · [Stream reassembly](refs/stream-reassembly.md) |
| Reuse a packet or buffer | [Resource ownership](refs/resource-ownership.md) · [Packet host](host/INDEX.md) |
| Drive QUIC directly | [Transport](transport/INDEX.md) · [Wire formats and negotiation](refs/quic-wire.md) |
| Test a peer or a caller example | [Interoperability](clients/interoperability.md) · [Executable examples](refs/go-executable-examples.md) |

## Changing zqic

Use the [source map](source.md) to find the implementation and [verification](verification.md) to select checks. See the [contributor guide](contributing/INDEX.md), [task guides](skills/INDEX.md), [package rules](../rules/INDEX.md), [references](refs/INDEX.md) and [writing style](style.md).
