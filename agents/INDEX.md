# zqic contributor guide

Go callers import `code.hybscloud.com/zqic`. Start with the [package instructions](../AGENTS.md) for caller responsibilities and the [Go source map](source.md) to find the implementation of a particular operation.

| Topic | Start here |
| --- | --- |
| Opening a client or server connection on urex | [Caller setup](../transport.md#opening-a-connection) and [TLS and admission sources](source.md) |
| Packet ownership, timers and the urex UDP service | [Packet host](host/INDEX.md) |
| Protocol rules, stream ordering, packet budgets and recovery | [Transport](transport/INDEX.md) |
| Stream backpressure and buffer reuse | [Nonblocking results](refs/nonblocking-outcomes.md) and [buffer lifetimes](refs/resource-ownership.md) |
| Wire formats and negotiated extensions | [QUIC and HTTP/3 references](refs/quic-wire.md) |
| Changing or reviewing the Go implementation | [Contributor instructions](contributing/INDEX.md), [task guides](skills/INDEX.md) and [package rules](../rules/INDEX.md) |
| Looking up a caller contract | [References](refs/INDEX.md) and [writing style](style.md) |
| Running the examples, module and host tests | [Executable examples](refs/go-executable-examples.md) and [verification](verification.md) |
