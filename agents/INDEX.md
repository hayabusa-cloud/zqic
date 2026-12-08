# zqic contributor guide

Go callers import `code.hybscloud.com/zqic`. Start with the [package instructions](../AGENTS.md) for caller responsibilities and the [Go source map](source.md) to find the implementation of a particular operation.

| Topic | Start here |
| --- | --- |
| Protocol rules, stream ordering, packet budgets and recovery | [Transport](transport/INDEX.md) |
| Packet ownership, timers and the urex UDP service | [Packet host](host/INDEX.md) |
| Stream backpressure and buffer reuse | [Nonblocking results](refs/nonblocking-outcomes.md) and [buffer lifetimes](refs/resource-ownership.md) |
| Wire formats and negotiated extensions | [QUIC and HTTP/3 references](refs/quic-wire.md) |
| Changing the Go implementation | [Package rules](../rules/INDEX.md) and [writing style](style.md) |
| Running the module and host tests | [Verification](verification.md) |
