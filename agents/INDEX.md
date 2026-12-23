# Building with zqic

[Choose the API](skills/INDEX.md) by who owns the socket and clock. For a Linux application, start with the [server example](../README.md#run-a-server-on-urex) and the [owner and buffer contracts](../AGENTS.md#caller-contracts).

| Caller decision | Guide |
| --- | --- |
| Start a client, arm a server or hand off a flight | [Run a service](skills/run-service.md) · [TLS configuration](../transport.md#opening-a-connection) |
| Wait for an outgoing stream or limit incoming streams | [Stream availability](host/retries.md#wait-for-a-stream) · [Receive limits](../transport.md#limiting-incoming-streams) |
| Write reliable bytes or send a sample that can be lost | [Choose the write path](host/retries.md#choose-the-write-path) · [When to retry](refs/nonblocking-outcomes.md) |
| Read a message across gaps, a ring wrap or FIN | [Read a stream](skills/read-stream.md) · [Deliver a typed result](host/retries.md#deliver-a-typed-result) |
| Release a buffer or stop a connection | [Resource ownership](refs/resource-ownership.md) · [Choose what to close](skills/run-service.md#choose-what-to-close) |
| Supply a packet host | [Drive packets](host/driving.md) · [Packet protection](../protection.md) · [Transport behavior](transport/INDEX.md) |
| Build an application protocol | [HTTP/3](../http3.md) · [WebTransport](../http3.md#webtransport-streams-and-datagrams) · [Wire references](refs/quic-wire.md) |
| Check a caller or peer | [Executable examples](refs/go-executable-examples.md) · [Interoperability](clients/interoperability.md) |

## Changing zqic

Use the [contributor guide](contributing/INDEX.md) for implementation tasks, the [source map](source.md) to find the code and [verification](verification.md) to select checks. [References](refs/INDEX.md) · [Package rules](../rules/INDEX.md) · [Writing style](style.md)
