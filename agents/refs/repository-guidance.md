# Where to document a change

The Go implementation and its tests live at the repository root. Use the [caller guides](../INDEX.md) for application decisions and the [transport guide](../../transport.md) for detailed contracts. Keep implementation and review instructions in the [contributor guide](../contributing/INDEX.md) and package rules in [`rules/`](../../rules/INDEX.md).

Document the caller's inputs, the result they can observe and who owns the resources after a refusal. For example, `Dial` and `Accept` take a preparation on success and drive TLS on the urex owner. `Service.Adopt` takes a flight whose previous owner has already authenticated the connection. Use the Go source and tests for API behavior and the protocol specification for wire requirements. [Opening a connection](../../transport.md#opening-a-connection) · [Handoff contract](../../protection.md#integration-boundary)
