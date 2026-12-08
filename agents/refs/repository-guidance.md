# Where to document a change

The Go implementation and its tests live at the repository root. The `agents/` directory contains contributor guidance, and `rules/` provides the package rules index. The [caller guide](../../transport.md) documents ownership and use of the exported operations.

Document what callers supply, what the package guarantees and which limits affect a call. For example, the caller authenticates the peer through TLS before handing the flight to the Linux service. Use the Go source and tests for API behavior and the applicable protocol document for wire requirements. [Handoff contract](../../protection.md#integration-boundary)
