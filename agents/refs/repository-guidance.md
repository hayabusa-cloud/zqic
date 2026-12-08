# Where to document a change

The Go implementation and its tests live at the repository root. The `agents/` directory contains contributor guidance, and `rules/` provides the package rules index. The [caller guide](../../transport.md) documents ownership and use of the exported operations.

Use the implementation for statements about present behavior and the applicable protocol document for wire requirements. When a change depends on a feature still under design, identify who would supply it and how to verify it. For example, the caller supplies an authenticated flight before handing it to the Linux service. [Handoff contract](../../protection.md#integration-boundary)
