# Contributor instructions

Start with the caller operation you want to change. Find the exported function, its implementation at the repository root and a test that exercises it. For a wire change, check the relevant RFC section or the exact Internet-Draft revision the code uses. The [Go source map](../source.md) and [protocol references](../refs/quic-wire.md) give starting points.

Keep each change focused and preserve exported APIs unless the change calls for a new or revised contract. Describe what input the caller supplies, who owns it, and what the caller can observe after success, refusal or a retry. If a change affects both directions of a connection, trace each direction separately. Use the normal package import when a regression concerns an exported contract.

When a change affects a caller, update the relevant guide and add a test or executable example that shows the new behavior. Include the command another contributor can run from the module root. [Verification instructions](../verification.md)

## Change and review guides

| Task | Guides |
| --- | --- |
| Describe a public operation | [Caller contracts](caller-contracts.md), [operation descriptions](describing-operations.md) and [mapping behavior to Go](implementation.md) |
| Review an implementation | [Caller-visible behavior](caller-review.md), [test cases](test-cases.md) and [review questions](review.md) |
| Evaluate evidence | [Limits on claims](claims.md), [tests and proofs](proofs.md) and [runtime cost](runtime-cost.md) |

Follow the [package rules](../../rules/INDEX.md) and [writing style](../style.md). The [task guides](../skills/INDEX.md) cover specific changes.
