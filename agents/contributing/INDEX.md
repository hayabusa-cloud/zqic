# Contributor instructions

Start with the caller operation you want to change. Find the exported function, its implementation at the repository root and a test that exercises it. For a wire change, check the relevant RFC section or the exact Internet-Draft revision the code uses. The [Go source map](../source.md) and [protocol references](../refs/quic-wire.md) give starting points.

Keep each change focused and preserve exported APIs unless the change calls for a new or revised contract. Describe what input the caller supplies, who owns it, and what the caller can observe after success, refusal or a retry. If a change affects both directions of a connection, trace each direction separately. Use the normal package import when a regression concerns an exported contract.

Keep the caller guide, the relevant topic page and its tests consistent with the implementation. Record a dated note when the reason for a decision or the scope of a verification result would otherwise be lost. Keep downstream application decisions with the application that made them. Use the [verification instructions](../verification.md) to check the result.

## Change and review guides

| Task | Guides |
| --- | --- |
| Describe a public operation | [Caller contracts](caller-contracts.md), [operation descriptions](describing-operations.md) and [mapping behavior to Go](implementation.md) |
| Review an implementation | [Caller-visible behavior](caller-review.md), [test cases](test-cases.md) and [review questions](review.md) |
| Evaluate evidence | [Limits on claims](claims.md), [tests and proofs](proofs.md) and [runtime cost](runtime-cost.md) |

Follow the [package rules](../../rules/INDEX.md) and [writing style](../style.md). The [task guides](../skills/INDEX.md) cover specific changes.
