# Identifying a requirement

Determine who can establish the condition. The peer can grant a stream limit.
The connection records whether a stream has opened. The host can establish
that a send buffer is available. State which one the caller needs before the
operation and what it should observe if the condition is missing.

Check the Go implementation for existing behavior. For a draft feature, identify the revision and negotiation rule. For a pending application write, identify the grant that the service must check again when an ACK makes room for the remaining bytes. [Wire references](../refs/quic-wire.md) · [Guarded writes on urex](../../transport.md#running-on-urex)
