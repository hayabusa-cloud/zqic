# Permissions and observations

Transport parameters, HTTP/3 settings and negotiated extensions determine which operations a peer may perform. Path validation establishes reachability on a particular path. Socket readiness tells the owner when it can attempt I/O. Each answers a different question.

For example, the peer's grant can admit a DATAGRAM that is one byte too large for the current packet budget. The connection keeps it queued until it fits. On urex, publication also requires a host draft, the destination path and an eligible send. The host's released byte count tells the service whether the full datagram was sent. [Directional DATAGRAM limits](../../transport.md#unreliable-datagrams) · [Executable examples](go-executable-examples.md)
