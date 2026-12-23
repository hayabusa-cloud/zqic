# Packet host responsibilities

QUIC manages stream ordering, recovery and congestion accounting. The packet host supplies addresses and time, submits UDP datagrams and reports when buffers are reusable. [Choose an API](../skills/INDEX.md)

## Running on urex

[Mount a service](../skills/run-service.md) to open a connection or adopt an authenticated flight. Keep application calls on the owner and let the runtime drive the host. [Read a stream](../skills/read-stream.md) · [Retry a write](retries.md) · [Stack dependencies](dependencies.md)

## Driving packets directly

[Drive a flight or endpoint](driving.md) if your application controls packet I/O. Use [`Endpoint`](../../transport.md#sharing-a-udp-socket) to share a socket. A retired route invalidates its connection reference. The original send handle can still settle an outstanding target.

[Negotiation and readiness](permissions.md) · [Buffer lifetimes](../refs/resource-ownership.md) · [Linux packet I/O](../refs/linux-io-uring.md)

## Changing the service

See [middleware and connection ownership](middleware.md) and the [contributor tasks](../contributing/INDEX.md#implementation-tasks).
