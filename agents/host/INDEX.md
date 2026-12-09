# Packet host responsibilities

On Linux, mount `Service` on the urex runtime and bind its UDP socket. Pass a prepared client to `Service.Dial` or a prepared server to `Service.Accept`. The owner advances TLS with incoming CRYPTO bytes and exposes the flight through `OnEstablished`. The urex host owns submission, completion and buffer release. QUIC owns stream ordering, recovery and congestion accounting. [Running on urex](../../transport.md#running-on-urex) · [Linux packet I/O](../refs/linux-io-uring.md)

To transfer an existing authenticated flight to the service, retire its Initial and Handshake spaces and settle outstanding host I/O before calling `Service.Adopt`. [Service handoff](../../transport.md#adopting-an-established-connection)

## Driving packets directly

A UDP datagram can carry several packets. Delimit each packet and check its path, destination, role and encryption level. Pass authenticated Initial and Handshake payloads to `HandshakeFlight.Receive`. Pass routed short-header packets to `ApplicationFlight.OpenPacket`, or use `ApplicationFlight.Receive` for authenticated application plaintext. [Handshake sends](../../protection.md#sending-handshake-packets) · [Established connections](../../transport.md#established-connections)

Give either flight's `Prepare` the whole writable draft. Keep its sealed bytes immutable and settle its handle with the released host target. A linked pair of flights shares one reservation. For a synchronous plaintext caller, `Conn.TickPathWithLimit` takes the remaining budget after the caller reserves room for protection and padding.

To drive several established flights on one socket, register each with `Endpoint.Adopt`. The endpoint routes short headers, takes turns among ready senders and returns the next owner deadline. Its connection references expire when a route retires. The original send handle can still settle an outstanding target. [Sharing a UDP socket](../../transport.md#sharing-a-udp-socket)

## Host integration

- [Driving the connection](driving.md) and [retry conditions](retries.md) cover packet input, deadlines and backpressure.
- [Negotiation and readiness](permissions.md) explains which conditions the peer and the host establish.
- [Middleware](middleware.md) and [stack dependencies](dependencies.md) describe the native service.
