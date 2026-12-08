# Packet host responsibilities

A UDP datagram can carry more than one packet. Delimit each packet and check its path, destination, role and encryption level. Pass authenticated Initial and Handshake payloads to `HandshakeFlight.Receive`. Pass routed short-header packets to `ApplicationFlight.OpenPacket`, or use `Receive` for authenticated application plaintext. [Handshake sends](../../protection.md#sending-handshake-packets) · [Established connections](../../transport.md#established-connections)

Give either flight's `Prepare` the whole writable draft. Keep its sealed bytes immutable and settle its handle with the released host target. A linked pair of flights shares one reservation. For a synchronous plaintext caller, `Conn.TickPathWithLimit` takes the remaining budget after the caller reserves room for protection and padding.

On Linux, `zqic.Service` mounts the addressed urex host and its driver on one runtime owner. After `Service.Adopt` succeeds, the service receives complete UDP datagrams for that established flight. The host owns submission, completion and buffer release. The connection owns stream ordering, recovery and congestion accounting. [Running on urex](../../transport.md#running-on-urex) · [Linux packet I/O](../refs/linux-io-uring.md)

For established connections on the same socket, adopt each flight into a root `Endpoint`. It routes short headers, takes turns among ready senders and returns the next owner deadline. Its connection references expire when a route retires. The original send handle can still settle an outstanding target. [Sharing a UDP socket](../../transport.md#sharing-a-udp-socket)

## Host integration

- [Driving the connection](driving.md) and [retry conditions](retries.md) cover packet input, deadlines and backpressure.
- [Negotiation and readiness](permissions.md) explains which conditions the peer and the host establish.
- [Middleware](middleware.md) and [stack dependencies](dependencies.md) describe the native service.
