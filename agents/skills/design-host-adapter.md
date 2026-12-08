# Tracing the urex packet host

1. Start at the bound socket. A received UDP datagram carries its local address, peer address and observation time. The endpoint checks the flight's receive limit against the whole datagram and identifies its packet boundaries.
2. Follow a single short-header packet through `Endpoint.OpenPacket`. For a timer wake, follow the service driver as it advances registered flights and returns their earliest deadline to urex. [Packet routing](../../endpoint.go) · [Service driver](../../service_linux.go)
3. Follow one sealed packet through a refused host submission, a successful submission and physical target release. Check when the service rechecks eligibility, who can reuse the buffer and how the flight accounts for the released byte count.
4. Exercise both endpoint roles on the bound socket. Observe the received bytes and FIN at the peer. [Binding example](../../example_linux_test.go) · [Native service tests](../../service_linux_test.go)

[Host responsibilities](../host/INDEX.md)
