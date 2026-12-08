# Combining middleware

`Service.Middleware` mounts the addressed `urex.Datagrams` host and the QUIC driver on the same runtime. On input the host lends a whole UDP datagram and its addresses. The endpoint uses that information to route and open the protected packets. A tracing layer that retains any of those bytes must copy them during the borrow. [Service](../../service_linux.go) · [Middleware responsibilities](../host/middleware.md)

A layer that changes stream bytes, packet numbers, connection IDs or path selection takes on protocol responsibilities. Identify the owner for each change and exercise the resulting behavior at both endpoints.
