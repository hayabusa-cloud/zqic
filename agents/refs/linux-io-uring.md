# Linux packet I/O

The Linux service uses the addressed datagram host in `urex` above `uring`. On receive, retain the UDP datagram boundary and local and peer addresses until the owner has identified the QUIC connection and path. Keep the input buffer valid while the parser and callbacks borrow it.

On send, retain the destination, path and sealed bytes across a temporary failure to publish. Reuse the buffer only after the host releases it. The service tests exercise native UDP, stream backpressure and shutdown. [Service tests](../../service_linux_test.go) · [Host responsibilities](../host/INDEX.md)
