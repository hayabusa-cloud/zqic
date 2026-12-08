# Negotiation and host readiness

A peer's transport parameters determine what this endpoint may send. The local parameters determine what it may accept. The host supplies the addresses of a received UDP datagram, its receiving path, and the time when a send buffer becomes available or can be reused.

For example, available socket space gives the caller an opportunity to send a DATAGRAM only if the peer granted a sufficient frame size. An unavailable socket delays publication of the protected packet. The owner retains the bytes until it can retry or abandon that send under its host contract. [DATAGRAM limits](../../transport.md#unreliable-datagrams)
