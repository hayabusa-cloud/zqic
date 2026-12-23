# Choosing a QUIC API

Choose one owner for packet input, output and time on each connection. Both client and server use `code.hybscloud.com/zqic`.

| What your application supplies | Start here |
| --- | --- |
| A bound Linux UDP socket and a urex runtime | [Mount `Service`](run-service.md). Use `Dial` or `Accept` for a new connection, or `Adopt` for an authenticated flight. |
| A packet host with its own clock and send completions | [Drive a protected flight](../host/driving.md) with `HandshakeFlight` during opening and `ApplicationFlight` after authentication. |
| A packet host routing several established connections on one socket | [Register flights with `Endpoint`](../../transport.md#sharing-a-udp-socket) for addressed output, routing and shared deadlines. |
| Authenticated plaintext and an external packet protection layer | [Drive `Conn`](../../transport.md#output-ownership) with packet input and synchronous ticks. |

Once a service owns a flight, use the flight for [stream writes and DATAGRAMs](../host/retries.md), [receives](read-stream.md) and [connection close](run-service.md#choose-what-to-close). The service handles packet preparation and deadlines.

[All caller guides](../INDEX.md) · [Contributor tasks](../contributing/INDEX.md#implementation-tasks)
