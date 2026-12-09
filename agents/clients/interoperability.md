# Interoperability checks

## QUIC v1 Initial packets

Run the two packet protection tests from the module root with Go 1.27 or later.

```sh
GOWORK=off go test -count=1 -run '^TestPacketProtectionRFC9001(Client|Server)Initial$' .
```

Each endpoint derives its own Initial keys from the example client's destination connection ID, `8394c8f03e515708`. The sender's `Seal` must reproduce every byte of the published packet. The receiver's `Open` reads the published packet directly and must recover the packet number, unprotected header and complete payload.

| Sender | Packet number | Protected bytes | Payload | Reference |
| --- | ---: | ---: | --- | --- |
| Client | 2 | 1,200 | CRYPTO and PADDING | [Fixture](../../spec/vectors/rfc9001/client-initial.hex) · [RFC 9001 A.2](https://www.rfc-editor.org/rfc/rfc9001.html#appendix-A.2) |
| Server | 1 | 135 | ACK and CRYPTO | [Fixture](../../spec/vectors/rfc9001/server-initial.hex) · [RFC 9001 A.3](https://www.rfc-editor.org/rfc/rfc9001.html#appendix-A.3) |

## Exchange with an independent peer

Run zqic once as the client and once as the server. Record the peer implementation and version, address family, negotiated parameters and which endpoint sends each application message. Start each Linux service exchange from the first UDP packet with `Service.Dial` or `Service.Accept`. Check the negotiated ALPN and peer identity in `OnEstablished`. To exercise an external TLS owner, transfer its authenticated flight through `Service.Adopt` and continue a stream opened before the transfer. [Endpoint roles](../refs/endpoint-roles.md) · [Running on urex](../../transport.md#running-on-urex)

On a bidirectional stream, have the receiver read through FIN and check the exact request bytes. Have it send a reply and check the bytes and FIN at the requester. For a case with reordering or retransmission, use the same expected byte sequence. If the application uses message framing, decode each message at the receiving endpoint. For DATAGRAM, check the boundaries and contents of each received payload and record any loss.
