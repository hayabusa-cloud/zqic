# Client and server roles

Go applications import `code.hybscloud.com/zqic` for both roles. For a QUIC v1 Initial, the first key returned by `InitialPacketKeys` seals client packets and opens them at the server. The second seals server packets and opens them at the client. The published examples exercise both directions. [Initial packet checks](../clients/interoperability.md#quic-v1-initial-packets)

Either endpoint can open a bidirectional stream. Each send direction has its own byte sequence and FIN. Only the initiator can send on a unidirectional stream. The receiver grants flow-control credit, and its advertised DATAGRAM limit bounds what the peer can send. [Driving a connection](../../transport.md)

An accepted local stream write tells the sender how many bytes zqic has taken. To establish that the peer application processed a request, have the peer check the request and send an application reply. If the application uses `sess`, its roles define that exchange and its codec defines the message boundaries on the stream. [Exchange with an independent peer](../clients/interoperability.md#exchange-with-an-independent-peer)
