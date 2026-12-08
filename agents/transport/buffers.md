# Values and buffer lifetimes

`ParseFrame` and `ParseH3Frame` borrow each field with capacity equal to its length. Appending to a field preserves the next frame in the same buffer. Editing a byte within the field changes the input. The same bounds apply to stream data, DATAGRAM payloads and close reasons during handler calls.

`PacketKeys.OpenTo` accepts borrowed protected bytes and places the plaintext in caller-supplied storage. `Conn.SendStream` copies accepted bytes. `Conn.Tick` lends the caller an output buffer until the next tick. The caller must preserve any bytes needed beyond that point. [Packet ownership](../../protection.md)

Track a resource through success and refusal. A reliable write that cannot fit in a packet is still owed. A send accepted by the connection survives reuse of the caller's input. The time a host releases a buffer is independent of a later QUIC ACK. For DATAGRAM the loss policy also differs from reliable stream delivery. [Packet scheduling](scheduling.md)
