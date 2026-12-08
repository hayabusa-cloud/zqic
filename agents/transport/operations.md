# Go types and operations

Use names that a caller can look up in the package.

| Operation | What the caller provides or receives |
| --- | --- |
| `ParseLongHeader` and `ParseShortHeader` | Supply header bytes and, for a short header, the destination CID length. The returned offset points to the packet number. |
| `ParseProtectedPacket` | Supply the remaining UDP datagram bytes and the short-header CID length. On success, advance by the length of the returned packet slice. |
| `ParseFrame` | Wire bytes, a `Frame`, a consumed length and an error. Payload slices can borrow the input. |
| `Frame.ParsedFrameChecked` | The `ParsedFrame` used by the connection and any error decoding its fields. |
| `Conn.OnPathPacketReceived` | A receiving path, packet number, decoded frames and time. |
| `Conn.SendStream` | A stream ID, absolute offset, bytes and FIN. The result reports admission. |
| `Conn.TickPathWithLimit` | A path ID, time and plaintext budget. The result gives the borrowed payload and assigned packet number when output is available. |
| `RingBuffer.PeekVec` | Up to two slices for the contiguous readable bytes, including across wrap. |

The urex service also supplies socket addresses, observation times and physical send results. [Packet host](../host/INDEX.md) · [Go source map](../source.md)
