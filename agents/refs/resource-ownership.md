# Buffer and state ownership

| Resource | Lifetime |
| --- | --- |
| Parsed input and callback data | Slices may refer to the supplied packet or receive ring. Consume or copy them within the documented borrow. |
| `PacketBuilder` output | The caller supplies the backing buffer. Reusing it overwrites earlier output. |
| `Conn.Tick` output | The connection lends its plaintext buffer until the next tick. The packet owner must preserve sealed output through host release. |
| Accepted stream and connected DATAGRAM writes | The connection owns the admitted bytes. Reliable ranges survive loss until settled. DATAGRAMs use best-effort delivery. |
| Stream receive state | On a flight, a receive direction with zero initial credit reserves its buffers on the first positive grant request. A send-only stream needs none. Stopping a read drops the bytes and keeps coverage for outstanding gaps. A consumed FIN or delivered reset releases the window. Offsets and the terminal result survive while the reply writer remains open. |
| Path and connection ID state | The connection retains the identities needed for validation, retirement and delayed feedback. The host carries the addresses used on each path. |

[Go caller guide](../../transport.md)
