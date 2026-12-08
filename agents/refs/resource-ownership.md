# Buffer and state ownership

| Resource | Lifetime |
| --- | --- |
| Parsed input and callback data | Slices may refer to the supplied packet or receive ring. Consume or copy them within the documented borrow. |
| `PacketBuilder` output | The caller supplies the backing buffer. Reusing it overwrites earlier output. |
| `Conn.Tick` output | The connection lends its plaintext buffer until the next tick. The packet owner must preserve sealed output through host release. |
| Accepted stream and connected DATAGRAM writes | The connection owns the admitted bytes. Reliable ranges survive loss until settled. DATAGRAMs use best-effort delivery. |
| Stream receive state | The stream keeps its read offset, gaps and known final size across packets. An active connection keeps state required for missing data or ACKs. |
| Path and connection ID state | The connection retains the identities needed for validation, retirement and delayed feedback. The host carries the addresses used on each path. |

[Go caller guide](../../transport.md)
