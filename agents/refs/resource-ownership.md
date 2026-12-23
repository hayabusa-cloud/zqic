# Buffer and state ownership

Decide when an input can be reused from the call that took it. A successful write, a host release and a peer acknowledgment each answer a different question.

## Service and application

| Resource | When to release or reuse it |
| --- | --- |
| Bound UDP descriptor | A successful `BindFD` transfers ownership to the service. On failure the caller still owns the descriptor. |
| Prepared opening or authenticated flight | `Dial`, `Accept` and `Adopt` take ownership on success. After refusal, retry or release the resource yourself. Copies of a preparation share one admission. |
| `OnStreamData`, `OnDatagram` and close reason bytes | Copy anything you need after the callback returns. |
| `StreamReader.Peek` slices | Read or copy both spans before `Consume` or any other operation that can change the stream. Retain the reader to resume later. Drop it when finished. |
| `StreamWriter.Write(data)` | Reuse the accepted prefix immediately. Retain `data[n:]` for a blocked write. |
| `Service.Append` input | Refusal takes nothing. After admission, keep the entire slice valid and immutable until `done`, even if the writer has accepted a prefix. |
| `Conn.SendStream` or `QueueDatagram` input | Both copy admitted bytes. Reuse the input after success. Reliable ranges survive loss until settled. DATAGRAM delivery is best effort. |

[Service handoff](../skills/run-service.md) · [Read a stream](../skills/read-stream.md) · [Retry a write](../host/retries.md)

## Packet host

| Resource | Lifetime |
| --- | --- |
| Parsed input and `PacketBuilder` output | Fields can borrow the input. Reusing the builder's backing buffer overwrites earlier output. |
| `Conn.Tick` output | The plaintext borrows the connection buffer until the next tick. Preserve any output the host still needs. |
| Sealed UDP draft | Keep the bytes immutable through physical release. If a confirmed zero returns a retry handle, preserve the same bytes and path through the next attempt or abandonment. [Send lifecycle](../host/driving.md#send-a-protected-datagram) |
| Path and connection ID state | The connection retains the identities needed for validation, retirement and delayed feedback. The host carries the addresses used on each path. |

## Receive storage

On a flight, a receive direction with zero initial credit reserves its buffers on the first positive grant request. A send-only stream needs none. Stopping a read drops the bytes and keeps coverage for outstanding gaps. A consumed FIN or delivered reset releases the window. Offsets and the terminal result survive while the reply writer remains open. [Receive grants and stream retirement](../../transport.md#receive-grants-and-stream-retirement)
