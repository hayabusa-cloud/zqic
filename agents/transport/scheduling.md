# Packet scheduling

When building ordinary output, `Scheduler` tries ACK, CRYPTO, control frames, STREAM and then DATAGRAM. It has four CRYPTO queue entries, sixteen STREAM entries and eight DATAGRAM slots. STREAM selection considers urgency. A write through a connection's scheduler must pass the connection's stream and byte admission checks just like `Conn.SendStream`.

## Reliable data and control

A short packet can take a prefix of STREAM or CRYPTO. Advance the offset by the number of bytes written and keep the suffix for another packet. Only the final STREAM fragment carries FIN. A retry can split an already transmitted range or move it to another path. Both pieces retain the earlier transmission history. Only the piece sent in the new packet gains that packet number. A late ACK of the original settles its bytes. Each newer packet still has its own congestion charge. Discarding keys allows the owner to discard outstanding CRYPTO for that encryption level. [Output ownership](../../transport.md#output-ownership)

Multiple unsent absolute grants coalesce to the greatest value. Retiring more peer streams can raise a queued stream-count grant again before it is issued. A protected send commits the grant carried by that datagram, even if a larger grant was queued while the send was pending. A reset of optional queue entries preserves committed grants and the reciprocal PATH_ABANDON owed to the peer. [Receive grants and retirement](packets.md#receive-limits-and-stream-retirement)

## Paths and ACKs

On a multipath `Conn`, the owner can reuse a candidate slice with `PathManager.AppendValidatedPaths`. Minimum RTT breaks ties by path ID. Round robin visits eligible IDs in ascending order even if the caller reorders the slice. `Conn.TickPath` checks the selected path's send allowance. If a full window holds up data, skip that path for this turn and try the next candidate. [Choosing a sending path](../../transport.md#choosing-a-sending-path)

While an open path awaits validation, the helper can spend its available budget on a PATH_RESPONSE owed on that path. Ordinary data waits. PATHS_BLOCKED can queue a larger limit, which takes effect when MAX_PATH_ID is numbered. When several spaces need ACKs, prefer the earliest maximum-delay expiry that fits and rotate among equal deadlines. An ACK that could not be written stays due. [Owner deadlines](../../transport.md#owner-deadlines)

## DATAGRAM

The connection visits its eight slots in admission order. A smaller update can use space an earlier update cannot fit. Retained updates keep their relative order. A DATAGRAM without a Length field ends the packet. A standalone scheduler borrows DATAGRAM payloads and can drop one that does not fit. Connected queues own their copies and can discard unsent payloads on reset or close. Loss of a numbered packet releases its flight charge and leaves DATAGRAM out of the retry. [DATAGRAM caller contract](../../transport.md#unreliable-datagrams)
