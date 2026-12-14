# Packet scheduling

When building ordinary output, `Scheduler` tries ACK, CRYPTO, control frames, STREAM and then DATAGRAM. It has four CRYPTO queue entries, sixteen STREAM entries and eight DATAGRAM slots. STREAM selection considers urgency. A write through a connection's scheduler must pass the connection's stream and byte admission checks just like `Conn.SendStream`.

## Reliable data and control

One packet can carry many reliable frames. Each new STREAM frame, including an empty FIN, needs its own [recovery record](../../stream_recovery.go). When those records run out, leave the writers queued and skip the rest of their pass. A larger draft cannot help them. Retries can reuse existing records, and DATAGRAMs, grants and blocked reports can still fit. Recheck after feedback before choosing the next pacing wake. [Frame capacity tests](../../endpoint_frames_test.go)

A short packet can take a prefix of STREAM or CRYPTO. Advance the offset by the number of bytes written and keep the suffix for another packet. Only the final STREAM fragment carries FIN. A retry can split an already transmitted range or move it to another path. Both pieces retain the earlier transmission history. Only the piece sent in the new packet gains that packet number. A late ACK of the original settles its bytes. Each newer packet still has its own congestion charge. Discarding keys allows the owner to discard outstanding CRYPTO for that encryption level. [Output ownership](../../transport.md#output-ownership)

For STREAM and CRYPTO, subtract the fixed fields from the packet budget. The remaining bytes pay for both the payload and its length field. A 63-byte payload needs 64 bytes there. A 64-byte payload needs 66. Check [both sides of each length boundary](../../scheduler_packet_test.go) and the offset limit before advancing the queued prefix.

A writer can fill one STREAM frame across the end of its ring. Size the frame against the logical bytes and available credit, then copy the tail and any wrapped prefix directly into the packet. Keep the backing storage until feedback releases the range, including after a reliable reset.

A [probe](../../stream_recovery.go) can repeat bytes sent in different packets under one STREAM header. Group live pieces by source and keep an empty FIN separate. The latest packet must cover a prefix and the live pieces must extend it without gaps. For disjoint pieces, check that their lengths sum to the distance from the first offset to the greatest end.

Reserve space for the latest copy of each frame before extending any of them. Include changes in the encoded length field. Preserve each piece's ACK history and split only at a confirmed send boundary. [Probe budgets](../../stream_writer_test.go) · [Length boundaries](../../stream_carrier_test.go)

Keep the first and latest packets on each recovery record. When moving an intervening packet into history, reuse the newest entry only if its path, packet number and previous link all match. This gives the link a full retention window without copying it for every writer. Resolve shared links once per ACK. Check the serial before using a ring slot or its cached answer. [History tests](../../stream_carrier_test.go) · [Shared probe](../../stream_writer_test.go)

Multiple unsent byte grants coalesce to the greatest value. Retiring more peer streams can raise a queued stream-count grant again before it is issued. A protected send commits the grant carried by that datagram, even if a larger grant was queued while the send was pending. A reset of optional queue entries preserves committed grants and the reciprocal PATH_ABANDON owed to the peer. [Receive grants and retirement](packets.md#receive-limits-and-stream-retirement)

A [peer stream window](../../transport.md#limiting-incoming-streams) can reduce the next count to the greater of the issued count and the new target. Recheck the frozen count before submitting a draft or retry. A full result commits the frozen count even after a reduction. If a queued increase is withdrawn, loss of the latest issued grant still requires another send. [Publication and loss tests](../../stream_window_test.go)

For STREAMS_BLOCKED, track the selected report on each [stream wait](../../stream_open.go). A grant can end one wait while the host holds a packet containing both reports. That packet loses eligibility for retry. A full send still covers the other report. If the callback opens a stream and waits again, the new report remains due. [Crossed grants and loss](../../stream_open_test.go)

Count writers with accepted bytes still awaiting their first packet number. At the connection limit, one DATA_BLOCKED covers all of them. If the last writer leaves, withdraw that report. A later writer needs a fresh one even at the same limit. At a stream limit, move the writer from the runnable queue to the [blocked writers](../../stream_blocked.go). A short packet selects the prefix that fits. Abandonment restores surviving selections ahead of new arrivals. A full send covers those selections until loss, renewal or a change in demand or credit. [Blocked signal recovery](https://www.rfc-editor.org/rfc/rfc9000.html#section-13.3)

Keep a reader's pending turn separate from its last successful MAX_STREAM_DATA. The [packet tracker](../../tracker.go) links each grant and STREAM_DATA_BLOCKED report to its latest packet. Both directions of a stream can share a packet and settle independently. An ACK removes the links. On loss, renew only the limits still attached to the packet. Preserve any places readers already hold in the [grant queue](../../stream_grant.go). When compacting the ring, move the first link with the packet.

When a writer calls `ResetWriteAt`, keep its place until the promised prefix has packet numbers. Charge only the new bytes as each grant arrives. The reset can share the last STREAM packet if it fits. Otherwise it waits in the control queue without consuming more byte credit. Recover the reset and the promised bytes independently. Both need acknowledgment. [Ending a write](../../transport.md#ending-a-write)

Recheck a sealed STREAM against the prefix on reset. Withdraw a preparation that carries FIN or bytes past the prefix. A short retry can still fit entirely inside the promise even if the original packet ran past it. Preserve the host's ciphertext through release. An ACK of a superseded FIN or reset can still settle data in that packet. Only an ACK of the current reset settles the reset itself. [Writer reset tests](../../writer_reset_test.go)

## Paths and ACKs

On a multipath `Conn`, the owner can reuse a candidate slice with `PathManager.AppendValidatedPaths`. Minimum RTT breaks ties by path ID. Round robin visits eligible IDs in ascending order even if the caller reorders the slice. `Conn.TickPath` checks the selected path's send allowance. If a full window holds up data, skip that path for this turn and try the next candidate. [Choosing a sending path](../../transport.md#choosing-a-sending-path)

While an open path awaits validation, the helper can spend its available budget on a PATH_RESPONSE owed on that path. Ordinary data waits. PATHS_BLOCKED can queue a larger limit, which takes effect when MAX_PATH_ID is numbered. When several spaces need ACKs, prefer the earliest maximum-delay expiry that fits and rotate among equal deadlines. An ACK that could not be written stays due. [Owner deadlines](../../transport.md#owner-deadlines)

## DATAGRAM

The connection visits its eight slots in admission order. A smaller update can use space an earlier update cannot fit. Retained updates keep their relative order. A DATAGRAM without a Length field ends the packet. A standalone scheduler borrows DATAGRAM payloads and can drop one that does not fit. Connected queues own their copies and can discard unsent payloads on reset or close. Loss of a numbered packet releases its flight charge and leaves DATAGRAM out of the retry. [DATAGRAM caller contract](../../transport.md#unreliable-datagrams)
