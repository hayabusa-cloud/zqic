# Transport rules

## Receiving packets

Use `ParseProtectedPacket` to locate each protected packet in a UDP datagram. On success, advance by the length of the returned packet slice even when its receive keys are unavailable. The owner checks the destination connection ID, encryption level, role and extension eligibility. After authentication, it supplies Initial and Handshake plaintext to `HandshakeFlight.Receive` and decoded Application frames to `Conn.OnPathPacketReceived` when driving a plaintext connection. Frame payloads borrow the opened bytes. A frame still missing bytes at the end of its packet is invalid. [Packet input](../../protection.md#input-ownership)

Identify a packet by its number within the correct number space and receiving path. Receiving a duplicate must not repeat callbacks, spend credit or start a new ACK epoch. A PATH_ACK can acknowledge a different path from the one it arrives on. Apply its ranges to sends on the named path.

Record admission before dispatch and ACK coverage after processing all frames. A receive callback can prepare an ACK while those two views differ. Both use the [same range rules](../../pn.go). Keep the lower bound when ranges merge and the receive time of the largest reported packet when a lower number arrives. [Local ACK history](../../transport.md#local-ack-history)

If a callback tries to send and finds no work, revisit the connection when the packet finishes. A later frame can require an immediate response, and completing the packet can start an ACK timer. The same rule applies when processing resumes after a host send result. [Callback tests](../../deadline_test.go)

A peer ACK can report more ranges than the local ACK manager retains. Pass every resolved interval to recovery, including the oldest one. Keep caller-provided range storage until that frame has been processed. [Peer ACK ranges](../../transport.md#peer-ack-ranges)

## Receive limits and stream retirement

The local parameters grant the peer permission to send. The peer's parameters govern local transmission. On the plaintext interface, a limit increases when `Conn.Tick` or `Conn.TickPath` builds a packet carrying that grant. If only MAX_DATA fits, the connection limit advances and the stream limit waits. On an established protected flight, the increase takes effect when the host confirms the full datagram send. Input that depends on a published grant can wait for that result. A stream grant is bounded by the read offset plus receive capacity. [Receive grants](../../transport.md#receive-grants-and-stream-retirement) · [Protected sends](../../transport.md#established-connections)

Use the highest opened count for each initiator and direction to resolve implicit openings. A missing entry below that count can still be used unless its ID has retired. Allocate only the requested stream, after checking the operation. Preserve the first peer callback when a frame names it. [Implicit openings](../../stream_window_test.go)

On an established flight, validate a reader's wait against the configured capacity even when its initial window is zero. Allocate the buffers in the existing ring before queuing the first positive grant. A stream that spent its credit can still hold unread bytes and gaps. Preserve those across later increases. [Receive storage tests](../../stream_receive_test.go)

`OnStream` can send a reply immediately. Apply a first MAX_STREAM_DATA or STOP_SENDING before calling it. If HTTP/3 rejects the request, preserve the rejection code and suppress both stream callbacks. If the owner closes in `OnStream`, skip `OnStopSending`. An unused grant then leaves the old limit intact. Preserve any increase that already authorized a send. [Callback order](../../closing_test.go) · [Request rejection](../../transport_feedback_test.go)

By default, completing and removing a peer stream returns one slot in its direction. Add it to the greater of the issued and queued counts, up to 2⁶⁰. When the owner sets a window, add it to the number of retired peer streams in that direction instead. Clamp at the same ceiling and preserve all issued credit. Count a retirement exactly once, even before the first window change. `Tick`, `StreamMap.GC`, `GCDetailed` and `Remove` use the same retirement rule. The detailed count includes collected local streams too. A live connection keeps streams with missing bytes or outstanding send ACKs. A standalone map or a connection in teardown permits explicit removal.

Queue one pending MAX_STREAM_DATA per live receive direction. A larger limit replaces the waiting value in place. If the owner confirms a packet carrying an earlier value, put the increase behind the other waiting readers. Remove the grant when the final size becomes known or the reader stops. A late completion can still issue the frozen limit. It must leave a pending STOP_SENDING intact. [Grant tests](../../stream_grant_test.go) · [Read cancellation tests](../../stream_stop_test.go)

Charge the full final size before accepting a reset. The first reliable reset shortens delivery from the final size. Each later reduction starts from the previous promise. Release only unread bytes in the discarded suffix, including gaps. A stop returns the remaining balance. Keep checking the original final size on late frames. [Reset credit tests](../../reset_credit_test.go)

## Sending on paths

An unvalidated open path can carry a PATH_RESPONSE owed on that path, subject to congestion and packet-tracker capacity. A connection-owned path stays attached through protocol retirement. `TickPathWithLimit` bounds the whole plaintext payload by the supplied budget and `MaxDatagramSize`. A nonpositive budget allows timer work with no payload. The host reserves header and tag space and enforces the amplification limit. [Owner deadlines](../../transport.md#owner-deadlines)

DATAGRAM requires independent local and peer grants. Check the actual encoded frame size, including the type and any length field, against the grant for its direction. Empty payloads still have a frame header. [Unreliable datagrams](../../transport.md#unreliable-datagrams)

`Conn.NextDeadline` returns the earliest pending ACK, threshold-loss or retirement deadline across retained spaces. A deadline already due returns the supplied time. If an ACK cannot fit, retain its receive history and compute the ACK again under the policy in effect at the next opportunity. [Packet scheduling](scheduling.md)

For draft extensions, check the revision and negotiation conditions before changing parameters, frame types or state transitions. [Wire references](../refs/quic-wire.md)
