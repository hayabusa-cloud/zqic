# Transport rules

## Receiving packets

Use `ParseProtectedPacket` to locate each protected packet in a UDP datagram. On success, advance by the length of the returned packet slice even when its receive keys are unavailable. The owner checks the destination connection ID, encryption level, role and extension eligibility. After authentication, it supplies Initial and Handshake plaintext to `HandshakeFlight.Receive` and decoded Application frames to `Conn.OnPathPacketReceived` when driving a plaintext connection. Frame payloads borrow the opened bytes. A frame still missing bytes at the end of its packet is invalid. [Packet input](../../protection.md#input-ownership)

Identify a packet by its number within the correct number space and receiving path. Receiving a duplicate must not repeat callbacks, spend credit or start a new ACK epoch. A PATH_ACK can acknowledge a different path from the one it arrives on. Apply its ranges to sends on the named path.

A peer ACK can report more ranges than the local ACK manager retains. Pass every resolved interval to recovery, including the oldest one. Keep caller-provided range storage until that frame has been processed. [Peer ACK ranges](../../transport.md#peer-ack-ranges)

## Receive limits and stream retirement

The local parameters grant the peer permission to send. The peer's parameters govern local transmission. On the plaintext interface, a limit increases when `Conn.Tick` or `Conn.TickPath` builds a packet carrying that grant. If only MAX_DATA fits, the connection limit advances and the stream limit waits. On an established protected flight, the increase takes effect when the host confirms the full datagram send. Input that depends on a published grant can wait for that result. A stream grant is bounded by the read offset plus receive capacity. [Receive grants](../../transport.md#receive-grants-and-stream-retirement) · [Protected sends](../../transport.md#established-connections)

Completing and removing a peer stream returns one slot in its direction. Add it to the greater of the issued and queued counts, up to 2⁶⁰. The stream can return that slot only once. `Tick`, `StreamMap.GC`, `GCDetailed` and `Remove` use the same retirement rule. The detailed count includes collected local streams too. A live connection keeps streams with missing bytes or outstanding send ACKs. A standalone map or a connection in teardown permits explicit removal.

## Sending on paths

An unvalidated open path can carry a PATH_RESPONSE owed on that path, subject to congestion and packet-tracker capacity. A connection-owned path stays attached through protocol retirement. `TickPathWithLimit` bounds the whole plaintext payload by the supplied budget and `MaxDatagramSize`. A nonpositive budget allows timer work with no payload. The host reserves header and tag space and enforces the amplification limit. [Owner deadlines](../../transport.md#owner-deadlines)

DATAGRAM requires independent local and peer grants. Check the actual encoded frame size, including the type and any length field, against the grant for its direction. Empty payloads still have a frame header. [Unreliable datagrams](../../transport.md#unreliable-datagrams)

`Conn.NextDeadline` returns the earliest pending ACK, threshold-loss or retirement deadline across retained spaces. A deadline already due returns the supplied time. If an ACK cannot fit, retain its receive history and compute the ACK again under the policy in effect at the next opportunity. [Packet scheduling](scheduling.md)

For draft extensions, check the revision and negotiation conditions before changing parameters, frame types or state transitions. [Wire references](../refs/quic-wire.md)
