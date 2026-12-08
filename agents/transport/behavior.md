# Transport behavior

The transport is easiest to follow one caller operation at a time. For a receive, identify the path and packet-number space, which bytes are already authenticated, and which stream or connection can change. For a send, identify who admitted the data, who owns the output, and what event releases each copy.

For example, a peer can send FIN before an earlier range of stream bytes. The connection records the final offset, keeps the gap, and delivers the remaining bytes in order when the gap is filled. Removing the stream early would lose the state needed for that delivery. [Stream reassembly](streams.md)

Packet construction, host publication, local buffer release, peer acknowledgment and application processing are separate events. A test for one of them can only establish what that event reveals. This distinction matters when the same stream range appears in two different packets. [Reliable output](scheduling.md)

Use the [topic index](INDEX.md) for the assumptions, protocol rules and evidence behind particular operations. The [source map](../source.md) locates their Go implementations.
