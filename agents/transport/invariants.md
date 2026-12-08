# Properties to preserve

- **Receive order.** A stream delivers bytes once, in offset order. A FIN can arrive before a missing prefix. A reader reaches `io.EOF` after consuming through FIN. An ordinary reset can end the read immediately. A reliable reset preserves its promised prefix before reporting the error.
- **Retry.** A caller that sees `iox.ErrWouldBlock` keeps the state it needs for its next attempt. An operation that reports a continuation still has an outstanding observation. Record the value returned as well as its status.
- **Reliable output.** Bytes and controls owed to the peer survive a short packet. After loss, the same information can be sent in a different numbered packet. Each transmission keeps its own congestion charge.
- **Unreliable output.** A connected DATAGRAM that cannot fit stays queued while other payloads can use the space. A standalone scheduler can drop an unwritten DATAGRAM. Neither retransmits a DATAGRAM because its packet was lost.
- **Identity.** Interpret feedback in the packet-number space it names. The stream, path, packet and host buffer each have their own lifetime.

The [transport rules](packets.md) and [packet scheduling guide](scheduling.md) give the corresponding Go operations.
