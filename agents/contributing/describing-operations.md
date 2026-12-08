# Describing an operation

Name the public operation and explain when the caller can use it. Say what it reads or copies, which component owns the state, and what the caller observes if it succeeds, refuses the input or has to wait. Include negotiation, deadlines or loss policy when they change the answer.

For example, `Conn.QueueDatagram` checks the peer's frame-size grant and copies an admitted payload. A full queue returns `iox.ErrWouldBlock`. The caller can reuse the input after admission and try a blocked write again after a slot becomes available. If the packet carrying a DATAGRAM is declared lost, the application decides whether to queue a fresh update.

Link the implementation or a test for the behavior described. For a send on urex, identify the host result that settles the attempt. [DATAGRAM contract](../../transport.md#unreliable-datagrams) · [Host send lifecycle](../../protection.md#output-ownership)
