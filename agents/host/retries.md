# When to retry

A retry needs something that could change the result. If the caller has supplied only a prefix of a packet, offer the rest of that same packet. When the packet ends mid-frame, report malformed input. After a full output buffer, provide more space or drive output that can release it. For a pending ACK, supply the time at which it becomes due. A loop that immediately calls the same operation with the same blocked inputs can consume CPU indefinitely.

`Conn.NextDeadline` gives the owner a wake-up time. If an ACK is due but the host cannot send, wait for writability and use `Conn.LossDeadline` for loss or path retirement that can still be serviced. Recheck the pending ACK when output becomes possible. [Owner deadlines](../../transport.md#owner-deadlines)
