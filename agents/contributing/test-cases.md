# Working through a transport case

Choose an input small enough to follow through the public API. Write down the starting state and the order in which calls or packets arrive. At each step, identify the returned bytes, error or callback and any work the connection still owes.

For a flow-control example, start with equal connection and stream receive limits. Deliver data, then give the plaintext builder only enough room for MAX_DATA. The numbered packet raises the connection's issued limit. The stream keeps its previous limit until its own MAX_STREAM_DATA is numbered. Repeat the case on a protected flight with the UDP send still pending and check when the full send commits the grant. [Receive grants](../transport/packets.md#receive-limits-and-stream-retirement) · [Protected grant tests](../../application_flight_test.go)
