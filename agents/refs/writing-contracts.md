# Writing a transport contract

Use the terms the caller already has. Name the operation, the bytes or state it owns, the permission it needs, and what another participant can actually observe. Mention a deadline, delivery policy or retry condition when it changes the result.

For example, “The connection copies an accepted stream write. If the packet is lost, the sender can transmit the outstanding bytes at the same stream offsets in a newly numbered packet.” This states what survives loss and which identity changes. Link the Go operation and the test that exercises it. [Packet scheduling](../transport/scheduling.md)
