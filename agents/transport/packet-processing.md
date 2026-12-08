# Following one connection step

On receive, the owner supplies the receiving path, authenticated packet number, decoded frames and time. The connection checks for a duplicate before applying frames. Accepted stream data changes the receive buffer. A callback gets the contiguous bytes and the receive cursor advances as they are consumed.

On output, the owner supplies a path, time and a packet budget. The helper selects eligible work and records the frames it actually numbered. A fitting fragment advances its offset. The remaining reliable suffix stays pending. If only an ACK fits, the rest waits for another opportunity.

Follow the step through the returned payload and the next visible event. [Receiving and sending](packets.md) · [Scheduling](scheduling.md)
