# Driving protocol operations

The caller supplies events to the connection. With the plaintext helper, `Conn.OnPathPacketReceived` takes a receiving path, an authenticated packet number and decoded frames. `TickPathWithLimit` supplies time and a plaintext budget. A protected flight takes a host draft and produces sealed output.

Observe each event where it happens. The connection can report construction of a numbered packet. A socket host can report that it accepted the send and, later, that it released the buffer. Only peer feedback can acknowledge the packet. Keep the data and status available to the next owner at each handoff. [Caller-driven connection](../host/driving.md)
