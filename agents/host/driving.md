# Driving the connection

With `Service`, the application runs the urex event loop. The service receives UDP datagrams, submits sealed output and schedules deadlines. The operations below are for a caller that drives a flight or endpoint directly. [Running on urex](../../transport.md#running-on-urex)

On an established protected path, pass the current short-header packet to `ApplicationFlight.OpenPacket`. Use `SendStream` and `QueueDatagram` for application output. Give `Prepare` a host draft, check `Eligible` before submission and report the released target through `DatagramAttempt.Release`. With the synchronous plaintext helper, `Conn.OnPathPacketReceived` accepts decoded frames and `TickPathWithLimit` returns a borrowed payload. [Established connections](../../transport.md#established-connections)

Supply the clock. On a standalone established flight, `ApplicationFlight.NextDeadline` takes the current time and returns the next wake-up if one is armed. Keep each host send's path, datagram boundary and storage until release. [Established connections](../../transport.md#established-connections)

On a shared socket, pass the received path and short packet to `Endpoint.OpenPacket`. Send the sealed output from `Endpoint.Prepare` to its returned path. `Endpoint.Service` advances the registered flights and returns their earliest remaining deadline. Pass `false` for writability while waiting for host capacity. After the capacity wake, `EligibleAt(now)` checks whether the waiting preparation can still be submitted. [Shared socket operations](../../transport.md#sharing-a-udp-socket)
