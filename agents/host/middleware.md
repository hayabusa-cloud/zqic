# Middleware and connection ownership

For application setup, see [running a service](../skills/run-service.md). The following implementation details are for [contributors](../contributing/INDEX.md#implementation-tasks).

## Routing and host I/O

The root `Service` runs an addressed UDP host and a driver on one urex runtime owner. It receives the whole datagram with its local address, peer address and observation time. The endpoint checks the flight's receive limit against the complete UDP payload. For coalesced input, it routes by the first destination connection ID and can open a trailing 1-RTT packet with that ID. Only bytes attributed to that destination contribute to path validation. The host can reuse the received bytes when the callback returns. [Running on urex](../../transport.md#running-on-urex) · [Native receive tests](../../service_linux_test.go)

The endpoint matches the complete destination ID and copies the slot and sequence before dispatch. An opening reserves its first route in the slot. The connection supplies room for seven more. Check all IDs before adopting a flight. Keep each registration stable when the local ID set compacts, remove a retired sequence before callbacks and unlink every remaining route before reusing the slot. [CID routing](../../endpoint_routes.go) · [Collision and reuse tests](../../endpoint_routes_test.go)

For output, `iox.ErrWouldBlock` from `urex.Datagrams.TrySubmit` leaves the sealed packet with the service. It waits for host capacity and rechecks `EligibleAt(now)` before submission. After a successful submission, `Published` associates the original QUIC send with the host attempt. Cancellation can finish before the kernel releases the buffer. On release, the service settles the original attempt using the physical byte count and error, even if another connection now occupies the slot. [UDP send lifecycle](../../transport.md#established-connections)

The driver advances connection deadlines before dispatching appends. While waiting for host capacity it arms one capacity notification and keeps servicing the protocol timers. [Native driver](../../service_linux.go)

## Send order and deadlines

One packet record can serve many senders. While the record is busy, an established connection can wait for its next send attempt without a service visit on every completion. Keep its service deadline and its place in the send order. Leave it active if it needs an earlier credit renewal or still has input, output or TLS work to settle.

On the next attempt, visit active connections and waiting senders together in physical cursor order. Take the connection off the timer queue before trying it. A callback can withdraw another sender, reuse its slot or stop the service. Look up the next position after the callback. If the host remains writable, include the send deadlines of connections still awaiting an attempt. [Send order and clock tests](../../endpoint_offer_test.go)

After a dry send pass the owner can set a quiet connection aside while it waits for input, local work or a timer. It keeps its routes and physical slot. Keep a steady receiver active until a pass sees a gap in input.

Keep a connection eligible for another attempt if a larger draft alone could let it send. A queued writer can wait for pacing, new path credit, space in the sent history or room in the congestion window. An ACK or probe can still be due. A short draft must preserve the next pacing wake, including one for a padded Initial. [Application output](../../application_output.go) · [Opening output](../../handshake_output.go) · [Pacing tests](../../pacing_test.go)

For each parked connection keep the earliest deadline that requires service even when the host cannot send. This includes loss detection, probes and idle expiry. Keep an additional send timer only if it advances that deadline. A delayed ACK can be the only timer on a connection without an idle timeout. A blocked writer's report can be due halfway to idle expiry. A grant arriving at that instant can cancel the report.

Process elapsed send timers before service deadlines. While the host waits for capacity, a due ACK or paced packet can stay parked. The same connection may also owe a later blocked byte report. On a service turn at or after renewal, visit that connection even if capacity is still unavailable. The renewal alone does not request a wake while blocked.

Keep deferred sends at the other end of the send heap's storage. Order them by renewals that precede the connection's service deadline, with undated entries last. Each flight holds at most one position across the two ends. A burst can rebuild both ends in one pass over the service queue.

When a report comes due without capacity, mark its slot for one visit and keep it parked. Renew at that slot's turn so an earlier callback can still restart its clock. The pending report waits for capacity without further visits. Input, local work or a service deadline restores ordinary service and takes precedence over the mark.

Restore due service clocks before invoking callbacks. A returning connection leaves both queues, including any deferred send. When capacity returns, restore the remaining sends before selecting a packet in physical cursor order. Sample the surviving deadlines after callbacks finish. Shutdown also restores undated connections. [Flight deadlines](../../application_recovery.go) · [Timer queues](../../endpoint_idle.go) · [Service passes](../../endpoint.go)

## Path retirement and pending writes

Each registered path owns its place in the peer's list of reset candidates. A connection tracks its three most recently used paths separately. Revisiting a path updates its rank within the connection and leaves its position in the peer list unchanged. Unlink the path before recycling its cell or detaching the flight. [Peer paths](../../stateless_reset.go)

Queue a writer on admission. The writer keeps the connection that owns its offsets. Reusing a slot and stream number gives the next writer a different connection. Park a blocked suffix on its original connection. Mark every writer affected by one ACK before calling `OnWritable`, since a callback can abort their shared connection.

When a connection closes, move its parked writers to the ready list while the route still identifies the owner. Leave other connections and existing offers in place. Shutdown owes a reply to every pending request. [Connection close](../../application_output.go) · [Route removal](../../endpoint.go)

Each new request already has its first offer queued. When a request with a grant callback first blocks, move it to the front section of the table until it completes. `Service.Wake` visits only that section. A parked writer without a grant stays full until an ACK releases space or the write ends. Its own notification queues it in either case.

Detach the ready writers before calling grants. A grant can grow the table, close a writer or request another pass. Admission preserves the running grant's index. Reload the entry and check the connection again after the grant returns. A successful append restores its flight to the current send pass. Repair moved indices and free the completed writer before calling `done`. [Append dispatch](../../service_write_linux.go) · [Writer storage](../../stream_writer.go)

Packet construction has its own queue. A stream grant can make buffered bytes eligible for a packet while the application still waits for buffer space. Keep writers with stream credit and empty FINs in one order. When connection credit runs out, continue with the remaining empty FINs in that order. Only a writer that sends can rotate to the tail. A reset unlinks the writer from both lists. [Packet selection](../../stream_writer.go)

On the protected flight, check for stream completion when either direction settles. Defer removal until the next ordinary output pass so later frames in the same input can still check the final size. Return one peer slot per retired peer stream, even when one ACK covers several copies of FIN. [Stream retirement](../../connection_stream.go)
