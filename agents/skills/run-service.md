# Running a QUIC service on urex

Drive the urex runtime and service on one owner goroutine. Keep callbacks nonblocking. The [server walkthrough](../../README.md#run-a-server-on-urex) stops after one handshake. To serve more clients, leave the runtime running and arm one `Accept` per new client.

## Start the owner

1. In `ServiceConfig.EndpointConfig`, choose a positive `Capacity` and a `LocalCIDLength` of 1 to 20 bytes. Call `zqic.NewService` and mount `svc.Middleware()` once with `urex.NewRuntime(urex.Apply(handler, svc.Middleware()), opts)`.
2. On the owner, pass a bound UDP descriptor to `svc.BindFD(fd)`. Success transfers the socket to the service. On failure, close it or retry. Read the assigned port with `svc.LocalAddr()`.
3. Choose an opening or handoff below. If you abandon setup after `NewRuntime` succeeds, call `rt.Shutdown()` to release runtime resources, including any transferred socket.

Drive the owner with `rt.Run(ctx)`. For an external loop, [call `rt.Start(ctx)` once and drive `rt.Poll()`](../../example_linux_test.go). On `iox.ErrWouldBlock`, arrange the next poll without spinning.

## Admit a connection

For each new connection, call [`PrepareOpening`](../../opening.go) before handing the preparation to the owner. Match the service’s local CID length and configure a common ALPN protocol. Direct opening requires Go’s FIPS 140 mode to be disabled. [TLS settings and examples](../../transport.md#opening-a-connection)

| Input | Owner call | Result on success |
| --- | --- | --- |
| `ClientRole`, server name and in-memory trusted roots | `svc.Dial(path, client)` | Starts one opening. Use the concrete local IP and bound port even for a wildcard bind. |
| `ServerRole` and a static ECDSA or Ed25519 certificate | `svc.Accept(server)` | Reserves one slot. The timeout starts when an incoming Initial binds the accept to a peer. |
| An authenticated flight on a validated path | `svc.Adopt(path, flight)` | Transfers packet I/O to the service. First retire the Initial and Handshake spaces and settle prior host I/O. [Handoff limits](../../transport.md#adopting-an-established-connection) |

Pending accepts, outbound openings and established connections share capacity. On refusal you retain the preparation or flight. For `iox.ErrWouldBlock` at capacity, retry when a slot becomes available. Close an unused preparation with `p.Close()`.

A successful `Dial` or `Accept` transfers the preparation and returns a `ConnRef` you can use to cancel. In `OnEstablished(ref, state)`, check `state.NegotiatedProtocol` and `flight, ok := ref.Flight()`. With mutual TLS, the server can still reject the client certificate after the client starts writing. Use a peer reply to confirm a particular request. [Open a stream](../host/retries.md#wait-for-a-stream) · [Receive data](read-stream.md)

Use the reference passed to `ServiceConfig.OnError` to identify the affected opening or connection. A zero reference signals a terminal host error. A failed opening can still occupy a slot while sending its close.

## Choose what to close

- To cancel an opening or force teardown, call `ref.Abort(cause)` with a non-nil cause. Cancelling an opening produces no `OnError` callback.
- For an orderly application close, call `flight.Close(code, reason, now)` and keep driving the owner through retirement. In `OnConnectionClose`, use the saved flight’s `CloseCause()` to settle pending reads and stream waits. Copy any reason bytes needed later.
- To stop all connections on this service, call `svc.Close()`. The owner still completes admitted appends and releases published sends. Pending openings report shutdown through `OnError`.
- To stop the whole runtime from a callback, call `rt.Stop()` and return. `Run` drives shutdown. For an external loop, keep polling until `urex.ErrClosed` or call `rt.Shutdown()` outside the callback. On `errors.Is(err, urex.ErrDrainTimeout)`, retry `Shutdown` on the same goroutine. [Shutdown details](../../transport.md#closing-a-connection-or-the-service)

## Check the handoffs

From the module root with the [Linux prerequisites](../verification.md), check that the caller can close a refused preparation, a live reservation prevents adoption and shutdown settles pending work.

```sh
GOWORK=off go test -timeout=120s -count=1 -run '^(ExampleService_BindFD|TestService(DirectOpening|OpeningRefusalPreservesPreparation|HandoffRefusesLiveReservation|HandoffAfterOpening|OpeningShutdown|CloseWithPendingAppend|RuntimeStopAfterAppend))$' .
```
