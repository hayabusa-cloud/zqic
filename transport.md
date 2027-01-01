# Driving a connection

Go callers use `code.hybscloud.com/zqic` for either role. On Linux, `Service` opens and drives QUIC v1 connections on a urex runtime. `ApplicationFlight` exposes the underlying packet operations, and `Conn` provides the synchronous plaintext interface. [Packet protection](protection.md)

## Running on urex

Create a `zqic.Service` with `NewService`. Set the connection capacity and local CID length in `ServiceConfig.EndpointConfig`. Mount `svc.Middleware()` once when constructing the runtime with `urex.NewRuntime(urex.Apply(handler, svc.Middleware()), opts)`. Make all service calls, including `svc.Wake()`, on the goroutine that drives urex.

Call `svc.BindFD(fd)` with a bound UDP descriptor. Success transfers the descriptor to the service. Use `svc.LocalAddr()` to obtain the bound port. [Runnable socket example](example_linux_test.go)

Use an exclusive UDP bind for each independent service on the same host. One service can handle many connections on its socket. If you deliberately share a local address and port across sockets, your routing must deliver each connection's packets to the service that owns it.

### Opening a connection

Call `PrepareOpening` for each new connection before handing it to the urex owner. It returns an error when Go’s FIPS 140 mode is enabled. Configure `tls.Config.NextProtos` with a common ALPN protocol. The client supplies the server name and an in-memory root pool. The server supplies a static ECDSA or Ed25519 certificate. For mutual TLS, the client also supplies its certificate and the server sets `ClientAuth` and `ClientCAs`. [Opening options](opening.go)

On the client, pass the local and peer addresses to `Dial`. This example uses a socket bound to a concrete IP address. For a wildcard bind, set `path.Local` to the concrete local IP and the bound port.

```go
client, err := zqic.PrepareOpening(zqic.OpeningConfig{
	Role: zqic.ClientRole, TLS: clientTLS, OnEstablished: connected,
})
if err != nil {
	return err
}
path := zqic.DatagramPath{Local: svc.LocalAddr(), Peer: serverAddr}
_, err = svc.Dial(path, client)
if err != nil {
	client.Close()
}
return err
```

On the server, pass a prepared opening to `Accept` for each client you are ready to take. Arming or cancelling a waiting accept leaves an otherwise idle urex driver parked. When the service opens an Initial for a new connection, it binds the first pending accept whose UDP limit covers the datagram. That accept's opening timeout starts then.

```go
server, err := zqic.PrepareOpening(zqic.OpeningConfig{
	Role: zqic.ServerRole, TLS: serverTLS, OnEstablished: connected,
})
if err != nil {
	return err
}
_, err = svc.Accept(server)
if err != nil {
	server.Close()
}
return err
```

Pending accepts, outbound openings and adopted connections share `EndpointConfig.Capacity`. Each successful `Dial` or `Accept` reserves one slot and takes ownership of the preparation. A conflicting local connection ID returns `ErrInvalidTransition`, including at capacity. If all slots are taken, an otherwise valid opening returns `iox.ErrWouldBlock`. On failure the caller retains the preparation and can retry or close it.

After admission, use the returned `ConnRef` to abort the opening. `ServiceConfig.OnError` identifies a failed opening by that reference. Other pending accepts can still take clients after an ALPN mismatch. A zero reference reports a terminal host error. [Socket tests](service_opening_linux_test.go)

When the local TLS handshake completes, `OnEstablished(ref, state)` receives the negotiated ALPN, cipher suite, key-exchange group, peer certificates and verified chains in `zqic.PeerState`. Call `ref.Flight()` to use the connection.

On the client, `OnEstablished` means the client has authenticated the server. The server can still decline the client's certificate. Its closing period starts when it makes that decision. A write started in the callback can accept bytes locally even if the server never delivers them. If the client receives that close, a pending `Service.Append` reports its accepted byte count and the peer's transport error. `flight.HandshakeConfirmed()` becomes true when the client receives HANDSHAKE_DONE. Use an application reply when the outcome of a particular request matters. [Handshake completion and confirmation](https://www.rfc-editor.org/rfc/rfc9001.html#section-4.1)

For client accounts authenticated by certificate, configure `tls.RequireAndVerifyClientCert` and map the verified leaf in `state.VerifiedChains[0][0]` to the account in `OnEstablished`. Under `tls.RequestClientCert` or `tls.RequireAnyClientCert`, a presented certificate can appear in `PeerCertificates` with empty `VerifiedChains`. [Client authentication policies](https://pkg.go.dev/crypto/tls#ClientAuthType)

A reconnect gets a fresh `ConnRef`. The application decides which renewed credentials identify the same account. To support retries across connections, retain the decision under a stable application identity and request ID. Check the caller's current permission before accepting a command or returning a retained decision.

Run the Linux socket tests to exercise mutual TLS, streams and DATAGRAMs over IPv4 and IPv6. The client-authentication test also starts a write before the server accepts or declines the client's certificate.

```sh
GOWORK=off go test -v -count=1 -run '^Test(PrepareOpening|ServiceDirectOpening|ServiceOpeningClientAuthentication)$' .
```

The service uses a full TLS 1.3 certificate handshake with AES-128-GCM/SHA-256 or AES-256-GCM/SHA-384. The default key-exchange groups are X25519 and P-256. When the peer presents a certificate, the owner verifies its CertificateVerify signature and applies the configured chain policy. The owner checks Finished before exposing the flight. The maximum TLS message body is 64 KiB, or 256 KiB and up to 64 certificates for a Certificate message. This profile excludes session resumption, 0-RTT and custom TLS verification callbacks.

A client can reach the 1,200-byte Initial datagram minimum by coalescing packets. The first destination ID selects the route. A later Initial for that ID can bind the accept to the client address even if the server could not decrypt an earlier packet. Before address validation, each byte in a complete packet attributed to that destination grants three bytes of send allowance, including bytes received before that Initial. [Packet coalescing](https://www.rfc-editor.org/rfc/rfc9000.html#section-12.2) · [Address validation](https://www.rfc-editor.org/rfc/rfc9000.html#section-8.1) · [Initial datagram size](https://www.rfc-editor.org/rfc/rfc9000.html#section-14.1)

### Adopting an established connection

To transfer a connection opened elsewhere, call `svc.Adopt(path, flight)` after TLS authentication, path validation and retirement of the Initial and Handshake spaces. Settle any packet held by the opening owner first. For a wildcard socket, supply the concrete local destination in `path.Local`. Each flight's receive limit applies to the entire UDP payload. A coalesced 1-RTT packet must have the first packet's destination connection ID. The service handles packet input, sealed sends, deadlines and buffer release as the owner drives the urex runtime. [Native service](service_linux.go) · [Packet coalescing](https://www.rfc-editor.org/rfc/rfc9000.html#section-12.2)

A server can hand off the flight from a stream or DATAGRAM callback on that owner. Later frames in the same packet keep their receiving path. A queued PATH_RESPONSE goes to the port that delivered the challenge, even if the client changes ports before the send. [Path validation responses](https://www.rfc-editor.org/rfc/rfc9000.html#section-8.2.2)

Size `ServiceConfig.MaxPacket` for the largest UDP payload any flight on this socket can receive. Each flight uses its **local** `MaxUDPPayloadSize`, up to 65,527 bytes. The service defaults to 65,527. For example, a 1,500-byte service can adopt a flight with a local limit of 1,500 even if the peer advertises more. If the local limit is 1,501, `Adopt` returns `ErrTransportParam` and the caller keeps the flight. [Service handoff](service_linux.go) · [Flight configuration](application_flight.go)

### Waiting for a stream

Once you use the peer's cumulative stream count for a direction, `OpenStream` or `OpenUniStream` returns `ErrStreamLimit`. To wait for credit, call `StreamAvailable` on the owner. The check sees any grant that has already arrived. If the count can still increase, `iox.ErrWouldBlock` leaves the callback waiting for the next grant of that type.

```go
func openReply(f *zqic.ApplicationFlight, ready func(*zqic.Stream, error)) error {
	open := func() { ready(f.OpenUniStream()) }
	switch err := f.StreamAvailable(zqic.StreamUni, open); err {
	case nil:
		open()
	case iox.ErrWouldBlock:
		// The owner will call open when the peer raises the limit.
	default:
		return err
	}
	return nil
}
```

Use `StreamBidi` with `OpenStream`. Each type has one callback. A new registration replaces it, and a nil callback cancels it. The callback runs once with the increased limit already visible. It can open more than one stream or wait again. Keep any queue of requests in the application and settle it on connection close. The wait reserves no ID. At the last possible count, exhausting the IDs returns `ErrStreamLimit` from the check itself.

A blocked registration wakes the service to send STREAMS_BLOCKED. Loss of its latest packet renews the report while the wait remains live. The peer chooses when to raise its limit. An acknowledgment alone grants no streams. [RFC 9000 §4.6](https://www.rfc-editor.org/rfc/rfc9000.html#section-4.6) · [Recovery](https://www.rfc-editor.org/rfc/rfc9000.html#section-13.3)

### Limiting incoming streams

Suppose the receiver can handle one incoming unidirectional stream at a time. Set `InitialMaxStreamsUni` to zero in the local transport parameters and pass them in `OpeningConfig.Params`. Allow enough `InitialMaxData` and `InitialMaxStreamDataUni` for the peer to start writing. For an adopted flight, agree on the same initial limits during the handshake.

In `OnEstablished`, take control of the window even if the handler is still busy. Call this helper again on the urex owner when the handler becomes available.

```go
func admitInput(f *zqic.ApplicationFlight, ready bool) error {
	if !ready {
		return f.SetPeerStreamWindow(zqic.StreamUni, 0)
	}
	return f.SetPeerStreamWindow(zqic.StreamUni, 1)
}
```

The increase wakes the service. The peer can open its first stream without sending STREAMS_BLOCKED. If the application holds the last byte after FIN, the next stream waits until the reader consumes that byte. For a bidirectional stream, the send half must also finish. The window stays in effect as slots return. Use `StreamBidi` to control the other direction independently.

QUIC grants are cumulative. Reducing the window withdraws unsent increases. A grant that the host successfully sends still counts, even if its completion arrives later. After reducing a window from two to one, the first retirement absorbs the excess and the second makes room for another stream. [Stream limits](https://www.rfc-editor.org/rfc/rfc9000.html#section-4.6) · [Service test](service_linux_test.go)

### Guarded stream writes

Call `svc.Append(writer, data, grant, done)` on the owner. If the service accepts the request, keep `data` immutable until `done` runs. Copies of a writer share one outstanding request. The service frees the slot before calling `done`, so the callback can enqueue the next append on the same writer. [Guarded append](service_write_linux.go)

All connections on the socket share the `ServiceConfig.PendingAppends` limit. Writes with a nil grant count toward it. If the writer is busy or the service has reached the limit, `Append` returns `iox.ErrWouldBlock`. You retain the entire request and no completion follows for it.

The service checks a supplied `grant` before each write attempt. A [nil grant](agents/host/dependencies.md#optional-grants-in-adapters) permits the write. If the grant closes the service, `done` receives the accepted count and `urex.ErrClosed` regardless of the grant's return value.

For example, a four-byte send buffer can accept `abcd` from `abcdef` and park `ef`. An ACK that frees space in this buffer prompts another grant check. An ACK that frees space only on another stream leaves this grant alone. While the service, connection and writer remain open, denial yields `done(4, ErrAppendDenied)`. If the grant holds, accepting `ef` yields `done(6, nil)`. Peer delivery and acknowledgment may follow.

Call `svc.Wake()` when application state changes a grant. A single wake checks all pending grants, even on an idle socket. An unguarded suffix waits for space in its own send buffer or for the write to end. Closing or resetting a writer settles its suffix without another grant check.

Only a blocked `Write` or `Writable` requests `OnWritable`. An append leaves any existing wait intact. If `Append` returns `iox.ErrWouldBlock`, [retry the whole request](agents/host/retries.md#choose-the-write-path) when the earlier append completes or a service slot opens. If you use both APIs on one stream, serialize writes that must stay contiguous.

For length-prefixed messages, count every byte of the current message, including header bytes accepted by earlier writes. If you abandon the message before writing any of it, you can reuse the stream. If you abandon it after writing a prefix, call `writer.CloseWrite()` and send the next message on a fresh stream. Otherwise its bytes can complete the abandoned header or payload. The receiving application discards an incomplete message at FIN.

For example, a four-byte header announces a two-byte value. If the grant ends after the header, the writer reports four accepted bytes and the receiver sees an incomplete message at FIN. With [sess](https://pkg.go.dev/code.hybscloud.com/sess), keep the [receive suspension](agents/host/retries.md#deliver-a-typed-result) from `sess.Step` while decoding the value. Resume it once with both bytes, or discard it if the stream ends early. A replacement stream starts with its own header and receive action. [Framed append test](service_linux_test.go)

Queuing stream bytes, FIN, a DATAGRAM or other transport output on an adopted connection wakes its service. A retained reader can call `Consume` after both peers go idle. As the runtime is polled, the service advertises any new byte credit. Finishing a peer-initiated stream can also return a stream slot, even when neither byte limit changes.

### Closing a connection or the service

To stop the whole runtime from a callback, call `rt.Stop()`. Once the callback returns, `rt.Run` drives shutdown. If you drive `rt.Poll()` yourself, keep polling or call `rt.Shutdown()` outside the callback. If `errors.Is(err, urex.ErrDrainTimeout)`, the runtime still owns resources. Retry `rt.Shutdown()` on the same goroutine.

A connection close settles a parked append with its accepted byte count and the connection's first close cause. To settle a pending receive, keep the flight obtained at establishment and read its `CloseCause()` inside `OnConnectionClose`. An `ApplicationCloseError` carries the application protocol's code. A `TransportCloseError` carries a QUIC code. Both report whether the peer sent the close. The reason is borrowed for the callback. The cause remains available after retirement. [QUIC close code spaces](https://www.rfc-editor.org/rfc/rfc9000.html#section-19.19)

Calling `ref.Abort(cause)` on an open connection wakes the service and supplies that exact cause, including when a grant callback aborts the connection. If the service stops before an append's callback runs, it supplies its own terminal error. The completion is final even if the error wraps `iox.ErrWouldBlock`.

Closing or resetting a writer settles a parked append with its accepted count and `io.ErrClosedPipe`, including when the grant callback ends the write direction. After `svc.Close()` returns, a new `svc.Append` returns `urex.ErrClosed`, and a direct write on an adopted connection returns zero and `ErrInvalidTransition`. The owner still completes outstanding appends and settles sends already published to the host.

You can call `svc.Close()` from a receive callback. The current callback can finish. Shutdown discards undelivered stream bytes, later frames in the same packet and input waiting for a send result. Further calls to `flight.Receive` or `flight.OpenPacket` return the service error. The owner calls `OnConnectionClose` once for each connection that was still open. A connection that had already terminated keeps its original cause.

When the service or runtime stops during a pending `Dial` or `Accept`, the owner retires its reference and reports the shutdown cause through `OnError`. Each failed opening reports once. Normal shutdown never calls `OnError` with a zero reference, even if a callback calls `rt.Stop()` with output waiting to be sent. Calling `ref.Abort(cause)` yourself cancels that opening without a separate error callback.

A local TLS alert can reach `OnError` while the opening still holds its slot to send `CONNECTION_CLOSE`. A permanent failure to prepare or submit that close releases the slot silently. When a permanent send error is the opening's first failure, its callback can admit a replacement immediately.

These rules also apply inside the certificate clock or an X.509 trust-pool constraint. If the callback aborts its opening, it can immediately use the freed slot for another connection. If it closes the service, the pending opening receives the service's shutdown cause even when the certificate check also fails.

If the peer acknowledges your Initial and closes the connection in the same packet, `OnError` receives the peer's close. The owner can finish processing that packet when the socket reports the send result. Closing the service from `OnError` preserves the peer's cause.

## Established connections

A connection opened by `Service` exposes its application flight through `ref.Flight()` in `OnEstablished`. If you drive TLS separately, call `NewApplicationFlight` after authenticating the peer and its transport parameters. Supply the role, peer destination CID, fresh `ApplicationKeys`, both parameter sets, a stream receive capacity and the handler.

Set `ApplicationConfig.Handshake` when continuing a `HandshakeFlight`. The two flights then share the path's congestion window, RTT estimate, probe backoff and one outstanding output. Each space has its own packet numbers. The server queues HANDSHAKE_DONE on establishment. A client retires its handshake flight when that frame arrives. [Handshake confirmation](https://www.rfc-editor.org/rfc/rfc9001.html#section-4.1.2)

The protected flight uses one path for ordinary traffic. `NewApplicationFlight` returns `ErrTransportParam` if both endpoints advertise the multipath parameter `initial_max_path_id`. The synchronous `Conn` API supports path selection for numbered plaintext. [Choosing a sending path](#choosing-a-sending-path)

Advertising `min_ack_delay` lets the peer send ACK_FREQUENCY and IMMEDIATE_ACK in 1-RTT packets. Each endpoint grants permission independently. Set `TransportParams.MinAckDelay` in microseconds. Zero omits the parameter in new settings. Parsing preserves an explicitly advertised zero. The flight ignores obsolete requests and checks each new delay against the local minimum and the exclusive upper bound of 16,384,000 microseconds. [ACK Frequency draft 14 §§3–5](https://www.ietf.org/archive/id/draft-ietf-quic-ack-frequency-14.html#section-3)

Use `OpenStream` or `OpenUniStream` and `SendStream` for reliable bytes and FIN. `MaxDatagramPayload` reflects the peer's grant and the current protected header size. `QueueDatagram` copies a whole message. `ReadCrypto` and `WriteCrypto` carry post-handshake TLS records at their own offsets. The owner checks the addressed path and destination CID, then passes each routed short-header packet to `OpenPacket` with writable scratch. `Receive` accepts plaintext that the owner has already authenticated.

Process one packet at a time per connection. A receive callback can write
a reply, grant credit or close the connection. Wait for the input call to
return before delivering another packet to the same connection, even on
the same goroutine. This also applies to `Conn.OnPacketReceived` and
`Conn.OnPathPacketReceived`.

Give `Prepare` the whole writable UDP draft. After host admission call `Published`, then pass the released target's byte count and outcome to `Release`. The first full send commits flow grants, FIN and the exact protected flight charge. A DATAGRAM leaves the queue after its full host send. A longer destination CID can also discard queued messages that exceed the new payload limit. [Host handle lifecycle](protection.md#sending-handshake-packets)

After waiting for host capacity or receiving a confirmed zero-byte result, check `EligibleAt(now)` before submitting the same ciphertext. An ACK can settle a retransmission, a reset can cancel queued bytes, and a FIN can end permission to grant stream credit. If the packet is obsolete, call `Abandon` and prepare the remaining work under a new packet number. An attempt already accepted by the host still needs its physical result. [Permitted frames](https://www.rfc-editor.org/rfc/rfc9000.html#section-3.3) · [Recovering information](https://www.rfc-editor.org/rfc/rfc9000.html#section-13.3)

Recovery remembers the first and most recent packets sent for each outstanding stream range and FIN. It also keeps a bounded history of intervening transmissions. When a probe repeats several stream heads together, one history entry can serve all of them. A late ACK of that probe can free space for each writer while newer packets still count toward bytes in flight. Abandoning a draft skips its packet number and leaves the history intact.

A sealed 1-RTT ACK covers packets whose frames have all been processed. An ACK prepared inside a receive callback can cover earlier packets. A packet containing only PADDING enters the receive history and can be acknowledged with a later packet. If the host sends a sealed ACK in full, the next ACK deadline runs from the first later ack-eliciting packet's arrival. Packet count or reordering can make that ACK due immediately. Abandoning the seal keeps the earlier packets pending as well. An outgoing ack-eliciting packet can carry a pending ACK before its deadline if space remains after its other frames. [Processing packets](https://www.rfc-editor.org/rfc/rfc9000.html#section-13.1) · [ACK generation](https://www.rfc-editor.org/rfc/rfc9000.html#section-13.2)

Drive queued output until `Prepare` returns `iox.ErrWouldBlock`, then check `NextDeadline(now)`. After the first RTT sample, the opening and application packets share one pacing clock. A full send spaces the next ordinary datagram according to its protected wire length, the congestion window and the smoothed RTT at publication. An unpadded ACK can leave immediately. A due recovery probe can leave early and counts toward the next send. Each connection on a shared socket has its own clock. [QUIC packet pacing](https://www.rfc-editor.org/rfc/rfc9002.html#section-7.7)

A 1-RTT probe carries scheduled traffic first. If nothing in the packet would elicit an ACK, the flight looks for a stream whose first outstanding byte or FIN fits. It favors the least recently sent of those fragments and can repeat other STREAM frames from the same packet. If no stream qualifies, it sends a PING. [Sending probes](https://www.rfc-editor.org/rfc/rfc9002.html#section-6.2.4)

Suppose two writers send `xy` and `abcdefgh`, each with FIN. A smaller probe repeats `xy` with FIN and only `ab` from the second stream. With the original space available again, the next probe can repeat both complete frames. A late ACK of the small probe settles the first writer and just `ab` from the second. An ACK of either complete copy can release all eight bytes. Each packet keeps its own flight charge until acknowledged or declared lost.

The second writer can also send `ab` and `cdefgh` in separate packets. If all eight bytes are still outstanding, one probe can repeat `abcdefgh` under a single STREAM header even when the bytes wrap around the writer’s ring. Its ACK frees all eight bytes. An ACK of the original `ab` still frees only two. [Writer recovery tests](stream_writer_test.go)

Recheck a waiting probe with `EligibleAt(now)` before handing it to the host. An ACK can cancel the probe timeout while all 256 ordinary packet records are still occupied. If the sealed packet still carries live work, it can use an ordinary slot once one opens. If the ACK settled a selected stream fragment, abandon the draft. A later timeout permits a fresh probe.

An ACK can cover a pending packet. A stream frame or blocked report can depend on a receive grant carried by that packet. The flight delivers the independent prefix, copies the dependent suffix and resumes it at the original receive time after release. The owner can return the receive buffer immediately. Further packets can be dropped during the wait. `NextDeadline(now)` and `Service(now)` cover delayed ACKs, threshold loss, probes, previous read keys, idle expiry and closing. `Close(code, reason, now)` starts a three-PTO timer. After a peer close or timer expiry, settle every outstanding host target. [Recovery timers](https://www.rfc-editor.org/rfc/rfc9002.html#section-6.2.1) · [Closing and draining](https://www.rfc-editor.org/rfc/rfc9000.html#section-10.2)

Use `CloseTransport(code, now)` for a transport failure and `Close(code, reason, now)` for an application shutdown. Before a client receives HANDSHAKE_DONE, drive both the linked opening flight and the application flight, or use `Endpoint.Prepare` for both. Only the 1-RTT close carries the application's code and reason. At the lower level the peer sees APPLICATION_ERROR with an empty reason. After confirmation the endpoint sends closes exclusively at 1-RTT. [Closing before confirmation](https://www.rfc-editor.org/rfc/rfc9000.html#section-10.2.3)

The smaller nonzero `MaxIdleTimeout` from the handshake sets the idle period, with a minimum of three RTT-based probe timeouts. Two zero values disable it. Supply `EstablishedAt` when adopting an independently established connection, or service its clock when it becomes ready. A linked opening carries its recorded activity into 1-RTT. A successfully processed packet restarts the clock, as does the first ack-eliciting send after a receipt. If a packet arrives when only a successful outstanding send could have kept the connection open, the owner retains it until the host reports that send. On idle expiry the flight closes silently. `Err()` reports `ErrIdleTimeout` and the close callback observes `ConnClosed` with code `NoError`. [Idle timeout](https://www.rfc-editor.org/rfc/rfc9000.html#section-10.1)

## Sharing a UDP socket

Create an `Endpoint` with the number of connection slots and the byte length of locally issued CIDs. After TLS and path validation, call `Adopt(path, flight)` for each connection. A client and a server can share the table. Use fresh local IDs of the configured length for each incarnation. `ConnRef.Flight()` resolves the reference while that route is registered. The host still handles opening Initial and Handshake input. [Matching packets to connections](https://www.rfc-editor.org/rfc/rfc9000.html#section-5.2)

Pass each complete short-header packet, its observed path and writable scratch to `Endpoint.OpenPacket`. With a nil error, a nonzero `ConnRef` identifies the flight that opened the packet. An authenticated duplicate can return that reference and deliver no new data. A packet skipped during draining or while an earlier input awaits a send result returns a zero reference. A connection-specific error carries the reference of the flight that encountered it.

For output, give `Endpoint.Prepare` one UDP draft. The result carries the connection, destination path and sealed length. Each call takes at most one round-robin turn through the slots. A callback can retire a connection or admit one ahead of the cursor, and the next selection observes that change. Check `EligibleAt(now)` after a wait for host capacity. Publish and release the same send handle, including when the route closes or its slot is reused.

Use `flight.SetPeerCID(cid)` to select another live ID issued by the peer for this path. A change wakes the service. A shorter ID can let a queued STREAM frame fit the remaining congestion window before another ACK arrives.

To give the peer another destination ID, call `ref.IssueCID(cid, resetToken)` with a fresh ID and its unique, unpredictable token. The call registers the route and queues a reliable NEW_CONNECTION_ID. It returns the assigned sequence, or `iox.ErrWouldBlock` when the peer's active ID limit or the local eight-ID limit is full. A retirement frees one slot. The peer can retire the handshake ID in a packet addressed to a different ID. If the retirement depends on an advertisement whose UDP send is still pending, the flight retains the dependent frames until the host reports the result. All active IDs lead to the same flight. [Connection ID issuance](https://www.rfc-editor.org/rfc/rfc9000.html#section-5.1.1) · [Retirement](https://www.rfc-editor.org/rfc/rfc9000.html#section-19.16)

Service the endpoint on input, completion and the earliest returned deadline. While waiting for host send capacity, call `ep.Service(now, false)` and arm the host's capacity notification. This lets idle, loss and closing deadlines run while an ACK waits for a writable draft. A forced `ref.Abort(cause)` removes all of that connection's routes immediately. Any host target already submitted still belongs to its original flight.

### When the client's UDP port changes

Pass the observed address to `Endpoint.OpenPacket` and send every `Endpoint.Prepare` result to its returned `Path`. On a server, the highest-numbered authenticated packet containing a non-probing frame selects the client port for ordinary traffic. The client's IP, the local address and the configured interface policy still apply. Clients continue to accept packets from their original server address. [Responding to migration](https://www.rfc-editor.org/rfc/rfc9000.html#section-9.3)

When the client keeps the same destination CID across a port change, the server can keep using its current peer CID. A new path using a different incoming CID needs an unused peer CID. On the original path, the comparison uses the destination CID of the highest-numbered accepted 1-RTT packet, including a probing-only packet received before `Endpoint.Adopt` or `Service.Adopt`. [Connection ID reuse](https://www.rfc-editor.org/rfc/rfc9000.html#section-9.5)

The server challenges the new and previously active paths. Until a matching PATH_RESPONSE confirms reachability, sends to the new address are limited to three times the bytes received there. A response received on either port validates the address where its challenge was sent. A short challenge establishes reachability and triggers a 1,200-byte check for the path MTU. If validation expires, ordinary output returns to the last validated address. A pending host result always settles the original destination. After a confirmed zero-byte send, recheck `EligibleAt` before retrying its ciphertext. [Path validation](https://www.rfc-editor.org/rfc/rfc9000.html#section-8.2)

Processing a packet carrying PATH_CHALLENGE on the active path makes its ACK due immediately, including before endpoint adoption. A PATH_RESPONSE carries the ACK when both fit. A smaller buffer can carry the ACK alone while the padded response waits. If the port's allowance is below 1,200 bytes, the server leaves the response unpadded. If a port change makes the prepared datagram ineligible, abandon it. The server can then return the response to the port that sent the challenge and send the ACK on the active port. [Path validation responses](https://www.rfc-editor.org/rfc/rfc9000.html#section-8.2.2) · [Off-path packet forwarding](https://www.rfc-editor.org/rfc/rfc9000.html#section-9.3.3)

On a known port awaiting validation, each UDP arrival attributed to the connection adds to that port's allowance. If the server has yet to send there, two arrivals of the same 200-byte packet fund a 1,200-byte challenge. The application receives its data once. In a coalesced datagram, the service counts complete packets for the first destination ID, including packets from retired spaces. A fresh authenticated packet is required to introduce a new port. If its admission depends on an outstanding send keeping the connection alive, the server counts subsequent arrivals on that port toward the allowance available on admission. [Address validation](https://www.rfc-editor.org/rfc/rfc9000.html#section-8.1) · [Packet coalescing](https://www.rfc-editor.org/rfc/rfc9000.html#section-12.2)

On an unvalidated port, the application probe timer runs only when the server can send a protected PING there. A published datagram may already have spent part of that port's allowance. A zero-byte result or fresh input on that port can make the original deadline actionable again. If it has passed, service the endpoint immediately. [Probe timeout and address validation](https://www.rfc-editor.org/rfc/rfc9002.html#section-6.2.2.1)

If the owner wakes late for an ACK, the longer delay can take more bytes to encode. When the protected ACK exceeds the port's remaining allowance, the endpoint keeps it pending and continues to report other armed deadlines. Another receipt on that port can make the ACK sendable immediately. [Reporting ACK delay](https://www.rfc-editor.org/rfc/rfc9000.html#section-13.2.5)

## Connection setup

For the server helper, `NewConnWithParams(handler, &local, &peer, recvBufferSize)` uses the local parameters for incoming data and stream counts, and authenticated peer parameters for outgoing data and stream counts. The power-of-two receive buffer must cover the largest advertised stream window. Smaller windows, including zero, retain their advertised values. `NewConn` keeps the symmetric connection and stream-count setup with 4096-byte stream receive windows. Install its authenticated peer stream limits before writing application data. `SetPeerStreamDataLimits(bidiLocal, bidiRemote, uni)` takes the peer's `initial_max_stream_data_bidi_local`, `bidi_remote` and `uni` values in that order. All three default to zero. In this server-side connection helper, `bidiLocal` covers replies on client-created streams and `bidiRemote` covers server-created bidirectional streams. Both the stream grant and the connection grant cover the final offset of a write or reset. A zero-byte FIN at offset zero is valid with zero byte credit. [QUIC flow control](https://www.rfc-editor.org/rfc/rfc9000.html#section-4.1)

## Output ownership

`Conn.SendStream` copies admitted bytes. `Conn.Tick` returns a plaintext payload that borrows the connection buffer until the next tick. In this helper, building a numbered payload charges it to the sender. A network loss makes the outstanding STREAM ranges, FIN, resets, CRYPTO ranges and CID announcements or retirements eligible for a newly numbered payload. STREAM and CRYPTO retries split to fit the current plaintext budget. Only the final STREAM suffix carries FIN. A late ACK of the original packet settles all its bytes while newer packets keep their own congestion charges. `Scheduler.DiscardCrypto` releases outstanding CRYPTO for the scheduler's encryption level when its keys are discarded. DATAGRAM delivery is best effort. At packet-tracker capacity, reliable output waits and ACK-only output can proceed. [QUIC information recovery](https://www.rfc-editor.org/rfc/rfc9000.html#section-13.3)

`c.Scheduler.EnqueueStreamWithPriority` copies and charges a write through the same admission checks as `c.SendStream`. Its urgency is explicit. `c.Scheduler.EnqueueStream` uses urgency 3. A regular `SendStream` follows the current HTTP/3 priority when the connection has an HTTP/3 state. `ResetStreamAt` and the attached scheduler's `EnqueueResetStreamAt` require the peer's `ReliableResetEnabled` in `NewConnWithParams`. A refusal leaves the stream and flow credit available. [Reliable reset draft 08 §3](https://datatracker.ietf.org/doc/html/draft-ietf-quic-reliable-stream-reset-08#section-3)

## Writing a reliable stream

On an established flight, call `flight.StreamWriter(stream.ID)` to append to an open send direction. The first lookup allocates its byte window. Set `ApplicationConfig.StreamSendBufferSize` to a power of two, or leave it zero to use `StreamBufferSize`. Copies of the writer share the next offset, FIN and reset. Choose either a writer or explicit-offset `SendStream` calls for each stream.

`Write` copies the prefix that fits, including when the peer has granted zero wire credit. You can reuse those input bytes immediately. If only a prefix fits, the call returns the accepted count and `iox.ErrWouldBlock`. Keep the suffix and resume at that count. A write that exactly fills the window succeeds. A request that would take the stream beyond `MaxVarint` returns `ErrVarintTooLarge` before copying. The example finishes one message on its send direction.

```go
func writeAndFinish(w zqic.StreamWriter, pending *[]byte) error {
	n, err := w.Write(*pending)
	*pending = (*pending)[n:]
	if err != nil {
		return err
	}
	return w.CloseWrite()
}
```

When the result is `iox.ErrWouldBlock`, `ApplicationConfig.OnWritable` can resume the same writer on its owner once acknowledgment releases space. An ACK for a later byte leaves the first outstanding byte in place. Acknowledging a smaller retransmission can release just the prefix it carried.

Sending new bytes requires both stream and connection credit. When accepted bytes are waiting for credit, the flight reports each exhausted limit with STREAM_DATA_BLOCKED or DATA_BLOCKED. These frames follow normal pacing. Acknowledging a report leaves the limit unchanged. The writer can send new bytes once the peer grants enough credit. [QUIC flow control](https://www.rfc-editor.org/rfc/rfc9000.html#section-4.1)

Once all accepted bytes have packet numbers, FIN can travel on its own with no additional byte credit. Streams can become eligible in a different order from their writes. Treat the stream fields returned by the flight as read-only.

### Ending a write

Use `f.PeerSupportsReliableReset()` in `OnEstablished` to check whether
the peer accepts RESET_STREAM_AT. Setting `ReliableResetEnabled` locally
allows the peer to send that frame in the opposite direction.

| Call | What the sender keeps |
| --- | --- |
| `w.CloseWrite()` | Every accepted byte, with FIN at the end. This also works on an empty or full writer. |
| `w.ResetWrite(code)` | A reset accounting for bytes already assigned to packets and any protected prefix. |
| `w.ResetWriteAt(code, end)` | Reliable delivery through the absolute offset `end`, followed by a reset. Without protection, zero selects an ordinary RESET_STREAM. |

Suppose the writer accepted `abcdefgh` across two appends. With `w.ResetWriteAt(37, 5)`, the owner keeps sending `abcde` as credit arrives. If six bytes already had packet numbers, the final size stays six. The peer may already have received `f`. The reset cannot retract it. [Partial delivery](https://www.ietf.org/archive/id/draft-ietf-quic-reliable-stream-reset-08.html#section-5) · [Final size](https://www.rfc-editor.org/rfc/rfc9000.html#section-4.5)

If the peer omitted `ReliableResetEnabled`, a positive `end` returns `ErrReliableResetUnsupported`. An offset beyond the accepted bytes returns `ErrInvalidTransition`. Either refusal leaves the writer unchanged. Repeating the current reset succeeds. A different reset, a write after reset or a reset after FIN and all data have been acknowledged returns `io.ErrClosedPipe`.

Peer STOP_SENDING reaches `Handler.OnStopSending`. By default the owner
cancels any prefix still waiting for credit and sends RESET_STREAM at the
assigned offset. For replies on peer-initiated bidirectional streams, a
peer that supports reliable reset receives RESET_STREAM_AT with reliable
size zero. This also applies when STOP_SENDING opens the stream before
the first byte arrives.

A blocked `Service.Append` finishes with its accepted count and
`io.ErrClosedPipe` when the writer ends. The receive half of a bidirectional
stream can continue. Closing the connection revokes its writers.
[QUIC sending states](https://www.rfc-editor.org/rfc/rfc9000.html#section-3.1) · [Cancellation](https://www.rfc-editor.org/rfc/rfc9000.html#section-3.5)

Some protocols need the peer to identify a stream even after cancellation.
Check peer support before opening the stream. Write the complete preface
and call `w.RequireReliablePrefix(end)` in the same owner turn. Use the
actual encoded length. The absolute end must fit the already accepted
bytes and can only increase. A protected writer uses RESET_STREAM_AT even
when the required prefix is empty. An explicit `ResetWriteAt` can keep a
longer prefix. A peer stop preserves that decision, including its code.
Use this option only when the peer can grant the prefix enough stream
and connection credit. Otherwise the reset can remain pending.

`w.FinalSize()` returns the committed end and a Boolean. A successful
`Write` or `CloseWrite` alone does not fix the end. If a reset needs more
credit, the Boolean stays false until the required bytes have packet
offsets. With protection the eventual size is the larger of the assigned
offset at reset and the promised end. A known size says nothing about ACKs.

### Resuming a write with iox

`iox.WriteStep(w, data, ticket, trigger)` tracks the unwritten suffix and reports the total bytes accepted when it finishes. Keep `data` unchanged until the step finishes or its wait is successfully withdrawn. When `step.Next()` returns a wait, call `wait.Arm` with the owner's function for queuing a ready operation.

For one pending append per stream, the trigger can store its signal and check the writer on the same connection owner. `Writable` checks whether one byte fits without advancing the stream. An ACK that arrived before registration is visible immediately. On a full window, a later ACK can wake the owner through `OnWritable`.

```go
type writeInterest struct {
	writer zqic.StreamWriter
	signal iox.Signal[struct{}]
}

func (s *writeInterest) Arm(_ iox.Ticket, signal iox.Signal[struct{}]) error {
	s.signal = signal
	if s.writer.Writable() != iox.ErrWouldBlock {
		s.wake()
	}
	return nil
}

func (s *writeInterest) wake() {
	signal := s.signal
	s.signal = iox.Signal[struct{}]{}
	signal.Deliver(struct{}{})
}
```

Call `wake` for the matching writer in `OnWritable` and for the matching stream in `OnStopSending`. Wake affected waits on connection close or local stream shutdown, and clear a withdrawn registration. The owner calls `Ready.TryResume` to observe the next write result. Another append can fill the window before that retry runs. In that case the step returns a new wait for the same suffix. [Executable stream-write tests](stream_writable_test.go)

## Receive grants and stream retirement

`Conn.OpenStream`, `Conn.OpenUniStream` and their counterparts on `c.Streams` use the negotiated directional credit. Pass the local initiator to `c.Streams.OpenBidi` and `OpenUni`. A different initiator returns `ErrInvalidTransition` and preserves the next local stream ID. An explicit open skips IDs registered through `Insert`, including retired IDs.

For a bidirectional stream, the attached map honors an explicit capacity that covers the advertised window. A smaller request uses the connection's configured receive capacity. A locally opened unidirectional stream has zero receive credit and an empty `RecvRing`. Opening it reserves no receive buffers.

When a stream starts with zero receive credit on an established flight, opening it reserves no receive buffers. You can register a wait with `StreamReader.Readable(n)` for up to `StreamBufferSize` bytes. The wait alone grants no credit. The first positive `RaiseStreamReceiveWindow` reserves the full capacity before queuing the grant. Later increases reuse those buffers and preserve any pending read.

For example, to allow up to 4 KiB on an open receive direction and 64 KiB across the connection, use these calls on the urex owner.

```go
func grant(flight *zqic.ApplicationFlight, id zqic.StreamID) error {
	if err := flight.RaiseStreamReceiveWindow(id, 4<<10); err != nil {
		return err
	}
	return flight.RaiseReceiveWindow(64 << 10)
}
```

The stream window starts at the read offset and must fit the receive ring. The connection window starts at the total bytes released across streams. Smaller or equal requests leave each window unchanged. An increase wakes the service to send MAX_STREAM_DATA or MAX_DATA. The advertised limit advances when the host confirms the full send. [Receive windows](flow.go)

The receiver can batch small increases. When the peer spends the last advertised connection byte, the receiver queues any released credit still due without waiting for DATA_BLOCKED. A sender using `SendStream` must fit the whole range within the current limits. Use a `StreamWriter` to let the owner split a larger write as credit arrives. [Grant settlement](reset_credit_test.go)

If the latest MAX_DATA is lost, its replacement includes credit released since the previous send, even below the usual update threshold. Credit released after the replacement is sealed stays queued for a later packet. [Grant recovery](flow.go) · [Retransmission](https://www.rfc-editor.org/rfc/rfc9000.html#section-13.3)

STREAM_DATA_BLOCKED can introduce a peer stream through `OnStream` before its first byte. The owner can grant credit there. Peers may omit blocked reports, so provide initial credit for streams that must make progress immediately and return capacity as the application consumes data. [Increasing flow control limits](https://www.rfc-editor.org/rfc/rfc9000.html#section-4.2)

A client can open a bidirectional stream with zero reply credit and call `RaiseStreamReceiveWindow(id, 1)` before sending any request bytes. If MAX_STREAM_DATA introduces the stream, the server can use that byte in `OnStream` as long as it has connection credit. If STOP_SENDING introduces the stream, `SendStream` already refuses the reply and leaves the credit available to other streams. `OnStopSending` follows unless the callback closes the connection. [Reply on the first grant](service_linux_test.go)

A higher stream ID opens the lower IDs with the same initiator and direction. If the server first uses unidirectional stream 11, the client can grant bytes on stream 3 or stop reading stream 7. A count that permits stream 15 leaves it unopened. [Stream IDs](https://www.rfc-editor.org/rfc/rfc9000.html#section-2.1)

Looking up a reader or writer for an implicit peer stream creates its record. The receive buffer can wait until payload, FIN or an increase in the receive window. An empty STREAM without FIN can use credit through its offset while the reader still waits for the first byte. A reliable reset alone needs no payload storage. If the first payload covers the promise, a retained reader copies only the promised prefix.

If the client calls `flight.StopRead(7, code)` before any of these operations, the transport tracks gaps without allocating payload buffers. The first admitted peer frame naming stream 7 still triggers `OnStream` once, even for an empty FIN. The owner receives no `OnReadable` or `OnStreamData` callback for that stream.

`OnStreamData` borrows each contiguous piece until the callback returns. Its length and capacity both end at the last delivered byte, including at a reliable-reset boundary. When a peer stream arrives in one frame with FIN, the callback can borrow the bytes directly from that frame. Copy any bytes you need after the callback.

The flight releases receive storage when the application consumes the final bytes or reaches a reset. A bidirectional stream can still send a reply. Use the reader for the terminal result and treat the stream's fields as read-only.

Set `ApplicationConfig.OnReadable` to control consumption on an established flight. The callback receives a `StreamReader`. Keep it to resume later, or obtain the same reader for an existing receive direction with `flight.StreamReader(id)`. An introduced peer stream can still have a gap at its first byte. The callback fires when bytes, EOF or a reset first become available. Draining the reader to `iox.ErrWouldBlock` arms the next notification.

For a fixed-size field, call `reader.Readable(n)`. If it returns `iox.ErrWouldBlock`, return to the owner. The callback runs again when the contiguous bytes reach the requested end or the stream ends sooner. A short FIN or reliable reset leaves its remaining bytes available through `Peek`. All copies of the reader share the same wait. Retaining a prefix with `Peek` alone leaves the reader paused.

You can register a wait on an implicitly opened stream before `OnStream` runs. If `OnStream` consumes the entire prefix through the requested end, `OnReadable` still runs once. A fresh `Peek` can return `iox.ErrWouldBlock`. The next byte triggers another notification unless you register a longer wait.

`Peek` borrows the contiguous prefix as one or two read-only slices. Use `Consume(n)` to release exactly the bytes the application accepted. A refused count preserves the prefix and its credit. A peek alone releases no capacity. Inspect the reader again after consuming the final bytes to observe `io.EOF` or a `StreamResetError` carrying the peer's code. An ordinary reset abandons unread bytes immediately. A reliable reset preserves its promised prefix. Closing the connection invalidates its readers. This receive mode replaces `OnStreamData` and `OnStreamReset` for the flight. [Receiving stream states](https://www.rfc-editor.org/rfc/rfc9000.html#section-3.2)

All streams also share connection credit. Two four-byte records can stall with three unread bytes each on a six-byte connection window, even when each stream has a four-byte window. Copying and consuming one byte lets one record finish. Consuming that record makes room for the other. For a message that can exceed either window, feed fragments to an incremental decoder and consume the bytes it has processed. Keep any partial application value in owned storage and deliver it once the decoder has a complete message.

A reliable reset still charges the sender for the full final size. Suppose a stream uses all eight bytes of connection credit and the peer promises only the first two on reset. The receiver can raise MAX_DATA from 8 to 14 before either promised byte arrives. Another stream can use those six bytes while the reader waits. A shorter promise releases only the additional unread bytes it discards. [Final size](https://www.rfc-editor.org/rfc/rfc9000.html#section-4.5) · [Reliable reset draft 08 §5.2](https://www.ietf.org/archive/id/draft-ietf-quic-reliable-stream-reset-08.html#section-5.2)

`r.FinalSize()` distinguishes an unknown end `(0, false)` from an empty
direction `(0, true)`. A FIN or reset can establish the size before all
bytes arrive. For example, after a reset with final size ten and reliable
size four, the reader can deliver four bytes and report a size of ten.
Copies retain the result through `StopRead` and stream collection.

For a notification independent of consumption, implement
`ReceiveFinalSizeHandler` on the connection handler. The first valid FIN
or reset fixes the size. The owner calls `OnReceiveFinalSize` once per
admitted stream, after that frame's other callbacks return and only
while the connection remains open.
For example, a reset can introduce a stream in `OnStream`, report its
final size and leave `OnReadable` waiting for the missing prefix.
`StopRead` suppresses data delivery and preserves the size notification.
If `Conn.H3State` rejects a request after GOAWAY, its final size still
counts against connection credit, but the handler receives no notification.
Duplicates and shorter promises leave the size unchanged. If the connection
closes first, retire the outstanding accounting with the connection.

Budget receive memory using the number of open streams and their buffer sizes. The first stream can still need all eight slots to check overlapping input while the second stream uses the returned credit. For example, take an eight-byte connection window and eight reliable resets with final sizes 8, 7, …, 1. Each promises one byte. Let each grant settle before the next reset. Receiving just the last byte of each stream and leaving the readers paused can keep 36 payload slots live.

On the plaintext `Conn` helper, queue absolute limits with `EnqueueMaxData`, `EnqueueMaxStreamData`, `EnqueueMaxStreamsBidi` or `EnqueueMaxStreamsUni` on `c.Scheduler`. The connection also queues grants as it releases receive capacity. Each limit takes effect when `Tick`, `TickPath` or `TickPathWithLimit` writes its frame into a numbered packet. If only MAX_DATA fits, the stream's receive limit stays at its previous value. A stream grant requires an open receive direction and an absolute offset within its backing ring. Loss makes the current grant eligible for transmission again. [Flow control frames](https://www.rfc-editor.org/rfc/rfc9000.html#section-19.9)

The connection keeps the largest pending limit for each stream. A packet carries up to eight MAX_STREAM_DATA frames in request order, skipping any that do not fit. If nine readers return credit and the first eight consume more bytes during the send, the ninth gets the next turn before their new increases. On a protected flight, only a full send spends a turn. A confirmed zero leaves the order intact.

If several packets on one path are declared lost together, the connection renews their stream grants in packet order and in frame order within each packet. A reader already waiting keeps its place. Other readers join at the back. A later successful grant on any path replaces the earlier one, so losing the earlier packet cannot renew it again.

By default, each retired peer stream returns one slot above the greater of the issued and queued counts for its direction, up to 2^60. At the issued count, STREAMS_BLOCKED can request a batch of 16 more streams. Duplicate reports before output request the same batch. On a protected flight, [setting a window](#limiting-incoming-streams) replaces this policy for that direction. [Stream limits](https://www.rfc-editor.org/rfc/rfc9000.html#section-4.6)

`c.Streams.GC()` collects finished streams immediately. `GCDetailed()` returns separate bidi and uni totals, including locally opened streams. Both calls and `Remove(id)` return the same peer slots as automatic collection in `Tick`. On a live connection, `Remove` keeps a stream with missing receive bytes or outstanding send acknowledgments. A standalone map permits explicit removal in any state. A draining or closed connection also permits removal for teardown. [QUIC stream states](https://www.rfc-editor.org/rfc/rfc9000.html#section-3)

### Stopping a read

Use `reader.StopRead(code)` when the application has finished with the receive direction. With callback delivery, call `flight.StopRead(id, code)` from `OnStream` to decline the stream or from `OnStreamData` to discard the rest. The transport drops its references to the unread payload. Copies of the reader return `io.ErrClosedPipe`, and a bidirectional writer can still send a reply. Repeating the same stop succeeds. If the application already consumed FIN or received the peer's reset, the reader returns that terminal result.

The transport sends STOP_SENDING while the peer still owes data. Stopping returns the remaining connection credit held by this stream. Later packets release only increases to its charged end. An outstanding stream grant takes effect if its host send succeeds. A FIN received ahead of a gap keeps the cancellation pending until the missing bytes arrive or the peer resets the stream. The peer's first stop request reaches `Handler.OnStopSending` once. [QUIC stream cancellation](https://www.rfc-editor.org/rfc/rfc9000.html#section-3.5)

## ACKs, paths and connection IDs

`SetACKDelayExponents(local, peer)` applies the two negotiated ACK scales independently. Both default to three. Install the peer's `max_ack_delay` in milliseconds with `SetPeerMaxACKDelay`. The default is 25 ms. The first RTT sample uses the full elapsed time. For later 1-RTT samples, a client awaiting HANDSHAKE_DONE uses the peer's reported delay. After handshake confirmation, both roles cap that delay at the peer's maximum. The estimator subtracts the delay only when the adjusted sample would be at least the minimum RTT observed on the path. [RTT estimation](https://www.rfc-editor.org/rfc/rfc9002.html#section-5.3)

`SetLocalActiveCIDLimit` configures the advertised limit, from two through eight. A plain path challenge validates reachability. To switch the active path, call `Migration.BeginProbe` on the connection's migration controller and pass its challenge to `Conn.SendPathChallenge`. The owner routes the probe and its response on the candidate path. A matching response switches RTT and congestion accounting. [Path migration](https://www.rfc-editor.org/rfc/rfc9000.html#section-9.4) · [Loss detection](https://www.rfc-editor.org/rfc/rfc9002.html#section-6.1.2)

The parameter constructor installs an ACK manager for Application packets on path zero with the local `max_ack_delay`, including on single-path connections. The advertised delay applies until an accepted ACK_FREQUENCY request changes the policy. When both endpoints advertise draft-21 `initial_max_path_id`, the parameter constructor also installs a path manager. Set `HasInitialMaxPathID` to advertise zero. With the symmetric constructor, install `c.PathMgr = zqic.NewPathManager(c.Congestion)` before mixed path-zero sends. The packet owner checks extension eligibility and associates each authenticated packet with its receiving path. Call `OnPathPacketReceived` with that path ID. ACK generation, duplicate detection, flight and loss are per number space. PATH_ACK can name a different path from its carrier. After PATHS_BLOCKED, `PathIDLimits` and path admission use the previous local grant until the helper writes MAX_PATH_ID into a numbered packet.

`TickPath(id, now)` numbers plaintext output on the selected path. `Tick(now)` selects path zero. Before validation, an open path can carry a PATH_RESPONSE to a challenge received on that path, subject to congestion and packet-tracking capacity. Other frames stay queued. The packet owner enforces the amplification limit and pads the resulting datagram. For independently built packets, `Path.RecordSent` records their number, size and send time. `PathMgr.Remove` refuses to detach a connection-owned path. Removing an idle, non-active standalone path retires its ID and stops sends through its old handle. An abandoned path stops ordinary sends immediately. Use the surviving `PathMgr.Active().PathID` for scheduled output, including the reciprocal PATH_ABANDON. The owner can still deliver delayed packets during the three-PTO retirement interval. Unsettled reliable information can move to another path. The retired ID stays unavailable. If the only open path closes, drive the pending CONNECTION_CLOSE on that path. Protecting multipath 1-RTT output requires the draft's path-qualified nonce construction at the packet host. [Multipath packet spaces](https://www.ietf.org/archive/id/draft-ietf-quic-multipath-21.html#section-2.3) · [Path closure](https://www.ietf.org/archive/id/draft-ietf-quic-multipath-21.html#section-3.4)

To advertise replacement local CIDs, assign a `CIDIssuer` to `Conn.CIDGen`. The built-in generators use the owner's cryptographic random source. A replacement keeps its sequence, CID and reset token across retransmission. `Scheduler.Reset` preserves admitted reliable resets, their queued prefix, pending path responses and CID issuance. [Connection ID issuance](https://www.rfc-editor.org/rfc/rfc9000.html#section-5.1.1)

### Choosing a sending path

On a `Conn` with negotiated multipath, the owner can choose where to build the next plaintext packet. `MinRTTScheduler` prefers the smallest positive smoothed RTT. Ties go to the lowest path ID, which also wins when all RTTs are unmeasured. A zero-value `RoundRobinScheduler` starts at the lowest eligible ID and visits eligible IDs in ascending order, wrapping after the highest. Keep one round-robin scheduler per connection. Reordering the candidates or removing the previous choice preserves the rotation. [Multipath scheduling](https://www.ietf.org/archive/id/draft-ietf-quic-multipath-21.html#section-5.5)

Allocate a slice with capacity `c.PathMgr.Len()` and reuse it with `paths = c.PathMgr.AppendValidatedPaths(paths[:0])`. The path handles reflect their current validation and availability. Both policies return `nil` when no candidate is eligible, and round-robin keeps its place. When `p := policy.SelectPath(paths)` returns a path, `c.TickPath(p.PathID, now)` checks that path's sending allowance and returns the plaintext and packet number if it builds a packet.

On the connection owner, `window, rtt := c.PathMgr.CongestionStats()` reads the total congestion window in bytes and the lowest measured smoothed RTT across those same eligible paths. Standby paths drop out of both figures. An RTT of zero means none of the eligible paths has a positive sample. Use the selected path's own window when deciding what it can send. [Path manager](path.go)

Before a path's first ACK-based RTT sample, `Path.SmoothedRTT` reports the most recent positive validation time and `Path.MinRTT` reports the shortest. Once the path has an ACK sample, both methods read its recovery estimator. Revalidating the same route preserves those measurements. When migration replaces the route for path zero, its RTT estimate starts fresh. [RTT estimation](https://www.rfc-editor.org/rfc/rfc9002.html#section-5) · [Path migration](https://www.rfc-editor.org/rfc/rfc9000.html#section-9.4)

`alpha, ok := c.PathMgr.OLIAAdjustment(pathID)` reads the signed OLIA coefficient for one eligible path. A single path or equal positive windows give zero. With unequal windows, every eligible path also needs a positive smoothed RTT. An absent path or a missing required measurement gives `ok == false`. Each controller sets its own window. [Path adjustment](olia.go)

Each path counts bytes when an ACK settles an outstanding packet. A new loss recovery period starts the next interval. OLIA scores each path by squaring the larger of its current and previous interval counts and dividing by smoothed RTT. For two paths with equal RTT, if the narrower window delivers more bytes by this measure, its coefficient is +½ and the wider window's is −½. [OLIA path sets and coefficient](https://datatracker.ietf.org/doc/html/draft-khalili-mptcp-congestion-control-05#section-2)

If a full congestion window holds up a queued data packet, omit that path from the caller's slice for this turn and try the next candidate. Try each path at most once per turn. Refresh the slice on the next send opportunity so that a path can carry data again as soon as its window opens. ACK-only packets can still use a path with a full window.

### Local ACK history

Each packet number space retains up to 32 ranges. A packet that joins or extends a range still fits when all 32 slots are in use. If a new range displaces the lowest one, the receiver ignores all subsequent packets through the end of the discarded range. A packet too far below a full history to fit can be accepted later if the gap closes. [Limiting ACK ranges](https://www.rfc-editor.org/rfc/rfc9000.html#section-13.2.3)

The first pending ack-eliciting packet starts the ACK timer. The largest packet in the report determines ACK Delay, even if it elicited no ACK itself. A duplicate changes neither time. [Measuring ACK Delay](https://www.rfc-editor.org/rfc/rfc9000.html#section-13.2.5)

### Peer ACK ranges

`ParseFrame` accepts every complete set of range pairs that fits in the packet. Use `for r := range f.RawAckRanges` to inspect the raw pairs while the packet buffer is available. `f.ParsedFrameChecked()` resolves them into descending packet-number intervals and rejects any interval that would extend below zero. Its resolved ranges can outlive the packet. `ParseAckFrame(f.Data, ecn)` also returns owned intervals. [ACK ranges](https://www.rfc-editor.org/rfc/rfc9000.html#section-19.3.1)

For an allocation-free receive loop, call `f.ParsedFrameWithAckStorage(scratch)`. Up to 32 ranges fit in the result itself. For a larger ACK, provide capacity for `f.NumAckRanges()` intervals and keep that storage until the connection has consumed the frame. With insufficient capacity the method allocates the result. After dispatch, the larger ACK's `Ranges` slice can supply scratch for the next packet. `RangesView()` returns all resolved intervals. `Scheduler.EnqueueACK` takes its own copy of the ranges and ECN counters.

## Congestion feedback

NewReno grows its window for acknowledged bytes from a flight that filled the window or left less than one maximum datagram free. In congestion avoidance, acknowledging one window of eligible bytes earns one datagram of growth. [RFC 9002 §7.8](https://www.rfc-editor.org/rfc/rfc9002.html#section-7.8)

A path configured with BBR uses the send record of the newest newly acknowledged packet to sample the total bytes delivered since that send. Multiple packets in one flight can contribute to the same round. `BBR.BtlBw` reports the highest delivery rate measured in the current and previous nine packet-timed rounds. An ACK that starts a round expires the oldest round even when it supplies no rate sample. [BBR delivery sampling](https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-07.html#section-4.1) · [Ten-round bandwidth filter](https://datatracker.ietf.org/doc/html/draft-cardwell-iccrg-bbr-congestion-control-00#section-4.1.1.2)

When BBR probes minimum RTT, it caps the window at four maximum-size datagrams. The first ACK that leaves at most 4,800 bytes in flight starts a 200 ms interval. The probe ends on the first ACK at or after the deadline once the peer has acknowledged a packet sent after the drain. Either condition can arrive first. A standalone caller reporting a shared send timestamp can establish the round when every candidate send followed the drain. A delivery-rate sample also requires their delivery snapshots to agree. All sends at one clock reading use at most one of the 256 history entries. [BBR controller](bbr.go) · [Minimum-RTT probing](https://github.com/torvalds/linux/blob/v6.18/net/ipv4/tcp_bbr.c#L850-L905)

## Closing and draining

A local transport error or a call to the attached scheduler's `EnqueueConnectionClose` enters `ConnClosing`. The connection discards pending application output and calls `OnConnectionClose` once with the original reason. It copies a reason that fits its maximum plaintext packet. An oversized reason leaves the wire reason empty so the error code can still reach the peer. Drive `Tick` to construct the close frame. A short output budget leaves it pending, including across an optional scheduler reset.

When an `ApplicationFlight` enters `ConnClosing` or `ConnDraining`, its linked `HandshakeFlight` retires ordinary output before `OnConnectionClose` runs. Inside the callback, both flights expose the same retirement deadline. Abandon an ineligible draft. If the host already accepted it, report the physical send result once.

When an authenticated frame causes a transport error, the close reply names that frame's decoded type, even if the handler prepares the reply immediately. A packet-level error or an incomplete frame type uses zero. [CONNECTION_CLOSE fields](https://www.rfc-editor.org/rfc/rfc9000.html#section-19.19)

An accepted peer transport or application close enters `ConnDraining` and cancels any pending local close. This also applies when the owner supplies authenticated frames directly to a newly constructed helper. Both the connection and its attached scheduler then produce zero bytes. A crossed or duplicate close preserves the first callback. Service the closing or draining interval in the owner and apply `EventDrainComplete` when it expires. Host attempts retain their storage until physical release. [RFC 9000 §10.2](https://www.rfc-editor.org/rfc/rfc9000.html#section-10.2)

## Owner deadlines

After processing input or building output, call `at, armed := c.NextDeadline(now)`. Use the same monotonic clock for receipt, this query and packet construction. Drive queued output before parking on the timer. When armed, schedule service at `at`. A result equal to `now` means work is due. The query covers Application-space ACKs, time-threshold loss and path retirement across the connection. It is safe to query repeatedly.

For example, with a local `max_ack_delay` of 7 ms, one incoming DATAGRAM can leave the connection quiet until 7 ms after receipt. Call `c.Tick(at)` then and it can build the ACK without another packet arriving. If another DATAGRAM first reaches the default two-packet ACK threshold, querying again returns the current time. [RFC 9000 §13.2.1](https://www.rfc-editor.org/rfc/rfc9000.html#section-13.2.1) · [RFC 9221 §5.2](https://www.rfc-editor.org/rfc/rfc9221.html#section-5.2)

Use a validated sending path and enough plaintext capacity for the ACK. If the host is blocked, wait for writable capacity and use `c.LossDeadline()` to arm any independent loss or retirement. `c.TickPathWithLimit(pathID, now, 0)` services those timers while retaining pending ACKs in surviving spaces. On retry the helper uses the current ACK policy, ranges and measured delay. When multiple ACKs are eligible, it writes those that fit in order of their maximum-delay expiries and rotates among paths with equal expiries. On the protected path, `ApplicationFlight` services PTO, idle expiry and closing.

With a finite idle timeout and no bytes in flight, `ApplicationFlight.NextDeadline` can schedule a blocked writer's next report halfway to idle expiry. New input can restart the clock. The urex service drives this timer even when the application has no further writes. [Blocked senders](https://www.rfc-editor.org/rfc/rfc9000.html#section-4.1)

A due ordinary ACK supersedes a report queued by `c.ScheduleACK` when `Conn` writes the current ACK. If only the queued report fits, `TickPathWithLimit` can return it and the current ACK stays due.

## Unreliable DATAGRAMs

Pass `MaxDatagramFrameSize` in each endpoint's parameters to `NewConnWithParams`. The peer's value permits sends. The local value permits receives. Each limit includes the frame type, optional Length field and payload. A zero or omitted value disables that direction. `NewConn` leaves both directions disabled. Reliable streams can operate independently. [RFC 9221 §3](https://www.rfc-editor.org/rfc/rfc9221.html#section-3)

`c.MaxDatagramPayload()` reports the largest send that fits the peer grant and a fresh plaintext helper packet. A one-byte grant returns `(0, true)` and permits an empty payload. `c.QueueDatagram(p)` copies a complete payload into one of eight slots. The owner can reuse `p` immediately on success. [Runnable DATAGRAM example](example_test.go)

| Queue result | Caller action |
|---|---|
| `nil` | Drive packet output. |
| `zqic.ErrDatagramUnsupported` | Use the application's fallback for this direction. |
| `zqic.ErrDatagramTooLarge` | Choose a smaller application payload. |
| `iox.ErrWouldBlock` | Drive packet output to free a slot, then retry the whole payload. On urex, [retry on an application event or timer](agents/host/retries.md#choose-the-write-path) or send a newer sample. No callback signals a free slot. |
| `zqic.ErrInvalidTransition` | Stop enqueueing on this connection. |

`c.Scheduler.EnqueueDatagram(p)` reports admission to the connection queue as a Boolean. A standalone `Scheduler` borrows its payload until `BuildPacket` consumes the entry or `Reset` clears it. When the builder reaches a standalone DATAGRAM that does not fit, it drops that entry. [Standalone scheduler example](example_test.go)

For a specific path, reserve the QUIC header and authentication tag from the available UDP payload size. Pass the remaining plaintext bytes to `c.TickPathWithLimit(pathID, now, maxPayload)`. The limit covers every coalesced frame. A DATAGRAM that fits only without its Length field ends the packet. Put any required QUIC padding before that frame. A payload that cannot fit stays queued while smaller updates can use the available space. `Scheduler.Reset` discards unsent DATAGRAMs. Network loss leaves them out of retransmission. [DATAGRAM wire forms and congestion](https://www.rfc-editor.org/rfc/rfc9221.html#section-4)

On receive, `ParseFrame` and `Frame.ParsedFrame` preserve the actual encoded header width. An independent decoder that supplies `ParsedFrame` directly sets `DatagramHeaderLen` when it accepts a longer encoding. `OnDatagram` borrows one complete payload for the callback. A frame exceeding the local limit closes the connection with `PROTOCOL_VIOLATION` before delivery. [Receive limit](https://www.rfc-editor.org/rfc/rfc9221.html#section-3)
