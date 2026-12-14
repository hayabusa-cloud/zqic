# Packet protection

`PacketKeys` provides QUIC v1 AES-GCM payload protection and AES header protection using Go's standard cryptographic primitives. It supports TLS suite IDs `0x1301` (AES-128-GCM/SHA-256) and `0x1302` (AES-256-GCM/SHA-384). The urex service installs the keys as it drives the handshake. [Opening a connection](transport.md#opening-a-connection)

When driving packet protection directly, create Initial client and server write keys with `InitialPacketKeys(dcid)`. For later encryption levels, pass the TLS traffic secret and negotiated suite to `NewPacketKeys(secret, suite)`. Constructors allocate. Each key owner serializes packet operations. Initial secrets are publicly derivable and do not authenticate a peer.

Keep a single owner for each secret and its nonce and usage budget. For application traffic, use the same `ApplicationKeys` owner throughout the connection.

## 1-RTT key updates

Call `NewApplicationKeys(readSecret, writeSecret, suite)` with the peer's and the local endpoint's initial TLS application traffic secrets, in that order. The owner starts with an empty Application Data packet-number space. Its `Seal` sets the short header's Key Phase and requires increasing packet numbers across updates. Its `OpenTo` reconstructs the packet number and selects the receive key. Both directions retain their original header-protection key. Setup and authenticated key changes allocate. Ordinary packet operations use the caller's buffers. [RFC 9001 §6.1](https://www.rfc-editor.org/rfc/rfc9001.html#section-6.1)

Supply the handshake-confirmed observation to `InitiateUpdate(confirmed, now)`. In the initial generation, handshake confirmation permits a local update. After a peer packet authenticates with an updated key, the next outgoing packet uses the matching write generation. Pass a packet number from a validated 1-RTT ACK to `Acknowledge(pn, now, pto)` after recovery establishes that the packet was sent. For an updated generation this returns the earliest time for the next local update. The owner waits for a peer packet from that generation and three PTOs from the first qualifying ACK. An early call returns `iox.ErrWouldBlock`. [RFC 9001 §§6.1–6.5](https://www.rfc-editor.org/rfc/rfc9001.html#section-6.1)

A local update keeps the previous read key until a packet in the new generation authenticates. At that first arrival a three-PTO retirement timer starts. Call `RetirePrevious(now)` to get the deadline and service it while idle. Supply the current probe timeout and monotonic owner time. Incoming packets also service the timer. After another update only the immediately preceding receive key remains eligible.

If a host refused a sealed packet, check `InWritePhase(pn)` before publishing that ciphertext. A retired write generation requires a fresh packet number and new ciphertext for any information still owed. Keep the original storage until its host attempt releases it. The phase check applies to a packet the owner actually sealed. Recovery still owns the evidence for sends and ACKs.

`OpenTo` returns no payload on failure. An authenticated number-order violation returns `ErrKeyUpdate` and calls for a connection close with `KeyUpdateError`. The owner counts failed authentications across all its 1-RTT keys. The endpoint must also count failures at the other encryption levels toward the connection-wide limit. Filter duplicate numbers before dispatching authenticated frames. [RFC 9001 §§6.4–6.7](https://www.rfc-editor.org/rfc/rfc9001.html#section-6.4)

## Version negotiation

The opening flight uses QUIC v1. After routing known connections, a server can pass an unknown connection's entire UDP datagram to `zqic.WriteVersionNegotiation(dst, datagram)` before creating a flight. Send a nonempty reply on the receiving path. An unsupported version needs a datagram of at least 1,200 bytes. The reply reflects both connection IDs, advertises v1, and fits in 525 bytes even when both IDs are 255 bytes long. A v1 datagram continues through normal admission. [QUIC version negotiation](https://www.rfc-editor.org/rfc/rfc9000.html#section-6)

On the client's opening path, pass a complete long-header datagram with version zero to `flight.ReceiveVersionNegotiation` before interpreting packet-type bits. A matching reply that omits v1 ends the attempt with `ErrNoCompatibleVersion`. When the first Initial still has an outstanding UDP send, report the target result to `Release`. A full send settles the refusal. A proven zero permits another publication of the same ciphertext. The input buffer can be reused as soon as the receive call returns. An accepted Retry or protected peer packet ends version negotiation for that attempt.

With default opening parameters, the client offers v1 in Version Information. To offer it with explicit `OpeningConfig.Params`, set `ChosenVersion` to `zqic.Version1` and include v1 in `CompatibleVersions`. A zero `ChosenVersion` omits the parameter. The server replies with its configured Version Information only when the client offered the parameter. Its `CompatibleVersions` list describes the server's fully deployed versions and can be empty. [Version Information](https://www.rfc-editor.org/rfc/rfc9368.html#section-3)

When driving TLS separately, pass the parameters actually exchanged to `NewApplicationFlight` after peer validation. A conflicting authenticated choice returns a local `TransportCloseError` with code `VersionNegotiationError`. Give that code to the opening flight's `CloseTransport` to send the protected error. [Authenticated version checks](https://www.rfc-editor.org/rfc/rfc9368.html#section-4)

## Retry packets

Create `NewRetryIntegrity(version, scratch)` once for a serial packet owner. `Write` emits the entire Retry packet into the supplied destination. `Verify` checks the packet against the client's original destination CID and source CID. On success the returned header borrows the packet's CID and token bytes. The scratch length must cover one length byte, the original destination CID, and the wire packet up to the start of its 16-byte tag. Keep scratch disjoint from the packet and output. Both operations report `io.ErrShortBuffer` when their workspace is too small. [RFC 9001 §5.8](https://www.rfc-editor.org/rfc/rfc9001.html#section-5.8)

A client can process one Retry before it processes a server Initial. It retains its source CID, uses the Retry source CID to derive fresh Initial keys, copies the token into subsequent Initials, and continues the packet numbers it has already assigned. Check the server's authenticated transport parameters with `TransportParams.ValidatePeer`. Retry keys are public. Server identity comes from the TLS handshake. [RFC 9000 §17.2.5](https://www.rfc-editor.org/rfc/rfc9000.html#section-17.2.5)

Pass the complete Retry packet from the opening path to `flight.ReceiveRetry(packet, integrity)`. A non-nil read key means the flight accepted it. Install that key for server Initials and save the returned Retry source CID for `ValidatePeer`, including a present zero-length CID. The flight retains the original TLS bytes, so the owner can resume `Prepare` without writing the ClientHello again. The first server Initial can supply a different CID for subsequent sends. The saved Retry CID still belongs to the authenticated parameter check.

A pending UDP send keeps its original buffer. Report its target result once. Abandon an unpublished or returned draft when it becomes ineligible. A full send of an old Initial retires its target without charging the replacement flight. An ACK covering only old, sent packets leaves the replacement probe timer alone. An ambiguous send result ends an active opening. In the 1,200-byte profile, `ErrDatagramTooLarge` identifies a token and header that leave too little room for a due CRYPTO byte. [Retry recovery](https://www.rfc-editor.org/rfc/rfc9002.html#section-6.3)

### Server Retry

Use one `RetryListener` per issuing owner. Route known destination CIDs to their connections first. On an unknown, tokenless v1 Initial, call `Issue` with the whole UDP datagram, the receiving path and a fresh Retry source CID. Send the returned bytes on that path. Issuing a challenge takes no per-client slot. The listener generates its private key at setup. Replacing the listener invalidates its tokens. [Address validation](https://www.rfc-editor.org/rfc/rfc9000.html#section-8.1.2)

When the token returns, have room to install a connection before calling `Accept`. Supply the same local and peer addresses, ports and interface, the source CID for the server's Initial, and scratch disjoint from the datagram. Success transfers the flight and its Initial read key. Route further Initials for the Retry destination CID to that flight. Feed its first CRYPTO bytes to TLS and continue at `datagram[opening.PacketLen:]`. This offset includes any packets skipped before the accepted Initial. The flight has counted the complete datagram. Set `OrigDestCID` and `RetrySourceCID` in the server's TLS transport parameters from the opening, including a present empty Retry CID when applicable.

Use nondecreasing owner time. The listener keeps each admitted token through expiry. With a full table, `iox.ErrWouldBlock` and `RetryAt` give the earliest time a slot can serve this token. If the token expires by then, `Accept` reports `ConnectionRefused`. An intact Initial with a recognized expired token yields `InvalidToken`. The listener silently discards unrecognized or incorrectly bound tokens. [Token lifetime and scope](https://www.rfc-editor.org/rfc/rfc9000.html#section-8.1.4)

On a local `TransportCloseError`, call `opening.WriteRefusal(dst, now)` to send the error to the client. Send the returned packet on the original path. You can reuse the receive buffer and keep the sealed bytes for a known-unsent UDP retry. A short buffer leaves the decision open. If the refusal needs a slot, the method returns `iox.ErrWouldBlock` and sets `opening.RetryAt`. You can also leave the error local and present a corrected Initial while the token is live. [Closing during the handshake](https://www.rfc-editor.org/rfc/rfc9000.html#section-10.2.3)

Admission and refusal share the first server packet number for this challenge. Supply a distinct Retry source CID for every new challenge and retain the original bytes to resend the same Retry. A nil packet with nil error means there is no reply to send. This can happen even to an unused older token once the listener's bounded history can no longer distinguish it from a previous response.

## Output ownership

When assembling plaintext with `PacketBuilder`, you can take the CRYPTO, STREAM or DATAGRAM payload or the CONNECTION_CLOSE reason from the packet buffer itself. The encoded frame contains the bytes supplied at entry even if its header occupies their former location. `EncodeH3Frame` and `EncodeWTDatagram` accept the same overlap.

Build the unprotected header, packet-number field and payload in caller-owned storage. Include the authentication tag in the encoded wire length, reserve 16 bytes of capacity for it, and pad enough for the header-protection sample. `Seal` writes the packet number, encrypts the payload and masks the header. The returned ciphertext must remain immutable until the host releases it.

Packet numbers must increase for each key object. Retrying a known-unsent packet uses its immutable ciphertext while its key, path and packet-number space still allow publication. Key exhaustion returns `ErrKeyLimit` and requires retirement of that key.

For plaintext returned by a tick and bytes the connection retains after a write, see [connection output and recovery](transport.md#output-ownership).

## Input ownership

`OpenTo(dst, packet, pnOffset, largestPN)` accepts immutable borrowed input. Provide destination length of at least `len(packet)-16`; the unprotected header occupies its prefix, and the returned payload borrows its tail. Only the header is copied before the standard AEAD decrypts into the destination. `Open` is the in-place variant for owned input. On failure, discard the destination contents. Source and destination must be disjoint or start at the same address; exact aliasing decrypts in place and changes the source.

`ErrReservedBits` reports a reserved-bit violation only after successful AEAD authentication. Malformed or unauthenticated packets do not produce that outcome.

Call `h, packet, err := zqic.ParseProtectedPacket(datagram, shortDCIDLen)` on the remaining bytes of one UDP datagram. On success, advance with `datagram = datagram[len(packet):]`. The returned packet and header fields borrow only their respective byte ranges. A v1 or v2 Initial, 0-RTT or Handshake packet ends at its declared Length. A short header uses the remaining datagram. A framing error leaves no packet to consume. Use `ParseLongHeader` when only the header bytes are available, and use `RetryIntegrity.Verify` for a Retry. [Coalesced packets](https://www.rfc-editor.org/rfc/rfc9000.html#section-12.2)

Select the receive keys for the connection and encryption level. For v1, call `keys.OpenTo(dst, packet, h.PacketNumOff, largestPN)` with the largest authenticated packet number in its space, initially `-1`. If the keys are unavailable or AEAD authentication fails, try the next packet. An authenticated protocol violation still goes to the connection owner. Header protection masks the packet-number length until opening. Check the destination CID, role, key phase, replay and allowed frames before dispatch. Keep each `PacketKeys` value with one owner and serialize its operations without copying it. Go gives no erasure guarantee for expanded cipher state.

Pass the remaining plaintext of one packet to `ParseFrame` and advance by the returned byte count. A borrowed field ends at its own length, so appending to a connection ID, for example, preserves the reset token that follows it. Copy a field before reusing the packet buffer if you need it later. A short frame at the end of an authenticated packet is a frame encoding error. [QUIC frames](https://www.rfc-editor.org/rfc/rfc9000.html#section-12.4) · [Transport errors](https://www.rfc-editor.org/rfc/rfc9000.html#section-20)

## Transport parameters

`ParseTransportParams` validates wire shape and returns owned CID/version copies. Nil CIDs mean absent parameters; non-nil empty CIDs preserve zero-length IDs. After TLS authenticates the parameter block, `ValidatePeer` checks peer role and the connection IDs observed during establishment. Version-negotiation transcript validation and application authorization remain with the owner. The pinned ACK Frequency draft 14 parameter uses microseconds independently of the ACK encoding exponent. A parsed present-zero `min_ack_delay` survives re-encoding; zero in newly constructed parameters remains omitted.

When an external TLS handshake advertises a server preferred address, `MarshalTransportParams` preserves both parsed IP addresses and ports, the connection ID and its reset token. You can reuse the input buffer as soon as `ParseTransportParams` returns. [Preferred address wire format](https://www.rfc-editor.org/rfc/rfc9000.html#section-18.2)

Pass the server's parameters to `NewApplicationFlight` as `Local` on the server and `Peer` on the client. The handshake issues the initial server connection ID as sequence 0 and the preferred ID as sequence 1 with its reset token. Both IDs count toward the client's active ID limit. On the server, `Adopt` registers every still-active ID on the validated path. The next successful `IssueCID` returns sequence 2. On the client, `flight.SetPeerCID` selects the ID from `peer.PreferredAddressCID()` on that same path. [Connection ID issuance](https://www.rfc-editor.org/rfc/rfc9000.html#section-5.1.1)

## Integration boundary

For a new connection, pass a prepared opening to `Service.Dial` or `Service.Accept`. On the urex owner, the service feeds CRYPTO data to TLS, installs the resulting read and write keys and protects outgoing packets. [Opening a connection](transport.md#opening-a-connection)

On Linux the root `Service` uses urex's addressed `Datagrams` host. It seals directly into a writable host draft and opens received ciphertext into service-owned scratch. Once the target releases, an exact full send commits the packet. A zero-byte `EAGAIN` or `EINTR` permits an eligible retry of the sealed bytes. An ambiguous or short send fails a flight that can still transmit. A completion after peer close or reset preserves the draining deadline. The original target owns its buffer through cancellation and route retirement. [Running on urex](transport.md#running-on-urex)

To transfer an externally authenticated `ApplicationFlight`, retire its opening packet spaces, settle the last host send and stop reading on the old owner. Bind an owned descriptor for the same UDP socket and pass the validated path and flight to `Service.Adopt`. Existing stream writers keep their offsets through the handoff. [Adopting an established connection](transport.md#adopting-an-established-connection)

The receiver recognizes a stateless reset from a peer address where it used the corresponding active connection ID. If a matching token arrives during the first send to that address, the receiver waits for the host result. A full send establishes use. A matching reset enters silent draining and exposes `ErrStatelessReset`. When connections share a peer address, the token identifies which connection drains, even if the header names another one. An external owner can supply prior send evidence for its initial peer ID through `ApplicationConfig.PeerCIDUsed`. Route complete datagrams through the service or supply the receiving path to `Endpoint.OpenPacket`. [RFC 9000 §10.3.1](https://www.rfc-editor.org/rfc/rfc9000.html#section-10.3.1)

## Sending handshake packets

Create a `HandshakeFlight` for one addressed path and install its directional write keys. A client's first Initial has an empty token. After Retry, every client Initial carries the copied token. Give each TLS level its own CRYPTO bytes with `WriteCrypto`. A short write admits the returned prefix. On ingress, count an eligible UDP datagram once with `RecordReceived`, delimit and authenticate each packet, then pass its space, packet number, plaintext and observation time to `Receive`. `ReadCrypto` supplies contiguous bytes for that level's TLS input. The owner checks the addressed path, CIDs and minimum Initial datagram size.

Fragments within each CRYPTO receive window may arrive in any order. A nil result from `ReadCrypto` can mean a gap. TLS decides when the level ends. With `Service.Dial` or `Service.Accept`, each opening level can buffer at least 4 KiB even with a smaller send window. When TLS moves on, the service rejects bytes past the end, including bytes buffered beyond a gap. While the old keys remain live, a matching retransmission can still be acknowledged. [CRYPTO buffering](https://www.rfc-editor.org/rfc/rfc9000.html#section-7.5) · [TLS input levels](https://www.rfc-editor.org/rfc/rfc9001.html#section-4.1.3)

1. Give `Prepare` a writable host draft. It can seal one packet from each space into the same datagram. Use the returned length and keep those bytes immutable.
2. Check `Eligible` on the current owner turn. A refused submission preserves the draft and handle. On a later turn use `EligibleAt(now)` to service the clock before trying again. After the host accepts the draft, call `Published` with the host's publication time estimate.
3. Wait for the actual target to release. Report its outcome and byte count with `Release`. A full send charges the protected bytes. If a confirmed zero-byte result returns a fresh handle, check its eligibility again before retrying the same ciphertext. `Abandon` frees an unsent reservation and burns the sealed packet numbers. A draining or closed connection yields no retry. Return physical storage through the host for every outcome.

After `Release`, drain `ReadCrypto` in both opening spaces before preparing more output or parking. A send result can make TLS bytes readable even if no further packet arrives. A padded Initial larger than 1,200 bytes can also take this path. The flight retains its complete deferred suffix when the input buffer returns to the host.

The client retires Initial when the host confirms a full send containing its first Handshake packet. An Initial packet received while that send is pending waits for the result. A full send discards the waiting packet. A confirmed zero-byte send allows the client to process it at its original receive time. The server retires Initial when it successfully processes its first Handshake packet, including when processing resumes after a pending send. After `Receive` or `Release`, use `SpaceDiscarded` to release the matching read key held by the opening owner. Every published host buffer still needs its target result and return. [Discarding Initial keys](https://www.rfc-editor.org/rfc/rfc9001.html#section-4.9.1)

The Initial and Handshake spaces each admit ordinary CRYPTO or padding while fewer than 256 packets are in flight in that space. A current probe timeout can authorize an extra packet. If peer feedback retires the timeout while a coalesced datagram waits for the host, `EligibleAt` requires ordinary room in the probe's space before submission. An unpadded ACK can still leave a full space. [Coalesced packets](https://www.rfc-editor.org/rfc/rfc9000.html#section-12.2) · [Sending probe packets](https://www.rfc-editor.org/rfc/rfc9002.html#section-7.5)

When pacing delays queued CRYPTO, `NextDeadline()` gives the next time to try. A coalesced Initial and Handshake datagram uses one send interval. A client Initial carrying an ACK still needs a datagram of at least 1,200 bytes. Required padding counts toward pacing. A due Handshake ACK can travel alone while that Initial waits. [Pacing protected output](transport.md#established-connections)

An early ACK can arrive while a target is unresolved. The receiver copies the suffix starting at that ACK, releases the ingress buffer, and resumes the suffix at its original receive time after target settlement. Further packets arriving during the wait are dropped. Packet ACKs release covered CRYPTO bytes independently of the host loan. A probe can carry the same bytes under a fresh number. Call `Service` at `NextDeadline` and after a host wake. Discard each space when the TLS and transport rules permit it. [Loss and probe timers](https://www.rfc-editor.org/rfc/rfc9002.html#section-6) · [CRYPTO frames](https://www.rfc-editor.org/rfc/rfc9000.html#section-19.6)

### Closing during the handshake

When TLS reports a fatal alert, call `flight.CloseTransport(zqic.TLSAlertCode(uint8(alert)), now)`. An authenticated frame error starts closing inside `Receive` and returns a local `TransportCloseError`. Keep driving `Prepare` and the deadline in both cases. The client uses Handshake protection when available and otherwise pads its Initial to 1,200 bytes. A server with both write keys can send a close at both levels within its address budget. A received transport close returns a remote `TransportCloseError` and puts the flight in `ConnDraining`. [TLS alerts](https://www.rfc-editor.org/rfc/rfc9001.html#section-4.8) · [Closing before confirmation](https://www.rfc-editor.org/rfc/rfc9000.html#section-10.2.3)

Release each outstanding host target, including a send published before the failure. Abandon an older unpublished draft when it becomes ineligible. During closing, a fresh authenticated peer packet can request another reply once per probe timeout. A full send settles the levels it covered at publication. A later request survives that result. The original three-PTO deadline ends both closing and draining.

## Checks

From this directory, using Go 1.27 or later:

```sh
GOWORK=off go test -timeout 120s .
GOWORK=off go test -timeout 120s -race .
GOWORK=off go test -timeout 120s -run '^Test(PacketProtection|ApplicationKeys)' .
GOWORK=off go test -timeout 120s -run '^$' -fuzz '^FuzzPacketIngress$' -fuzztime=10s .
```

The known-answer tests use [RFC 9001 Appendix A](https://www.rfc-editor.org/rfc/rfc9001.html#appendix-A). Role and CID checks follow [RFC 9000 sections 7.3 and 18](https://www.rfc-editor.org/rfc/rfc9000.html#section-7.3); version-information shape follows [RFC 9368](https://www.rfc-editor.org/rfc/rfc9368.html#section-3).

## Owner deadlines

[Driving the connection timer](transport.md#owner-deadlines)

## Unreliable DATAGRAMs

[Sending and receiving DATAGRAMs](transport.md#unreliable-datagrams)

## HTTP/3 exchanges

[Requests, pushes and priorities](http3.md)
