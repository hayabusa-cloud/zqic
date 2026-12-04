# Packet protection

`PacketKeys` provides QUIC v1 AES-GCM payload protection and AES header protection using Go's standard cryptographic primitives. It supports TLS suite IDs `0x1301` (AES-128-GCM/SHA-256) and `0x1302` (AES-256-GCM/SHA-384).

Create Initial client/server write keys with `InitialPacketKeys(dcid)`, or use `NewPacketKeys(secret, suite)` with a traffic secret from an authenticated TLS provider. Constructors allocate; each key owner serializes packet operations. Initial secrets are publicly derivable and do not authenticate a peer.

Keep a single owner for each secret and its nonce and usage budget. For application traffic, use the same `ApplicationKeys` owner throughout the connection.

## 1-RTT key updates

Call `NewApplicationKeys(readSecret, writeSecret, suite)` with the peer's and the local endpoint's initial TLS application traffic secrets, in that order. The owner starts with an empty Application Data packet-number space. Its `Seal` sets the short header's Key Phase and requires increasing packet numbers across updates. Its `OpenTo` reconstructs the packet number and selects the receive key. Both directions retain their original header-protection key. Setup and authenticated key changes allocate. Ordinary packet operations use the caller's buffers. [RFC 9001 §6.1](https://www.rfc-editor.org/rfc/rfc9001.html#section-6.1)

Supply the handshake-confirmed observation to `InitiateUpdate(confirmed, now)`. In the initial generation, handshake confirmation permits a local update. After a peer packet authenticates with an updated key, the next outgoing packet uses the matching write generation. Pass a packet number from a validated 1-RTT ACK to `Acknowledge(pn, now, pto)` after recovery establishes that the packet was sent. For an updated generation this returns the earliest time for the next local update. The owner waits for a peer packet from that generation and three PTOs from the first qualifying ACK. An early call returns `iox.ErrWouldBlock`. [RFC 9001 §§6.1–6.5](https://www.rfc-editor.org/rfc/rfc9001.html#section-6.1)

A local update keeps the previous read key until a packet in the new generation authenticates. At that first arrival a three-PTO retirement timer starts. Call `RetirePrevious(now)` to get the deadline and service it while idle. Supply the current probe timeout and monotonic owner time. Incoming packets also service the timer. After another update only the immediately preceding receive key remains eligible.

If a host refused a sealed packet, check `InWritePhase(pn)` before publishing that ciphertext. A retired write generation requires a fresh packet number and new ciphertext for any information still owed. Keep the original storage until its host attempt releases it. The phase check applies to a packet the owner actually sealed. Recovery still owns the evidence for sends and ACKs.

`OpenTo` returns no payload on failure. An authenticated number-order violation returns `ErrKeyUpdate` and calls for a connection close with `KeyUpdateError`. The owner counts failed authentications across all its 1-RTT keys. The endpoint must also count failures at the other encryption levels toward the connection-wide limit. Filter duplicate numbers before dispatching authenticated frames. [RFC 9001 §§6.4–6.7](https://www.rfc-editor.org/rfc/rfc9001.html#section-6.4)

## Retry packets

Create `NewRetryIntegrity(version, scratch)` once for a serial packet owner. `Write` emits the entire Retry packet into the supplied destination. `Verify` checks the packet against the client's original destination CID and source CID. On success the returned header borrows the packet's CID and token bytes. The scratch length must cover one length byte, the original destination CID, and the wire packet up to the start of its 16-byte tag. Keep scratch disjoint from the packet and output. Both operations report `io.ErrShortBuffer` when their workspace is too small. [RFC 9001 §5.8](https://www.rfc-editor.org/rfc/rfc9001.html#section-5.8)

A client can process one Retry before it processes a server Initial. It retains its source CID, uses the Retry source CID to derive fresh Initial keys, copies the token into subsequent Initials, and continues the packet numbers it has already assigned. Check the server's authenticated transport parameters with `TransportParams.ValidatePeer`. Retry keys are public. Server identity comes from the TLS handshake. [RFC 9000 §17.2.5](https://www.rfc-editor.org/rfc/rfc9000.html#section-17.2.5)

## Output ownership

Build the unprotected header, packet-number field and payload in caller-owned storage. Include the authentication tag in the encoded wire length, reserve 16 bytes of capacity for it, and pad enough for the header-protection sample. `Seal` writes the packet number, encrypts the payload and masks the header. The returned ciphertext must remain immutable until the host releases it.

Packet numbers must increase for each key object. Retrying a known-unsent packet uses its immutable ciphertext while its key, path and packet-number space still allow publication. Key exhaustion returns `ErrKeyLimit` and requires retirement of that key.

## Input ownership

`OpenTo(dst, packet, pnOffset, largestPN)` accepts immutable borrowed input. Provide destination length of at least `len(packet)-16`; the unprotected header occupies its prefix, and the returned payload borrows its tail. Only the header is copied before the standard AEAD decrypts into the destination. `Open` is the in-place variant for owned input. On failure, discard the destination contents. Source and destination must be disjoint or start at the same address; exact aliasing decrypts in place and changes the source.

`ErrReservedBits` reports a reserved-bit violation only after successful AEAD authentication. Malformed or unauthenticated packets do not produce that outcome.

Call `h, packet, err := zqic.ParseProtectedPacket(datagram, shortDCIDLen)` on the remaining bytes of one UDP datagram. On success, advance with `datagram = datagram[len(packet):]`. The returned packet and header fields borrow only their respective byte ranges. A v1 or v2 Initial, 0-RTT or Handshake packet ends at its declared Length. A short header uses the remaining datagram. A framing error leaves no packet to consume. Use `ParseLongHeader` when only the header bytes are available, and use `RetryIntegrity.Verify` for a Retry. [Coalesced packets](https://www.rfc-editor.org/rfc/rfc9000.html#section-12.2)

Select the receive keys for the connection and encryption level. For v1, call `keys.OpenTo(dst, packet, h.PacketNumOff, largestPN)` with the largest authenticated packet number in its space, initially `-1`. If the keys are unavailable or AEAD authentication fails, try the next packet. An authenticated protocol violation still goes to the connection owner. Header protection masks the packet-number length until opening. Check the destination CID, role, key phase, replay and allowed frames before dispatch. Keep each `PacketKeys` value with one owner and serialize its operations without copying it. Go gives no erasure guarantee for expanded cipher state.

Pass the remaining plaintext of one packet to `ParseFrame` and advance by the returned byte count. A borrowed field ends at its own length, so appending to a connection ID, for example, preserves the reset token that follows it. Copy a field before reusing the packet buffer if you need it later. A short frame at the end of an authenticated packet is a frame encoding error. [QUIC frames](https://www.rfc-editor.org/rfc/rfc9000.html#section-12.4) · [Transport errors](https://www.rfc-editor.org/rfc/rfc9000.html#section-20)

## Transport parameters

`ParseTransportParams` validates wire shape and returns owned CID/version copies. Nil CIDs mean absent parameters; non-nil empty CIDs preserve zero-length IDs. After TLS authenticates the parameter block, `ValidatePeer` checks peer role and the connection IDs observed during establishment. Version-negotiation transcript validation and application authorization remain with the owner. The pinned ACK Frequency draft 14 parameter uses microseconds independently of the ACK encoding exponent. A parsed present-zero `min_ack_delay` survives re-encoding; zero in newly constructed parameters remains omitted.

## Checks

From this directory, using Go 1.27 or later:

```sh
GOWORK=off go test -timeout 120s .
GOWORK=off go test -timeout 120s -race .
GOWORK=off go test -timeout 120s -run '^Test(PacketProtection|ApplicationKeys)' .
GOWORK=off go test -timeout 120s -run '^$' -fuzz '^FuzzPacketIngress$' -fuzztime=10s .
```

The known-answer tests use [RFC 9001 Appendix A](https://www.rfc-editor.org/rfc/rfc9001.html#appendix-A). Role and CID checks follow [RFC 9000 sections 7.3 and 18](https://www.rfc-editor.org/rfc/rfc9000.html#section-7.3); version-information shape follows [RFC 9368](https://www.rfc-editor.org/rfc/rfc9368.html#section-3).
