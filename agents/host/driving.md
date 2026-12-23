# Driving the connection

If you [run a service on urex](../skills/run-service.md), drive the runtime and let the service handle packet I/O. The steps below are for callers that own the packet host.

## Deliver input

Keep the whole UDP datagram with its local and peer addresses and observation time. Delimit coalesced packets, check the path and destination, and finish each input call before delivering another packet to that connection.

- During opening, check the minimum Initial datagram size. Pass the full eligible datagram size to `HandshakeFlight.RecordReceived` once, even if it carries several packets. Give [`HandshakeFlight.Receive`](../../protection.md#sending-handshake-packets) each authenticated Initial or Handshake payload with its space, packet number and observation time.
- For a short header on the original path, give `ApplicationFlight.OpenPacket` writable scratch, the packet and its packet-number offset. Use `ApplicationFlight.Receive` only for authenticated plaintext addressed to the local handshake CID on that path.
- On a [shared socket](../../transport.md#sharing-a-udp-socket), register established flights with `Endpoint.Adopt`. Pass the receiving path to `Endpoint.OpenPacket` and use the path returned by `Endpoint.Prepare` for output.

After input and again after `Release`, drain `ReadCrypto` in each live opening space before preparing more output or waiting. A send result can make deferred TLS bytes readable without another packet.

## Send a protected datagram

Give `Prepare` the full writable draft. Check `Eligible()` before submitting the immutable sealed prefix. Linked opening and application flights share one outstanding reservation. [Send handles](../../datagram_publication.go)

| Event | What the owner does |
| --- | --- |
| `Prepare` returns `iox.ErrWouldBlock` | This call produced no send. Check the draft size, outstanding work and next deadline. |
| The host temporarily refuses submission | Keep the preparation. Check `EligibleAt(now)` before retrying after a wait. Call `Abandon()` if the packet is obsolete or you give up the draft. |
| The host accepts an eligible packet | Immediately call `Published(at)` and retain the returned `DatagramAttempt` and storage through physical release, even after cancellation or route removal. |
| The host releases the target | Call `attempt.Release(outcome, written)` once. Use `DatagramSent` for a full send, `DatagramUnsent` for a confirmed zero and `DatagramIndeterminate` for a short or ambiguous send. |

Check both results of `retry, err := attempt.Release(outcome, written)`. A confirmed zero can return a fresh handle. If `retry != (zqic.PreparedDatagram{})`, keep the same bytes and path. Check `retry.EligibleAt(now)` before resubmitting or call `retry.Abandon()` to give up the draft. Return storage to the host when finished with it, including on error. [Protected output](../../transport.md#established-connections)

## Schedule the next turn

Try `Prepare` for queued output while the host has capacity. Stop on `iox.ErrWouldBlock`. New CRYPTO bytes can be ready to send even when no timer is due.

Use `HandshakeFlight.NextDeadline()` for a standalone opening. For an application flight, `ApplicationFlight.NextDeadline(now)` includes any linked handshake. Call `Service(now)` when due and try output again.

On a shared socket, `Endpoint.Service(now, writable)` returns the earliest remaining deadline. Pass `false` while waiting for host capacity. Call it again on capacity, input or a send result.

For [synchronous plaintext](../../transport.md#output-ownership), deliver decoded frames to `Conn.OnPathPacketReceived`. Reserve header, protection and padding space before passing the remaining budget to `TickPathWithLimit`. Construction commits the frames. Preserve the borrowed output before the next tick and handle publication and retries yourself. [Owner deadlines](retries.md#drive-packets-directly)

## Check send ownership

From the module root, check amplification credit, deferred input and pacing. Verify that a confirmed zero permits an exact retry, abandonment skips the old packet number and a peer close still allows the outstanding target to be released.

```sh
GOWORK=off go test -timeout=120s -count=1 -run '^Test(HandshakeDiscardAndAmplification|HandshakeCoalescedTarget|PacingOpeningProbe|PacingEndpointACKAndWritableWake)$' .
GOWORK=off go test -timeout=120s -count=1 -run '^Test(ApplicationRetryAndAbandon|DatagramReleaseAfterPeerClose|EndpointSerialSend)$' .
```
