# zqic

## Package role

Go callers import `code.hybscloud.com/zqic` on Go 1.27 or later. On Linux, `Service` opens QUIC v1 connections on one urex UDP socket using prepared TLS. The owner handles packet input, physical sends, deadlines and guarded writes. Callers with an independently authenticated flight can use `Adopt` after retiring its opening packet spaces and settling its last host send. [Running on urex](transport.md#running-on-urex) · [Module](go.mod)

| Working on | Start here |
| --- | --- |
| Packet boundaries, keys and buffer lifetimes | [Packet protection](protection.md) |
| Streams, DATAGRAM, paths and deadlines | [Driving a connection](transport.md) |
| Requests, pushes and priorities | [HTTP/3 exchanges](http3.md) |
| A change to the package | [Contributor guide](agents/INDEX.md), [source map](agents/source.md) and [package rules](rules/INDEX.md) |

## Caller contracts

- Keep the UDP datagram boundary, QUIC packet-number space and receiving path attached to incoming data. Only use a negotiated extension under its documented conditions.
- Return the operation's documented result, including `iox.ErrWouldBlock` when a caller needs more input or capacity. Keep reliable stream data pending across a short write. QUIC DATAGRAM has a separate best-effort policy.
- Consume or copy borrowed output before its owner reuses the storage. Packet construction, socket publication, buffer release and peer acknowledgment are separate events.

## Verification

Run these checks from the repository root.

```sh
GOWORK=off go test ./...
GOWORK=off go vet ./...
GOWORK=off go test -race ./...
```

The verification guide gives the Linux prerequisites and focused checks for packet input, guarded writes and path selection. [Verification](agents/verification.md)
