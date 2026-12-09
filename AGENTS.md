# zqic

## Package role

Import `code.hybscloud.com/zqic` on Go 1.27 or later. On Linux, bind a UDP socket to `Service`, call `PrepareOpening` for a client or server, then pass the preparation to `Service.Dial` or `Service.Accept`. The urex owner drives TLS, packet I/O, deadlines and guarded writes. In `OnEstablished`, use `ref.Flight()` to open streams or queue negotiated DATAGRAMs. [Running on urex](transport.md#running-on-urex) · [Module](go.mod)

| Working on | Start here |
| --- | --- |
| Taking over a connection authenticated elsewhere | [Service handoff](transport.md#adopting-an-established-connection) |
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

The verification guide gives Linux host prerequisites and focused checks for TLS openings, packet input, guarded writes and path selection. [Verification](agents/verification.md)
