# Go and native stack dependencies

The root Linux service runs on the urex owner. A successful `Service.Append` queues one request. Its first write can accept a prefix and leave the suffix for a later owner turn. [Module manifest](../../go.mod) · [Guarded append](../../service_write_linux.go)

| Package | Role |
| --- | --- |
| `urex` | Addressed UDP, buffer loans, physical send results and owner deadlines. |
| `iox` | A stream write can return an accepted byte count together with `iox.ErrWouldBlock`. |
| `kont` | Expresses one attempt to write the remaining bytes into the stream ring. |
| `cove` | Checks the writer's current grant before each attempt, including retries. |
| `takt` | Runs that attempt on the owner. If the ring fills, the service keeps the request for a later turn. |
| `tempo` | Tracks the cumulative accepted count so the next attempt starts at the first unwritten byte. |
| `uring` | Submission and completion of Linux I/O. |
| `sock` and `iofd` | Identify the bound socket's address family and scope before handoff. |
| `zcall` | System calls below the socket and ring layers. |

If the grant is withdrawn after a partial write, the completion callback receives the accepted prefix length and `ErrAppendDenied`. Applications using [`sess`](retries.md#deliver-a-typed-result) supply the framing and advance the receiving role once the complete message arrives. A transport ACK alone gives the sender no evidence that the peer application processed those bytes. [Running on urex](../../transport.md#running-on-urex) · [Runtime responsibilities](../refs/runtime-boundary.md)
