# Transport terminology

| Term | Meaning in this package |
| --- | --- |
| Owner | The caller or component responsible for mutating a state or releasing storage. |
| Borrowed slice | A view into someone else's buffer. Its lifetime is set by the operation that returned it. |
| Read offset | The position of the next unread byte in a stream. |
| Gap | A range of bytes missing below the highest received offset. |
| Final size | The total byte length established by FIN or a valid reset. |
| Queued grant | A proposed increase in the amount of data, streams or paths this endpoint will accept. |
| Issued grant | The initial limit or a later grant in force. A plaintext tick issues the grant at packet construction. A protected flight issues it on confirmation of the full host send. |
| Packet-number space | The set within which packet numbers and acknowledgments are interpreted. Multipath Application packets also have a path identity. |
| Outstanding transmission | A numbered send whose feedback can still affect recovery or congestion accounting. |
| Host readiness | An opportunity to perform I/O reported by the runtime. |

For wire field and frame names, use their protocol spelling. [Protocol references](../refs/quic-wire.md)
