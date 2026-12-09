# Mapping a contract to Go

Find the function that owns the decision. `ParseFrame` decodes one frame. `RingBuffer.Insert` checks a range before it changes the buffer. `Conn.SendStream` admits application bytes. `Scheduler.BuildPacket` writes what fits in a supplied packet builder. Each function needs a test at the point where a caller can observe the result. [Go source map](../source.md)

The Linux `Service` receives addressed UDP datagrams from urex. Trace opening packets through `openingDatagram` and established traffic through `openDatagram`, keeping the local and peer addresses, receive time and buffer lifetime with the input. For a change visible on the wire, exercise zqic and its peer in opposite roles. [Native service](../../service_linux.go) · [Opening input](../../opening_input.go) · [Interoperability checks](../clients/interoperability.md)
