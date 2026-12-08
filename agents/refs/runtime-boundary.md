# Runtime responsibilities

`Conn.OnPacketReceived` and `OnPathPacketReceived` accept decoded frames from the packet owner. `SendStream` admits application data. `Tick` and its path-specific variants build numbered plaintext. `Handler` receives connection, stream and DATAGRAM callbacks for either endpoint role. [Packet input](../../connection_input.go) · [Packet output](../../connection_output.go) · [Handler interface](../../handler.go)

The addressed UDP host preserves the local and peer addresses, receiving path, packet boundary and payload lifetime. It owns socket readiness and send completion. Recovery of reliable stream data stays with the transport. The owner retains sealed ciphertext across a temporary refusal to submit. [Packet host responsibilities](../host/INDEX.md)
