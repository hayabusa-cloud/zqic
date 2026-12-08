# Writing a caller example

Import `code.hybscloud.com/zqic` and use exported operations. Put the caller's
input, the call, the observed result and the next action close together. If the
operation has a borrowed result or can block, show what the caller must keep
and when it can safely retry.

Use a Go example test or provide a module-local command that runs the example.
An example of packet construction should show what the tick returns. A socket
example also needs the host that actually publishes and receives the datagram.
[Executable examples](../refs/go-executable-examples.md)
