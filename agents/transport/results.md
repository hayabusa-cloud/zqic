# Operation results and lifetimes

Read the result of a call together with its data. A parser returns a value, a consumed length and an error. A sender may report admission while delivery is still pending. `iox.ErrWouldBlock` tells the caller to wait for input or readiness. In stack APIs that return `iox.ErrMore`, another observation for the same operation is expected. A protocol error requires the action specified for the affected stream or connection. [Nonblocking results](../refs/nonblocking-outcomes.md)

Keep the lifetime of a connection, a stream direction, a packet-number space and a WebTransport session explicit. For example, receiving the last byte of an HTTP request can leave its response outstanding. A one-way stream can retire after its one direction settles.

An accepted HTTP/3 push owns its ordered request fields until completion or cancellation. Its slot can then serve a fresh ID. A late frame for the old ID preserves its recorded disposition. Graceful shutdown can finish when the last active request and push settle. [HTTP/3 exchanges](../../http3.md)
