# Executable Go examples

Run these commands from the module root with Go 1.27 or later. The portable examples and reader test use `code.hybscloud.com/zqic` without opening a socket.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^Example(Conn_QueueDatagram|Scheduler_EnqueueDatagram|RingBuffer_NextMessage)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestStreamReaderFramedReply$' .
```

- `ExampleConn_QueueDatagram` reuses its input after admission. A four-byte plaintext budget leaves the DATAGRAM queued. A five-byte budget carries the original payload.
- `ExampleScheduler_EnqueueDatagram` fills a one-byte packet with PING. The standalone scheduler drops the DATAGRAM that did not fit, and the caller can reuse its buffer for a fresh update.
- `ExampleRingBuffer_NextMessage` receives the payload before its length prefix. The read cursor stays at zero until the complete message can be consumed. [Portable examples](../../example_test.go)
- [`TestStreamReaderFramedReply`](../../stream_reply_test.go) consumes the header incrementally. It keeps a `sess` receive pending across a gap, discards a truncated reply and delivers a complete reply before FIN. [Read a stream](../skills/read-stream.md)

On a supported Linux host with io_uring and local UDP, run the service example and the guarded write tests.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(Guarded|Framed)Append)$' .
```

- [`ExampleService_BindFD`](../../example_linux_test.go) mounts the service on urex, transfers a bound loopback socket, polls the runtime and shuts it down.
- [`TestServiceGuardedAppend`](../../service_linux_test.go) checks the bytes and FIN the peer receives when a grant stays valid or is withdrawn during a blocked write.
- [`TestServiceFramedAppend`](../../service_linux_test.go) runs both endpoints on one urex event loop. The application revokes permission after the four-byte header arrives. The peer sees FIN after the header, then receives the complete `"ok"` message on a new stream.
