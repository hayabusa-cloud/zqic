# Executable Go examples

Run these commands from the module root with Go 1.27 or later. Each example imports `code.hybscloud.com/zqic` and checks its printed output.

```sh
GOWORK=off go test -count=1 -v -run '^Example(Conn_QueueDatagram|Scheduler_EnqueueDatagram|RingBuffer_NextMessage)$' .
```

- `ExampleConn_QueueDatagram` reuses its input after admission. A four-byte plaintext budget leaves the DATAGRAM queued. A five-byte budget carries the original payload.
- `ExampleScheduler_EnqueueDatagram` fills a one-byte packet with PING. The standalone scheduler drops the DATAGRAM that did not fit, and the caller can reuse its buffer for a fresh update.
- `ExampleRingBuffer_NextMessage` receives the payload before its length prefix. The read cursor stays at zero until the complete message can be consumed. [Portable examples](../../example_test.go)

On a supported Linux host with io_uring and local UDP, run the service example and the guarded-write test.

```sh
GOWORK=off go test -count=1 -v -run '^(ExampleService_BindFD|TestServiceGuardedAppend)$' .
```

`ExampleService_BindFD` mounts the service on urex, transfers a bound loopback socket, polls the runtime and shuts it down. `TestServiceGuardedAppend` checks the bytes and FIN read by the other endpoint after a blocked write grant is kept or withdrawn. [Socket example](../../example_linux_test.go) · [Guarded-write test](../../service_linux_test.go)
