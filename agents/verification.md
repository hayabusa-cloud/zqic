# Verification

On Linux, run the direct client/server checks with a stack compiler that provides `crypto/tls.QUICConn.PrepareOwner`. The command fails if the compiler lacks this method, including when you select a single opening test. The socket tests complete mutual TLS over IPv4 and IPv6, exchange protected stream data and DATAGRAMs, and check the opening deadline and error callbacks with a send still outstanding. [Public tests](../service_opening_linux_test.go)

```sh
GOWORK=off ZQIC_REQUIRE_OWNER_TLS=1 go test -count=1 -run '^Test(PrepareOpening|ServiceDirectOpening|ServiceOpening)' .
```

With Go 1.27 or later, run these commands from the repository root. `GOWORK=off` selects that module even when a parent directory contains a different Go workspace.

```sh
GOWORK=off go list ./...
GOWORK=off go test ./...
GOWORK=off go vet ./...
GOWORK=off go test -cover ./...
GOWORK=off go test -race ./...
```

The native service tests use local UDP sockets and io_uring on Linux 6.18 or later. The service builds on amd64, arm64, riscv64 and loong64. The default arm64 build requires FEAT_LSE2. On Linux, the race run also needs a supported architecture, cgo and a C compiler. Use a writable `GOCACHE` if necessary.

CI runs the normal and race suites on Linux amd64 and arm64 with the Go 1.27 and stable Atomix compilers selected by the pinned `urex` module. Both RFC 9001 Initial packet vectors are embedded in the test binaries, so the native jobs can run them without a checkout. Download the `zqic-coverage-<arch>-<go-version>` artifact for the Go statement coverage profile. [CI workflow](../.github/workflows/ci.yml)

Run `GOWORK=off go test -count=1 -v -run '^Example' .` to check the documented output. The portable examples cover DATAGRAM ownership in the connection and standalone scheduler, and a stream read across a gap. The Linux example binds a UDP socket to the urex service and polls its runtime. [Executable examples](refs/go-executable-examples.md)

To check coalesced service input, withdrawal of a blocked write grant, plaintext path selection and the WebTransport Boolean setting, run the corresponding public tests.

```sh
GOWORK=off go test -run '^Test(ServiceCoalescedPeer|ServiceBlockedAppendWaitsForGrantWake|PathSchedulerTickPath|H3WebTransportSettingDomain)$' .
```

Run `GOWORK=off go test -run '^TestServiceAppendIndependentWriters$' .` to check admission through two handles to one writer and delivery on independent streams. To measure a busy writer, leave one socket slot free and vary the number of outstanding requests. The benchmark times only the retry.

```sh
GOWORK=off go test -run '^$' -bench '^BenchmarkServiceAppendBusyWriter$' -benchmem -benchtime=200ms -count=10 .
```

To compare an admitted guarded write with a direct write, run the benchmark below. A urex driver schedules the direct write. Both paths check the grant on the owner turn, write one byte, and wait for the peer to consume it and acknowledge the one-byte window before continuing.

```sh
GOWORK=off go test -run '^$' -bench '^BenchmarkServiceAppendAndACK$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

For a parser change, compare a valid frame, a partial input and a malformed complete frame. For a stream change, include a gap, a duplicate and FIN. For a scheduling change, fill a packet, retry with less space and acknowledge the original transmission. Use the published Initial packets to check protection in both directions, and the packet protection guide for fuzzing. [Interoperability checks](clients/interoperability.md) · [Packet protection](../protection.md)

`TestServiceGuardedAppendsShareReceiveCredit` fills one connection window with two incomplete records. It checks that returning one byte lets both records finish on the urex owner. The `TestStreamReaderReadable` tests cover replacing a pending wait, consuming through another reader handle and receiving a short FIN or reset.

For documentation changes, check relative links, heading fragments and exported identifiers against the module. An optional dependency check with a compatible scanner uses `GOWORK=off govulncheck .` and the scanner's current vulnerability database.
