# Go source map

The [module manifest](../go.mod) declares the root import `code.hybscloud.com/zqic` and Go 1.27. The files below all belong to `package zqic`.

| Operation | Source |
| --- | --- |
| Prepare a client or server, admit it on the socket and expose its flight | [Preparation and opening events](../opening.go), [service admission](../service_linux.go), [reusable endpoint slots](../endpoint_slots.go) and [opening datagrams](../opening_input.go) |
| Advance TLS 1.3 from CRYPTO input and derive packet secrets | [Handshake state](../tls_opening.go), [hello negotiation](../tls_hello.go), [certificate verification](../tls_certificate.go) and [traffic secrets and Finished](../tls_flight.go) |
| Mount the urex UDP service and append under a live grant | [Native service](../service_linux.go) and [guarded stream append](../service_write_linux.go) |
| Route connections through their active IDs, validate a new client port and service idle expiry | [Endpoint](../endpoint.go), [ordered service slots](../endpoint_slots.go), [UDP paths](../endpoint_path.go), [connection ID advertisements](../connection_cid.go) and [idle clock](../idle.go) |
| Challenge an unknown client path, admit its returning Initial or send a protected refusal | [Server Retry listener](../server_retry.go) and [refusal output](../retry_refusal.go) |
| Answer an unsupported version and settle a client opening with no common version | [Version negotiation](../version_negotiation.go) |
| Send Initial and Handshake CRYPTO, settle a host attempt and service a probe | [Handshake input](../handshake.go), [protected output](../handshake_output.go), [recovery](../handshake_recovery.go) |
| Drive protected 1-RTT delivery and settle its UDP target | [Established flight](../application_flight.go), [input](../application_input.go), [output](../application_output.go), [deadlines](../application_recovery.go) and [shared send handles](../datagram_publication.go) |
| Delimit protected packets and decode headers, packet numbers and frames | [Packets and headers](../packet.go), [packet numbers](../pn.go), [frames](../frame.go), [ACK ranges](../ack.go), [varints](../varint.go) |
| Protect a packet, update 1-RTT keys, process a Retry or validate transport parameters | [Packet keys](../protection.go), [application keys](../application_keys.go), [Retry integrity](../retry.go), [client Retry](../handshake_retry.go), [parameters](../params.go) |
| Construct a connection, admit DATAGRAMs or change connection state | [Connection](../connection.go), [state transitions](../connection_state.go) |
| Dispatch an authenticated packet or build numbered plaintext | [Packet input](../connection_input.go), [packet output](../connection_output.go) |
| Open a stream, append reliable bytes, finish, reset or retire it | [Stream writer](../stream_writer.go), [connection stream operations](../connection_stream.go), [stream state and collection](../stream.go) |
| Accept incoming offsets, consume data or stop reading | [Connection receive handling](../connection_stream_receive.go), [stream reader](../stream_reader.go), [read cancellation](../stream_stop.go), [receive ring](../ringbuf.go), [CRYPTO reassembly](../crypto.go) |
| Queue frames, choose what fits or encode a packet | [Scheduling queues](../scheduler.go), [packet scheduling](../scheduler_packet.go), [packet builder](../builder.go) |
| Collect validated paths and select one for plaintext output | [Path manager](../path.go), [minimum RTT and round robin](../path_scheduler.go), [OLIA path adjustment](../olia.go), [numbered output](../connection_output.go) |
| Process feedback or retry reliable data | [Connection ACK and loss handling](../connection_recovery.go), [reliable ranges](../stream_recovery.go), [loss detector](../loss.go), [sent packets](../tracker.go) |
| Service a path deadline, validate a path or rotate a CID | [Connection paths](../connection_path.go), [migration](../migration.go), [connection ID handling](../connection_cid.go) |
| Process HTTP/3 control, requests or pushes | [Connection and control](../h3conn.go), [requests and response headers](../h3request.go), [push lifetime](../h3push.go), [frame codecs](../h3frame.go) |
| Encode fields or associate a WebTransport session | [QPACK codecs](../qpack_codec.go), [QPACK tables](../qpack.go), [WebTransport](../webtrans.go) |

Run the module checks from the repository root. The host guide traces a UDP datagram through the service and its connection owner. [Verification](verification.md) · [Packet host](host/INDEX.md)
