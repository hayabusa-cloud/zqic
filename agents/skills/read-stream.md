# Reading a stream

Choose who advances the receive cursor. `Handler.OnStream` introduces a peer stream and can run before its first byte. Keep decoder state per stream on the connection owner.

- For eager delivery, leave `OnReadable` nil. Process or copy the bytes inside `Handler.OnStreamData`. A callback can carry part of a message, several messages or just FIN. Handle a peer reset in `OnStreamReset`.
- For application-controlled consumption, set `OpeningConfig.OnReadable` or `ApplicationConfig.OnReadable`. The [`StreamReader`](../../stream_reader.go) reports both data and peer resets in place of `OnStreamData` and `OnStreamReset`. Retain the reader to resume later. Copies share one cursor and one wait.

## Wait for a field

For the [four-byte length header](../../README.md#read-a-length-prefixed-message), check `r.Readable(4)`. On `nil`, check `r.Peek()`, decode the first four bytes across its two slices and check `r.Consume(4)`. On `iox.ErrWouldBlock`, return to the owner and check again in `OnReadable`. A valid new check replaces the wait. An invalid length returns `ErrOutOfWindow` and preserves any pending wait. A short FIN or reliable reset can wake it early.

`Readable` grants no credit. The field must fit the receive buffer, and the peer needs enough stream and connection credit to send it. With zero initial credit, check `flight.RaiseStreamReceiveWindow(id, window)` for the open receive direction and `flight.RaiseReceiveWindow(window)` for the connection. You can grant stream credit in `OnStream`, before the first data callback. [Receive windows](../../transport.md#receive-grants-and-stream-retirement)

## Read incrementally

Two streams each holding three bytes of a four-byte header can stall a six-byte connection window. To release credit as bytes arrive, use [`readField`](../../stream_reply_test.go). It copies from both `Peek` slices into application storage and consumes only the copied prefix.

Consuming through any reader copy preserves the end offset of a pending wait. If you switch to incremental reads while waiting for a longer field, check `r.Readable(1)` to replace that wait. `Peek` alone leaves it unchanged.

Add `n` to the field offset even on error. If `readField(r, prefix[:])` returns `(3, iox.ErrWouldBlock)`, keep those bytes. In the next `OnReadable`, call `readField(r, prefix[3:])`. After the header, validate the declared length against the application limit and try the payload immediately. Both fields can arrive together.

If you leave bytes unread, retain the reader and arrange to resume it yourself or register a longer wait. Use or copy the borrowed spans before `Consume` or any other operation that can change the stream.

## Resolve the end

`FinalSize` can include missing bytes. After a short `Readable` result, `Peek` can still return a final prefix. Consume it and check again for `io.EOF` or `StreamResetError`. A reliable reset preserves the promised prefix. An ordinary reset discards unread bytes.

For the [framed reply](../host/retries.md#finish-one-message), the header declares two payload bytes. After consuming the header, keep the [typed receive](../host/retries.md#deliver-a-typed-result) with this stream until the decoder has a result.

| Observation | Next action |
| --- | --- |
| FIN at offset four and `Peek` returns `io.EOF` | Discard the incomplete reply. |
| FIN at offset six and `Peek` returns `iox.ErrWouldBlock` | Keep the partial reply and resume in `OnReadable` when the gap fills. |
| Both payload bytes arrived | Deliver `"ok"` once. A later FIN ends the stream without producing another message. |

Discard an incomplete message on reset. To abandon a read, check `r.StopRead(code)`. The reply direction of a bidirectional stream stays usable. Connection close revokes readers, so [settle outstanding work there](run-service.md#choose-what-to-close).

## Check the reader

From the module root, run the [three reply cases](../../stream_reply_test.go), then check credit, waits and a wrapped ring. These checks use no socket.

```sh
GOWORK=off go test -timeout=120s -count=1 -v -run '^TestStreamReaderFramedReply$' .
GOWORK=off go test -timeout=120s -count=1 -run '^Test(StreamReceiveZeroWindow|ReceiveWindowPublication|StreamReader(ReadableAcrossGapAndConsumption|ReadableDrainedAtIntroduction|ReadableShortEnd|RetransmissionAcrossWrap|TerminalWakeAndSibling))$' .
```

With the [Linux prerequisites](../verification.md), check that consuming retained bytes returns credit and can free a stream slot.

```sh
GOWORK=off go test -timeout=120s -count=1 -run '^TestServiceRetainedReaderReturns(Credit|StreamSlot)$' .
```
