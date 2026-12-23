# Reading a stream

Choose who advances the receive cursor. `Handler.OnStream` introduces a peer stream and can run before its first byte. Keep decoder state per stream on the connection owner.

- For eager delivery, leave `OnReadable` nil. Process or copy the bytes inside `Handler.OnStreamData`. A callback can carry part of a message, several messages or just FIN. Handle a peer reset in `OnStreamReset`.
- For application-controlled consumption, set `OpeningConfig.OnReadable` or `ApplicationConfig.OnReadable`. The [`StreamReader`](../../stream_reader.go) reports both data and peer resets in place of `OnStreamData` and `OnStreamReset`. Retain the reader to resume later. Copies share one cursor and one wait.

## Wait for a field

For the [four-byte length header](../../README.md#read-a-length-prefixed-message), check `r.Readable(4)`. On `nil`, check `r.Peek()`, decode the first four bytes across its two slices and check `r.Consume(4)`. On `iox.ErrWouldBlock`, return to the owner and check again in `OnReadable`. A valid new check replaces the wait. An invalid length returns `ErrOutOfWindow` and preserves any pending wait. A short FIN or reliable reset can wake it early.

`Readable` grants no credit. The field must fit the receive buffer, and the peer needs enough stream and connection credit to send it. Two streams each holding three bytes of a four-byte header can stall a six-byte connection window. [Receive windows](../../transport.md#receive-grants-and-stream-retirement)

## Read incrementally

To read a field larger than the available credit, copy and release each contiguous prefix. Keep the destination in application storage.

Consuming through any reader copy preserves the end offset of a pending wait. If you switch to incremental reads while waiting for a longer field, check `r.Readable(1)` to replace that wait. `Peek` alone leaves it unchanged.

```go
func readField(r zqic.StreamReader, dst []byte) (int, error) {
	n := 0
	for n < len(dst) {
		first, second, err := r.Peek()
		if err != nil {
			return n, err
		}
		used := copy(dst[n:], first)
		used += copy(dst[n+used:], second)
		if err := r.Consume(used); err != nil {
			return n, err
		}
		n += used
	}
	return n, nil
}
```

Add `n` to the field offset even on error. For example, if `readField(r, header[:])` returns `(3, iox.ErrWouldBlock)`, keep those three bytes. In `OnReadable`, call `readField(r, header[3:])`. A gap suspends the read until the next contiguous byte or a terminal result.

After a complete field, continue decoding or retain the reader and arrange to resume it yourself. Leaving bytes unread after `Peek` alone pauses notifications. Use or copy the borrowed spans before `Consume` or any other operation that can change the stream.

## Resolve the end

`FinalSize` can include missing bytes. After a short `Readable` result, `Peek` can still return a final prefix. Consume it and check again for `io.EOF` or `StreamResetError`. A reliable reset preserves the promised prefix. An ordinary reset discards unread bytes.

For the [framed reply](../host/retries.md#finish-one-message), deliver `"ok"` only after both payload bytes arrive. Discard an incomplete message at EOF or reset. To abandon a read, check `r.StopRead(code)`. The reply direction of a bidirectional stream stays usable. Connection close revokes readers, so [settle outstanding work there](run-service.md#choose-what-to-close).

## Check the reader

From the module root, check waits across gaps, short terminal prefixes and a wrapped ring. The [Linux service tests](../verification.md) also check that consuming retained bytes returns credit and can free a stream slot.

```sh
GOWORK=off go test -timeout=120s -count=1 -run '^TestStreamReader(ReadableAcrossGapAndConsumption|ReadableDrainedAtIntroduction|ReadableShortEnd|RetransmissionAcrossWrap|TerminalWakeAndSibling)$' .
GOWORK=off go test -timeout=120s -count=1 -run '^TestServiceRetainedReaderReturns(Credit|StreamSlot)$' .
```
