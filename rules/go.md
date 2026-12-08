# Code conventions

Keep the caller's main import at `code.hybscloud.com/zqic`. Follow the existing Go types, error values and methods. Look for a parser, size calculation, builder or stream transition with the same contract before adding another one. [Go source map](../agents/source.md)

Validate lengths, offsets and output capacity before indexing into a buffer or committing state. A rejected write must preserve the caller's usable bytes and the transport work still owed. A successful partial STREAM or CRYPTO write advances only by the bytes actually encoded. Preserve FIN on the last STREAM fragment. [Packet scheduling](../agents/transport/scheduling.md)

Document who owns slices and for how long. Preserve protocol errors and `iox.ErrWouldBlock` where the API distinguishes them. Keep packet numbers, stream IDs, connection IDs and path IDs in their respective scopes. On duplicate input, check that callbacks, flow credit and timers have the expected behavior.

Use caller-owned buffers on hot paths and retain existing fixed storage where it serves the operation. Measure the path a cost claim describes. Verify wire and public API changes with the [module checks](../agents/verification.md).
