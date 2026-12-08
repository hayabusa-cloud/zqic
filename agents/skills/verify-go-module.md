# Running the Go checks

Use Go 1.27 or later. From the repository root, run the
commands in [verification](../verification.md). Use `GOWORK=off` so the result
comes from this module. If necessary, point `GOCACHE` at a writable directory.

For a public behavior change, run the focused cases as well as the package suite. The portable examples check caller-visible results from the root import. The socket example exercises the Linux service on urex. Record the toolchain, platform, commands and meaningful results. [Executable examples](../refs/go-executable-examples.md)
