# Go package layout

Callers on Go 1.27 or later import `code.hybscloud.com/zqic` for either endpoint role. The module declares the transport and its dependencies at the repository root. [Module manifest](../../go.mod)

The package keeps wire parsing, packet protection, transport parameters, stream and flow control, packet scheduling, loss and congestion, migration and connection IDs in separate Go files. HTTP/3, QPACK and WebTransport helpers live in the same package. The [Go source map](../source.md) links the main entry points.

The root Linux service uses urex for addressed UDP. The package's packet fixtures and portable examples also run independently of the service. [Running on urex](../../transport.md#running-on-urex) · [Executable examples](go-executable-examples.md)
