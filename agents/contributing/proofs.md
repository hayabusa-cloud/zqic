# What a verification result establishes

The package has executable checks for stream ordering, preserved reliable data, wire bounds and ownership on individual operations. For example, a test can insert a FIN above a gap, fill the gap and observe delivery through the final offset. Its result applies to the implementation and inputs exercised.

A proof of ordered delivery would have to cover every accepted input sequence under stated assumptions about consumption and storage. For a cost claim, identify the cost model or the measured workload, platform and compiler. For a wire claim, say which published packet matched or what the independent receiver observed. [Stream tests](../../connection_test.go) · [Interoperability checks](../clients/interoperability.md)
