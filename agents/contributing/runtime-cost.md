# Checking behavior and runtime cost

Check the visible result first. For wrapped stream input, that means the same ordered bytes and FIN whether the contiguous range occupies one part of the ring or two. Then check how the Go implementation obtains that result. `PeekVec` exposes two borrowed slices and the delivery path can consume them without joining them in a new allocation.

State the input, setup, ownership and compiler when reporting a cost. For example, `TestServiceBlockedAppendAllocations` measures repeated owner retries after provisioning a stream writer. For a claim about setup, include the creation of the ring, connection or host in the measurement. [Service allocation test](../../service_linux_test.go) · [Verification](../verification.md)
