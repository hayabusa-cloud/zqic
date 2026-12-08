# Verification evidence

A unit test records the result for its inputs. A race run exercises concurrent
accesses on the paths it reaches. A benchmark or allocation test measures its
workload with a particular toolchain and setup. For a proof, name the property,
assumptions and proof artifact. For an interoperability result, identify the
endpoints and the exchange they completed.

The two Initial packet tests compare sealed bytes with RFC 9001 and open each published packet with fresh receive keys. The Linux service tests use real UDP sockets and exercise what another endpoint can read after a guarded write. A report on either run should name the inputs, roles and events that were checked. [Wire checks](../clients/interoperability.md) · [Native service tests](../../service_linux_test.go)

For a dependency scan, record the package or binary, scanner and database date so another contributor can reproduce the result. [Verification commands](../verification.md)
