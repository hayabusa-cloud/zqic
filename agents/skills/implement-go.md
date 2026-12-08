# Implementing a transport change in Go

Find the method that owns the decision in the [Go source map](../source.md). Check its public entry point, existing callers and return conventions. Work through one successful call and one refusal before changing it.

Keep wire bounds, buffer lifetimes and outstanding reliable data intact on every return path. If the operation can be retried after partial progress, exercise that retry through the same entry point. Run the [module checks](../verification.md) from the repository root.
