# Questions for a change review

- Which public call exhibits the change, and what should an existing caller observe on its next call?
- If the operation stops partway, who keeps the bytes, identity and outstanding work? What lets the caller safely retry?
- Does an extension require a negotiated capability or a particular draft revision? Which check exercises its disabled case?
- Does a result depend on compiler version, buffer size, path choice or traffic pattern? Can another contributor reproduce it?
- Is a claimed host or client feature available in source and exercised at that boundary?

Use the [source map](../source.md) and [verification instructions](../verification.md) to answer the questions relevant to the change.
