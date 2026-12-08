# Reading a change from the caller's side

Start from an exported call and read the success and refusal paths in the Go implementation. Follow the value or buffer into its next use. Check what the caller can see after a short input, a full packet or a repeated invocation.

For example, if a send returns a packet number, find where the number was assigned, what is still borrowed, and which later event settles the reliable bytes. A packet built in a test provides evidence about construction. Evidence of publication or peer receipt requires observing those events separately. [Go source map](../source.md)
