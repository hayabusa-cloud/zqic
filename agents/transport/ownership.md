# Who owns the transport state

The caller serializes operations on a connection, supplies time and chooses when to offer input or output space. The connection keeps stream state, tracks numbered sends and applies peer feedback. The scheduler keeps work until it can write it or the operation's discard policy permits it to release it.

When describing a transition, say what the caller supplied, which state changed, and what remains outstanding. For example, reaching a stream's FIN offset and receiving an ACK for a response on that stream are different events. A request can still be active after its receive direction finishes.

The packet host has facts the connection cannot infer, including whether a UDP send was published and when its buffer was released. [Operation results](results.md)
