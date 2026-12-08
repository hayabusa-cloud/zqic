# Describing an existing operation

Read the public signature and the implementation path that changes state. Explain the preconditions, the state or bytes that change and the result the caller can observe. Follow any borrow or retained work through the next operation that can release it.

Use an actual input when a rule is easy to misread. For a FIN above a gap, say which bytes are still missing and when the application sees its final callback. Link the relevant code and test. Describe any remaining design question in ordinary English. [Transport behavior](../transport/behavior.md)
