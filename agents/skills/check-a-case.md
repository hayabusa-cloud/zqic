# Reasoning through a transport case

State one property precisely enough that a counterexample would be recognizable. For example, a retransmission of already accepted bytes must not spend new receive credit. Choose starting offsets, a retransmitted range and an expected remaining limit.

Follow the relevant public calls in order. Include a duplicate, a retry or a different order when it could change the result. Compare the observed state and callbacks with the property. If the property depends on authenticated input, a negotiated grant or caller-owned storage, record that assumption. [Worked example](../contributing/test-cases.md)
