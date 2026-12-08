# Reviewing ownership and retries

Trace one packet in each direction. Identify every buffer owner, the end of
each borrow, and the event that releases each outstanding send. Check that
the path and addresses survive routing. For a callback, find the last point
at which its bytes remain valid.

Force a short packet budget or a blocked send. Check that the caller retains
the correct state and has an event to wait for. Then exercise loss, duplicate
feedback and teardown. Count callbacks and releases where applying them twice
would change the outcome. [Buffer ownership](../refs/resource-ownership.md) ·
[Nonblocking results](../refs/nonblocking-outcomes.md)
