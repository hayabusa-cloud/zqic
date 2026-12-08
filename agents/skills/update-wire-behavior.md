# Changing wire behavior

Find the field or frame in the [protocol references](../refs/quic-wire.md).
For an Internet-Draft, check the exact revision and the requirements for
enabling the feature. Follow the value from size calculation and encoding
through parsing and connection handling.

Exercise the smallest and largest valid values, an out-of-range value,
truncated input and a destination one byte too short. Check the returned
length, error, destination bytes and resulting connection state where they
apply. Confirm that a valid value round-trips and that an incomplete input
retains its documented retry result. [Module checks](../verification.md)
