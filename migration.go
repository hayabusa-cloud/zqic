// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "math/bits"

// AmplificationLimiter enforces RFC 9000 §8.1 anti-amplification.
// Before address validation, a server MUST NOT send more than three
// times the data received from the client.
type AmplificationLimiter struct {
	// Signed 128-bit balance, in bytes. QUIC's packet number and packet
	// size limits keep an unvalidated path well within this range.
	high, low uint64
	validated bool
}

// RecordReceived adds to the received byte count from this address.
func (a *AmplificationLimiter) RecordReceived(n uint64) {
	hi, lo := bits.Mul64(n, 3)
	var carry uint64
	a.low, carry = bits.Add64(a.low, lo, 0)
	a.high += hi + carry
}

// CanSend returns true if sending n bytes would stay within the
// 3x amplification limit, or if the address is already validated.
// Overflow-safe: avoids uint64 wrap in both 3*received and sent+n.
func (a *AmplificationLimiter) CanSend(n uint64) bool {
	return a.validated || int64(a.high) >= 0 && (a.high > 0 || n <= a.low)
}

// RecordSent adds to the sent byte count toward this address.
func (a *AmplificationLimiter) RecordSent(n uint64) {
	var borrow uint64
	a.low, borrow = bits.Sub64(a.low, n, 0)
	a.high -= borrow
}

// Validate marks the address as validated, removing the amplification limit.
func (a *AmplificationLimiter) Validate() {
	a.validated = true
}

// IsValidated returns true if the address has been validated.
func (a *AmplificationLimiter) IsValidated() bool {
	return a.validated
}

// Reset resets the limiter for a new unvalidated address.
func (a *AmplificationLimiter) Reset() {
	*a = AmplificationLimiter{}
}
