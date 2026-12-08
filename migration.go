// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"
	"math/bits"
	"time"
)

// MigrationState records the progress of local path validation.
type MigrationState uint8

const (
	MigrationIdle      MigrationState = iota // no migration in progress
	MigrationProbing                         // awaiting a matching PATH_RESPONSE
	MigrationValidated                       // PATH_RESPONSE received, path confirmed
)

const maxPathResponses = 4

// AmplificationLimiter enforces RFC 9000 §8.1 anti-amplification.
// Before address validation, a server MUST NOT send more than three
// times the data received from the client.
type AmplificationLimiter struct {
	amplificationBalance
	validated bool
}

// Signed 128-bit allowance in bytes. A receipt can be retained until the
// connection admits its path, then added to that path's balance once.
type amplificationBalance struct{ high, low uint64 }

func receivedAllowance(n uint64) amplificationBalance {
	hi, lo := bits.Mul64(n, 3)
	return amplificationBalance{high: hi, low: lo}
}

func (a *amplificationBalance) add(b amplificationBalance) {
	var carry uint64
	a.low, carry = bits.Add64(a.low, b.low, 0)
	a.high += b.high + carry
}

// RecordReceived adds to the received byte count from this address.
func (a *AmplificationLimiter) RecordReceived(n uint64) {
	a.add(receivedAllowance(n))
}

// CanSend returns true if sending n bytes would stay within the
// 3x amplification limit, or if the address is already validated.
// Overflow-safe: avoids uint64 wrap in both 3*received and sent+n.
func (a *AmplificationLimiter) CanSend(n uint64) bool {
	return a.validated || int64(a.high) >= 0 && (a.high > 0 || n <= a.low)
}

func (a *AmplificationLimiter) available() uint64 {
	if a.validated || int64(a.high) > 0 {
		return math.MaxUint64
	}
	if a.high != 0 {
		return 0
	}
	return a.low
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

// MigrationController tracks validation and amplification credit for a candidate
// path. It also bounds the number of replies owed to peer challenges.
// The zero value is ready to use.
type MigrationController struct {
	State MigrationState
	Amp   AmplificationLimiter

	challenge        [8]byte
	deadline         time.Time
	pendingResponses int
}

// NewMigrationController returns an idle migration controller.
func NewMigrationController() *MigrationController {
	return &MigrationController{}
}

// BeginProbe replaces any previous probe and resets the candidate path's
// amplification credit. The caller sends a PATH_CHALLENGE with the supplied
// fresh, unpredictable value. For the validation timer in RFC 9000 §8.2.4,
// pass the larger of the current and candidate paths' probe timeouts.
func (mc *MigrationController) BeginProbe(challenge [8]byte, pto time.Duration, now time.Time) {
	mc.State = MigrationProbing
	mc.challenge = challenge
	mc.deadline = threePTOsAfter(now, pto)
	mc.Amp.Reset()
}

// OnPathResponse validates the candidate path if data matches the active probe.
// The caller can service a due deadline with CheckTimeout before handling a response.
func (mc *MigrationController) OnPathResponse(data [8]byte) bool {
	if mc.State != MigrationProbing || data != mc.challenge {
		return false
	}
	mc.State = MigrationValidated
	mc.Amp.Validate()
	return true
}

// OnPathChallenge reserves a slot for a PATH_RESPONSE to a peer challenge.
// It returns false when four responses are already pending.
func (mc *MigrationController) OnPathChallenge() bool {
	if mc.pendingResponses >= maxPathResponses {
		return false
	}
	mc.pendingResponses++
	return true
}

// ResponseSent releases one reserved slot when its PATH_RESPONSE leaves the queue.
func (mc *MigrationController) ResponseSent() {
	if mc.pendingResponses > 0 {
		mc.pendingResponses--
	}
}

// CheckTimeout abandons a pending probe on the first call at or after its
// deadline and reports whether it did so. The deadline is three probe timeouts
// after BeginProbe's start time. A nonpositive timeout makes it due at the start.
func (mc *MigrationController) CheckTimeout(now time.Time) bool {
	if mc.State != MigrationProbing || now.Before(mc.deadline) {
		return false
	}
	mc.State = MigrationIdle
	return true
}

// Complete returns the controller to idle and preserves its amplification credit
// and pending responses.
func (mc *MigrationController) Complete() {
	mc.State = MigrationIdle
}

// IsProbing returns true if a migration probe is in progress.
func (mc *MigrationController) IsProbing() bool {
	return mc.State == MigrationProbing
}

// IsValidated reports whether the controller is in the MigrationValidated state.
func (mc *MigrationController) IsValidated() bool {
	return mc.State == MigrationValidated
}
