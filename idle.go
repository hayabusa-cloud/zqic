// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"
	"time"
)

// The packet spaces on a path share one send reservation. A subsequent
// successful receipt supersedes its publication even at the same clock tick.
type idleClock struct {
	anchor, candidate time.Time
	started, sent     bool
	pending           bool
	millis            uint64
	flight            *ApplicationFlight
}

func (i *idleClock) start(at time.Time) {
	if !i.started {
		i.anchor, i.started = at, true
	}
}

func (i *idleClock) received(at time.Time) {
	i.anchor, i.started, i.sent, i.pending = at, true, false, false
}

func (i *idleClock) published(at time.Time) {
	i.start(at)
	if !i.sent && (i.millis == 0 || at.Before(i.deadline(i.anchor))) {
		i.candidate, i.pending = at, true
	}
}

func (i *idleClock) settled(sent bool) {
	if i.pending && sent {
		i.anchor, i.sent = i.candidate, true
	}
	i.pending = false
}

func (i *idleClock) deadline(from time.Time) time.Time {
	var at time.Time
	if i.millis <= math.MaxInt64/uint64(time.Millisecond) {
		at = from.Add(time.Duration(i.millis) * time.Millisecond)
	} else {
		// QUIC milliseconds fit in seconds even when they exceed the
		// roughly 292 years representable as a duration in nanoseconds.
		at = time.Unix(from.Unix()+int64(i.millis/1000),
			int64(from.Nanosecond())+int64(i.millis%1000)*int64(time.Millisecond)).In(from.Location())
	}
	floor := threePTOsAfter(from, i.flight.basePTO())
	if at.Before(floor) {
		return floor
	}
	return at
}

// An unresolved first send permits the later of the two deadlines. A saved
// packet must be processed at its arrival time before expiry can discard it.
func (f *ApplicationFlight) idleDeadline(now time.Time) (time.Time, bool) {
	i := f.tx.idle
	if i.millis == 0 || f.inputHeld() {
		return time.Time{}, false
	}
	i.start(now)
	last := i.anchor
	if i.pending && i.candidate.After(last) {
		last = i.candidate
	}
	return i.deadline(last), true
}

func (f *ApplicationFlight) expireIdle(now time.Time) bool {
	if f.conn.closing() {
		return false
	}
	if at, ok := f.idleDeadline(now); ok && !now.Before(at) {
		f.stop(ErrIdleTimeout)
		return true
	}
	return false
}

// Called after definite expiry has been checked. If only a successful send
// would admit this arrival, retain the whole authenticated packet until release.
func (i *idleClock) needsResult(at time.Time) bool {
	return i.millis != 0 && i.pending && !at.Before(i.deadline(i.anchor))
}
