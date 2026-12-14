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
	anchor time.Time
	// A pending send holds a provisional restart. A parked flight holds
	// its service deadline. Parking requires every send to have settled.
	held          time.Time
	started, sent bool
	pending       bool
	recent        bool // input since the last dry endpoint attempt
	timed         bool // a parked service deadline may be the zero instant
	renew         bool // sendAt holds a renewal while waiting for host capacity
	millis        uint64
	flight        *ApplicationFlight
	position      int // one-based index in Endpoint.idle, also held during a renewal visit
}

func (i *idleClock) start(at time.Time) {
	if !i.started {
		i.anchor, i.started = at, true
	}
}

func (i *idleClock) received(at time.Time) {
	// A receive callback can park the flight before the last frame and
	// the ACK decision. Its saved deadlines describe only that prefix.
	if i.position != 0 {
		i.flight.conn.route.resume()
	}
	i.anchor, i.started, i.sent, i.pending = at, true, false, false
	i.recent = true
}

func (i *idleClock) published(at time.Time) {
	i.start(at)
	if !i.sent && (i.millis == 0 || at.Before(i.deadline(i.anchor))) {
		i.held, i.pending = at, true
	}
}

func (i *idleClock) settled(sent bool) {
	if i.pending && sent {
		i.anchor, i.sent = i.held, true
	}
	i.pending = false
}

func (i *idleClock) deadline(from time.Time) time.Time {
	pto := i.flight.basePTO()
	if i.millis <= math.MaxInt64/uint64(time.Millisecond) {
		// Compare intervals before advancing the common anchor. Dividing
		// the timeout avoids overflowing three times the PTO.
		timeout := time.Duration(i.millis) * time.Millisecond
		if timeout/3 >= pto {
			return from.Add(timeout)
		}
		return threePTOsAfter(from, pto)
	}
	// QUIC milliseconds fit in seconds even when they exceed the
	// roughly 292 years representable as a duration in nanoseconds.
	at := time.Unix(from.Unix()+int64(i.millis/1000),
		int64(from.Nanosecond())+int64(i.millis%1000)*int64(time.Millisecond)).In(from.Location())
	floor := threePTOsAfter(from, pto)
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
	if i.pending && i.held.After(last) {
		last = i.held
	}
	return i.deadline(last), true
}

// Check expiry before processing input. Leave renewal to Service since
// the arriving packet can restart the clock or supply new credit.
func (f *ApplicationFlight) expireIdle(now time.Time) bool {
	return f.serviceIdle(now, false)
}

func (f *ApplicationFlight) serviceIdle(now time.Time, renew bool) bool {
	if f.conn.closing() {
		return false
	}
	at, ok := f.idleDeadline(now)
	if !ok {
		return false
	}
	if !now.Before(at) {
		f.stop(ErrIdleTimeout)
		return true
	}
	if renew {
		if due, ok := f.reportDeadline(at); ok && !now.Before(due) {
			f.conn.Scheduler.renewByteReport()
		}
	}
	return false
}

// RFC 9000 §4.1. With no eliciting packet in flight, renew one blocked
// indication halfway to idle expiry. Making it due disarms this timer.
// The ordinary send path still enforces pacing and path allowance.
func (f *ApplicationFlight) reportDeadline(idle time.Time) (time.Time, bool) {
	s := &f.conn.Scheduler
	if s.recovery.waiting == 0 || f.outputHeld() || f.BytesInFlight() != 0 || s.byteReportsDue() ||
		!s.dataBlocked() && s.recovery.reported.head == nil {
		return time.Time{}, false
	}
	start := f.tx.idle.anchor
	if d := idle.Sub(start); d < math.MaxInt64 {
		return start.Add(d / 2), true
	}
	// Sub saturates for wide idle windows. Split whole seconds first
	// and include any odd second in the fractional part.
	seconds := idle.Unix() - start.Unix()
	nanos := int64(start.Nanosecond()) + int64(idle.Nanosecond()) + seconds%2*int64(time.Second)
	return time.Unix(start.Unix()+seconds/2, nanos/2).In(start.Location()), true
}

// Called after definite expiry has been checked. If only a successful send
// would admit this arrival, retain the whole authenticated packet until release.
func (i *idleClock) needsResult(at time.Time) bool {
	return i.millis != 0 && i.pending && !at.Before(i.deadline(i.anchor))
}
