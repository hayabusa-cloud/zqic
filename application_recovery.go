// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"
	"time"
)

func (f *ApplicationFlight) ptoBackoff() *uint {
	if f.handshake != nil {
		return &f.handshake.backoff
	}
	return &f.backoff
}

func (f *ApplicationFlight) basePTO() time.Duration {
	p := f.conn.Loss.PTO()
	if f.conn.confirmed {
		if p > math.MaxInt64-f.conn.peerMaxAckDelay {
			return math.MaxInt64
		}
		p += f.conn.peerMaxAckDelay
	}
	return p
}

func (f *ApplicationFlight) pto() time.Duration {
	return backedOffPTO(f.basePTO(), *f.ptoBackoff())
}

func backedOffPTO(p time.Duration, backoff uint) time.Duration {
	if p > math.MaxInt64>>backoff {
		return math.MaxInt64
	}
	return p << backoff
}

func (f *ApplicationFlight) probeDeadline() (time.Time, bool) {
	c := f.conn
	c.Tracker.compactHead()
	if f.probe || !c.confirmed || c.Tracker.Len() == 0 {
		return time.Time{}, false
	}
	if paths := f.paths; paths != nil {
		p := paths.active
		size := applicationOverhead(f.peer) + 1 // PING
		if f.tx.phase == datagramPublished && f.draft.path == p {
			// The host might already have spent these bytes on this path.
			size += f.tx.size
		}
		if !p.hasPeer || !p.amp.CanSend(uint64(size)) {
			return time.Time{}, false
		}
	}
	return f.lastSent.Add(f.pto()), true
}

// recoveryDeadline chooses a loss timer before any PTO across packet spaces.
func (f *ApplicationFlight) recoveryDeadline() (at time.Time, armed, loss bool, space PacketNumberSpace) {
	var probe time.Time
	var hasProbe bool
	if h := f.handshake; h != nil {
		at, probe, armed, hasProbe, space = h.deadlines()
	}
	if c := f.conn; c.lossArmed && (!armed || c.nextLoss.Before(at)) {
		at, armed = c.nextLoss, true
	}
	if armed {
		return at, true, true, space
	}
	if p, ok := f.probeDeadline(); ok && (!hasProbe || p.Before(probe)) {
		return p, true, false, PNSpaceApplication
	}
	return probe, hasProbe, false, space
}

// NextDeadline returns the earliest ACK, recovery, pacing, path validation,
// blocked report, key retirement, idle or closing deadline, including a
// linked handshake.
func (f *ApplicationFlight) NextDeadline(now time.Time) (time.Time, bool) {
	return f.nextDeadline(now, true)
}

func (f *ApplicationFlight) nextDeadline(now time.Time, writable bool) (time.Time, bool) {
	if cl := f.closing; cl != nil {
		if now.After(cl.until) {
			return now, true
		}
		return cl.until, true
	}
	if f.conn.closing() {
		return time.Time{}, false
	}
	service, send := f.deadlines(now, writable)
	if send.before(service) {
		service = send
	}
	if service.armed && service.at.Before(now) {
		return now, true
	}
	return service.at, service.armed
}

type flightDeadline struct {
	at    time.Time
	armed bool
}

func (d flightDeadline) before(other flightDeadline) bool {
	return d.armed && (!other.armed || d.at.Before(other.at))
}

func (d *flightDeadline) include(at time.Time) {
	if !d.armed || at.Before(d.at) {
		d.at, d.armed = at, true
	}
}

// Service timers run even while the host waits for capacity. Evaluate
// both minima in one pass so the endpoint can retain either observation.
func (f *ApplicationFlight) deadlines(now time.Time, writable bool) (service, send flightDeadline) {
	c := f.conn
	if !f.inputHeld() {
		service.at, service.armed, _, _ = f.recoveryDeadline()
		ready := writable && !f.outputHeld()
		if ready {
			if f.tx.paceWait && f.ordinaryPending() || f.handshake != nil && f.handshake.tx.paceWait {
				send.include(c.Congestion.nextSend)
			}
			if ack, on := c.AckMgr.deadline(now); on && f.canSendACK(ack, now) {
				send.include(ack)
			}
		}
		if r := f.paths; r != nil {
			for _, p := range r.known {
				if p == nil {
					continue
				}
				if expiry, on := r.expiry(p); on {
					service.include(expiry)
				}
				if k := p.check; ready && k != nil && k.n < len(k.sent) && now.Before(k.next) &&
					f.pathControl(p, MaxDatagramSize, k.next, nil, nil) != 0 {
					send.include(c.Congestion.ordinaryAt(k.next))
				}
			}
			if ready && f.pathControls(MaxDatagramSize, now, nil) != 0 {
				send.include(c.Congestion.ordinaryAt(now))
			}
		}
	}
	if k := f.keys; k.previous != nil && k.firstRead >= 0 {
		service.include(k.retireAt)
	}
	if idle, on := f.idleDeadline(now); on {
		service.include(idle)
		if writable {
			if due, renew := f.reportDeadline(idle); renew {
				send.include(due)
			}
		}
	}
	return service, send
}

func (f *ApplicationFlight) canSendACK(due, now time.Time) bool {
	if f.paths == nil {
		return true
	}
	p := f.paths.active
	if !p.hasPeer {
		return false
	}
	if p.amp.IsValidated() {
		return true
	}
	// A late wake can widen the encoded ACK Delay beyond the path allowance.
	if due.Before(now) {
		due = now
	}
	af := f.conn.AckMgr.ackFrame(due, f.conn.localAckExponent)
	return p.amp.CanSend(uint64(applicationOverhead(f.peer) + AckFrameSize(af)))
}

// Service advances the deadlines reported by NextDeadline.
func (f *ApplicationFlight) Service(now time.Time) {
	c := f.conn
	if c.serviceErr() != nil {
		return
	}
	// A caller can service a parked flight directly. Remove its saved
	// deadlines before changing recovery state or invoking callbacks.
	if f.tx.idle.position != 0 {
		c.route.resume()
	}
	if f.tx.phase == datagramPrepared {
		f.tx.at = now
	}
	if h := f.handshake; h != nil && h.tx.phase == datagramPrepared {
		h.tx.at = now
	}
	if cl := f.closing; cl != nil && !now.Before(cl.until) {
		c.State, f.closing = ConnClosed, nil
		f.discardHandshake()
		if h := f.handshake; h != nil {
			h.err, h.closing = cl.cause, nil
		}
		c.Scheduler.discardOutput()
	}
	if c.closing() || f.serviceIdle(now, true) {
		return
	}
	f.keys.RetirePrevious(now)
	if f.inputHeld() {
		return
	}
	if f.paths != nil {
		f.servicePaths(now)
		if c.closing() {
			return
		}
	}
	at, ok, loss, space := f.recoveryDeadline()
	if !ok || now.Before(at) {
		return
	}
	if loss {
		c.serviceLossTimers(now)
		if f.handshake != nil {
			f.handshake.serviceLoss(now)
		}
	} else if space == PNSpaceApplication {
		f.probe = true
		f.probeEpoch++
		backoff := f.ptoBackoff()
		*backoff = min(*backoff+1, 63)
	} else {
		f.handshake.armProbe(space)
	}
}
