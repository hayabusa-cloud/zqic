// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"container/heap"
	"math/bits"
	"time"
)

// A saved service deadline requires a settled flight and no TLS step.
func (s *endpointSlot) canPark() bool {
	f := s.flight
	c := f.conn
	if c.State != ConnEstablished || f.outputHeld() || f.inputHeld() || f.probe || c.terminalStreams != nil {
		return false
	}
	if h := f.handshake; h != nil && (!h.SpaceDiscarded(PNSpaceInitial) || !h.SpaceDiscarded(PNSpaceHandshake)) {
		return false
	}
	if o := s.opening; o != nil && (len(o.out) != 0 || c.CryptoSt.ring.Available() != 0) {
		return false
	}
	return true
}

// After a dry attempt, keep the slot if a larger draft alone could help.
// A queued ACK bypasses pacing. Automatic ACKs have their own deadline.
func (s *endpointSlot) quiet() bool {
	f := s.flight
	return s.canPark() && !f.conn.Scheduler.ack.pending && (f.tx.paceWait || !f.ordinaryPending())
}

// Idle routes stay registered. The heap answers the clock query even after
// another connection's callback withdraws the minimum. Undated routes sort
// last and still participate in shutdown.
type idleQueue []*idleClock

func (q idleQueue) Len() int { return len(q) }

func (q idleQueue) Less(i, j int) bool {
	a, b := q[i], q[j]
	return a.timed && (!b.timed || a.held.Before(b.held))
}

func (q idleQueue) Swap(i, j int) {
	q[i], q[j] = q[j], q[i]
	q[i].position, q[j].position = i+1, j+1
}

func (q *idleQueue) Push(x any) {
	i := x.(*idleClock)
	*q = append(*q, i)
	i.position = len(*q)
}

func (q *idleQueue) Pop() any {
	last := len(*q) - 1
	i := (*q)[last]
	(*q)[last] = nil
	*q = (*q)[:last]
	i.position = 0
	return i
}

func (e *Endpoint) park(slot int, now time.Time) {
	f := e.slots[slot].flight
	service, send := f.deadlines(now, true)
	if send.armed && !now.Before(send.at) || service.armed && !now.Before(service.at) {
		// A larger draft can carry a due ACK on the next attempt.
		return
	}
	i := f.tx.idle
	if send.before(service) {
		f.sendAt = send.at
		heap.Push(&e.sendTimers, i)
	}
	e.parkClock(slot, i, service.at, service.armed)
}

func (e *Endpoint) parkClock(slot int, i *idleClock, at time.Time, armed bool) {
	i.held, i.timed, i.renew = at, armed, false
	heap.Push(&e.idle, i)
	e.deactivate(slot)
}

// While the host owns the record, a flight can wait for its next send
// attempt without another service visit. Credit renewal is an effect on
// a supplied turn even when the blocked clock does not name it.
func (e *Endpoint) parkOffer(slot int, at time.Time, armed bool) {
	s := &e.slots[slot]
	if !s.canPark() {
		return
	}
	i := s.flight.tx.idle
	if _, renew := i.renewalBefore(at); renew {
		return
	}
	e.offers.put(slot)
	e.parkClock(slot, i, at, armed)
}

func (i *idleClock) renewalBefore(service time.Time) (time.Time, bool) {
	if i.millis == 0 || i.flight.conn.Scheduler.recovery.waiting == 0 {
		return time.Time{}, false
	}
	// A finite idle timeout guarantees an armed service clock.
	at, ok := i.flight.reportDeadline(i.deadline(i.anchor))
	return at, ok && at.Before(service)
}

// Keep a second entry only when host capacity advances the wake. A
// delayed ACK can be the only timer on a flight without an idle timeout.
type sendQueue []*idleClock

func (q sendQueue) Len() int { return len(q) }

func (q sendQueue) Less(i, j int) bool {
	return q[i].flight.sendAt.Before(q[j].flight.sendAt)
}

func (q sendQueue) Swap(i, j int) {
	q[i], q[j] = q[j], q[i]
	q[i].flight.sendIndex, q[j].flight.sendIndex = i+1, j+1
}

func (q *sendQueue) Push(x any) {
	i := x.(*idleClock)
	*q = append(*q, i)
	i.flight.sendIndex = len(*q)
}

func (q *sendQueue) Pop() any {
	last := len(*q) - 1
	i := (*q)[last]
	(*q)[last] = nil
	*q = (*q)[:last]
	i.flight.sendIndex = 0
	return i
}

// Resume locally without posting another driver turn for input or an
// append already running on the owner.
func (r ConnRef) resume() {
	if r.ep == nil || len(r.ep.idle) == 0 {
		return
	}
	if f, ok := r.Flight(); ok && f.tx.idle.position != 0 {
		r.ep.resumeClock(f.tx.idle)
	}
}

// A send waiting for capacity needs only its next renewal before service.
// At renewal, schedule one visit in physical order. Keep the parked clocks
// so a callback before that visit can still withdraw or restart the flight.
func (e *Endpoint) scheduleRenewal(i *idleClock, now time.Time) {
	f := i.flight
	if f.sendIndex <= len(e.sendTimers) {
		// Only a new deferral needs to discover the renewal.
		at, ok := i.renewalBefore(i.held)
		if !ok {
			return
		}
		f.sendAt, i.renew = at, true
	}
	if i.renew && !now.Before(f.sendAt) {
		i.renew = false
		e.activate(f.conn.route.slot)
	}
}

// The send heap grows from the front. Elapsed sends grow from the back
// of the same storage, ordered only by remaining renewals. A flight has
// at most one entry across both heaps. sendIndex is its physical position.
type deferredQueue Endpoint

func (q *deferredQueue) Len() int { return q.deferred }

func (q *deferredQueue) at(j int) *idleClock {
	n := cap(q.sendTimers)
	return q.sendTimers[:n][n-1-j]
}

func (q *deferredQueue) Less(i, j int) bool {
	a, b := q.at(i), q.at(j)
	return a.renew && (!b.renew || a.flight.sendAt.Before(b.flight.sendAt))
}

func (q *deferredQueue) Swap(i, j int) {
	n := cap(q.sendTimers)
	q.sendTimers[:n].Swap(n-1-i, n-1-j)
}

func (q *deferredQueue) Push(x any) {
	i := x.(*idleClock)
	n := cap(q.sendTimers)
	i.flight.sendIndex = n - q.deferred
	q.deferred++
	q.sendTimers[:n][n-q.deferred] = i
}

func (q *deferredQueue) Pop() any {
	n := cap(q.sendTimers)
	i := q.at(q.deferred - 1)
	q.sendTimers[:n][n-q.deferred] = nil
	q.deferred--
	i.flight.sendIndex = 0
	return i
}

func (e *Endpoint) removeSend(i *idleClock) {
	j := i.flight.sendIndex
	if j == 0 {
		if e.offers.root != 0 {
			e.offers.remove(i.flight.conn.route.slot)
		}
		return
	}
	if j <= len(e.sendTimers) {
		heap.Remove(&e.sendTimers, j-1)
		return
	}
	heap.Remove((*deferredQueue)(e), cap(e.sendTimers)-j)
}

func (e *Endpoint) resumeClock(i *idleClock) {
	e.removeSend(i)
	heap.Remove(&e.idle, i.position-1)
	e.activate(i.flight.conn.route.slot)
}

func (q idleQueue) due(i int, now time.Time) bool {
	return i < len(q) && q[i].timed && !now.Before(q[i].held)
}

func (e *Endpoint) dueSend(now time.Time, writable bool) *idleClock {
	if q := e.sendTimers; len(q) != 0 && !now.Before(q[0].flight.sendAt) {
		return q[0]
	}
	if e.deferred != 0 {
		q := (*deferredQueue)(e)
		if writable {
			// All qualify. Removing a leaf preserves the heap.
			return q.at(e.deferred - 1)
		}
		if i := q.at(0); i.renew && !now.Before(i.flight.sendAt) {
			return i
		}
	}
	return nil
}

func (e *Endpoint) deferSend(i *idleClock, now time.Time) {
	e.scheduleRenewal(i, now)
	deferred := (*deferredQueue)(e)
	if i.flight.sendIndex > len(e.sendTimers) {
		// The deferred root has spent its renewal.
		heap.Fix(deferred, 0)
		return
	}
	heap.Pop(&e.sendTimers)
	if i.renew {
		heap.Push(deferred, i)
	} else {
		// Undated entries always belong at a leaf.
		deferred.Push(i)
	}
}

// Send order need not agree with service order. Charge each pair of
// removals a heap height, then compact once if a burst reaches the cost
// of a full pass. No callbacks can observe a partially restored set.
func (e *Endpoint) resumeSends(i *idleClock, now time.Time, writable bool) {
	work, height := len(e.idle), bits.Len(uint(len(e.idle)))
	for work >= height {
		if writable {
			e.resumeClock(i)
		} else {
			e.deferSend(i, now)
		}
		i = e.dueSend(now, writable)
		if i == nil {
			return
		}
		work -= height
	}
	// Rebuild both ends from the independent service queue.
	clear(e.sendTimers)
	clear(e.sendTimers[cap(e.sendTimers)-e.deferred : cap(e.sendTimers)])
	e.deferred = 0
	deferred := (*deferredQueue)(e)
	idle, sendTimers := e.idle[:0], e.sendTimers[:0]
	for _, i := range e.idle {
		f := i.flight
		if f.sendIndex != 0 {
			if f.sendIndex <= len(e.sendTimers) && now.Before(f.sendAt) {
				sendTimers.Push(i)
			} else if !writable {
				e.scheduleRenewal(i, now)
				deferred.Push(i)
			} else {
				i.position, f.sendIndex = 0, 0
				e.activate(f.conn.route.slot)
				continue
			}
		}
		idle.Push(i)
	}
	clear(e.idle[len(idle):])
	e.idle, e.sendTimers = idle, sendTimers
	heap.Init(&e.idle)
	heap.Init(&e.sendTimers)
	heap.Init(deferred)
}

// Restore the due set before running callbacks. The physical pass orders
// them, so the heap need not sort a burst of expiries.
func (e *Endpoint) resumeDue(now time.Time, writable bool) {
	// Mark earlier renewals first. A coincident service deadline
	// removes the parked clock and takes precedence over renewal.
	if i := e.dueSend(now, writable); i != nil {
		e.resumeSends(i, now, writable)
	}
	if !e.idle.due(0, now) {
		return
	}
	// Every ancestor of a due clock is due. Keep i and its ancestors in
	// place until both subtrees have no due clocks left.
	for i := 0; ; {
		if last := len(e.idle) - 1; last > i && e.idle.due(last, now) {
			e.resumeLast()
			continue
		}
		left := 2*i + 1
		if e.idle.due(left, now) {
			i = left
			continue
		}
		if e.idle.due(left+1, now) {
			i = left + 1
			continue
		}
		// Any replacement is outside the cut and can only move down.
		// The parent remains due at the same index.
		e.resumeClock(e.idle[i])
		if i == 0 {
			return
		}
		i = (i - 1) / 2
	}
}

func (e *Endpoint) resumeLast() {
	i := e.idle.Pop().(*idleClock)
	e.removeSend(i)
	e.activate(i.flight.conn.route.slot)
}

func (e *Endpoint) resumeAll() {
	for len(e.sendTimers) != 0 {
		e.sendTimers.Pop()
	}
	for e.deferred != 0 {
		(*deferredQueue)(e).Pop()
	}
	for len(e.idle) != 0 {
		e.resumeLast()
	}
}
