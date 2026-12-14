// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"
	"time"
)

const (
	datagramPrepared = iota + 1
	datagramPublished
)

// DatagramOutcome classifies the actual released UDP send target.
type DatagramOutcome uint8

const (
	DatagramIndeterminate DatagramOutcome = iota // Includes short or ambiguous sends.
	DatagramSent                                 // Requires the complete sealed length.
	DatagramUnsent                               // Requires evidence of zero bytes sent.
)

type datagramSender interface {
	State() ConnState
	Service(time.Time)
	sendEligible() bool
	sendInterval(int) time.Duration
	abandonSend()
	commitSend(time.Time, int)
	resumeInput() error
	failSend() error
}

// One owner and one host attempt per sealed datagram, across all its packets.
type datagramPublication struct {
	owner     datagramSender
	id        uint64
	size      int
	at        time.Time
	interval  time.Duration
	idle      *idleClock
	phase     uint8
	levels    uint8
	eliciting bool
	paceWait  bool // the last preparation encountered the pacing limit
	closing   *flightClose
	reset     *resetPath
}

// PreparedDatagram identifies immutable ciphertext in the caller's host draft.
// Copies alias one preparation. A refused host submission preserves the handle.
type PreparedDatagram struct {
	tx *datagramPublication
	id uint64
}

// DatagramAttempt identifies one published datagram until its physical target
// releases. Logical cancellation alone leaves the attempt live.
type DatagramAttempt struct {
	tx *datagramPublication
	id uint64
}

func (t *datagramPublication) prepare(size int, eliciting bool, at time.Time) PreparedDatagram {
	t.phase, t.size, t.eliciting, t.at = datagramPrepared, size, eliciting, at
	t.id++
	return PreparedDatagram{t, t.id}
}

func (p PreparedDatagram) current() bool {
	return p.tx != nil && p.tx.id == p.id && p.tx.phase == datagramPrepared
}

// Eligible checks the connection, destination, keys, frame permissions and
// send budget at the last serviced owner time. An ACK or a stream reset can
// invalidate a waiting packet. Use EligibleAt when retrying on a later turn.
func (p PreparedDatagram) Eligible() bool { return p.current() && p.tx.owner.sendEligible() }

// EligibleAt services the flight's deadlines before checking this preparation.
// Call immediately before host submission after a wait for capacity.
func (p PreparedDatagram) EligibleAt(now time.Time) bool {
	if !p.current() {
		return false
	}
	p.tx.owner.Service(now)
	return p.Eligible()
}

// Abandon gives up an unpublished datagram and skips its sealed packet numbers.
// The owner can rebuild still-owed information and return the host draft.
func (p PreparedDatagram) Abandon() error {
	if !p.current() {
		return ErrInvalidTransition
	}
	p.tx.phase = 0
	p.tx.owner.abandonSend()
	return nil
}

// Published records successful admission, at the host's publication-time estimate.
// Call immediately after the host accepts an eligible preparation.
func (p PreparedDatagram) Published(at time.Time) (DatagramAttempt, error) {
	if !p.current() {
		return DatagramAttempt{}, ErrInvalidTransition
	}
	p.tx.phase, p.tx.at = datagramPublished, at
	p.tx.trackReset()
	p.tx.interval = p.tx.owner.sendInterval(p.tx.size)
	if c := p.tx.closing; c != nil {
		c.covered = p.tx.levels & c.due
	}
	if p.tx.eliciting {
		p.tx.idle.published(at)
	}
	return DatagramAttempt{p.tx, p.id}, nil
}

// Release settles this target once. A confirmed zero-byte result can yield a
// fresh handle for the same ciphertext. A draining or closed connection keeps
// its recorded result and yields no retry. Recover or return
// physical storage through the host, including when a protocol error is reported.
func (a DatagramAttempt) Release(outcome DatagramOutcome, written int) (PreparedDatagram, error) {
	t := a.tx
	if t == nil || t.id != a.id || t.phase != datagramPublished {
		return PreparedDatagram{}, ErrInvalidTransition
	}
	t.phase = 0
	var retry PreparedDatagram
	sent := outcome == DatagramSent && written == t.size
	t.idle.settled(sent)
	if c := t.closing; c != nil {
		if sent {
			c.due &^= c.covered
		}
		c.covered = 0
	}
	if sent {
		t.owner.commitSend(t.at, written)
	} else if state := t.owner.State(); state == ConnDraining || state == ConnClosed {
		// Recovery has retired. Only the old draft still needs release.
		t.owner.abandonSend()
	} else if outcome == DatagramUnsent && written == 0 && t.id < math.MaxUint64 {
		retry = t.prepare(t.size, t.eliciting, t.at)
	} else {
		t.settleReset(false)
		return PreparedDatagram{}, t.owner.failSend()
	}
	t.settleReset(sent)
	if err := t.owner.resumeInput(); err != nil {
		if retry.current() {
			t.phase = 0
			t.owner.abandonSend()
		}
		return PreparedDatagram{}, err
	}
	return retry, nil
}
