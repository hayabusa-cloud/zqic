// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"
	"sort"
	"time"
)

// Only abandoned seals create holes. Words are appended in increasing order.
// A write key admits at most 2^23 seals, bounding even alternating outcomes.
type skippedWord struct {
	word int64
	bits uint64
}

type skippedNumbers []skippedWord

func (s *skippedNumbers) add(pn int64) {
	word := pn >> 6
	n := len(*s)
	if n == 0 || (*s)[n-1].word != word {
		*s = append(*s, skippedWord{word: word})
		n++
	}
	(*s)[n-1].bits |= 1 << uint(pn&63)
}

func (s skippedNumbers) overlaps(lo, hi int64) bool {
	first, last := lo>>6, hi>>6
	i := sort.Search(len(s), func(i int) bool { return s[i].word >= first })
	for ; i < len(s) && s[i].word <= last; i++ {
		mask := uint64(math.MaxUint64)
		if s[i].word == first {
			mask <<= uint(lo & 63)
		}
		if s[i].word == last {
			mask &= math.MaxUint64 >> uint(63-(hi&63))
		}
		if s[i].bits&mask != 0 {
			return true
		}
	}
	return false
}

func (s *handshakeSpace) hasReceiptRoom() bool { return s.inFlight < maxTrackedPackets }

// A live flight charge cannot be evicted. Forgetting a settled/lost carrier
// can delay CRYPTO reclamation but cannot release an unacknowledged byte.
func (s *handshakeSpace) slot() int {
	oldest := -1
	for i := range s.receipts {
		r := &s.receipts[i]
		if !r.valid {
			return i
		}
		if !r.flight && (oldest < 0 || r.PacketNumber < s.receipts[oldest].PacketNumber) {
			oldest = i
		}
	}
	return oldest
}

func (f *HandshakeFlight) commit(space PacketNumberSpace, p *handshakePacket, at time.Time) {
	s := &f.space[space]
	f.startValidationClock(at)
	if p.hasACK && p.ackEpoch == s.ackEpoch {
		s.ack.ACKSent(at)
	}
	r := handshakeReceipt{
		SentPacket: SentPacket{PacketNumber: p.pn, TimeSent: at, AckEliciting: p.eliciting(), Size: p.size, Space: space},
		lo:         p.lo, hi: p.hi, valid: true, flight: p.inFlight(),
	}
	if i := s.slot(); i >= 0 {
		s.receipts[i] = r
	} else if r.flight {
		s.receipts = append(s.receipts, r)
	}
	if r.flight {
		s.inFlight++
		f.cc.OnPacketSent(p.size, at)
	}
	if p.eliciting() {
		s.lastSent = at
	}
	for off := max(s.base, p.lo); off < p.hi; off++ {
		if i := s.index(off); s.carrier[i] >= 0 {
			s.carrier[i] = int32(p.pn + 1)
		}
	}
	if p.lo <= s.nextDue {
		s.nextDue = max(s.nextDue, p.hi)
	}
	if p.probe && s.probeEpoch == p.probeEpoch {
		s.probe = false
	}
}

func (f *HandshakeFlight) startValidationClock(at time.Time) {
	if !f.started || at.After(f.validationAt) {
		f.validationAt, f.started = at, true
	}
}

func (f *HandshakeFlight) acknowledge(space PacketNumberSpace, af *AckFrame, now time.Time) bool {
	s := &f.space[space]
	if af.LargestAcked >= s.pn.LargestSent {
		return false
	}
	if p := &f.output.packet[space]; f.tx.phase != 0 && p.size > 0 && AckContains(af, p.pn) {
		return false
	}
	for _, r := range af.RangesView() {
		if s.skipped.overlaps(r.Smallest, r.Largest) {
			return false
		}
	}
	// A known unsent number is still an error across Retry. Feedback
	// confined to the retired flight cannot advance the new loss clock.
	if af.LargestAcked < s.recoveryStart {
		return true
	}
	var at time.Time
	var largest, eliciting bool
	progress := af.LargestAcked > s.pn.LargestAcked
	for i := range s.receipts {
		r := &s.receipts[i]
		if !r.valid || !AckContains(af, r.PacketNumber) {
			continue
		}
		progress = true
		if r.PacketNumber == af.LargestAcked {
			largest, at = true, r.TimeSent
		}
		eliciting = eliciting || r.AckEliciting
		if r.flight {
			s.inFlight--
			f.cc.OnPacketAcked(r.Size, r.TimeSent, now)
		}
		for off := max(s.base, r.lo); off < r.hi; off++ {
			s.carrier[s.index(off)] = -1
		}
		*r = handshakeReceipt{}
	}
	for s.base < s.end && s.carrier[s.index(s.base)] < 0 {
		s.base++
	}
	if largest && eliciting && !now.Before(at) {
		f.loss.UpdateRTT(0, now.Sub(at))
		f.cc.OnRTTUpdate(f.loss.SmoothedRTT(), f.loss.MinRTT())
	}
	if space == PNSpaceHandshake {
		f.peerValidated = true
	}
	if eliciting {
		if f.role == ServerRole || f.peerValidated {
			f.backoff = 0
		}
		s.probe = false
	}
	if progress {
		f.startValidationClock(now)
	}
	s.pn.RecordAck(af.LargestAcked)
	f.detect(space, now)
	return true
}

func (f *HandshakeFlight) detect(space PacketNumberSpace, now time.Time) {
	s := &f.space[space]
	lossDelay := f.loss.LossDelay()
	var newest time.Time
	n := 0
	for i := range s.receipts {
		r := &s.receipts[i]
		gap := s.pn.LargestAcked - r.PacketNumber
		if !r.flight || gap < 0 || !f.loss.thresholdReached(gap, now, r.TimeSent.Add(lossDelay)) {
			continue
		}
		if n == 0 || r.TimeSent.After(newest) {
			newest = r.TimeSent
		}
		n += r.Size
		r.flight = false
		s.inFlight--
		for off := max(s.base, r.lo); off < r.hi; off++ {
			if i := s.index(off); s.carrier[i] == int32(r.PacketNumber+1) {
				s.carrier[i] = 0
				s.nextDue = min(s.nextDue, off)
			}
		}
	}
	if n > 0 {
		f.cc.OnPacketsLost(n, newest, now)
	}
}

func (f *HandshakeFlight) deadlines() (lossAt, probeAt time.Time, haveLoss, haveProbe bool, probeSpace PacketNumberSpace) {
	if f.inputHeld() || f.err != nil || f.closing != nil {
		return
	}
	pto := backedOffPTO(f.loss.PTO(), f.backoff)
	probing := f.space[0].probe || f.space[1].probe
	inFlight := false
	for i := range f.space {
		s := &f.space[i]
		if s.discarded {
			continue
		}
		active := false
		for j := range s.receipts {
			r := &s.receipts[j]
			if !r.flight {
				continue
			}
			active = active || r.AckEliciting
			if r.PacketNumber <= s.pn.LargestAcked {
				at := r.TimeSent.Add(f.loss.LossDelay())
				if !haveLoss || at.Before(lossAt) {
					lossAt, haveLoss = at, true
				}
			}
		}
		inFlight = inFlight || active
		minimum := f.overhead(PacketNumberSpace(i)) + 1
		if i == int(PNSpaceInitial) {
			minimum = MaxDatagramSize
		}
		if active && !probing && f.amp.CanSend(uint64(minimum)) {
			at := s.lastSent.Add(pto)
			if !haveProbe || at.Before(probeAt) {
				probeAt, haveProbe, probeSpace = at, true, PacketNumberSpace(i)
			}
		}
	}
	if !inFlight && !probing && f.role == ClientRole && f.started && !f.peerValidated {
		space := PNSpaceInitial
		if f.space[PNSpaceHandshake].key != nil {
			space = PNSpaceHandshake
		}
		if f.space[space].key != nil {
			probeAt, haveProbe, probeSpace = f.validationAt.Add(pto), true, space
		}
	}
	return
}

// NextDeadline returns the next loss, probe or blocked send's pacing deadline. A client
// awaiting address validation also probes an empty flight. A pending early
// ACK waits for its host target before any timer.
// In closing or draining the only timer is retirement. Newly queued CRYPTO,
// an immediate ACK and an armed probe are send work.
func (f *HandshakeFlight) NextDeadline() (time.Time, bool) {
	return f.nextDeadline(true)
}

func (f *HandshakeFlight) nextDeadline(writable bool) (time.Time, bool) {
	if f.closing != nil && f.err == nil {
		return f.closing.until, true
	}
	loss, probe, hasLoss, hasProbe, _ := f.deadlines()
	if hasLoss {
		probe, hasProbe = loss, true
	}
	if writable && f.tx.paceWait && f.err == nil && f.tx.phase == 0 && !f.inputHeld() &&
		(f.application == nil || f.application.tx.phase == 0) && (!hasProbe || f.cc.nextSend.Before(probe)) {
		return f.cc.nextSend, true
	}
	return probe, hasProbe
}

// Service handles due recovery timers. A PTO schedules a probe. Only packet
// and time thresholds can declare an outstanding packet lost.
func (f *HandshakeFlight) Service(now time.Time) {
	if f.application != nil {
		f.application.Service(now)
		return
	}
	if f.tx.phase == datagramPrepared {
		f.tx.at = now
	}
	if c := f.closing; c != nil {
		if !now.Before(c.until) {
			f.fail(c.cause)
		}
		return
	}
	loss, probe, hasLoss, hasProbe, space := f.deadlines()
	if hasLoss {
		if !now.Before(loss) {
			f.serviceLoss(now)
		}
	} else if hasProbe && !now.Before(probe) {
		f.armProbe(space)
	}
}

func (f *HandshakeFlight) serviceLoss(now time.Time) {
	for i := range f.space {
		if !f.space[i].discarded {
			f.detect(PacketNumberSpace(i), now)
		}
	}
}

func (f *HandshakeFlight) armProbe(space PacketNumberSpace) {
	f.space[space].probe = true
	f.space[space].probeEpoch++
	f.backoff = min(f.backoff+1, 63)
}
