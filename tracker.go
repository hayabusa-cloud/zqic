// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"slices"
	"time"
)

const maxTrackedPackets = 256

// SentPacketTracker records outstanding packets for loss detection and
// congestion control. The ordinary history fits in a fixed ring. A probe
// sent while the ring is full can extend the history until feedback arrives.
type SentPacketTracker struct {
	entries      [maxTrackedPackets]SentPacket
	limits       [maxTrackedPackets]*streamLimit // receive limits and send limits in frame order
	pending      [maxTrackedPackets]SentPacket
	probes       []SentPacket // exceptional PTO sends beyond the ordinary ring
	extraPending []SentPacket // scratch when the live history exceeds pending
	head         int
	count        int
	holes        int // removed entries within the occupied ring span
	bbr          *bbrPacketTracker
	// ACK-only packets carry no flight charge. Their send times can still
	// supply an RTT sample while an earlier eliciting packet is outstanding.
	inlineTimes [16]packetTime
	ackTimes    []packetTime
}

// Only a BBR path needs per-packet delivery samples. Slots move with the
// associated packets during compaction, independently of their send times.
type bbrPacketTracker struct {
	controller *BBR
	samples    [maxTrackedPackets]bbrDelivery
}

type packetTime struct {
	pn int64
	at time.Time
}

func (t *SentPacketTracker) recordACKOnly(pn int64, at time.Time) {
	t.pruneTimes()
	if t.count == 0 && len(t.probes) == 0 {
		return
	}
	if t.ackTimes == nil {
		t.ackTimes = t.inlineTimes[:0]
	}
	t.ackTimes = append(t.ackTimes, packetTime{pn, at})
}

func (t *SentPacketTracker) pruneTimes() {
	t.compactHead()
	if t.count == 0 && len(t.probes) == 0 {
		t.ackTimes = nil
		return
	}
	first := t.entries[t.head].PacketNumber
	if t.count == 0 {
		first = t.probes[0].PacketNumber
	}
	n := 0
	for n < len(t.ackTimes) && t.ackTimes[n].pn < first {
		n++
	}
	if n != 0 {
		t.ackTimes = t.ackTimes[:copy(t.ackTimes, t.ackTimes[n:])]
	}
}

type ackObservation struct {
	at        time.Time
	largest   bool
	eliciting bool
}

// Each carrier discharges its own flight charge. The largest packet's send
// time and the eliciting packet can come from different sends on this path.
func (t *SentPacketTracker) settleACK(af *AckFrame, firstPN int64, now time.Time, cc CongestionController, oldPath map[int64]time.Time, path *Path) ackObservation {
	var ack ackObservation
	keep := 0
	for _, stamp := range t.ackTimes {
		if AckContains(af, stamp.pn) {
			if stamp.pn == af.LargestAcked && stamp.pn >= firstPN {
				ack.at, ack.largest = stamp.at, true
			}
		} else {
			t.ackTimes[keep] = stamp
			keep++
		}
	}
	t.ackTimes = t.ackTimes[:keep]
	var delivered, newestSlot int
	var newestSent time.Time
	for _, sp := range t.Pending() {
		if !AckContains(af, sp.PacketNumber) {
			continue
		}
		_, slot := t.remove(sp.PacketNumber, nil)
		if sp.PacketNumber < firstPN {
			delete(oldPath, sp.PacketNumber)
			continue
		}
		if path != nil {
			path.olia.acknowledge(sp.Size)
		}
		if t.bbr != nil {
			// Pending visits live packets in send order.
			delivered += sp.Size
			newestSent, newestSlot = sp.TimeSent, slot
		} else {
			cc.OnPacketAcked(sp.Size, sp.TimeSent, now)
		}
		ack.eliciting = ack.eliciting || sp.AckEliciting
		if sp.PacketNumber == af.LargestAcked {
			ack.at, ack.largest = sp.TimeSent, true
		}
	}
	if delivered > 0 {
		b := t.bbr.controller
		sample := &t.bbr.samples[newestSlot]
		b.ack(delivered, newestSent.Sub(b.flightStart), now, sample, sample.delivered >= b.nextRoundDel)
	}
	t.pruneTimes()
	return ack
}

func (t *SentPacketTracker) settleLost(packets []int64, firstPN int64, now time.Time, cc CongestionController, oldPath map[int64]time.Time, path *Path, retry *Scheduler) {
	batch, grouped := cc.(interface {
		OnPacketsLost(int, time.Time, time.Time)
	})
	var latest time.Time
	bytes := 0
	for _, pn := range packets {
		sp, slot := t.remove(pn, retry)
		if slot < 0 {
			continue
		}
		if pn < firstPN {
			delete(oldPath, pn)
			continue
		}
		if path != nil {
			path.olia.lose(sp.TimeSent, now)
		}
		if !grouped {
			cc.OnPacketLost(sp.Size, now)
			continue
		}
		if bytes == 0 || sp.TimeSent.After(latest) {
			latest = sp.TimeSent
		}
		bytes += sp.Size
	}
	if bytes > 0 {
		batch.OnPacketsLost(bytes, latest, now)
	}
	t.pruneTimes()
}

// Track records a newly sent packet. It returns false for a negative packet
// number or when the ordinary history is full.
func (t *SentPacketTracker) Track(sp SentPacket) bool {
	if sp.PacketNumber < 0 || !t.canTrack() {
		return false
	}
	t.trackReserved(sp)
	return true
}

func (t *SentPacketTracker) trackReserved(sp SentPacket) int {
	slot := (t.head + t.count) & (len(t.entries) - 1)
	t.entries[slot] = sp
	t.count++
	return slot
}

func (t *SentPacketTracker) trackSent(sp SentPacket, cc CongestionController, limits *sentLimits) {
	slot := t.trackReserved(sp)
	if limits != nil {
		limits.bind(&t.limits[slot])
	}
	if t.bbr != nil {
		t.bbr.samples[slot] = t.bbr.controller.packetSent(sp.Size, sp.TimeSent)
	} else {
		cc.OnPacketSent(sp.Size, sp.TimeSent)
	}
}

func (t *SentPacketTracker) canTrack() bool {
	if t.count < len(t.entries) && len(t.probes) == 0 {
		return true
	}
	return t.reclaim()
}

// hasRoom checks live occupancy without moving records in the ring.
func (t *SentPacketTracker) hasRoom() bool {
	return t.Len()-t.holes < len(t.entries)
}

// Older feedback can reopen the ordinary window while probes are still live.
// Move those probes, already charged, ahead of the next ordinary insertion.
func (t *SentPacketTracker) reclaim() bool {
	if !t.hasRoom() {
		return false
	}
	if t.Len() >= len(t.entries) {
		t.compact()
	}
	for _, sp := range t.probes {
		t.trackReserved(sp)
	}
	t.probes = t.probes[:0]
	return true
}

func (t *SentPacketTracker) compact() {
	live := 0
	for i := range t.count {
		src := (t.head + i) % len(t.entries)
		sp := t.entries[src]
		if sp.PacketNumber >= 0 {
			if live != i {
				dst := (t.head + live) % len(t.entries)
				t.entries[dst] = sp
				if first := t.limits[src]; first != nil {
					t.limits[dst], t.limits[src] = first, nil
					first.link = &t.limits[dst]
				}
				if t.bbr != nil {
					t.bbr.samples[dst] = t.bbr.samples[src]
				}
			}
			live++
		}
	}
	t.count = live
	t.holes = 0
}

// Remove marks a packet as acknowledged and removes it.
// Returns the packet and true if found, false otherwise.
func (t *SentPacketTracker) Remove(pn int64) (SentPacket, bool) {
	sp, slot := t.remove(pn, nil)
	return sp, slot >= 0
}

func (t *SentPacketTracker) remove(pn int64, retry *Scheduler) (SentPacket, int) {
	if pn < 0 {
		return SentPacket{}, -1
	}
	for i := 0; i < t.count; i++ {
		idx := (t.head + i) & (len(t.entries) - 1)
		if t.entries[idx].PacketNumber == pn {
			sp := t.entries[idx]
			if t.limits[idx] != nil {
				t.settleLimits(idx, retry)
			}
			if i == 0 {
				t.head = (t.head + 1) & (len(t.entries) - 1)
				t.count--
			} else {
				// Mark as removed; slot stays occupied in ring
				t.entries[idx].PacketNumber = -1
				t.entries[idx].AckEliciting = false
				t.holes++
			}
			return sp, idx
		}
	}
	for i, sp := range t.probes {
		if sp.PacketNumber == pn {
			t.probes = t.probes[:i+copy(t.probes[i:], t.probes[i+1:])]
			return sp, maxTrackedPackets + i
		}
	}
	return SentPacket{}, -1
}

// Pending returns all unacknowledged sent packets for loss detection. The
// returned slice references tracker scratch storage and must not be retained.
func (t *SentPacketTracker) Pending() []SentPacket {
	t.compactHead()
	dst := t.pending[:0]
	if live := t.Len() - t.holes; live > len(t.pending) {
		t.extraPending = slices.Grow(t.extraPending, live)
		dst = t.extraPending
	}
	if t.holes == 0 {
		first := min(t.count, len(t.entries)-t.head)
		dst = append(dst, t.entries[t.head:t.head+first]...)
		dst = append(dst, t.entries[:t.count-first]...)
	} else {
		for i := range t.count {
			idx := (t.head + i) & (len(t.entries) - 1)
			if t.entries[idx].PacketNumber >= 0 {
				dst = append(dst, t.entries[idx])
			}
		}
	}
	return append(dst, t.probes...)
}

// Len returns the number of ring slots in use, including
// soft-deleted entries. Use Pending() for live packets only.
func (t *SentPacketTracker) Len() int {
	return t.count + len(t.probes)
}

// OldestSentTime returns the send time of the oldest tracked packet,
// or zero time if empty.
func (t *SentPacketTracker) OldestSentTime() time.Time {
	t.compactHead()
	if t.count == 0 {
		if len(t.probes) != 0 {
			return t.probes[0].TimeSent
		}
		return time.Time{}
	}
	return t.entries[t.head].TimeSent
}

func (t *SentPacketTracker) compactHead() {
	for t.count > 0 && t.entries[t.head].PacketNumber == -1 {
		t.head = (t.head + 1) % len(t.entries)
		t.count--
		t.holes--
	}
}

// A PTO may elicit feedback even when all ordinary receipt slots carry live
// charges. Exceptional probes remain in send order after the ordinary ring.
func (t *SentPacketTracker) trackProbe(sp SentPacket, cc *NewReno) {
	t.probes = append(t.probes, sp)
	cc.OnPacketSent(sp.Size, sp.TimeSent)
}
