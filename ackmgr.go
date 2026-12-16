// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "time"

// Local receive history also determines the inline capacity of ACK values.
const maxLocalACKRanges = 32

// The largest encoded inline prefix must fit Frame.ackExtraOffset.
const _ uint16 = 4*8 + (maxLocalACKRanges-1)*2*8

// An epoch counts ACK work since the report ending at largestAckedPN.
type ackEpoch struct {
	largestAckedPN int64
	pending        int64
	epochStart     time.Time // receive time of the first pending packet
	immediateACK   bool      // explicit request or reordering trigger
}

// AckManager tracks received packets and when to generate ACK frames, using
// RFC 9000 defaults or draft-ietf-quic-ack-frequency-14 policy. The caller
// serializes access and supplies authenticated, eligible packets from one
// packet-number space. Received history retains up to 32 ranges.
type AckManager struct {
	// Current ACK parameters
	threshold   uint64        // ack-eliciting packets before ACK
	maxAckDelay time.Duration // maximum delay before ACK
	reordering  uint64        // packet reordering threshold; zero disables it

	// Negotiation state
	localSeq  uint64 // next sequence number for outgoing ACK_FREQUENCY
	remoteSeq uint64 // next acceptable incoming ACK_FREQUENCY sequence

	// Both epochs use the same received ranges while a sealed ACK awaits its send result.
	ackEpoch
	afterSeal *ackEpoch // epoch that survives a full send of the outstanding ACK

	received        packetHistory
	largestRecvTime time.Time // time of the largest packet in the report
	largestRecvPN   int64     // largest ack-eliciting packet, possibly smaller
}

// NewAckManager creates an ACK manager with RFC 9000 defaults:
// threshold=1 (ACK after more than one packet), maxAckDelay=25ms.
func NewAckManager() *AckManager {
	return &AckManager{
		threshold:     1,
		maxAckDelay:   25 * time.Millisecond,
		reordering:    1,
		largestRecvPN: -1,
		ackEpoch:      ackEpoch{largestAckedPN: -1},
	}
}

// OnPacketReceived records a received packet. Only ack-eliciting packets open
// an ACK epoch. Other packets are included in ACKs sent for another reason.
// pn must be a validated QUIC packet number in this manager's space.
// Duplicate packets and numbers at or below a discarded range are ignored.
// The caller should check ShouldACK after calling this.
func (am *AckManager) OnPacketReceived(pn int64, ackEliciting bool, now time.Time) {
	if !am.received.record(pn) {
		return
	}
	if pn == am.received.ranges[0].Largest {
		am.largestRecvTime = now
	}
	if !ackEliciting {
		return
	}
	am.largestRecvPN = max(am.largestRecvPN, pn)
	am.recordEliciting(&am.ackEpoch, pn, now)
	if am.afterSeal != nil {
		am.recordEliciting(am.afterSeal, pn, now)
	}
}

func (am *AckManager) finishPacket(pn int64, urgency ackUrgency, now time.Time) {
	am.OnPacketReceived(pn, urgency != ackNotElicited, now)
	if urgency == ackImmediate {
		am.OnImmediateACK()
	}
}

func (am *AckManager) recordEliciting(e *ackEpoch, pn int64, now time.Time) {
	if e.pending == 0 {
		e.epochStart = now
	}
	e.pending++
	if !e.immediateACK && am.reordering > 0 && am.ackOnReordering(pn, e.largestAckedPN) {
		e.immediateACK = true
	}
}

func (am *AckManager) ackOnReordering(pn, largestAckedPN int64) bool {
	threshold := int64(am.reordering)
	reportedMissing := largestAckedPN - threshold
	if pn <= reportedMissing {
		return true
	}
	// A nonempty reordering window has a missing packet unless one
	// contiguous range covers it. Search from the newest packets first.
	lo, hi := max(int64(0), reportedMissing+1), am.largestRecvPN-threshold
	if hi < lo {
		return false
	}
	for _, r := range am.received.ranges[:am.received.n] {
		if r.Smallest <= hi {
			return r.Largest < hi || r.Smallest > lo
		}
	}
	return true
}

// ShouldACK returns true if an ACK should be generated now.
// This considers packet count threshold, delay timeout,
// IMMEDIATE_ACK requests, and reordering signals.
func (am *AckManager) ShouldACK(now time.Time) bool {
	at, pending := am.deadline(now)
	return pending && !now.Before(at)
}

// deadline reads the current epoch without committing its ranges.
func (am *AckManager) deadline(now time.Time) (time.Time, bool) {
	if am.pending == 0 {
		return time.Time{}, false
	}
	if am.immediateACK || uint64(am.pending) > am.threshold {
		return now, true
	}
	return am.epochStart.Add(am.maxAckDelay), true
}

// ACKSent commits the current cumulative AckFrame and clears its pending epoch.
// Call it after committing that output, before receiving another packet.
func (am *AckManager) ACKSent(now time.Time) {
	if am.received.n > 0 {
		am.largestAckedPN = am.received.ranges[0].Largest
	}
	am.pending = 0
	am.epochStart = time.Time{}
	am.immediateACK = false
}

// OnImmediateACK handles receipt of an IMMEDIATE_ACK frame.
func (am *AckManager) OnImmediateACK() {
	am.immediateACK = true
	if am.afterSeal != nil {
		am.afterSeal.immediateACK = true
	}
}

// OnAckFrequency processes an incoming ACK_FREQUENCY frame.
// It returns false for an obsolete sequence or a requested delay of 2^14 ms
// or greater. The caller validates extension/packet eligibility, QUIC varint
// bounds and the advertised minimum delay before calling this method.
func (am *AckManager) OnAckFrequency(f AckFreqFrame) bool {
	applied, _ := am.onAckFrequency(f, 0)
	return applied
}

func (am *AckManager) onAckFrequency(f AckFreqFrame, minDelay uint64) (bool, TransportError) {
	if f.SequenceNumber < am.remoteSeq {
		return false, 0
	}
	if f.RequestMaxAckDelay < minDelay || f.RequestMaxAckDelay >= (1<<14)*1000 {
		return false, ProtocolViolation
	}
	am.remoteSeq = f.SequenceNumber + 1
	am.threshold = f.AckElicitingThreshold
	am.maxAckDelay = time.Duration(f.RequestMaxAckDelay) * time.Microsecond
	am.reordering = f.ReorderingThreshold
	return true, 0
}

// AckFrame returns cumulative ranges with delay already in encoded wire units.
func (am *AckManager) AckFrame(delay int64) AckFrame {
	var af AckFrame
	if am.received.n == 0 {
		return af
	}
	first := am.received.ranges[0]
	af.LargestAcked = first.Largest
	af.AckDelay = delay
	af.FirstAckRange = first.Largest - first.Smallest
	af.RangeCount = copy(af.ranges[:], am.received.ranges[:am.received.n])
	return af
}

func (am *AckManager) ackFrame(now time.Time, exponent uint8) AckFrame {
	return am.AckFrame(am.ackDelay(now) >> exponent)
}

func (am *AckManager) ackDelay(now time.Time) int64 {
	if am.received.n == 0 || now.Before(am.largestRecvTime) {
		return 0
	}
	return now.Sub(am.largestRecvTime).Microseconds()
}

// BuildAckFrequency creates an ACK_FREQUENCY frame with the current
// local parameters. Increments the local sequence number.
func (am *AckManager) BuildAckFrequency(threshold uint64, maxDelay time.Duration, reorder bool) AckFreqFrame {
	var reorderThreshold uint64
	if reorder {
		reorderThreshold = 1
	}
	f := AckFreqFrame{
		SequenceNumber:        am.localSeq,
		AckElicitingThreshold: threshold,
		RequestMaxAckDelay:    uint64(maxDelay / time.Microsecond),
		ReorderingThreshold:   reorderThreshold,
	}
	am.localSeq++
	return f
}

// Threshold returns the current ack-eliciting packet threshold.
func (am *AckManager) Threshold() uint64 { return am.threshold }

// MaxAckDelay returns the current maximum ACK delay.
func (am *AckManager) MaxAckDelay() time.Duration { return am.maxAckDelay }

// Pending returns the count of unacknowledged ack-eliciting packets.
func (am *AckManager) Pending() int64 { return am.pending }

// LargestRecvPN returns the largest received ack-eliciting packet number.
func (am *AckManager) LargestRecvPN() int64 { return am.largestRecvPN }
