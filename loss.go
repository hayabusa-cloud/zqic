// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"
	"time"
)

// LossDetector estimates RTT and identifies lost packets per RFC 9002.
// The caller serializes access, tracks packets by packet-number space and
// owns timer scheduling. Initialize with NewLossDetector.
type LossDetector struct {
	// kPacketThreshold per RFC 9002 §6.1.1
	PacketThreshold int64
	// kTimeThreshold per RFC 9002 §6.1.2
	TimeThreshold float64

	latestRTT   time.Duration
	smoothedRTT time.Duration
	rttVar      time.Duration
	minRTT      time.Duration
	firstRTT    bool

	lost [256]int64
}

const (
	initialRTT           = 333 * time.Millisecond
	defaultTimeThreshold = 9.0 / 8
)

// NewLossDetector creates a loss detector with RFC 9002 defaults, including
// a 333 ms initial RTT estimate. The first RTT sample replaces this estimate.
func NewLossDetector() *LossDetector {
	return &LossDetector{
		PacketThreshold: 3,
		TimeThreshold:   defaultTimeThreshold,
		smoothedRTT:     initialRTT,
		rttVar:          initialRTT / 2,
		firstRTT:        true,
	}
}

// SentPacket records metadata for a sent packet needed for loss detection.
type SentPacket struct {
	PacketNumber int64
	TimeSent     time.Time
	AckEliciting bool
	Size         int
	Space        PacketNumberSpace
}

// UpdateRTT updates the RTT estimator with nonnegative durations per RFC 9002 §5.3.
func (ld *LossDetector) UpdateRTT(ackDelay time.Duration, latestRTT time.Duration) {
	ld.latestRTT = latestRTT

	if ld.firstRTT {
		ld.minRTT = latestRTT
		ld.smoothedRTT = latestRTT
		ld.rttVar = latestRTT / 2
		ld.firstRTT = false
		return
	}

	if latestRTT < ld.minRTT {
		ld.minRTT = latestRTT
	}

	adjustedRTT := latestRTT
	if latestRTT-ld.minRTT >= ackDelay {
		adjustedRTT = latestRTT - ackDelay
	}

	diff := ld.smoothedRTT - adjustedRTT
	if diff < 0 {
		diff = -diff
	}
	// A signed shift rounds the change down to whole nanoseconds. Computing
	// the change keeps the weighted mean in range even for large samples.
	ld.rttVar += (diff - ld.rttVar) >> 2
	ld.smoothedRTT += (adjustedRTT - ld.smoothedRTT) >> 3
}

// SmoothedRTT returns the current smoothed RTT estimate.
func (ld *LossDetector) SmoothedRTT() time.Duration {
	return ld.smoothedRTT
}

// RTTVar returns the current RTT variance.
func (ld *LossDetector) RTTVar() time.Duration {
	return ld.rttVar
}

// MinRTT returns the minimum observed RTT.
func (ld *LossDetector) MinRTT() time.Duration {
	return ld.minRTT
}

// LossDelay returns the time threshold for declaring a packet lost
// per RFC 9002 §6.1.2, capped at the largest representable duration.
func (ld *LossDetector) LossDelay() time.Duration {
	rtt := max(ld.smoothedRTT, ld.latestRTT)
	if ld.TimeThreshold == defaultTimeThreshold {
		extra := rtt / 8
		if rtt > math.MaxInt64-extra {
			return math.MaxInt64
		}
		return max(time.Millisecond, rtt+extra)
	}
	delay := float64(rtt) * ld.TimeThreshold
	if delay >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	return max(time.Millisecond, time.Duration(delay))
}

// DetectLoss identifies unacknowledged packets lost by packet or time threshold.
// sent and largestAcked must belong to one packet-number space. The caller
// supplies time and removes returned packets from its tracking state.
// Results borrow detector scratch until the next call; up to 256 lost packets
// fit without allocation. Larger result sets may allocate.
func (ld *LossDetector) DetectLoss(sent []SentPacket, largestAcked int64, now time.Time) []int64 {
	lost, _, _ := ld.detectLoss(sent, largestAcked, now, nil)
	return lost
}

func (ld *LossDetector) detectLoss(sent []SentPacket, largestAcked int64, now time.Time, oldPath map[int64]time.Time) ([]int64, time.Time, bool) {
	dst := ld.lost[:0]
	var next time.Time
	armed := false
	lossDelay := ld.LossDelay()

	for i := range sent {
		sp := &sent[i]
		if sp.PacketNumber > largestAcked {
			continue
		}
		deadline, old := oldPath[sp.PacketNumber]
		if !old {
			deadline = sp.TimeSent.Add(lossDelay)
		}
		if ld.thresholdReached(largestAcked-sp.PacketNumber, now, deadline) {
			dst = append(dst, sp.PacketNumber)
		} else if !armed || deadline.Before(next) {
			next, armed = deadline, true
		}
	}
	return dst, next, armed
}

// gap is the distance below the largest acknowledged number in this space.
func (ld *LossDetector) thresholdReached(gap int64, now, deadline time.Time) bool {
	return gap >= ld.PacketThreshold || !now.Before(deadline)
}

// PTO returns the probe timeout per RFC 9002 §6.2.1:
//
//	PTO = smoothed_rtt + max(4*rttvar, kGranularity)
//
// The variance term has a 1 ms floor. The result is capped at the largest
// representable duration. The caller accounts for the peer's max_ack_delay.
func (ld *LossDetector) PTO() time.Duration {
	room := time.Duration(math.MaxInt64) - ld.smoothedRTT
	if room < time.Millisecond || ld.rttVar > room/4 {
		return math.MaxInt64
	}
	return ld.smoothedRTT + max(time.Millisecond, 4*ld.rttVar)
}
