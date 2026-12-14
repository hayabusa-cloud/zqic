// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"
	"math/bits"
	"time"
)

// CongestionController receives send, acknowledgment, loss and RTT events
// for one path. NewReno and BBR implement this interface.
type CongestionController interface {
	OnPacketSent(bytes int, now time.Time)
	OnPacketAcked(bytes int, sentTime time.Time, now time.Time)
	OnPacketLost(bytes int, now time.Time)
	OnRTTUpdate(smoothedRTT time.Duration, minRTT time.Duration)
	CongestionWindow() int
	InSlowStart() bool
	InRecovery() bool
}

// MaxDatagramSize is the default maximum UDP payload per RFC 9002 §7.2.
const MaxDatagramSize = 1200

// InitialWindow computes the initial congestion window per RFC 9002 §7.2.
func InitialWindow() int {
	minVal := 2 * MaxDatagramSize
	tenPackets := 10 * MaxDatagramSize
	fourteenK := 14720
	if tenPackets < fourteenK {
		if minVal > tenPackets {
			return minVal
		}
		return tenPackets
	}
	if minVal > fourteenK {
		return minVal
	}
	return fourteenK
}

// MinimumWindow is the minimum congestion window per RFC 9002 §7.2.
const MinimumWindow = 2 * MaxDatagramSize

// NewReno implements the default congestion controller per RFC 9002 §7.
type NewReno struct {
	cwnd              int
	ssthresh          int
	bytesInFlight     int
	limitedFlight     int       // remaining bytes from a window-limited flight
	limitedThrough    time.Time // newest send in that flight
	avoidanceCredit   int       // eligible ACKed bytes toward the next datagram
	recoveryStartTime time.Time
	hasRecoveryStart  bool
	inRecovery        bool
	paced             bool
	nextSend          time.Time // earliest ordinary protected datagram on this path
}

// Use the initial congestion window until the path supplies an RTT. After
// that, space full UDP datagrams at 1.25 windows per smoothed RTT (RFC 9002 §7.7).
func (nr *NewReno) sendInterval(loss *LossDetector, size int) time.Duration {
	if loss.firstRTT {
		return 0
	}
	// Round 4*rtt*size/(5*cwnd) up to nanoseconds. size <= 1200 and
	// cwnd >= 2400, so the quotient of the wide product by cwnd fits uint64.
	hi, lo := bits.Mul64(uint64(max(loss.SmoothedRTT(), 1)), uint64(4*size))
	q, r := bits.Div64(hi, lo, uint64(nr.cwnd))
	ns := q / 5
	if q%5 != 0 || r != 0 {
		ns++
	}
	return time.Duration(ns)
}

func (nr *NewReno) paceSent(at time.Time, interval time.Duration) {
	if interval > 0 {
		nr.nextSend, nr.paced = nr.ordinaryAt(at).Add(interval), true
	}
}

func (nr *NewReno) deferSend(now time.Time) bool { return nr.paced && now.Before(nr.nextSend) }

func (nr *NewReno) remainingWindow() int { return nr.cwnd - nr.bytesInFlight }

func (nr *NewReno) ordinaryAt(at time.Time) time.Time {
	if nr.deferSend(at) {
		return nr.nextSend
	}
	return at
}

// NewNewReno creates a NewReno congestion controller with the initial window.
func NewNewReno() *NewReno {
	nr := new(NewReno)
	nr.Reset()
	return nr
}

// Reset restores the congestion controller to its initial state.
// Per RFC 9000 §9.4: after migration the sender MUST NOT revert to
// sending at the rate of the previous path.
func (nr *NewReno) Reset() {
	*nr = NewReno{cwnd: InitialWindow(), ssthresh: 1<<31 - 1}
}

// OnPacketSent records bytes entering the network.
func (nr *NewReno) OnPacketSent(bytes int, now time.Time) {
	nr.bytesInFlight += bytes
	if nr.remainingWindow() < MaxDatagramSize {
		nr.limitedFlight = nr.bytesInFlight
		nr.limitedThrough = now
	}
}

// OnPacketAcked processes an acknowledgment per RFC 9002 §7.3.
// sentTime is the time the acknowledged packet was originally sent;
// recovery ends when a packet sent after recoveryStartTime is acked.
func (nr *NewReno) OnPacketAcked(bytes int, sentTime time.Time, now time.Time) {
	eligible := 0
	if !sentTime.After(nr.limitedThrough) {
		eligible = min(bytes, nr.limitedFlight)
		nr.limitedFlight -= eligible
	}
	nr.bytesInFlight = max(0, nr.bytesInFlight-bytes)
	nr.limitedFlight = min(nr.limitedFlight, nr.bytesInFlight)

	// RFC 9002 §7.3.2: exit recovery when a packet sent after
	// the recovery start time is acknowledged.
	if nr.hasRecoveryStart && !sentTime.After(nr.recoveryStartTime) {
		return
	}
	nr.inRecovery = false

	if nr.cwnd < nr.ssthresh {
		nr.cwnd += min(eligible, math.MaxInt-nr.cwnd)
	} else if needed := nr.cwnd - nr.avoidanceCredit; eligible < needed {
		nr.avoidanceCredit += eligible
	} else {
		nr.avoidanceCredit = eligible - needed
		nr.cwnd += min(MaxDatagramSize, math.MaxInt-nr.cwnd)
	}
}

// OnPacketLost enters recovery if not already in it per RFC 9002 §7.3.2.
func (nr *NewReno) OnPacketLost(bytes int, now time.Time) {
	nr.lose(bytes, !nr.inRecovery, now)
}

// OnPacketsLost settles one loss batch. latestSent is the original send time
// of its newest packet. Losses from a previous recovery cannot cut the window again.
func (nr *NewReno) OnPacketsLost(bytes int, latestSent, now time.Time) {
	nr.lose(bytes, !nr.hasRecoveryStart || latestSent.After(nr.recoveryStartTime), now)
}

func (nr *NewReno) lose(bytes int, reduce bool, now time.Time) {
	nr.bytesInFlight -= bytes
	if nr.bytesInFlight < 0 {
		nr.bytesInFlight = 0
	}
	nr.limitedFlight = min(nr.limitedFlight, nr.bytesInFlight)

	if reduce {
		nr.limitedFlight, nr.avoidanceCredit = 0, 0
		nr.inRecovery = true
		nr.hasRecoveryStart = true
		nr.recoveryStartTime = now
		nr.ssthresh = nr.cwnd / 2
		if nr.ssthresh < MinimumWindow {
			nr.ssthresh = MinimumWindow
		}
		nr.cwnd = nr.ssthresh
	}
}

// OnRTTUpdate is a no-op for NewReno (used by BBR).
func (nr *NewReno) OnRTTUpdate(_ time.Duration, _ time.Duration) {}

// CongestionWindow returns the current window size in bytes.
func (nr *NewReno) CongestionWindow() int {
	return nr.cwnd
}

// BytesInFlight returns the currently unacknowledged bytes.
func (nr *NewReno) BytesInFlight() int {
	return nr.bytesInFlight
}

// InSlowStart returns true when cwnd < ssthresh.
func (nr *NewReno) InSlowStart() bool {
	return nr.cwnd < nr.ssthresh
}

// InRecovery returns true during congestion recovery.
func (nr *NewReno) InRecovery() bool {
	return nr.inRecovery
}

// ExitRecovery exits recovery mode (called when recovery period ends).
func (nr *NewReno) ExitRecovery() {
	nr.inRecovery = false
}
