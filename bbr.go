// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"
	"math/bits"
	"time"
)

// Modes used by the BBR controller.
type bbrMode uint8

const (
	bbrStartup  bbrMode = iota // exponential bandwidth probing
	bbrDrain                   // drain the queue built during Startup
	bbrProbeBW                 // steady state bandwidth probing
	bbrProbeRTT                // periodic min-RTT measurement
)

// BBR is a model-based congestion controller. It estimates delivery rate and
// minimum RTT from send and acknowledgment events on one path.
type BBR struct {
	mode bbrMode

	// Bandwidth estimation
	btlBw         uint64     // bottleneck bandwidth (bytes/sec)
	btlBwFilter   [10]uint64 // windowed max filter
	btlBwFilterAt int        // circular index

	// RTT estimation
	rtProp     time.Duration // minimum observed RTT
	rtPropTime time.Time     // when rtProp was last updated
	rtPropExp  bool          // true if rtProp has expired

	// Pacing
	pacingGain    float64
	cwndGain      float64
	cwnd          int
	bytesInFlight int
	priorCwnd     int

	// ProbeBW cycling
	cycleIndex int
	cycleStart time.Time

	// Counters
	delivered    uint64
	flightStart  time.Time
	deliveredTS  time.Duration
	firstSent    time.Duration
	roundStart   bool
	roundCount   uint64
	nextRoundDel uint64

	// Standalone callbacks identify a send by time. A Path retains an exact
	// delivery snapshot in each tracked packet slot instead.
	epochs     [maxTrackedPackets]bbrSendEpoch
	epochNext  int
	epochCount int
	lastSent   time.Duration

	// ProbeRTT
	probeRTTDone bool
	probeRTTTime time.Time

	// Startup exit
	filledPipe  bool
	fullBwCount int
	fullBw      uint64
}

type bbrDelivery struct {
	delivered   uint64
	deliveredAt time.Duration // times relative to the start of this busy period
	firstSent   time.Duration
}

type bbrSendEpoch struct {
	from time.Duration
	bbrDelivery
	tied bool // the previous epoch also sent at from
}

// Pacing gains for the eight phases of this controller's ProbeBW cycle.
var probeBWGains = [8]float64{1.25, 0.75, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0}

// NewBBR creates a BBR congestion controller with initial parameters.
func NewBBR() *BBR {
	return &BBR{
		mode:       bbrStartup,
		pacingGain: 2.89, // 2/ln(2) ≈ 2.89 for Startup
		cwndGain:   2.89,
		cwnd:       InitialWindow(),
		rtProp:     time.Duration(1<<63 - 1), // infinity
	}
}

func (b *BBR) packetSent(size int, now time.Time) bbrDelivery {
	if b.bytesInFlight == 0 {
		b.flightStart = now
		b.firstSent, b.deliveredTS = 0, 0
	}
	b.bytesInFlight += size
	return bbrDelivery{b.delivered, b.deliveredTS, b.firstSent}
}

// OnPacketSent records a standalone send. Sends between acknowledgments
// share the same delivery snapshot.
func (b *BBR) OnPacketSent(size int, now time.Time) {
	if b.bytesInFlight == 0 {
		b.epochCount, b.epochNext = 0, 0
	}
	d := b.packetSent(size, now)
	sent := now.Sub(b.flightStart)
	last := (b.epochNext - 1) & (len(b.epochs) - 1)
	if b.epochCount == 0 || b.epochs[last].delivered != d.delivered {
		b.epochs[b.epochNext] = bbrSendEpoch{sent, d, b.epochCount > 0 && sent == b.lastSent}
		b.epochNext = (b.epochNext + 1) % len(b.epochs)
		b.epochCount = min(b.epochCount+1, len(b.epochs))
	}
	b.lastSent = sent
}

// OnPacketAcked settles a standalone send using its original time. Delivery
// samples require a distinguishable send in the most recent 256 send epochs.
// A Path supplies packet identity even when several events share a timestamp.
func (b *BBR) OnPacketAcked(size int, sentTime time.Time, now time.Time) {
	var sample *bbrDelivery
	sent := sentTime.Sub(b.flightStart)
	for i := range b.epochCount {
		e := &b.epochs[(b.epochNext-1-i)&(len(b.epochs)-1)]
		if sent >= e.from {
			if !e.tied || sent != e.from {
				sample = &e.bbrDelivery
			}
			break
		}
	}
	b.ack(size, sent, now, sample)
}

// A cumulative ACK supplies the total newly delivered bytes and the
// send-time snapshot of its newest newly acknowledged packet.
func (b *BBR) ack(size int, sent time.Duration, now time.Time, sample *bbrDelivery) {
	b.bytesInFlight = max(0, b.bytesInFlight-size)
	b.delivered += uint64(size)
	b.deliveredTS = now.Sub(b.flightStart)
	b.updateRTprop(b.deliveredTS-sent, now)
	b.firstSent = max(b.firstSent, sent)
	b.roundStart = sample != nil && sample.delivered >= b.nextRoundDel
	if b.roundStart {
		b.nextRoundDel = b.delivered
		b.roundCount++
		b.btlBwFilterAt = (b.btlBwFilterAt + 1) % len(b.btlBwFilter)
		b.btlBwFilter[b.btlBwFilterAt] = 0
	}
	if sample != nil {
		interval := max(sent-sample.firstSent, b.deliveredTS-sample.deliveredAt)
		if interval > 0 && interval >= b.rtProp {
			b.updateBtlBw(bbrMulDiv(b.delivered-sample.delivered, uint64(time.Second), uint64(interval)))
		}
	}

	b.updateState(now)
	b.updateCwnd(size)
}

// OnPacketLost processes a lost packet.
func (b *BBR) OnPacketLost(size int, _ time.Time) {
	b.bytesInFlight -= size
	if b.bytesInFlight < 0 {
		b.bytesInFlight = 0
	}
}

// OnRTTUpdate is a no-op for BBR (RTT tracked internally).
func (b *BBR) OnRTTUpdate(_ time.Duration, _ time.Duration) {}

// CongestionWindow returns the current congestion window in bytes.
func (b *BBR) CongestionWindow() int {
	return b.cwnd
}

// BytesInFlight returns the currently unacknowledged bytes.
func (b *BBR) BytesInFlight() int {
	return b.bytesInFlight
}

// InSlowStart returns true when BBR is in Startup mode.
func (b *BBR) InSlowStart() bool {
	return b.mode == bbrStartup
}

// InRecovery returns false — BBR does not use a recovery phase.
func (b *BBR) InRecovery() bool {
	return false
}

// Mode returns the current BBR state machine mode.
func (b *BBR) Mode() bbrMode {
	return b.mode
}

// BtlBw returns the estimated bottleneck bandwidth in bytes/sec.
func (b *BBR) BtlBw() uint64 {
	return b.btlBw
}

// RTprop returns the estimated minimum round-trip propagation time.
func (b *BBR) RTprop() time.Duration {
	return b.rtProp
}

func (b *BBR) updateBtlBw(bw uint64) {
	b.btlBwFilter[b.btlBwFilterAt] = max(b.btlBwFilter[b.btlBwFilterAt], bw)

	// Windowed max
	var max uint64
	for _, v := range b.btlBwFilter {
		if v > max {
			max = v
		}
	}
	b.btlBw = max
}

func (b *BBR) updateRTprop(rtt time.Duration, now time.Time) {
	if rtt <= 0 {
		return
	}
	expired := !b.rtPropTime.IsZero() && now.Sub(b.rtPropTime) > 10*time.Second
	if rtt < b.rtProp {
		b.rtProp = rtt
		b.rtPropTime = now
		b.rtPropExp = false
	} else if expired {
		b.rtProp = rtt
		b.rtPropTime = now
		b.rtPropExp = true
	}
}

func (b *BBR) updateState(now time.Time) {
	switch b.mode {
	case bbrStartup:
		b.checkStartupDone()
	case bbrDrain:
		b.checkDrainDone()
	case bbrProbeBW:
		b.updateProbeBW(now)
	case bbrProbeRTT:
		b.updateProbeRTT(now)
	}

	// Enter ProbeRTT if RTprop expired and not already probing
	if b.rtPropExp && b.mode != bbrProbeRTT {
		b.priorCwnd = b.cwnd
		b.mode = bbrProbeRTT
		b.probeRTTDone = false
		b.probeRTTTime = time.Time{}
		b.pacingGain = 1.0
		b.cwndGain = 1.0
	}
}

func (b *BBR) checkStartupDone() {
	if !b.roundStart {
		return
	}
	b.roundStart = false

	if b.btlBw > 0 {
		if b.fullBw > 0 && bbrMulDiv(b.btlBw, 100, b.fullBw) < 125 {
			b.fullBwCount++
		} else {
			b.fullBw = b.btlBw
			b.fullBwCount = 0
		}
	}

	if b.fullBwCount >= 3 {
		b.filledPipe = true
		b.mode = bbrDrain
		b.pacingGain = 1.0 / 2.89
		b.cwndGain = 2.89
	}
}

func (b *BBR) checkDrainDone() {
	if b.bytesInFlight <= b.bdp() {
		b.mode = bbrProbeBW
		b.cycleIndex = 0
		b.pacingGain = probeBWGains[0]
		b.cwndGain = 2.0
	}
}

func (b *BBR) updateProbeBW(now time.Time) {
	if b.cycleStart.IsZero() || now.Sub(b.cycleStart) > b.rtProp {
		b.cycleIndex = (b.cycleIndex + 1) % len(probeBWGains)
		b.cycleStart = now
		b.pacingGain = probeBWGains[b.cycleIndex]
	}
}

func (b *BBR) updateProbeRTT(now time.Time) {
	minCwnd := 4 * MaxDatagramSize
	if b.cwnd > minCwnd {
		b.cwnd = minCwnd
	}

	if b.probeRTTTime.IsZero() && b.bytesInFlight <= b.cwnd {
		b.probeRTTTime = now
		b.probeRTTDone = false
	}

	if !b.probeRTTTime.IsZero() && now.Sub(b.probeRTTTime) > 200*time.Millisecond {
		b.probeRTTDone = true
	}

	if b.probeRTTDone {
		b.rtPropExp = false
		if b.filledPipe {
			b.mode = bbrProbeBW
			b.pacingGain = probeBWGains[0]
			b.cwndGain = 2.0
		} else {
			b.mode = bbrStartup
			b.pacingGain = 2.89
			b.cwndGain = 2.89
		}
		if b.priorCwnd > b.cwnd {
			b.cwnd = b.priorCwnd
		}
	}
}

func (b *BBR) updateCwnd(acked int) {
	const floor = 4 * MaxDatagramSize
	if b.mode == bbrProbeRTT {
		b.cwnd = min(b.cwnd, floor)
		return
	}
	target := math.MaxInt
	if estimate := float64(b.bdp()) * b.cwndGain; estimate < float64(math.MaxInt) {
		target = max(floor, int(estimate))
	}
	grown := b.cwnd + min(acked, math.MaxInt-b.cwnd)
	if b.filledPipe {
		b.cwnd = min(grown, target)
	} else if b.cwnd < target || b.delivered < uint64(InitialWindow()) {
		b.cwnd = grown
	}
}

func (b *BBR) bdp() int {
	if b.rtProp <= 0 || b.btlBw == 0 {
		return InitialWindow()
	}
	bdp := bbrMulDiv(b.btlBw, uint64(b.rtProp), uint64(time.Second))
	return int(min(bdp, uint64(math.MaxInt)))
}

// bbrMulDiv evaluates a*b/d for rates and byte counts, saturating the quotient.
func bbrMulDiv(a, b, d uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	if hi == 0 {
		return lo / d
	}
	if hi >= d {
		return math.MaxUint64
	}
	q, _ := bits.Div64(hi, lo, d)
	return q
}
