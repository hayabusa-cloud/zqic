// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"
	"math/bits"
	"slices"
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

type bbrRTTPhase uint8

const (
	bbrWaitForDrain bbrRTTPhase = iota
	bbrWaitForRound
	bbrRoundSeen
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
	rtPropTime time.Time     // when the minimum-RTT window was refreshed
	hasRTProp  bool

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
	nextRoundDel uint64

	// Standalone callbacks identify a send by time. A Path retains an exact
	// delivery snapshot in each tracked packet slot instead.
	epochs     [maxTrackedPackets]bbrSendEpoch
	epochNext  int
	epochCount int
	lastSent   time.Duration

	// ProbeRTT
	probePhase   bbrRTTPhase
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
	firstDelivered uint64 // least snapshot among all sends at from
}

func (e *bbrSendEpoch) leastDelivered(sent time.Duration) uint64 {
	if sent == e.from {
		return e.firstDelivered
	}
	return e.delivered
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

// OnPacketSent records a standalone send at a nondecreasing owner time.
// Sends between acknowledgments share the same delivery snapshot.
func (b *BBR) OnPacketSent(size int, now time.Time) {
	if b.bytesInFlight == 0 {
		b.epochCount, b.epochNext = 0, 0
	}
	d := b.packetSent(size, now)
	sent := now.Sub(b.flightStart)
	previous := b.lastSent
	b.lastSent = sent
	first := d.delivered
	if b.epochCount > 0 {
		last := &b.epochs[(b.epochNext-1)&(len(b.epochs)-1)]
		switch {
		case last.delivered == d.delivered:
			return
		case last.from == sent:
			// At this time the first count bounds every possible send.
			// Later times inherit the most recent delivery snapshot.
			last.bbrDelivery = d
			return
		case previous == sent:
			first = last.delivered
		}
	}
	b.epochs[b.epochNext] = bbrSendEpoch{sent, d, first}
	b.epochNext = (b.epochNext + 1) % len(b.epochs)
	b.epochCount = min(b.epochCount+1, len(b.epochs))
}

// OnPacketAcked settles a standalone send using its original time. Delivery
// rate samples require a distinguishable delivery snapshot in the most recent
// 256 send epochs. A shared timestamp can prove a round when every send at
// that time followed its boundary.
// A Path supplies packet identity even when several events share a timestamp.
func (b *BBR) OnPacketAcked(size int, sentTime time.Time, now time.Time) {
	var sample *bbrDelivery
	var roundStart bool
	sent := sentTime.Sub(b.flightStart)
	for i := range b.epochCount {
		e := &b.epochs[(b.epochNext-1-i)&(len(b.epochs)-1)]
		if sent >= e.from {
			first := e.leastDelivered(sent)
			roundStart = first >= b.nextRoundDel
			if first == e.delivered {
				sample = &e.bbrDelivery
			}
			break
		}
	}
	b.ack(size, sent, now, sample, roundStart)
}

// A cumulative ACK supplies the total newly delivered bytes and the
// send-time snapshot of its newest newly acknowledged packet.
func (b *BBR) ack(size int, sent time.Duration, now time.Time, sample *bbrDelivery, roundStart bool) {
	b.bytesInFlight = max(0, b.bytesInFlight-size)
	b.delivered += uint64(size)
	b.deliveredTS = now.Sub(b.flightStart)
	expired := b.updateRTprop(b.deliveredTS-sent, now)
	b.firstSent = max(b.firstSent, sent)
	if roundStart {
		b.nextRoundDel = b.delivered
		b.btlBwFilterAt = (b.btlBwFilterAt + 1) % len(b.btlBwFilter)
		b.btlBwFilter[b.btlBwFilterAt] = 0
		b.btlBw = slices.Max(b.btlBwFilter[:])
	}
	measured := b.updateBtlBw(sent, sample)
	switch b.mode {
	case bbrStartup:
		if roundStart && measured {
			b.checkStartupDone()
		}
	case bbrDrain:
		if b.bytesInFlight <= b.bdp() {
			b.enterProbeBW(now)
		}
	case bbrProbeBW:
		b.updateProbeBW(now)
	}
	b.updateProbeRTT(now, roundStart, expired)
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

// BtlBw returns the highest delivery rate measured in the last ten packet-timed
// rounds, in bytes per second. It returns zero if those rounds have no samples.
func (b *BBR) BtlBw() uint64 {
	return b.btlBw
}

// RTprop returns the estimated minimum round-trip propagation time.
func (b *BBR) RTprop() time.Duration {
	return b.rtProp
}

func (b *BBR) updateBtlBw(sent time.Duration, sample *bbrDelivery) bool {
	if sample == nil {
		return false
	}
	interval := max(sent-sample.firstSent, b.deliveredTS-sample.deliveredAt)
	if interval <= 0 || interval < b.rtProp {
		return false
	}
	bw := bbrMulDiv(b.delivered-sample.delivered, uint64(time.Second), uint64(interval))
	b.btlBwFilter[b.btlBwFilterAt] = max(b.btlBwFilter[b.btlBwFilterAt], bw)
	b.btlBw = max(b.btlBw, bw)
	return true
}

func (b *BBR) updateRTprop(rtt time.Duration, now time.Time) (expired bool) {
	if rtt <= 0 {
		return false
	}
	expired = b.hasRTProp && now.Sub(b.rtPropTime) > 10*time.Second
	if !b.hasRTProp || rtt < b.rtProp || expired {
		b.hasRTProp = true
		b.rtProp = rtt
		b.rtPropTime = now
	}
	return expired
}

func (b *BBR) checkStartupDone() {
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

func (b *BBR) enterProbeBW(now time.Time) {
	b.mode = bbrProbeBW
	b.cycleIndex = 0
	b.cycleStart = now
	b.pacingGain = probeBWGains[0]
	b.cwndGain = 2.0
}

func (b *BBR) updateProbeBW(now time.Time) {
	if now.Sub(b.cycleStart) > b.rtProp {
		b.cycleIndex = (b.cycleIndex + 1) % len(probeBWGains)
		b.cycleStart = now
		b.pacingGain = probeBWGains[b.cycleIndex]
	}
}

func (b *BBR) updateProbeRTT(now time.Time, roundStart, expired bool) {
	if b.mode != bbrProbeRTT {
		if !expired {
			return
		}
		b.priorCwnd = b.cwnd
		b.mode = bbrProbeRTT
		b.probePhase = bbrWaitForDrain
		b.pacingGain, b.cwndGain = 1, 1
	}
	if b.probePhase == bbrWaitForDrain {
		if b.bytesInFlight <= 4*MaxDatagramSize {
			b.probeRTTTime = now
			b.nextRoundDel = b.delivered
			b.probePhase = bbrWaitForRound
		}
		return // Only a later send can witness a round after the drain.
	}
	if roundStart {
		b.probePhase = bbrRoundSeen
	}
	if b.probePhase != bbrRoundSeen || now.Sub(b.probeRTTTime) < 200*time.Millisecond {
		return
	}
	b.rtPropTime = now
	b.cwnd = max(b.cwnd, b.priorCwnd)
	if b.filledPipe {
		b.enterProbeBW(now)
	} else {
		b.mode = bbrStartup
		b.pacingGain = 2.89
		b.cwndGain = 2.89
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
