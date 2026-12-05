// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func TestLossDetectorNewDefaults(t *testing.T) {
	ld := zqic.NewLossDetector()
	if ld.PacketThreshold != 3 {
		t.Fatalf("packet_threshold=%d", ld.PacketThreshold)
	}
	if ld.SmoothedRTT() != 333*time.Millisecond || ld.RTTVar() != 333*time.Millisecond/2 {
		t.Errorf("initial srtt=%v rttvar=%v", ld.SmoothedRTT(), ld.RTTVar())
	}
	if ld.MinRTT() != 0 {
		t.Errorf("minimum before any sample=%v", ld.MinRTT())
	}
	if got := ld.PTO(); got != 999*time.Millisecond {
		t.Errorf("initial PTO=%v, want 999ms", got)
	}
	if got := ld.LossDelay(); got != 374625*time.Microsecond {
		t.Errorf("initial loss delay=%v, want 374.625ms", got)
	}
}

func TestLossDetectorUpdateRTTFirst(t *testing.T) {
	ld := zqic.NewLossDetector()
	ld.UpdateRTT(0, 100*time.Millisecond)
	if ld.SmoothedRTT() != 100*time.Millisecond {
		t.Fatalf("srtt=%v", ld.SmoothedRTT())
	}
	if ld.RTTVar() != 50*time.Millisecond {
		t.Fatalf("rttvar=%v", ld.RTTVar())
	}
	if ld.MinRTT() != 100*time.Millisecond {
		t.Fatalf("minrtt=%v", ld.MinRTT())
	}
}

func TestLossDetectorUpdateRTTSubsequent(t *testing.T) {
	ld := zqic.NewLossDetector()
	ld.UpdateRTT(0, 100*time.Millisecond)
	ld.UpdateRTT(10*time.Millisecond, 120*time.Millisecond)

	if ld.MinRTT() != 100*time.Millisecond {
		t.Fatalf("minrtt=%v", ld.MinRTT())
	}
	if got := ld.SmoothedRTT(); got != 101250*time.Microsecond {
		t.Errorf("smoothed RTT = %v, want 101.25ms", got)
	}
	if got := ld.RTTVar(); got != 40*time.Millisecond {
		t.Errorf("RTT variation = %v, want 40ms", got)
	}
}

func TestLossDetectorWideRTT(t *testing.T) {
	const maxNS = 1<<63 - 1
	ld := zqic.NewLossDetector()
	ld.UpdateRTT(0, maxNS)
	if got := ld.PTO(); got != maxNS {
		t.Errorf("PTO = %v, want longest representable duration", got)
	}
	for _, threshold := range []float64{9.0 / 8, 2} {
		ld.TimeThreshold = threshold
		if got := ld.LossDelay(); got != maxNS {
			t.Errorf("loss delay with threshold %g = %v, want longest representable duration", threshold, got)
		}
	}
	start := time.Unix(10, 0)
	deadline := start.Add(maxNS)
	sent := []zqic.SentPacket{{PacketNumber: 0, TimeSent: start, AckEliciting: true}}
	if lost := ld.DetectLoss(sent, 1, deadline.Add(-time.Nanosecond)); len(lost) != 0 {
		t.Errorf("packet lost before deadline: %v", lost)
	}
	if lost := ld.DetectLoss(sent, 1, deadline); len(lost) != 1 || lost[0] != 0 {
		t.Errorf("loss at deadline = %v, want packet zero", lost)
	}
	ld.UpdateRTT(0, maxNS-8)
	if got := ld.SmoothedRTT(); got != maxNS-1 {
		t.Errorf("second smoothed RTT = %v, want %v", got, time.Duration(maxNS-1))
	}
	const wantVar = (3*(maxNS/2) + 8) / 4
	if got := ld.RTTVar(); got != wantVar {
		t.Errorf("second RTT variation = %v, want %v", got, time.Duration(wantVar))
	}
}

func TestLossDetectorDefaultThresholdPrecision(t *testing.T) {
	const sample = 1<<53 + 7
	ld := zqic.NewLossDetector()
	ld.UpdateRTT(0, sample)
	if got, want := ld.LossDelay(), time.Duration(9*sample/8); got != want {
		t.Fatalf("loss delay = %v, want %v", got, want)
	}
}

func TestLossDetectorUpdateRTTLowerMin(t *testing.T) {
	ld := zqic.NewLossDetector()
	ld.UpdateRTT(0, 100*time.Millisecond)
	ld.UpdateRTT(0, 80*time.Millisecond)
	if ld.MinRTT() != 80*time.Millisecond {
		t.Fatalf("minrtt=%v", ld.MinRTT())
	}
}

func TestLossDetectorLossDelay(t *testing.T) {
	ld := zqic.NewLossDetector()
	ld.UpdateRTT(0, 100*time.Millisecond)
	delay := ld.LossDelay()
	// 9/8 * 100ms = 112.5ms
	expected := time.Duration(float64(100*time.Millisecond) * 9.0 / 8.0)
	if delay != expected {
		t.Fatalf("loss_delay=%v want=%v", delay, expected)
	}
}

func TestLossDetectorLossDelayMinimum(t *testing.T) {
	ld := zqic.NewLossDetector()
	// Very small RTT — loss delay must be at least 1ms
	ld.UpdateRTT(0, 100*time.Microsecond)
	delay := ld.LossDelay()
	if delay < time.Millisecond {
		t.Fatalf("loss_delay=%v should be >= 1ms", delay)
	}
}

func TestLossDetectorDetectLossPacketThreshold(t *testing.T) {
	ld := zqic.NewLossDetector()
	ld.UpdateRTT(0, 100*time.Millisecond)

	now := time.Now()
	sent := []zqic.SentPacket{
		{PacketNumber: 0, TimeSent: now, AckEliciting: true, Size: 100},
		{PacketNumber: 1, TimeSent: now, AckEliciting: true, Size: 100},
		{PacketNumber: 2, TimeSent: now, AckEliciting: true, Size: 100},
		{PacketNumber: 3, TimeSent: now, AckEliciting: true, Size: 100},
	}

	// largestAcked=3, threshold=3 → pn 0 is lost (3-0=3)
	lost := ld.DetectLoss(sent, 3, now)
	if len(lost) != 1 || lost[0] != 0 {
		t.Fatalf("lost=%v", lost)
	}
}

func TestLossDetectorDetectLossTimeThreshold(t *testing.T) {
	ld := zqic.NewLossDetector()
	ld.UpdateRTT(0, 100*time.Millisecond)

	old := time.Now().Add(-200 * time.Millisecond)
	now := time.Now()
	sent := []zqic.SentPacket{
		{PacketNumber: 0, TimeSent: old, AckEliciting: true, Size: 100},
		{PacketNumber: 1, TimeSent: now, AckEliciting: true, Size: 100},
	}

	// largestAcked=1, pn 0 was sent 200ms ago, loss delay ~112.5ms
	lost := ld.DetectLoss(sent, 1, now)
	if len(lost) != 1 || lost[0] != 0 {
		t.Fatalf("lost=%v", lost)
	}
}

func TestLossDetectorDeadline(t *testing.T) {
	for _, tc := range []struct {
		name  string
		rtt   time.Duration
		delay time.Duration
	}{
		{"rtt", 100 * time.Millisecond, 112500 * time.Microsecond},
		{"granularity", 100 * time.Microsecond, time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ld := zqic.NewLossDetector()
			ld.UpdateRTT(0, tc.rtt)
			sentAt := time.Unix(1, 0)
			sent := []zqic.SentPacket{
				{PacketNumber: 10, TimeSent: sentAt},
				{PacketNumber: 12, TimeSent: sentAt.Add(-time.Second)},
			}
			for _, offset := range []time.Duration{-time.Nanosecond, 0, time.Nanosecond} {
				lost := ld.DetectLoss(sent, 11, sentAt.Add(tc.delay+offset))
				if offset < 0 {
					if len(lost) != 0 {
						t.Fatalf("before deadline: lost=%v", lost)
					}
				} else if len(lost) != 1 || lost[0] != 10 {
					t.Fatalf("deadline offset=%v: lost=%v, want [10]", offset, lost)
				}
			}
		})
	}
}

func TestLossDetectorBoundedAllocation(t *testing.T) {
	sentAt := time.Unix(1, 0)
	var sent [256]zqic.SentPacket
	for i := range sent {
		sent[i] = zqic.SentPacket{PacketNumber: int64(i), TimeSent: sentAt}
	}
	allocs := testing.AllocsPerRun(100, func() {
		ld := zqic.NewLossDetector()
		ld.UpdateRTT(0, 100*time.Millisecond)
		lost := ld.DetectLoss(sent[:], 256, sentAt.Add(112500*time.Microsecond))
		if len(lost) != len(sent) || lost[0] != 0 || lost[len(lost)-1] != 255 {
			panic("incomplete bounded loss result")
		}
	})
	if allocs != 0 {
		t.Fatalf("allocations=%v, want zero", allocs)
	}
}

func TestLossDetectorNoLoss(t *testing.T) {
	ld := zqic.NewLossDetector()
	ld.UpdateRTT(0, 100*time.Millisecond)

	now := time.Now()
	sent := []zqic.SentPacket{
		{PacketNumber: 0, TimeSent: now, AckEliciting: true, Size: 100},
		{PacketNumber: 1, TimeSent: now, AckEliciting: true, Size: 100},
	}

	// largestAcked=1, pn 0 is diff=1 (< threshold) and recently sent
	lost := ld.DetectLoss(sent, 1, now)
	if len(lost) != 0 {
		t.Fatalf("lost=%v", lost)
	}
}

func TestLossDetectorSkipAboveLargestAcked(t *testing.T) {
	ld := zqic.NewLossDetector()
	ld.UpdateRTT(0, 100*time.Millisecond)

	now := time.Now()
	sent := []zqic.SentPacket{
		{PacketNumber: 5, TimeSent: now, AckEliciting: true, Size: 100},
	}
	lost := ld.DetectLoss(sent, 3, now)
	if len(lost) != 0 {
		t.Fatal("should not declare future packets lost")
	}
}

func TestLossDetectorPTO(t *testing.T) {
	ld := zqic.NewLossDetector()
	ld.UpdateRTT(0, 100*time.Millisecond)
	pto := ld.PTO()
	// PTO = SRTT + 4*RTTVAR = 100ms + 4*50ms = 300ms
	expected := 100*time.Millisecond + 4*50*time.Millisecond
	if pto != expected {
		t.Fatalf("pto=%v want=%v", pto, expected)
	}
}

func TestLossDetectorPTOMinimum(t *testing.T) {
	ld := zqic.NewLossDetector()
	ld.UpdateRTT(0, time.Microsecond)
	pto := ld.PTO()
	if pto < time.Millisecond {
		t.Fatalf("pto=%v should be >= 1ms", pto)
	}
}

func TestLossDetectorPTOGranularityFloor(t *testing.T) {
	// RFC 9002 §6.2.1: PTO = smoothed_rtt + max(4*rttvar, kGranularity).
	// kGranularity (1 ms) floors the variance term independently of SRTT.
	// Drive rttVar toward zero by feeding identical RTT samples.
	ld := zqic.NewLossDetector()
	rtt := 10 * time.Millisecond
	ld.UpdateRTT(0, rtt)
	for i := 0; i < 100; i++ {
		ld.UpdateRTT(0, rtt)
	}
	if ld.RTTVar() >= time.Millisecond/4 {
		t.Fatalf("rttVar=%v did not converge", ld.RTTVar())
	}
	pto := ld.PTO()
	// 4*rttVar ≈ 0 → clamped to 1 ms. PTO = 10 ms + 1 ms = 11 ms.
	expected := rtt + time.Millisecond
	if pto != expected {
		t.Fatalf("pto=%v want=%v (kGranularity must floor 4*rttvar)", pto, expected)
	}
}
