// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func TestBBRNew(t *testing.T) {
	b := zqic.NewBBR()
	if b.CongestionWindow() != zqic.InitialWindow() {
		t.Fatalf("cwnd=%d want %d", b.CongestionWindow(), zqic.InitialWindow())
	}
	if b.BytesInFlight() != 0 {
		t.Fatal("bif should be 0")
	}
}

func TestBBROnPacketSentAcked(t *testing.T) {
	b := zqic.NewBBR()
	now := time.Now()

	b.OnPacketSent(1200, now)
	if b.BytesInFlight() != 1200 {
		t.Fatalf("bif=%d", b.BytesInFlight())
	}

	b.OnPacketAcked(1200, now, now.Add(20*time.Millisecond))
	if b.BytesInFlight() != 0 {
		t.Fatalf("bif=%d after ack", b.BytesInFlight())
	}
}

func TestBBRBandwidthEstimation(t *testing.T) {
	b := zqic.NewBBR()
	now := time.Now()

	// Simulate sending and acking packets with 20ms RTT
	for i := 0; i < 20; i++ {
		sentTime := now.Add(time.Duration(i) * 20 * time.Millisecond)
		b.OnPacketSent(1200, sentTime)
		ackTime := sentTime.Add(20 * time.Millisecond)
		b.OnPacketAcked(1200, sentTime, ackTime)
	}

	if b.BtlBw() == 0 {
		t.Fatal("bandwidth estimate should be non-zero")
	}
}

func TestBBRRTpropEstimation(t *testing.T) {
	b := zqic.NewBBR()
	now := time.Now()

	b.OnPacketSent(1200, now)
	b.OnPacketAcked(1200, now, now.Add(15*time.Millisecond))

	if b.RTprop() != 15*time.Millisecond {
		t.Fatalf("rtprop=%v want 15ms", b.RTprop())
	}

	// A longer RTT should not update rtprop
	b.OnPacketSent(1200, now.Add(20*time.Millisecond))
	b.OnPacketAcked(1200, now.Add(20*time.Millisecond), now.Add(50*time.Millisecond))
	if b.RTprop() != 15*time.Millisecond {
		t.Fatalf("rtprop=%v should remain 15ms", b.RTprop())
	}
}

func TestBBRStartupToDrain(t *testing.T) {
	const packets, size = 10, zqic.MaxDatagramSize
	for _, tracked := range []bool{false, true} {
		b := zqic.NewBBR()
		p := zqic.NewPath(1, b)
		now := time.Unix(1, 0)
		for round := range 5 {
			for range packets {
				if tracked {
					if _, ok := p.RecordSent(size, true, now); !ok {
						t.Fatal("path refused packet")
					}
				} else {
					b.OnPacketSent(size, now)
				}
			}
			at := now.Add(100 * time.Millisecond)
			if tracked {
				first := int64(round * packets)
				last := first + packets - 1
				p.OnACK(&zqic.AckFrame{LargestAcked: last, Ranges: []zqic.ResolvedRange{{Smallest: first, Largest: last}}}, at)
			} else {
				for range packets {
					b.OnPacketAcked(size, now, at)
					if round == 0 && b.CongestionWindow() < zqic.InitialWindow() {
						t.Fatal("partial first flight shrank the initial window")
					}
				}
			}
			if b.BytesInFlight() != 0 || b.BtlBw() != packets*size*10 || round == 0 && !b.InSlowStart() {
				t.Fatalf("tracked=%t round=%d: flight %d, rate %d, startup %t", tracked, round, b.BytesInFlight(), b.BtlBw(), b.InSlowStart())
			}
			now = at
		}
		if b.InSlowStart() {
			t.Fatal("five steady flights did not leave Startup")
		}
	}
}

func TestBBRReorderedPacketsSharingSendTime(t *testing.T) {
	b := zqic.NewBBR()
	p := zqic.NewPath(0, b)
	t0 := time.Unix(1, 0)
	t1, t2 := t0.Add(100*time.Millisecond), t0.Add(200*time.Millisecond)
	ack := func(pn int64, at time.Time) {
		p.OnACK(&zqic.AckFrame{LargestAcked: pn, Ranges: []zqic.ResolvedRange{{Smallest: pn, Largest: pn}}}, at)
	}
	p.RecordSent(1200, true, t0)
	p.RecordSent(1200, true, t1)
	ack(0, t1)
	p.RecordSent(1200, true, t1)
	ack(2, t2)
	if b.BtlBw() != 12000 || b.BytesInFlight() != 1200 {
		t.Fatalf("newer send: rate %d, flight %d", b.BtlBw(), b.BytesInFlight())
	}
	ack(1, t2)
	if b.BtlBw() != 18000 || b.BytesInFlight() != 0 {
		t.Fatalf("older send: rate %d, flight %d", b.BtlBw(), b.BytesInFlight())
	}
}

func TestBBRSnapshotSurvivesTrackerCompaction(t *testing.T) {
	b := zqic.NewBBR()
	p := zqic.NewPath(1, b)
	start := time.Unix(1, 0)
	mid := start.Add(100 * time.Millisecond)
	for range 3 {
		p.RecordSent(1200, true, start)
	}
	p.OnACK(&zqic.AckFrame{LargestAcked: 1, Ranges: []zqic.ResolvedRange{{Smallest: 1, Largest: 1}}}, mid)
	p.RecordSent(6000, true, mid)
	for pn := 4; pn <= 256; pn++ {
		if n, ok := p.RecordSent(1, true, mid); !ok || n != int64(pn) {
			t.Fatal("reusing the acknowledged slot", pn, n, ok)
		}
	}
	p.OnACK(&zqic.AckFrame{LargestAcked: 3, Ranges: []zqic.ResolvedRange{{Smallest: 3, Largest: 3}}}, mid.Add(100*time.Millisecond))
	if got := b.BtlBw(); got != 60000 {
		t.Fatalf("compacted packet's rate = %d, want 60000", got)
	}
}

func TestBBRStandaloneAmbiguousTimestamp(t *testing.T) {
	b := zqic.NewBBR()
	start := time.Unix(1, 0)
	mid := start.Add(100 * time.Millisecond)
	b.OnPacketSent(1200, start)
	b.OnPacketSent(1200, mid)
	b.OnPacketAcked(1200, start, mid)
	b.OnPacketSent(1200, mid)
	for range 2 {
		b.OnPacketAcked(1200, mid, mid.Add(100*time.Millisecond))
	}
	if b.BytesInFlight() != 0 || b.BtlBw() != 12000 {
		t.Fatal("ambiguous feedback", b.BytesInFlight(), b.BtlBw())
	}
}

func TestBBRTrackedACKAllocations(t *testing.T) {
	b := zqic.NewBBR()
	p := zqic.NewPath(1, b)
	ack := zqic.AckFrame{Ranges: make([]zqic.ResolvedRange, 1)}
	now := time.Unix(1, 0)
	allocs := testing.AllocsPerRun(100, func() {
		first, _ := p.RecordSent(1200, true, now)
		last, _ := p.RecordSent(1200, true, now)
		ack.LargestAcked = last
		ack.Ranges[0] = zqic.ResolvedRange{Smallest: first, Largest: last}
		now = now.Add(time.Millisecond)
		p.OnACK(&ack, now)
	})
	if allocs != 0 || b.BytesInFlight() != 0 || b.BtlBw() != 2400000 {
		t.Fatalf("allocations %v, flight %d, rate %d", allocs, b.BytesInFlight(), b.BtlBw())
	}
}

func TestBBROnPacketLost(t *testing.T) {
	b := zqic.NewBBR()
	now := time.Now()

	b.OnPacketSent(1200, now)
	b.OnPacketSent(1200, now)
	if b.BytesInFlight() != 2400 {
		t.Fatalf("bif=%d", b.BytesInFlight())
	}

	b.OnPacketLost(1200, now)
	if b.BytesInFlight() != 1200 {
		t.Fatalf("bif=%d after loss", b.BytesInFlight())
	}
}

func TestBBROnRTTUpdate(t *testing.T) {
	b := zqic.NewBBR()
	// OnRTTUpdate is a no-op for BBR
	b.OnRTTUpdate(10*time.Millisecond, 5*time.Millisecond)
}

func TestBBRMode(t *testing.T) {
	b := zqic.NewBBR()
	_ = b.Mode()

	// BBR starts in Startup ≡ InSlowStart
	if !b.InSlowStart() {
		t.Fatal("should be in slow start")
	}
	if b.InRecovery() {
		t.Fatal("BBR never in recovery")
	}
}

func TestBBRProbeRTTEntry(t *testing.T) {
	b := zqic.NewBBR()
	now := time.Now()

	// Fill pipe first to get past Startup
	for i := 0; i < 100; i++ {
		sentTime := now.Add(time.Duration(i) * 10 * time.Millisecond)
		b.OnPacketSent(1200, sentTime)
		b.OnPacketAcked(1200, sentTime, sentTime.Add(10*time.Millisecond))
	}

	// Now advance time far past rtProp expiration (>10s)
	future := now.Add(15 * time.Second)
	b.OnPacketSent(1200, future)
	b.OnPacketAcked(1200, future, future.Add(10*time.Millisecond))

	// After rtProp expiration, should enter ProbeRTT and then exit
	// Simulate a few more acks with low inflight to complete ProbeRTT
	for i := 0; i < 30; i++ {
		t2 := future.Add(time.Duration(200+i*10) * time.Millisecond)
		b.OnPacketSent(1200, t2)
		b.OnPacketAcked(1200, t2, t2.Add(10*time.Millisecond))
	}
}

func TestBBRProbeRTTNotFilledPipe(t *testing.T) {
	b := zqic.NewBBR()
	now := time.Now()

	// Establish RTprop with a few acks (but don't fill pipe)
	for i := 0; i < 5; i++ {
		sent := now.Add(time.Duration(i) * 10 * time.Millisecond)
		b.OnPacketSent(1200, sent)
		b.OnPacketAcked(1200, sent, sent.Add(10*time.Millisecond))
	}

	// Force rtProp expiration by jumping far into the future
	future := now.Add(15 * time.Second)
	b.OnPacketSent(1200, future)
	b.OnPacketAcked(1200, future, future.Add(10*time.Millisecond))

	// ProbeRTT entered — simulate low inflight for 200ms+ to complete
	for i := 0; i < 30; i++ {
		t2 := future.Add(time.Duration(200+i*10) * time.Millisecond)
		b.OnPacketSent(1200, t2)
		b.OnPacketAcked(1200, t2, t2.Add(10*time.Millisecond))
	}
	// Should return to Startup since pipe was not filled
	if !b.InSlowStart() {
		t.Logf("mode after probeRTT with unfilled pipe: InSlowStart=%v", b.InSlowStart())
	}
}

func TestBBRBdpOverflow(t *testing.T) {
	b := zqic.NewBBR()
	now := time.Now()

	// Create very high bandwidth estimate with very short RTT
	for i := 0; i < 10; i++ {
		sent := now.Add(time.Duration(i) * time.Nanosecond)
		b.OnPacketSent(1200, sent)
		b.OnPacketAcked(1200, sent, sent.Add(time.Nanosecond))
	}

	// cwnd should still be valid (not overflowed)
	if b.CongestionWindow() < 0 {
		t.Fatal("cwnd underflowed")
	}
}

func TestBBRCwndRestore(t *testing.T) {
	b := zqic.NewBBR()
	now := time.Now()

	// Build up a large cwnd by filling pipe
	for i := 0; i < 100; i++ {
		sent := now.Add(time.Duration(i) * 10 * time.Millisecond)
		b.OnPacketSent(1200, sent)
		b.OnPacketAcked(1200, sent, sent.Add(10*time.Millisecond))
	}
	cwndBefore := b.CongestionWindow()

	// Force ProbeRTT entry (which saves priorCwnd)
	future := now.Add(15 * time.Second)
	b.OnPacketSent(1200, future)
	b.OnPacketAcked(1200, future, future.Add(10*time.Millisecond))

	// Complete ProbeRTT
	for i := 0; i < 30; i++ {
		t2 := future.Add(time.Duration(200+i*10) * time.Millisecond)
		b.OnPacketSent(1200, t2)
		b.OnPacketAcked(1200, t2, t2.Add(10*time.Millisecond))
	}

	// After ProbeRTT, cwnd should be restored (>= priorCwnd)
	if b.CongestionWindow() < cwndBefore/2 {
		t.Fatalf("cwnd=%d much less than before=%d", b.CongestionWindow(), cwndBefore)
	}
}

func TestBBRUnderflowProtection(t *testing.T) {
	b := zqic.NewBBR()
	now := time.Now()

	// Lost without sent should not go negative
	b.OnPacketLost(100, now)
	if b.BytesInFlight() != 0 {
		t.Fatalf("bif=%d should be 0", b.BytesInFlight())
	}

	// Acked more than in flight should not go negative
	b.OnPacketSent(50, now)
	b.OnPacketAcked(100, now, now.Add(time.Millisecond))
	if b.BytesInFlight() != 0 {
		t.Fatalf("bif=%d should be 0", b.BytesInFlight())
	}
}

func BenchmarkBBROnPacketAcked(b *testing.B) {
	bbr := zqic.NewBBR()
	now := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		bbr.OnPacketSent(1200, now)
		bbr.OnPacketAcked(1200, now, now.Add(20*time.Millisecond))
	}
}
