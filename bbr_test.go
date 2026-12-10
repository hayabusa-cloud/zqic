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

func TestBBRBandwidthWindow(t *testing.T) {
	b := zqic.NewBBR()
	p := zqic.NewPath(0, b)
	now := time.Unix(1, 0)
	round := func(rtt time.Duration, want uint64) {
		t.Helper()
		pn, ok := p.RecordSent(1200, true, now)
		if !ok {
			t.Fatal("path refused packet")
		}
		now = now.Add(rtt)
		p.OnACK(&zqic.AckFrame{LargestAcked: pn, Ranges: []zqic.ResolvedRange{{Smallest: pn, Largest: pn}}}, now)
		if got := b.BtlBw(); got != want {
			t.Errorf("packet %d: bandwidth %d, want %d bytes/s", pn, got, want)
		}
	}

	round(time.Millisecond, 1_200_000)
	round(2*time.Millisecond, 1_200_000)
	// Each packet sent on the idle path starts another round when ACKed,
	// even if both events share a clock reading.
	for range 8 {
		round(0, 1_200_000)
	}
	round(0, 600_000)
	round(0, 0)
	round(4*time.Millisecond, 300_000)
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

func TestBBRStandaloneHistoryAtSharedTime(t *testing.T) {
	const smallPackets = 513
	for _, tc := range []struct {
		name string
		step time.Duration
	}{
		{"one later timestamp", 0},
		{"distinct later timestamps", time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := zqic.NewBBR()
			early := time.Unix(1, 0)
			b.OnPacketSent(1200, early)
			for range smallPackets {
				b.OnPacketSent(1, early)
			}
			for i := range smallPackets {
				at := early.Add(time.Second + time.Duration(i)*tc.step)
				b.OnPacketAcked(1, early, at)
				b.OnPacketSent(1, at)
			}
			// The original 1,200-byte send identifies the first snapshot
			// while that part of the send history is still retained.
			want := b.BtlBw()
			if tc.step == 0 {
				want = (smallPackets + 1200) / 2
			}
			b.OnPacketAcked(1200, early, early.Add(2*time.Second))
			if got := b.BtlBw(); got != want || b.BytesInFlight() != smallPackets {
				t.Fatalf("old send: rate %d, want %d bytes/s, in flight %d", got, want, b.BytesInFlight())
			}
		})
	}
}

func TestBBRSharedSendTimeNeedsRateForStartupPlateau(t *testing.T) {
	b := zqic.NewBBR()
	start := time.Unix(1, 0)
	b.OnPacketSent(1200, start)
	b.OnPacketSent(1200, start)
	b.OnPacketAcked(1200, start, start.Add(time.Millisecond))
	rate := b.BtlBw()
	previous := start
	for i := 1; i <= 10; i++ {
		at := start.Add(time.Duration(i) * 10 * time.Millisecond)
		b.OnPacketSent(1200, at)
		b.OnPacketAcked(1200, previous, at)
		b.OnPacketSent(1200, at)
		b.OnPacketAcked(1200, at, at.Add(time.Millisecond))
		previous = at
		if i < 10 && b.BtlBw() != rate {
			t.Fatalf("after %d rounds with ambiguous rates: bandwidth %d, want %d", i, b.BtlBw(), rate)
		}
	}
	if !b.InSlowStart() || b.BtlBw() != 0 || b.BytesInFlight() != 1200 {
		t.Fatalf("rounds with ambiguous rates: mode %d, rate %d, flight %d", b.Mode(), b.BtlBw(), b.BytesInFlight())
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

func TestBBRProbeRTTRoundAndDeadline(t *testing.T) {
	for _, clockFirst := range []bool{false, true} {
		name := "round first"
		if clockFirst {
			name = "clock first"
		}
		t.Run(name, func(t *testing.T) {
			b := zqic.NewBBR()
			p := zqic.NewPath(0, b)
			send := func(at time.Time) {
				t.Helper()
				if _, ok := p.RecordSent(1200, true, at); !ok {
					t.Fatal("record send")
				}
			}
			ack := func(first, last int64, at time.Time) {
				p.OnACK(&zqic.AckFrame{LargestAcked: last, Ranges: []zqic.ResolvedRange{{Smallest: first, Largest: last}}}, at)
			}
			checkProbe := func() {
				t.Helper()
				if b.InSlowStart() || b.CongestionWindow() != 4*1200 {
					t.Fatalf("probe mode %d, window %d", b.Mode(), b.CongestionWindow())
				}
			}
			// The larger flight takes more than 200 ms to drain.
			// A path may reach the target at the zero time.
			var drained time.Time
			if clockFirst {
				drained = time.Unix(20, 0)
			}
			start := drained.Add(-12 * time.Second)
			send(start)
			ack(0, 0, start.Add(time.Millisecond))
			for range 7 {
				send(drained.Add(-time.Second))
			}
			ack(1, 1, drained.Add(-900*time.Millisecond))
			checkProbe()
			ack(2, 2, drained.Add(-300*time.Millisecond))
			ack(3, 3, drained)
			checkProbe()

			deadline := drained.Add(200 * time.Millisecond)
			if clockFirst {
				at := deadline.Add(time.Millisecond)
				ack(4, 4, at)
				checkProbe() // Packet 4 was already in flight when the path drained.
				send(at)
				ack(5, 8, at.Add(time.Millisecond))
			} else {
				ack(4, 7, drained.Add(time.Millisecond))
				send(drained.Add(time.Millisecond))
				send(drained.Add(time.Millisecond))
				ack(8, 8, deadline.Add(-time.Nanosecond))
				checkProbe()
				ack(9, 9, deadline) // Same round as packet 8.
			}
			if !b.InSlowStart() || b.CongestionWindow() < zqic.InitialWindow() || b.BytesInFlight() != 0 {
				t.Fatalf("after probe: mode %d, window %d, flight %d", b.Mode(), b.CongestionWindow(), b.BytesInFlight())
			}
		})
	}
}

func TestBBRProbeRTTSharedSendTime(t *testing.T) {
	for _, straddles := range []bool{true, false} {
		name := "all sends after drain"
		if straddles {
			name = "sends on both sides"
		}
		t.Run(name, func(t *testing.T) {
			b := zqic.NewBBR()
			var epoch time.Time
			if !straddles {
				epoch = time.Unix(1, 0)
			}
			b.OnPacketSent(1200, epoch.Add(-time.Millisecond))
			b.OnPacketAcked(1200, epoch.Add(-time.Millisecond), epoch)
			drained := epoch.Add(11 * time.Second)
			first, second := drained.Add(-2*time.Millisecond), drained.Add(-time.Millisecond)
			b.OnPacketSent(1200, first)
			b.OnPacketSent(1200, second)
			if straddles {
				b.OnPacketSent(1200, drained)
			}
			b.OnPacketAcked(1200, first, drained)
			if b.InSlowStart() || b.CongestionWindow() != 4800 {
				t.Fatalf("at drain: mode %d, window %d", b.Mode(), b.CongestionWindow())
			}
			b.OnPacketSent(1200, drained)
			b.OnPacketAcked(1200, second, drained)
			b.OnPacketSent(1200, drained)
			rate := b.BtlBw()
			at := drained.Add(200 * time.Millisecond)
			b.OnPacketAcked(1200, drained, at)
			if b.InSlowStart() == straddles || b.BtlBw() != rate {
				t.Fatalf("tied timestamp: mode %d, rate %d (previously %d)", b.Mode(), b.BtlBw(), rate)
			}
			if straddles {
				b.OnPacketSent(1200, at)
				b.OnPacketAcked(1200, at, at.Add(time.Millisecond))
				if !b.InSlowStart() {
					t.Fatal("a distinct later send must complete the round")
				}
			}
		})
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
	p := zqic.NewPath(0, b)
	start := time.Unix(1, 0)
	now := start
	for round := range 6 {
		for range 8 {
			if _, ok := p.RecordSent(1200, true, now); !ok {
				t.Fatal("record send")
			}
		}
		now = now.Add(10 * time.Millisecond)
		last := int64(8*round + 7)
		p.OnACK(&zqic.AckFrame{LargestAcked: last, Ranges: []zqic.ResolvedRange{{Smallest: last - 7, Largest: last}}}, now)
	}
	mode, saved := b.Mode(), b.CongestionWindow()
	if mode != 2 || saved <= 4*1200 {
		t.Fatalf("expected bandwidth probing before expiration: mode %d, window %d", mode, saved)
	}
	drained := start.Add(11 * time.Second)
	for i, at := range []time.Time{drained, drained.Add(200 * time.Millisecond)} {
		pn, ok := p.RecordSent(1200, true, at.Add(-10*time.Millisecond))
		if !ok {
			t.Fatal("record probe send")
		}
		p.OnACK(&zqic.AckFrame{LargestAcked: pn, Ranges: []zqic.ResolvedRange{{Smallest: pn, Largest: pn}}}, at)
		if i == 0 && (b.Mode() == mode || b.CongestionWindow() != 4*1200) {
			t.Fatalf("probe entry: mode %d, window %d", b.Mode(), b.CongestionWindow())
		}
	}
	if b.Mode() != mode || b.CongestionWindow() != saved {
		t.Fatalf("probe exit: mode %d, window %d, saved %d", b.Mode(), b.CongestionWindow(), saved)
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
