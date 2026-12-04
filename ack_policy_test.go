// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"math/rand/v2"
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func TestAckManagerAllReceivedHistory(t *testing.T) {
	am := zqic.NewAckManager()
	now := time.Unix(1, 0)
	for pn := range int64(4) {
		am.OnPacketReceived(pn, pn%2 != 0, now)
		if got := am.ShouldACK(now); got != (pn == 3) {
			t.Fatalf("packet %d: should ACK=%v", pn, got)
		}
	}
	af := am.AckFrame(0)
	if af.NumRanges() != 1 || af.Range(0) != (zqic.ResolvedRange{Smallest: 0, Largest: 3}) {
		t.Fatalf("received history=%v, want [0,3]", af.RangesView())
	}
	if am.Pending() != 2 {
		t.Fatalf("pending=%d, want 2 ack-eliciting packets", am.Pending())
	}
}

func TestAckManagerDefaultForwardGap(t *testing.T) {
	am := zqic.NewAckManager()
	now := time.Unix(1, 0)
	am.OnPacketReceived(0, true, now)
	am.ACKSent(now)
	am.OnPacketReceived(2, true, now)
	if !am.ShouldACK(now) {
		t.Fatal("default reordering policy did not report missing packet 1")
	}
}

func TestAckManagerReorderingTraces(t *testing.T) {
	// Draft-ietf-quic-ack-frequency-14 section 6.2, including its two tables.
	for _, tc := range []struct {
		name      string
		threshold uint64
		packets   []int64
		ack       []bool
	}{
		{"three", 3, []int64{0, 1, 3, 4, 5, 8, 9, 10}, []bool{false, false, false, false, true, false, true, true}},
		{"five", 5, []int64{0, 1, 3, 5, 6, 7, 8, 9}, []bool{false, false, false, false, false, true, false, true}},
		{"within-window", 5, []int64{0, 1, 4, 3, 2}, []bool{false, false, false, false, false}},
		{"late", 3, []int64{0, 1, 3, 4, 5, 2}, []bool{false, false, false, false, true, true}},
		{"disabled", 0, []int64{0, 4, 2, 1, 3}, []bool{false, false, false, false, false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			am := zqic.NewAckManager()
			am.OnAckFrequency(zqic.AckFreqFrame{AckElicitingThreshold: 100, RequestMaxAckDelay: 1_000_000, ReorderingThreshold: tc.threshold})
			now := time.Unix(1, 0)
			for i, pn := range tc.packets {
				am.OnPacketReceived(pn, true, now)
				if got := am.ShouldACK(now); got != tc.ack[i] {
					t.Fatalf("packet %d: ACK=%v, want %v", pn, got, tc.ack[i])
				}
				if tc.ack[i] {
					am.ACKSent(now)
				}
			}
		})
	}
}

func TestAckManagerZeroTimeEpoch(t *testing.T) {
	am := zqic.NewAckManager()
	var start time.Time
	am.OnPacketReceived(0, true, start)
	if am.ShouldACK(start.Add(25*time.Millisecond - time.Nanosecond)) {
		t.Fatal("ACK before deadline")
	}
	if !am.ShouldACK(start.Add(25 * time.Millisecond)) {
		t.Fatal("zero epoch origin disabled the deadline")
	}
}

func TestAckManagerRejectsInvalidDelay(t *testing.T) {
	for _, delay := range []uint64{16_384_000, zqic.MaxVarint} {
		am := zqic.NewAckManager()
		f := zqic.AckFreqFrame{SequenceNumber: 4, AckElicitingThreshold: 10, RequestMaxAckDelay: delay}
		if am.OnAckFrequency(f) {
			t.Errorf("accepted delay %d", delay)
		}
		if am.Threshold() != 1 || am.MaxAckDelay() != 25*time.Millisecond {
			t.Fatal("invalid policy changed state")
		}
		f.RequestMaxAckDelay = 16_383_999
		if !am.OnAckFrequency(f) || am.MaxAckDelay() != 16_383_999*time.Microsecond {
			t.Fatal("rejected request consumed its sequence number")
		}
	}
}

func TestAckManagerFiniteReceiveSet(t *testing.T) {
	for _, threshold := range []int64{0, 1, 3, 5, zqic.MaxVarint} {
		for seed := range uint64(32) {
			am := zqic.NewAckManager()
			am.OnAckFrequency(zqic.AckFreqFrame{AckElicitingThreshold: zqic.MaxVarint, RequestMaxAckDelay: 1_000_000, ReorderingThreshold: uint64(threshold)})
			order := rand.New(rand.NewPCG(seed, 1)).Perm(64)
			var seen [64]bool
			largest, largestEliciting, reported := int64(-1), int64(-1), int64(-1)
			now := time.Unix(1, 0)
			for _, value := range order {
				pn := int64(value)
				eliciting := pn%4 != 0
				seen[pn] = true
				largest = max(largest, pn)
				want := false
				if eliciting {
					largestEliciting = max(largestEliciting, pn)
					if threshold > 0 {
						want = pn <= reported-threshold
						for m := int64(0); m <= largestEliciting-threshold; m++ {
							want = want || m > reported-threshold && !seen[m]
						}
					}
				}
				am.OnPacketReceived(pn, eliciting, now)
				if got := am.ShouldACK(now); got != want {
					t.Fatalf("threshold=%d seed=%d pn=%d: ACK=%v want=%v", threshold, seed, pn, got, want)
				}
				if want {
					af := am.AckFrame(0)
					for p, received := range seen {
						if zqic.AckContains(&af, int64(p)) != received {
							t.Fatalf("ACK history differs at packet %d", p)
						}
					}
					am.ACKSent(now)
					reported = largest
				}
			}
		}
	}
}

func TestAckManagerPolicyAllocs(t *testing.T) {
	allocs := testing.AllocsPerRun(100, func() {
		am := zqic.NewAckManager()
		am.OnAckFrequency(zqic.AckFreqFrame{AckElicitingThreshold: 100, RequestMaxAckDelay: 1_000_000, ReorderingThreshold: 3})
		now := time.Unix(1, 0)
		for _, pn := range [...]int64{0, 1, 3, 4, 5} {
			am.OnPacketReceived(pn, true, now)
		}
		if !am.ShouldACK(now) {
			panic("missing reordering ACK")
		}
		af := am.AckFrame(0)
		allocSinkInt = af.NumRanges()
		am.ACKSent(now)
	})
	if allocs != 0 {
		t.Fatalf("allocations=%v, want zero", allocs)
	}
}
