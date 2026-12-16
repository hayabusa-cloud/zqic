// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"math/rand/v2"
	"slices"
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

func TestApplicationACKRequests(t *testing.T) {
	absent, offered := appParams(), appParams()
	offered.MinAckDelay = 1000
	zero, err := zqic.ParseTransportParams(transportField(zqic.ParamMinAckDelay, []byte{0}))
	if err != nil {
		t.Fatal(err)
	}
	immediate := []byte{byte(zqic.FrameImmediateACK)}
	request := func(seq, delay uint64) []byte {
		var buf [32]byte
		n := zqic.EncodeAckFreqFrame(buf[:], zqic.AckFreqFrame{
			SequenceNumber: seq, AckElicitingThreshold: 4, RequestMaxAckDelay: delay,
		})
		return buf[:n]
	}
	now := time.Unix(1, 0)
	for _, tc := range []struct {
		name        string
		local, peer zqic.TransportParams
		frame       []byte
		delay       time.Duration
		code        zqic.TransportError
	}{
		{"no offer", absent, absent, immediate, 0, zqic.FrameEncodingError},
		{"peer only immediate", absent, offered, immediate, 0, zqic.FrameEncodingError},
		{"peer only frequency", absent, offered, request(0, 1000), 0, zqic.FrameEncodingError},
		{"explicit zero immediate", zero, absent, immediate, 0, 0},
		{"explicit zero frequency", zero, absent, request(0, 0), 0, 0},
		{"immediate", offered, absent, immediate, 0, 0},
		{"minimum", offered, absent, request(0, 1000), time.Millisecond, 0},
		{"below minimum", offered, absent, request(0, 999), 0, zqic.ProtocolViolation},
		{"maximum", offered, absent, request(0, 16_383_999), 16_383_999 * time.Microsecond, 0},
		{"above maximum", offered, absent, request(0, 16_384_000), 0, zqic.ProtocolViolation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := appFlight(t, zqic.ClientRole, tc.local, tc.peer, nil)
			err := f.Receive(0, tc.frame, now)
			if tc.code != 0 {
				if err != (zqic.TransportCloseError{Code: tc.code}) {
					t.Fatalf("receive = %v, want close %#x", err, tc.code)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if at, ok := f.NextDeadline(now); !ok || at != now.Add(tc.delay) {
				t.Fatalf("ACK in %v, armed=%v, want %v", at.Sub(now), ok, tc.delay)
			}
		})
	}

	f := appFlight(t, zqic.ClientRole, offered, absent, nil)
	for pn, frame := range [][]byte{request(1, 2000), request(1, 0), request(0, 999)} {
		if err := f.Receive(int64(pn), frame, now); err != nil {
			t.Fatalf("packet %d: %v", pn, err)
		}
	}
	if at, ok := f.NextDeadline(now); !ok || at != now.Add(2*time.Millisecond) {
		t.Fatal("obsolete request changed ACK deadline", at, ok)
	}
}

func TestConnAckDelayParameters(t *testing.T) {
	valid, invalid := appParams(), appParams()
	invalid.MinAckDelay = invalid.MaxAckDelay*1000 + 1
	for _, pair := range [][2]*zqic.TransportParams{{&invalid, &valid}, {&valid, &invalid}} {
		if _, err := zqic.NewConnWithParams(nil, pair[0], pair[1], 128); err != zqic.ErrTransportParam {
			t.Errorf("local minimum %d, peer minimum %d: %v", pair[0].MinAckDelay, pair[1].MinAckDelay, err)
		}
	}
}

func TestConnAckFrequencyDelayError(t *testing.T) {
	c := zqic.NewConn(nil, 4096, 4, 4)
	c.State = zqic.ConnEstablished
	c.AckMgr = zqic.NewAckManager()
	var wire [64]byte
	n := zqic.EncodeAckFreqFrame(wire[:], zqic.AckFreqFrame{RequestMaxAckDelay: 16_384_000})
	f, _, err := zqic.ParseFrame(wire[:n])
	if err != nil {
		t.Fatal(err)
	}
	pf, err := f.ParsedFrameChecked()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1, 0)
	c.OnPacketReceived(0, []zqic.ParsedFrame{pf, {Type: zqic.FrameImmediateACK}}, now)
	out, _ := c.Tick(now)
	closeFrame, _, err := zqic.ParseFrame(out)
	if err != nil || closeFrame.Type != zqic.FrameConnectionClose || closeFrame.ErrorCode != uint64(zqic.ProtocolViolation) {
		t.Fatalf("close type=%v code=%v err=%v", closeFrame.Type, closeFrame.ErrorCode, err)
	}
	if c.AckMgr.Pending() != 0 || c.AckMgr.MaxAckDelay() != 25*time.Millisecond {
		t.Fatal("invalid policy or packet suffix changed ACK state")
	}
}

func TestConnIgnoresStaleAckFrequency(t *testing.T) {
	c := zqic.NewConn(nil, 4096, 4, 4)
	c.State = zqic.ConnEstablished
	c.AckMgr = zqic.NewAckManager()
	c.AckMgr.OnAckFrequency(zqic.AckFreqFrame{SequenceNumber: 5, RequestMaxAckDelay: 25_000})
	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type: zqic.FrameACKFrequency, HasAckFreq: true,
		AckFreqValue: zqic.AckFreqFrame{SequenceNumber: 4, RequestMaxAckDelay: zqic.MaxVarint},
	}}, time.Unix(1, 0))
	if c.State != zqic.ConnEstablished || c.AckMgr.MaxAckDelay() != 25*time.Millisecond {
		t.Fatal("obsolete request changed connection or ACK policy")
	}
}

func TestConnACKWhileCongested(t *testing.T) {
	for _, automatic := range []bool{false, true} {
		c := zqic.NewConn(nil, 4096, 4, 4)
		now := time.Unix(1, 0)
		if automatic {
			c.AckMgr = zqic.NewAckManager()
			for pn := range int64(2) {
				c.OnPacketReceived(pn, []zqic.ParsedFrame{{Type: zqic.FramePing}}, now)
			}
		} else {
			c.ScheduleACK(1, 0)
		}
		c.Scheduler.EnqueuePing()
		window := c.Congestion.CongestionWindow()
		c.Congestion.OnPacketSent(window, now)
		out, pn := c.Tick(now)
		f, n, err := zqic.ParseFrame(out)
		if err != nil || f.Type != zqic.FrameACK || n != len(out) || pn != 0 {
			t.Fatalf("automatic=%v: expected ACK-only output, pn=%d frame=%v err=%v", automatic, pn, f.Type, err)
		}
		if c.Congestion.BytesInFlight() != window || !c.Scheduler.Pending() {
			t.Fatal("ACK changed bytes in flight or discarded queued work")
		}
		if automatic && c.AckMgr.Pending() != 0 {
			t.Fatal("constructed ACK did not commit its epoch")
		}
		if out, pn := c.Tick(now); len(out) != 0 || pn != -1 {
			t.Fatal("eliciting output bypassed the congestion gate")
		}
		c.Congestion.OnPacketAcked(window, now, now.Add(time.Millisecond))
		out, pn = c.Tick(now.Add(time.Millisecond))
		f, n, err = zqic.ParseFrame(out)
		if err != nil || f.Type != zqic.FramePing || n != len(out) || pn != 1 {
			t.Fatalf("queued PING did not resume: pn=%d frame=%v err=%v", pn, f.Type, err)
		}
	}
}

func TestConnACKDelayFromZeroTime(t *testing.T) {
	c := zqic.NewConn(nil, 4096, 4, 4)
	c.AckMgr = zqic.NewAckManager()
	var start time.Time
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FramePing}}, start)
	out, _ := c.Tick(start.Add(25 * time.Millisecond))
	f, _, err := zqic.ParseFrame(out)
	if err != nil {
		t.Fatal(err)
	}
	pf, err := f.ParsedFrameChecked()
	if err != nil || !pf.HasAckFrame || pf.AckFrameValue.AckDelay != 25_000>>3 {
		t.Fatalf("ACK delay=%d err=%v", pf.AckFrameValue.AckDelay, err)
	}
}

func TestAckManagerReceiveFloor(t *testing.T) {
	// The same 32 runs can result with or without a discarded prefix.
	for _, evicted := range []bool{true, false} {
		for _, bridge := range []bool{false, true} {
			am := zqic.NewAckManager()
			state := zqic.NewPNState()
			now := time.Unix(1, 0)
			check := func(pn int64, fresh bool) {
				t.Helper()
				got := state.RecordRecv(pn)
				am.OnPacketReceived(pn, true, now)
				af := am.AckFrame(0)
				if got != fresh || (am.Pending() == 1) != fresh || zqic.AckContains(&af, pn) != fresh {
					t.Fatalf("evicted=%t bridge=%t pn=%d want fresh=%t, admitted=%t pending=%d ranges=%v",
						evicted, bridge, pn, fresh, got, am.Pending(), af.RangesView())
				}
				am.ACKSent(now)
			}
			if evicted {
				check(0, true)
				check(1, true)
			}
			for pn := int64(4); pn <= 66; pn += 2 {
				check(pn, true)
			}
			check(2, false) // isolated below a full table
			if bridge {
				check(5, true) // release a slot
			} else {
				check(3, true) // extend the bottom run
			}
			check(2, true)
			check(1, !evicted)
			check(0, !evicted)
			check(-1, false)
			check(zqic.MaxVarint+1, false)
			check(zqic.MaxVarint, true)
		}
	}
}

func TestAckManagerBoundedHistory(t *testing.T) {
	for seed := range uint64(16) {
		am := zqic.NewAckManager()
		state := zqic.NewPNState()
		rng := rand.New(rand.NewPCG(seed, 1))
		var seen [192]bool
		var runs []zqic.ResolvedRange
		floor := 0
		for step, p := range append(rng.Perm(len(seen)), rng.Perm(len(seen))...) {
			// Rebuild the ACK from individual packets, highest first.
			fresh := p >= floor && !seen[p]
			if fresh {
				seen[p] = true
				runs = runs[:0]
				for i := len(seen) - 1; i >= 0; i-- {
					if !seen[i] {
						continue
					}
					hi := i
					for i > 0 && seen[i-1] {
						i--
					}
					if len(runs) == 32 {
						fresh = p > hi
						if fresh {
							floor = hi + 1
						}
						clear(seen[:hi+1])
						break
					}
					runs = append(runs, zqic.ResolvedRange{Smallest: int64(i), Largest: int64(hi)})
				}
			}
			now := time.Unix(1, int64(step))
			got := state.RecordRecv(int64(p))
			am.OnPacketReceived(int64(p), true, now)
			af := am.AckFrame(0)
			if got != fresh || (am.Pending() == 1) != fresh || state.LargestRecv != runs[0].Largest || !slices.Equal(af.RangesView(), runs) {
				t.Fatalf("seed=%d step=%d pn=%d want fresh=%t ranges=%v, admitted=%t pending=%d ranges=%v",
					seed, step, p, fresh, runs, got, am.Pending(), af.RangesView())
			}
			am.ACKSent(now)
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

func TestConnCongestedACKAllocs(t *testing.T) {
	c := zqic.NewConn(nil, 4096, 4, 4)
	c.AckMgr = zqic.NewAckManager()
	now := time.Unix(1, 0)
	c.Congestion.OnPacketSent(c.Congestion.CongestionWindow(), now)
	c.Scheduler.EnqueuePing()
	pn := int64(0)
	allocs := testing.AllocsPerRun(100, func() {
		for range 2 {
			c.OnPacketReceived(pn, []zqic.ParsedFrame{{Type: zqic.FramePing}}, now)
			pn++
		}
		out, _ := c.Tick(now)
		if len(out) == 0 || c.AckMgr.Pending() != 0 {
			panic("missing ACK output")
		}
		allocSinkInt = len(out)
	})
	if allocs != 0 {
		t.Fatalf("allocations=%v, want zero after connection initialization", allocs)
	}
}
