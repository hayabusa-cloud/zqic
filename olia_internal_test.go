// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"
	"math/big"
	"testing"
	"time"
)

func TestOLIAScoreOrdering(t *testing.T) {
	type sample struct {
		path  Path
		score *big.Rat
	}
	var samples []sample
	for _, n := range []uint64{0, 1, 2, 3, 1<<53 - 1, 1 << 53, 1<<53 + 1, 1 << 63, math.MaxUint64 - 1, math.MaxUint64} {
		for _, rtt := range []time.Duration{1, 4, 9, 1<<53 - 1, 1 << 53, 1<<53 + 1, time.Duration(math.MaxInt64)} {
			num := new(big.Int).SetUint64(n)
			score := new(big.Rat).SetFrac(num.Mul(num, num), big.NewInt(int64(rtt)))
			samples = append(samples, sample{Path{olia: oliaHistory{previous: n}, validationRTT: rtt}, score})
		}
	}
	for i := range samples {
		for j := range samples {
			a, b := &samples[i], &samples[j]
			if got, want := a.path.compareOLIAScore(&b.path), a.score.Cmp(b.score); got != want {
				t.Fatalf("score comparison %d, %d = %d, want %d", i, j, got, want)
			}
		}
	}
	h := oliaHistory{current: math.MaxUint64 - 3}
	h.acknowledge(5)
	h.acknowledge(1)
	if h.current != math.MaxUint64 {
		t.Fatal("interval counter overflowed", h.current)
	}
}

func TestOLIALossIntervals(t *testing.T) {
	p := NewPath(1, NewBBR())
	sent := time.Unix(100, 0)
	send := func(size int, at time.Time) {
		t.Helper()
		if _, ok := p.RecordSent(size, true, at); !ok {
			t.Fatal("path send")
		}
	}
	ack := func(pn int64, at time.Time) {
		t.Helper()
		p.OnACK(&AckFrame{LargestAcked: pn, Ranges: []ResolvedRange{{Smallest: pn, Largest: pn}}}, at)
	}
	check := func(previous, current uint64) {
		t.Helper()
		if p.olia.previous != previous || p.olia.current != current {
			t.Fatalf("intervals = (%d, %d), want (%d, %d)", p.olia.previous, p.olia.current, previous, current)
		}
	}
	for i := range 6 {
		send(20+i, sent)
	}
	ack(5, sent.Add(8*time.Millisecond)) // packets 0, 1 and 2 lost together
	check(25, 0)
	ack(4, sent.Add(8*time.Millisecond))
	check(25, 24)
	ack(0, sent.Add(10*time.Millisecond)) // late ACK and timer loss of packet 3 in the same recovery
	check(25, 24)
	newFlight := sent.Add(12 * time.Millisecond)
	for range 4 {
		send(9, newFlight)
	}
	ack(9, newFlight.Add(8*time.Millisecond)) // a packet sent after the first loss is now lost
	check(33, 0)
}

func TestOLIAInitialPathLossSources(t *testing.T) {
	for _, source := range []string{"Tick", "RecordSent"} {
		t.Run(source, func(t *testing.T) {
			c := NewConn(nil, 0, 0, 0)
			c.PathMgr = NewPathManager(c.Congestion)
			p := c.initialPath()
			sent := time.Unix(150, 0)
			if source == "Tick" {
				c.Scheduler.EnqueuePing()
				if out, pn := c.Tick(sent); len(out) == 0 || pn != 0 {
					t.Fatal("initial connection send", pn)
				}
			} else if pn, ok := p.RecordSent(20, true, sent); !ok || pn != 0 {
				t.Fatal("initial owner send", pn)
			}
			// ACK-only sends advance the packet number without entering flight.
			for range 2 {
				if _, ok := p.RecordSent(1, false, sent); !ok {
					t.Fatal("ACK-only send")
				}
			}
			last, ok := p.RecordSent(17, true, sent)
			if !ok || last != 3 {
				t.Fatal("last send", last)
			}
			p.OnACK(&AckFrame{LargestAcked: last, Ranges: []ResolvedRange{{Smallest: last, Largest: last}}}, sent.Add(time.Millisecond))
			if p.olia.previous != 17 || p.olia.current != 0 {
				t.Fatal("path-zero loss missed its send history", p.olia)
			}
		})
	}
}

func TestOLIAMigration(t *testing.T) {
	c := NewConn(nil, 0, 0, 0)
	c.PathMgr = NewPathManager(c.Congestion)
	p := c.initialPath()
	at := time.Unix(200, 0)
	send := func(n int) int64 {
		t.Helper()
		pn, ok := p.RecordSent(n, true, at)
		if !ok {
			t.Fatal("record path-zero send")
		}
		return pn
	}
	ack := func(pn int64) {
		p.OnACK(&AckFrame{LargestAcked: pn, Ranges: []ResolvedRange{{Smallest: pn, Largest: pn}}}, at.Add(time.Millisecond))
	}
	ack(send(50))
	old := send(90)
	send(100)
	if p.olia.current != 50 {
		t.Fatal("delivery before migration", p.olia.current)
	}
	challenge := [8]byte{42}
	c.Migration = NewMigrationController()
	c.Migration.BeginProbe(challenge, time.Second, at)
	c.SendPathChallenge(challenge)
	c.OnPacketReceived(0, []ParsedFrame{{Type: FramePathResponse, Data: challenge[:]}}, at)
	ack(old)
	at = at.Add(time.Second)
	ack(send(10)) // the remaining old-path packet also expires
	if p.olia != (oliaHistory{current: 10}) {
		t.Fatal("old-path delivery or loss entered the replacement path", p.olia)
	}
}
