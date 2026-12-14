// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"strconv"
	"testing"
	"time"
)

func TestTrackerSeveralProbesAcrossWrap(t *testing.T) {
	var tr SentPacketTracker
	cc := NewNewReno()
	packet := func(pn int64) SentPacket {
		return SentPacket{PacketNumber: pn, TimeSent: time.Unix(5, pn), Size: int(pn) + 1, AckEliciting: true}
	}
	ack := func(low, high int64) {
		af := AckFrame{LargestAcked: high, Ranges: []ResolvedRange{{Smallest: low, Largest: high}}}
		tr.settleACK(&af, 0, time.Unix(6, 0), cc, nil, nil)
	}
	if tr.Track(packet(-1)) {
		t.Fatal("stored a negative packet number")
	}
	for pn := int64(0); pn < 256; pn++ {
		tr.trackSent(packet(pn), cc, nil)
	}
	ack(0, 6)
	for pn := int64(256); pn < 263; pn++ {
		if !tr.canTrack() {
			t.Fatal("missing ordinary slot", pn)
		}
		tr.trackSent(packet(pn), cc, nil)
	}
	for pn := int64(263); pn < 266; pn++ {
		tr.trackProbe(packet(pn), cc)
	}
	if got := testing.AllocsPerRun(50, func() {
		if len(tr.Pending()) != 259 {
			t.Fatal("incomplete snapshot")
		}
	}); got != 0 {
		t.Fatalf("repeated snapshots with three excess probes: %g allocations", got)
	}
	for _, pn := range []int64{14, 32, 72} {
		ack(pn, pn)
		if tr.canTrack() {
			t.Fatal("admitted before enough feedback", pn)
		}
	}
	if _, ok := tr.Remove(-1); ok {
		t.Fatal("removed a previously settled receipt")
	}
	ack(17, 17)
	charge := cc.BytesInFlight()
	if !tr.canTrack() || cc.BytesInFlight() != charge {
		t.Fatal("moving live probes changed admission or charge")
	}
	tr.trackSent(packet(266), cc, nil)
	live := tr.Pending()
	if len(live) != 256 || tr.canTrack() || tr.OldestSentTime() != packet(7).TimeSent {
		t.Fatal("wrapped history", len(live), tr.OldestSentTime())
	}
	i, total := 0, 0
	for pn := int64(7); pn <= 266; pn++ {
		switch pn {
		case 14, 17, 32, 72:
			continue
		}
		if live[i] != packet(pn) {
			t.Fatalf("record %d = %+v, want %+v", i, live[i], packet(pn))
		}
		total += live[i].Size
		i++
	}
	if cc.BytesInFlight() != total {
		t.Fatal("remaining bytes", cc.BytesInFlight(), total)
	}
	ack(7, 266)
	if cc.BytesInFlight() != 0 || tr.Len() != 0 {
		t.Fatal("settled history", cc.BytesInFlight(), tr.Len())
	}
}

func TestTrackerGrantShutdown(t *testing.T) {
	now := time.Unix(20, 0)
	c := NewConn(nil, 4096, 4, 4)
	c.State = ConnEstablished
	c.PathMgr = NewPathManager(c.Congestion)
	p := c.PathMgr.Add(1, NewNewReno())
	p.InitiateValidation([8]byte{}, now)
	if !p.OnPathResponse([8]byte{}, now) {
		t.Fatal("validation")
	}
	c.OnPacketReceived(0, []ParsedFrame{{Type: FrameStream, StreamID: 12}}, now)
	for id := range uint64(4) {
		if !c.Scheduler.EnqueueMaxStreamData(id*4, 4096) {
			t.Fatal("grant refused", id)
		}
		if id%2 == 1 {
			c.TickPath(id/2, now)
		}
	}
	if c.Tracker.limits[0] == nil || p.sent.limits[0] == nil {
		t.Fatal("missing packet limits")
	}
	c.Scheduler.EnqueueConnectionClose(0, nil)
	if c.Tracker.limits[0] != nil || p.sent.limits[0] != nil {
		t.Fatal("packet retained limits after close")
	}
	for id, st := range c.Streams.streams {
		if st.grant != (streamLimit{}) {
			t.Fatal("reader retained packet after close", id)
		}
	}
}

func BenchmarkReceiptHistory(b *testing.B) {
	for _, size := range []int{16, 256, 257, 259} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			var tr SentPacketTracker
			cc := NewNewReno()
			for i := range size {
				sp := SentPacket{PacketNumber: int64(i), Size: 32, AckEliciting: true}
				if i < maxTrackedPackets {
					tr.trackSent(sp, cc, nil)
				} else {
					tr.trackProbe(sp, cc)
				}
			}
			b.Run("pending", func(b *testing.B) {
				for b.Loop() {
					if len(tr.Pending()) != size {
						b.Fatal("incomplete history")
					}
				}
			})
			b.Run("admission", func(b *testing.B) {
				for b.Loop() {
					if tr.canTrack() != (size < maxTrackedPackets) {
						b.Fatal("wrong admission")
					}
				}
			})
		})
	}
}
