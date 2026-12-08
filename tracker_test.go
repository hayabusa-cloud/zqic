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
		tr.trackSent(packet(pn), cc)
	}
	ack(0, 6)
	for pn := int64(256); pn < 263; pn++ {
		if !tr.canTrack() {
			t.Fatal("missing ordinary slot", pn)
		}
		tr.trackSent(packet(pn), cc)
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
	tr.trackSent(packet(266), cc)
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

func BenchmarkReceiptHistory(b *testing.B) {
	for _, size := range []int{16, 256, 257, 259} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			var tr SentPacketTracker
			cc := NewNewReno()
			for i := range size {
				sp := SentPacket{PacketNumber: int64(i), Size: 32, AckEliciting: true}
				if i < maxTrackedPackets {
					tr.trackSent(sp, cc)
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
