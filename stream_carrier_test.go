// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "testing"

func TestRecoveryCarrierBranches(t *testing.T) {
	var r packetRecovery
	// The third interval reached the same packet number on another path.
	// All three later travel together, but their earlier histories differ.
	for i := range 3 {
		r.put(recoveryFrame{kind: FrameCrypto})
		r.commit(i, packetCarrier{number: 1})
		r.commit(i, packetCarrier{path: uint64(i / 2), number: 2})
	}
	for _, number := range []int64{3, 4} {
		for i := range r.fragments {
			r.commit(i, packetCarrier{number: number})
		}
	}
	if r.historySerial != 4 || r.fragments[0].older != r.fragments[1].older || r.fragments[0].older == r.fragments[2].older {
		t.Fatal("expected two distinct histories", r.historySerial)
	}
	ack := AckFrame{LargestAcked: 1, Ranges: []ResolvedRange{{1, 1}}}
	r.acknowledge(1, &ack, nil)
	if len(r.fragments) != 2 || !r.fragments[0].live() || !r.fragments[1].live() {
		t.Fatal("ACK on path one must release only the last interval")
	}
	r.acknowledge(0, &ack, nil)
	if len(r.fragments) != 0 || r.historySerial != 0 {
		t.Fatal("ACK on path zero did not release the remaining intervals")
	}
}

func TestRecoveryCarrierEviction(t *testing.T) {
	var r packetRecovery
	for i := range 2 {
		r.put(recoveryFrame{kind: FrameCrypto})
		for n := int64(1); n <= 3; n++ {
			r.commit(i, packetCarrier{number: n})
		}
	}
	// Only the first interval travels again. At exactly one window of
	// history, packet 1 is the oldest visible link for both intervals.
	for n := int64(4); n <= maxTrackedPackets+2; n++ {
		r.commit(0, packetCarrier{number: n})
	}
	atLimit := r
	atLimit.fragments = append([]recoveryFrame(nil), r.fragments...)
	ack := func(r *packetRecovery, pn int64) {
		r.acknowledge(0, &AckFrame{LargestAcked: pn, Ranges: []ResolvedRange{{pn, pn}}}, nil)
	}
	ack(&atLimit, 1)
	if len(atLimit.fragments) != 0 {
		t.Fatal("oldest link expired early")
	}
	r.commit(0, packetCarrier{number: maxTrackedPackets + 3})
	ack(&r, 1)
	if !r.fragments[0].live() || !r.fragments[1].live() {
		t.Fatal("expired packet settled a live interval")
	}
	// The matching result cached for the new slot must not leak through
	// the second interval's expired link to the same slot.
	ack(&r, maxTrackedPackets+1)
	if len(r.fragments) != 2 || r.fragments[0].live() || !r.fragments[1].live() {
		t.Fatal("slot reuse settled the wrong interval")
	}
	ack(&r, 0)
	if len(r.fragments) != 0 {
		t.Fatal("lost the original carrier")
	}
}

func TestRecoveryCarrierProbeBoundary(t *testing.T) {
	c := &Conn{Streams: NewStreamMap(0, 2)}
	c.Streams.Insert(&Stream{ID: 3})
	c.Streams.Insert(&Stream{ID: 7})
	var r packetRecovery
	add := func(id uint64, data string, packet int64) int {
		src := &sendSource{buf: []byte(data), refs: 1}
		slot := r.put(recoveryFrame{kind: FrameStream,
			streamID: id, source: src, data: sendRange{buf: src.buf, size: len(data)}, fin: true,
		})
		r.commit(slot, packetCarrier{number: packet})
		return slot
	}
	head := add(3, "abcdefgh", 1)
	r.fragments[head].prefix = 2
	r.commit(head, packetCarrier{number: 2})
	// The previous probe used the last slot. This one needs only one.
	r.fragments[head].source.probe = maxTrackedPackets
	other := add(7, "xy", 2)

	// Five bytes from the first stream and all of the second fit.
	pb := NewPacketBuilder(make([]byte, 15), 15)
	pb.draft = &applicationDraft{}
	if !r.writeStreamProbe(pb, c) || !r.fragments[other].prepared {
		t.Fatal("the second stream lost its place")
	}
	first, n, err := ParseFrame(pb.Bytes())
	if err != nil || string(first.Data) != "abcde" || first.Fin {
		t.Fatal("first stream", first, err)
	}
	second, _, err := ParseFrame(pb.Bytes()[n:])
	if err != nil || string(second.Data) != "xy" || !second.Fin {
		t.Fatal("second stream", second, err)
	}
	// A reliable reset can shorten the unsent tail while the draft is held.
	r.trim(3, 6)
	if r.withdrawn {
		t.Fatal("trim beyond the probe invalidated the draft")
	}
	r.trim(3, 4)
	if !r.withdrawn {
		t.Fatal("trim through the probe left the draft eligible")
	}
	r.abandon()
	for _, f := range r.fragments {
		if f.prepared || f.prefix != 0 || f.older != 0 {
			t.Fatal("abandon changed recovery", f)
		}
	}
}

func TestRecoveryCarrierProbeLengths(t *testing.T) {
	c := &Conn{Streams: NewStreamMap(0, 2)}
	var r packetRecovery
	add := func(id uint64, size, keep int) {
		c.Streams.Insert(&Stream{ID: StreamID(id)})
		src := &sendSource{buf: make([]byte, size), refs: 1}
		slot := r.put(recoveryFrame{kind: FrameStream,
			streamID: id, source: src, data: sendRange{buf: src.buf, size: size}, fin: true,
		})
		r.commit(slot, packetCarrier{number: 1})
		r.fragments[slot].prefix = uint16(keep)
		r.commit(slot, packetCarrier{number: 2})
	}
	add(3, 64, 63)
	add(7, 3, 1)
	// Increasing the first length from 63 to 64 needs two wire bytes.
	// One extra byte can still extend the second stream.
	probe := func(room, first, second int) {
		pb := NewPacketBuilder(make([]byte, room), room)
		pb.draft = &applicationDraft{}
		if !r.writeStreamProbe(pb, c) || pb.Written() != streamFrameSize(3, 0, first)+streamFrameSize(7, 0, second) {
			t.Fatal("probe size", room, pb.Written())
		}
		a, n, err := ParseFrame(pb.Bytes())
		if err != nil || a.StreamID != 3 || len(a.Data) != first || a.Fin != (first == 64) {
			t.Fatal(room, a, err)
		}
		b, m, err := ParseFrame(pb.Bytes()[n:])
		if err != nil || b.StreamID != 7 || len(b.Data) != second || b.Fin != (second == 3) || n+m != pb.Written() {
			t.Fatal(room, b, err)
		}
	}
	for _, tc := range []struct{ room, first, second int }{
		{72, 63, 1}, {73, 63, 2}, {74, 64, 1}, {76, 64, 3},
	} {
		probe(tc.room, tc.first, tc.second)
		r.abandon()
	}
	// Confirming the 73-byte probe reserves two bytes on stream 7.
	// At 74 it can take its third byte. Only stream 3 can still grow,
	// so 75 buys nothing and 76 pays for its wider length.
	for i, tc := range []struct{ room, first, second int }{
		{73, 63, 2}, {74, 63, 3}, {75, 63, 3}, {76, 64, 3},
	} {
		probe(tc.room, tc.first, tc.second)
		for j := range r.fragments {
			if r.fragments[j].prepared {
				r.commit(j, packetCarrier{number: int64(i + 3)})
			}
		}
	}
}

func BenchmarkRecoveryCarrierACK(b *testing.B) {
	for _, tc := range []struct {
		name          string
		frames, sends int
		distinct      bool
	}{
		{"single", 1, 4, false},
		{"shared", 160, 4, false},
		{"full", 160, maxTrackedPackets + 2, false},
		{"distinct", 160, 3, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var r packetRecovery
			for range tc.frames {
				r.put(recoveryFrame{kind: FrameCrypto})
			}
			for send := range tc.sends {
				number := int64(send*tc.frames + 2)
				for i := range r.fragments {
					pn := number
					if tc.distinct && send == 1 {
						pn += int64(i)
					}
					r.commit(i, packetCarrier{number: pn})
				}
			}
			// A miss visits every retained link and preserves the fixture.
			ack := AckFrame{Ranges: []ResolvedRange{{0, 0}}}
			b.ReportAllocs()
			for b.Loop() {
				r.acknowledge(0, &ack, nil)
			}
			if len(r.fragments) != tc.frames {
				b.Fatal("unrelated ACK retired data")
			}
		})
	}
}

func TestRecoveryCarrierProbeLongSpan(t *testing.T) {
	// Cover slightly more than 64 KiB with frames from consecutive
	// packets. The whole span can be wider than any single packet.
	const size = 1<<16 + 1
	c := &Conn{Streams: NewStreamMap(0, 1)}
	c.Streams.Insert(&Stream{ID: 3})
	src := &sendSource{buf: make([]byte, 1<<17)}
	var r packetRecovery
	for off := 0; off < size; off += 1024 {
		src.refs++
		slot := r.put(recoveryFrame{kind: FrameStream,
			streamID: 3, source: src, offset: uint64(off), data: sendRange{buf: src.buf, start: off, size: min(1024, size-off)},
		})
		r.commit(slot, packetCarrier{number: int64(slot + 1)})
	}
	pb := NewPacketBuilder(make([]byte, 1200), 1200)
	pb.draft = &applicationDraft{}
	check := func(want int) {
		t.Helper()
		pb.off = 0
		if !r.writeStreamProbe(pb, c) {
			t.Fatal("missing probe")
		}
		f, n, err := ParseFrame(pb.Bytes())
		if err != nil || n != pb.Written() || len(f.Data) != want || f.Fin {
			t.Fatal("probe", n, len(f.Data), err)
		}
	}
	check(1195)
	if !r.fragments[1].prepared || r.fragments[1].prefix != 171 {
		t.Fatal("missing cut in second record")
	}
	r.abandon()
	r.release(1)
	check(1024) // the next packet is no longer adjacent
	r.abandon()
}
