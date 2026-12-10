// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"fmt"
	"math"
	"net/netip"
	"slices"
	"testing"

	"code.hybscloud.com/iox"
)

func TestEndpointSlotReuse(t *testing.T) {
	const capacity, retiringSlot = 5, 2
	path := DatagramPath{Local: netip.MustParseAddrPort("127.0.0.1:3000"), Peer: netip.MustParseAddrPort("127.0.0.1:3001")}
	for released := 0; released < 1<<capacity; released++ {
		ep, err := NewEndpoint(EndpointConfig{Capacity: capacity, LocalCIDLength: 1})
		if err != nil {
			t.Fatal(err)
		}
		// Exercise the last usable incarnation without exhausting a 64-bit counter.
		ep.slots[retiringSlot].gen = math.MaxUint64 - 1
		claim := func(id byte, slot int) ConnRef {
			t.Helper()
			cid, _ := NewConnID([]byte{id})
			ref, err := ep.reserve(path, cid)
			if err != nil || ref.slot != slot {
				t.Fatalf("release mask %05b: CID %d got slot %d, %v; want %d", released, id, ref.slot, err, slot)
			}
			ep.slots[slot].opening = &tlsOpening{local: cid, ref: ref}
			return ref
		}
		var refs [capacity]ConnRef
		for i := range refs {
			refs[i] = claim(byte(i), i)
		}
		duplicate := ep.slots[0].opening.local
		if _, err := ep.reserve(path, duplicate); err != ErrInvalidTransition {
			t.Fatalf("duplicate CID on a full endpoint: %v", err)
		}
		for _, i := range [...]int{2, 4, 1, 0, 3} {
			if released&(1<<i) != 0 {
				if err := refs[i].Abort(ErrIdleTimeout); err != nil {
					t.Fatal(err)
				}
			}
		}
		for i, old := range refs {
			if released&(1<<i) == 0 {
				continue
			}
			if i != retiringSlot {
				ref := claim(byte(capacity+i), i)
				if ref.gen != old.gen+1 {
					t.Fatalf("slot %d generation %d after %d", i, ref.gen, old.gen)
				}
			}
			if err := old.Abort(ErrIdleTimeout); err != ErrInvalidTransition {
				t.Fatalf("retired slot %d accepted its old reference: %v", i, err)
			}
		}
		fresh, _ := NewConnID([]byte{2 * capacity})
		if _, err := ep.reserve(path, fresh); err != iox.ErrWouldBlock {
			t.Fatalf("release mask %05b: exhausted endpoint returned %v", released, err)
		}
	}
}

func TestEndpointVacanciesAcrossWords(t *testing.T) {
	for _, capacity := range []int{1, 63, 64, 65, 4095, 4096, 4097, 64*64*64 + 1} {
		t.Run(fmt.Sprint(capacity), func(t *testing.T) {
			v := newSlotSet(capacity, true)
			take := func(want int) {
				t.Helper()
				if v.root == 0 {
					t.Fatalf("no vacancy for slot %d", want)
				}
				if got := v.takeFirst(); got != want {
					t.Fatalf("took slot %d, want %d", got, want)
				}
			}
			for slot := range capacity {
				take(slot)
			}
			if v.root != 0 {
				t.Fatal("vacancy past capacity")
			}

			// Return every third slot in reverse order, including the last.
			for slot := capacity - 1; slot >= 0; slot -= 3 {
				v.put(slot)
			}
			for slot := (capacity - 1) % 3; slot < capacity; slot += 3 {
				take(slot)
				// A new low vacancy must win even with later blocks still marked.
				v.put(0)
				take(0)
			}
			if v.root != 0 {
				t.Fatal("vacancy after reclaiming all returned slots")
			}
		})
	}
}

func waitingServer(slot int, limit uint64) *tlsOpening {
	return &tlsOpening{ref: ConnRef{slot: slot}, localParams: TransportParams{MaxUDPPayloadSize: limit}}
}

func TestAcceptQueueOrder(t *testing.T) {
	initial := []int{1, 64, 3, 0}
	for mask := 0; mask < 1<<len(initial); mask++ {
		limits := [65]uint64{0: 1500, 1: 1200, 3: 1300, 64: 1400}
		var openings [65]*tlsOpening
		var q acceptQueue
		arm := func(slot int) {
			openings[slot] = waitingServer(slot, limits[slot])
			q.push(openings[slot])
		}
		for _, slot := range initial {
			arm(slot)
		}
		waiting := slices.Clone(initial)
		check := func() {
			t.Helper()
			if len(q.links) != len(initial)+1 {
				t.Fatalf("mask %04b: %d records for a peak of %d waiting accepts", mask, len(q.links)-1, len(initial))
			}
			var got []int
			for slot := range q.slots {
				got = append(got, slot)
				if len(got) > len(waiting) {
					t.Fatalf("mask %04b: unexpected queue %v", mask, got)
				}
			}
			if !slices.Equal(got, waiting) {
				t.Fatalf("mask %04b: queue %v, want %v", mask, got, waiting)
			}
			for _, size := range []int{1601, 1500, 1200, 1401, 1300, 1201, 1400, 1501, 1600} {
				want := -1
				for _, slot := range waiting {
					if uint64(size) <= limits[slot] {
						want = slot
						break
					}
				}
				if got := q.firstFit(size); got != want {
					t.Fatalf("mask %04b, size %d: got slot %d, want %d", mask, size, got, want)
				}
			}
		}
		check()
		var withdrawn []int
		for j, slot := range initial {
			if mask&(1<<j) == 0 {
				continue
			}
			q.firstFit(int(limits[slot]))
			o := openings[slot]
			q.remove(o)
			if o.waitLink != 0 {
				t.Fatalf("withdrawn slot %d still holds link %d", slot, o.waitLink)
			}
			i := slices.Index(waiting, slot)
			waiting = slices.Delete(waiting, i, i+1)
			withdrawn = append(withdrawn, slot)
			check()
		}
		for _, slot := range slices.Backward(withdrawn) {
			q.firstFit(1600) // a new arm can satisfy a previously exhausted search
			limits[slot] = 1600
			arm(slot)
			waiting = append(waiting, slot)
			check()
		}
	}
}

func TestAcceptQueueMatchAfterReuse(t *testing.T) {
	var q acceptQueue
	var openings [4]*tlsOpening
	for slot, limit := range []uint64{1200, 1350, 1450, 1500} {
		openings[slot] = waitingServer(slot, limit)
		q.push(openings[slot])
	}
	pick := func(size, want int) {
		t.Helper()
		if got := q.firstFit(size); got != want {
			t.Fatalf("datagram of size %d got slot %d, want %d", size, got, want)
		}
	}
	pick(1500, 3)
	pick(1300, 1)
	pick(1350, 1)
	pick(1200, 0) // the earlier reservation still owns the lower boundary
	pick(1400, 2)
	pick(1450, 2)
	q.remove(openings[2])
	other := waitingServer(64, 1600)
	q.push(other) // the freed link now belongs to a different endpoint slot
	openings[2] = waitingServer(2, 1700)
	q.push(openings[2]) // the new incarnation follows slot 64
	pick(1400, 3)
	pick(1600, 64)
	pick(1700, 2)
	pick(1350, 1)
	q.remove(openings[0])
	pick(1200, 1)
}

func BenchmarkEndpointAdmission(b *testing.B) {
	path := DatagramPath{Local: netip.MustParseAddrPort("127.0.0.1:3000"), Peer: netip.MustParseAddrPort("127.0.0.1:3001")}
	for _, capacity := range []int{1, 64, 1024} {
		b.Run(fmt.Sprint(capacity), func(b *testing.B) {
			ep, err := NewEndpoint(EndpointConfig{Capacity: capacity, LocalCIDLength: 2})
			if err != nil {
				b.Fatal(err)
			}
			openings := make([]tlsOpening, capacity)
			for i := range openings {
				openings[i].local, _ = NewConnID([]byte{byte(i >> 8), byte(i)})
			}
			claim := func(b *testing.B, o *tlsOpening) {
				ref, err := ep.reserve(path, o.local)
				if err != nil {
					b.Fatal(err)
				}
				ep.slots[ref.slot].opening = o
			}
			fill := func(b *testing.B) {
				for i := range openings {
					claim(b, &openings[i])
				}
			}
			retire := func() {
				for i := len(openings) - 1; i >= 0; i-- {
					ep.remove(i)
				}
			}
			b.Run("fill-and-retire", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					fill(b)
					retire()
				}
			})
			if capacity > 1 {
				b.Run("reuse-distant", func(b *testing.B) {
					fill(b)
					b.Cleanup(retire)
					last := capacity - 1
					b.ReportAllocs()
					for b.Loop() {
						ep.remove(last)
						ep.remove(0)
						claim(b, &openings[0])
						claim(b, &openings[last])
					}
				})
			}
			for _, name := range []string{"full", "reuse-and-retry"} {
				b.Run(name, func(b *testing.B) {
					fill(b)
					b.Cleanup(retire)
					reuse := name == "reuse-and-retry"
					cid, _ := NewConnID([]byte{0xff, 0xff})
					b.ReportAllocs()
					for b.Loop() {
						if reuse {
							ep.remove(0)
							claim(b, &openings[0])
						}
						if _, err := ep.reserve(path, cid); err != iox.ErrWouldBlock {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}
