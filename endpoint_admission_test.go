// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"fmt"
	"math"
	"net/netip"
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
