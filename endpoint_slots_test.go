// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"net/netip"
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/iox"
)

func TestEndpointActiveSlotIntervals(t *testing.T) {
	for _, capacity := range []int{64, 4096, 262146} {
		t.Run(fmt.Sprint(capacity), func(t *testing.T) {
			ep := Endpoint{active: newSlotSet(capacity, false)}
			var slots []int
			cuts := []int{0, capacity}
			for _, slot := range []int{0, 63, 64, 4095, 4096, 262143, 262144, 262145} {
				if slot < capacity {
					slots = append(slots, slot)
					cuts = append(cuts, max(0, slot-1), slot, slot+1)
				}
			}
			slices.Sort(cuts)
			cuts = slices.Compact(cuts)
			previous, subsets := 0, 1<<len(slots)
			// Sweep both ways so the greatest active slot also moves down.
			for step := range 2 * subsets {
				mask := min(step, 2*subsets-1-step)
				wantEnd := 0
				for j, slot := range slots {
					if mask&(1<<j) != 0 {
						ep.activate(slot)
						wantEnd = slot + 1
					} else if was := ep.deactivate(slot); was != (previous&(1<<j) != 0) {
						t.Fatalf("removing slot %d from %08b: present %v", slot, previous, was)
					}
				}
				if ep.activeEnd != wantEnd {
					t.Fatalf("mask %08b: active end %d, want %d", mask, ep.activeEnd, wantEnd)
				}
				for k, start := range cuts {
					for _, end := range cuts[k:] {
						want := end
						for j, slot := range slots {
							if start <= slot && slot < end && mask&(1<<j) != 0 {
								want = slot
								break
							}
						}
						if got := ep.nextActive(start, end); got != want {
							t.Fatalf("mask %08b, [%d,%d): got %d, want %d", mask, start, end, got, want)
						}
					}
				}
				previous = mask
			}
		})
	}
}

func TestEndpointActiveSlotsDuringVisit(t *testing.T) {
	ep, err := NewEndpoint(EndpointConfig{Capacity: 4098, LocalCIDLength: 1})
	if err != nil {
		t.Fatal(err)
	}
	ep.activate(63)
	ep.activate(4096)
	var visited []int
	for slot := range ep.activeSlots {
		visited = append(visited, slot)
		if slot == 63 {
			ep.deactivate(4096)
			ep.activate(0)
			ep.activate(64)
			ep.activate(4097)
		}
	}
	if want := []int{63, 64, 4097}; !slices.Equal(visited, want) {
		t.Fatalf("during callback: visited %v, want %v", visited, want)
	}
	if got, want := slices.Collect(ep.activeSlots), []int{0, 63, 64, 4097}; !slices.Equal(got, want) {
		t.Fatalf("next pass: visited %v, want %v", got, want)
	}
}

func BenchmarkEndpointIdleTurn(b *testing.B) {
	for _, test := range []struct {
		name                  string
		capacity, first, live int
	}{
		{"single", 1, 0, 1},
		{"dense", 64, 0, 64},
		{"dense-multiword", 256, 0, 256},
		{"low", 65536, 0, 1},
		{"high", 65536, 65535, 1},
	} {
		b.Run(test.name, func(b *testing.B) {
			ep, err := NewEndpoint(EndpointConfig{Capacity: test.capacity, LocalCIDLength: 2})
			if err != nil {
				b.Fatal(err)
			}
			path := DatagramPath{Local: netip.MustParseAddrPort("127.0.0.1:3000"), Peer: netip.MustParseAddrPort("127.0.0.1:3001")}
			for i := range test.first + test.live {
				id := []byte{byte(i >> 8), byte(i)}
				if i < test.first {
					// Reserve the preceding slots without binding a path.
					cid, _ := NewConnID(id)
					if _, err := ep.reserve(DatagramPath{}, cid); err != nil {
						b.Fatal(err)
					}
					continue
				}
				read, write := sha256.Sum256(append(id, 0)), sha256.Sum256(append(id, 1))
				keys, err := NewApplicationKeys(read[:], write[:], tls.TLS_AES_128_GCM_SHA256)
				if err != nil {
					b.Fatal(err)
				}
				local, peer := DefaultTransportParams(), DefaultTransportParams()
				local.InitialSourceCID, local.MaxUDPPayloadSize = id, 1200
				f, err := NewApplicationFlight(ApplicationConfig{
					Role: ClientRole, Keys: keys, Local: &local, Peer: &peer, StreamBufferSize: 128,
				})
				if err != nil {
					b.Fatal(err)
				}
				if _, err := ep.Adopt(path, f); err != nil {
					b.Fatal(err)
				}
			}
			now := time.Unix(100, 0)
			var buf [1200]byte
			b.ReportAllocs()
			for b.Loop() {
				if _, ok := ep.Service(now, true); ok {
					b.Fatal("unexpected deadline")
				}
				if _, err := ep.Prepare(buf[:], now); err != iox.ErrWouldBlock {
					b.Fatal(err)
				}
			}
		})
	}
}
