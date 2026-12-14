// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"net/netip"
	"testing"
	"time"
)

func TestEndpointRouteCollisions(t *testing.T) {
	ep, err := NewEndpoint(EndpointConfig{Capacity: 2, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	// Force all registrations and a miss into one bucket for every seed.
	const size = 13
	groups := make([][]ConnID, len(ep.routes.head))
	var ids []ConnID
	for n := 0; n <= (size-1)*len(groups); n++ {
		cid, _ := NewConnID([]byte{byte(n >> 8), byte(n)})
		b := ep.routes.bucket(cid.Bytes())
		groups[b] = append(groups[b], cid)
		if len(groups[b]) == size {
			ids = groups[b]
			break
		}
	}
	path := DatagramPath{Local: netip.MustParseAddrPort("127.0.0.1:3000"), Peer: netip.MustParseAddrPort("127.0.0.1:3001")}
	peer := DefaultTransportParams()
	peer.ActiveCIDLimit = 8
	ref := endpointClient(t, ep, path, ids[0].Bytes(), 0, peer)
	live := map[ConnID]endpointRoute{ids[0]: {slot: ref.slot}}
	check := func() {
		t.Helper()
		n := 0
		for link := &ep.routes.head[ep.routes.bucket(ids[0].Bytes())]; *link != nil; link = &(*link).next {
			n++
			if n > len(live) || (*link).link != link {
				t.Fatalf("broken route link at record %d", n)
			}
		}
		if n != len(live) {
			t.Fatalf("chain has %d records, want %d", n, len(live))
		}
		for _, cid := range ids {
			want, ok := live[cid]
			if got, found := ep.routes.lookup(cid.Bytes()); found != ok || got != want {
				t.Fatalf("CID %x: got %v, %t, want %v, %t", cid.Bytes(), got, found, want, ok)
			}
		}
	}
	issue := func(i int) {
		t.Helper()
		if seq, err := ref.IssueCID(ids[i], [16]byte{byte(i)}); err != nil || seq != uint64(i) {
			t.Fatal(i, seq, err)
		}
		live[ids[i]] = endpointRoute{ref.slot, uint64(i)}
		check()
	}
	for i := 1; i <= 7; i++ {
		issue(i)
	}
	other, err := ep.reserve(path, ids[9])
	if err != nil {
		t.Fatal(err)
	}
	ep.slots[other.slot].opening = &tlsOpening{local: ids[9]}
	live[ids[9]] = endpointRoute{slot: other.slot}
	check()
	// Retire a middle sequence. Its replacement compacts the local set.
	now := time.Unix(100, 0)
	var buf [1200]byte
	out, err := ep.Prepare(buf[:], now)
	if err != nil {
		t.Fatal(err)
	}
	a, err := out.Published(now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Release(DatagramSent, out.Size); err != nil {
		t.Fatal(err)
	}
	f, _ := ref.Flight()
	if err := f.Receive(0, []byte{byte(FrameRetireConnectionID), 3}, now); err != nil {
		t.Fatal(err)
	}
	delete(live, ids[3])
	check()
	issue(8)
	if err := ref.Abort(ErrIdleTimeout); err != nil {
		t.Fatal(err)
	}
	for _, cid := range ids[:9] {
		delete(live, cid)
	}
	check()
	// Both preflight checks see the same empty link after the opening.
	c := &Conn{State: ConnEstablished}
	for _, cid := range ids[10:12] {
		if _, err := c.LocalCIDs.Add(cid); err != nil {
			t.Fatal(err)
		}
	}
	next, err := ep.Adopt(path, &ApplicationFlight{conn: c})
	if err != nil || next.slot != ref.slot || next.gen == ref.gen {
		t.Fatal(next, err)
	}
	live[ids[10]] = endpointRoute{slot: next.slot}
	live[ids[11]] = endpointRoute{slot: next.slot, sequence: 1}
	check()
	if err := other.Abort(ErrIdleTimeout); err != nil {
		t.Fatal(err)
	}
	delete(live, ids[9])
	check()
	ep.remove(next.slot)
	delete(live, ids[10])
	delete(live, ids[11])
	check()
}

func BenchmarkEndpointRoute(b *testing.B) {
	const capacity = 1024
	path := DatagramPath{Local: netip.MustParseAddrPort("127.0.0.1:3000"), Peer: netip.MustParseAddrPort("127.0.0.1:3001")}
	peer := DefaultTransportParams()
	peer.ActiveCIDLimit = 8
	for _, count := range []int{1, 8} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			ep, err := NewEndpoint(EndpointConfig{Capacity: capacity, LocalCIDLength: 8})
			if err != nil {
				b.Fatal(err)
			}
			var ids, misses [capacity][8]byte
			var refs [capacity]ConnRef
			var keys [capacity]*PacketKeys
			for i := range capacity {
				id := &ids[i]
				id[0], id[1] = byte(i>>8), byte(i)
				refs[i] = endpointClient(b, ep, path, id[:], 0, peer)
				secret := sha256.Sum256(append(id[:], 0))
				keys[i], err = NewPacketKeys(secret[:], tls.TLS_AES_128_GCM_SHA256)
				if err != nil {
					b.Fatal(err)
				}
				for j := 1; j < count; j++ {
					id[7] = byte(j)
					cid, _ := NewConnID(id[:])
					if _, err := refs[i].IssueCID(cid, [16]byte{id[0], id[1], byte(j)}); err != nil {
						b.Fatal(err)
					}
				}
				id[7] = byte(i % count)
				misses[i] = *id
				misses[i][7] = byte(count)
			}
			b.Run("hit", func(b *testing.B) {
				b.ReportAllocs()
				i := 0
				for b.Loop() {
					i = (i + 317) % capacity
					if r, ok := ep.routes.lookup(ids[i][:]); !ok || r.slot != i || r.sequence != uint64(i%count) {
						b.Fatal(i, r, ok)
					}
				}
			})
			b.Run("miss", func(b *testing.B) {
				b.ReportAllocs()
				i := 0
				for b.Loop() {
					i = (i + 317) % capacity
					if _, ok := ep.routes.lookup(misses[i][:]); ok {
						b.Fatal(i)
					}
				}
			})
			b.Run("packet", func(b *testing.B) {
				now := time.Unix(100, 0)
				var buf, scratch [64]byte
				var pn uint64
				b.ReportAllocs()
				for b.Loop() {
					i := (pn * 317) % capacity
					buf[0], buf[13] = 0x43, byte(FramePadding)
					copy(buf[1:9], ids[i][:])
					wire, err := keys[i].Seal(buf[:14], 9, pn/capacity)
					if err != nil {
						b.Fatal(err)
					}
					if got, err := ep.OpenPacket(scratch[:], wire, path, now); got != refs[i] || err != nil {
						b.Fatal(i, got, err)
					}
					pn++
				}
			})
		})
	}
}
