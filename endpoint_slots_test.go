// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"container/heap"
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"math"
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

func idleClient(t testing.TB, ep *Endpoint, path DatagramPath, id []byte, timeout uint64) ConnRef {
	t.Helper()
	return endpointClient(t, ep, path, id, timeout, DefaultTransportParams())
}

func endpointClient(t testing.TB, ep *Endpoint, path DatagramPath, id []byte, timeout uint64, peer TransportParams) ConnRef {
	t.Helper()
	read, write := sha256.Sum256(append(id, 0)), sha256.Sum256(append(id, 1))
	keys, err := NewApplicationKeys(read[:], write[:], tls.TLS_AES_128_GCM_SHA256)
	if err != nil {
		t.Fatal(err)
	}
	local := DefaultTransportParams()
	local.InitialSourceCID, local.MaxUDPPayloadSize, local.MaxIdleTimeout = id, 1200, timeout
	f, err := NewApplicationFlight(ApplicationConfig{
		Role: ClientRole, Keys: keys, Local: &local, Peer: &peer, StreamBufferSize: 128,
	})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := ep.Adopt(path, f)
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

// Establish a blocked writer and acknowledge the first report. Only the
// idle clock and the next credit report can advance without new input.
func blockedClient(t testing.TB, ep *Endpoint, id int, start time.Time, timeout uint64) ConnRef {
	t.Helper()
	path := DatagramPath{Local: netip.MustParseAddrPort("127.0.0.1:3000"), Peer: netip.MustParseAddrPort("127.0.0.1:3001")}
	peer := DefaultTransportParams()
	peer.InitialMaxStreamsUni = 1
	if id%2 == 0 {
		peer.InitialMaxData = 1
	} else {
		peer.InitialMaxStreamDataUni = 1
	}
	ref := endpointClient(t, ep, path, []byte{byte(id >> 8), byte(id)}, timeout, peer)
	f, _ := ref.Flight()
	st, err := f.OpenUniStream()
	if err != nil {
		t.Fatal(err)
	}
	w, err := f.StreamWriter(st.ID)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := w.Write([]byte{1}); err != nil || n != 1 {
		t.Fatal("admission", n, err)
	}
	var buf [1200]byte
	p, n, err := f.Prepare(buf[:], start)
	if err != nil {
		t.Fatal(err)
	}
	send, err := p.Published(start)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := send.Release(DatagramSent, n); err != nil {
		t.Fatal(err)
	}
	if err := f.Receive(0, []byte{byte(FrameACK), 0, 0, 0, 0}, start); err != nil {
		t.Fatal(err)
	}
	return ref
}

// Allow a pass to observe recent input before the dry pass.
func dryTurns(t testing.TB, ep *Endpoint, now time.Time) {
	t.Helper()
	var buf [1200]byte
	for range 2 {
		if _, err := ep.Prepare(buf[:], now); err != iox.ErrWouldBlock {
			t.Fatal("unexpected output", err)
		}
	}
}

func TestEndpointCreditClocks(t *testing.T) {
	now := time.Unix(100, 0)
	for _, withdraw := range []int{-1, 0, 1} {
		ep, err := NewEndpoint(EndpointConfig{Capacity: 3, LocalCIDLength: 2})
		if err != nil {
			t.Fatal(err)
		}
		// The first report belongs to the last connection to expire.
		refs := []ConnRef{
			blockedClient(t, ep, 0, now.Add(-4*time.Second), 10000),
			blockedClient(t, ep, 1, now, 4000),
			blockedClient(t, ep, 2, now, 0),
		}
		dryTurns(t, ep, now)
		if withdraw >= 0 {
			if err := refs[withdraw].Abort(ErrIdleTimeout); err != nil {
				t.Fatal(err)
			}
		}
		first, expiry := 0, 4*time.Second
		if withdraw == 0 {
			first = 1
		} else if withdraw == 1 {
			expiry = 6 * time.Second
		}
		due := now.Add(time.Duration(first+1) * time.Second)
		if at, ok := ep.Service(now, false); !ok || !at.Equal(now.Add(expiry)) {
			t.Fatalf("withdraw %d, blocked host: %v, %t", withdraw, at, ok)
		}
		if at, ok := ep.Service(now, true); !ok || !at.Equal(due) {
			t.Fatalf("withdraw %d, writable host: %v, %t", withdraw, at, ok)
		}
		if ep.activeEnd != 0 {
			t.Errorf("withdraw %d: still visiting blocked writers %v", withdraw, slices.Collect(ep.activeSlots))
		}
		if at, ok := ep.Service(due, false); !ok || !at.Equal(now.Add(expiry)) {
			t.Fatal("blocked host at renewal", at, ok)
		}
		var buf [1200]byte
		out, err := ep.Prepare(buf[:], due)
		if err != nil || out.Conn != refs[first] {
			t.Fatal("renewal", out.Conn, err)
		}
		if err := out.Abandon(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestEndpointCreditWake(t *testing.T) {
	ep, err := NewEndpoint(EndpointConfig{Capacity: 3, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	due := time.Time{}
	now := due.Add(-5 * time.Second)
	report, _ := blockedClient(t, ep, 0, now, 10000).Flight()
	grant, _ := blockedClient(t, ep, 1, now, 10000).Flight()
	wide, _ := blockedClient(t, ep, 2, now, MaxVarint).Flight()
	dryTurns(t, ep, now)
	if at, ok := ep.Service(now, true); !ok || !at.Equal(due) || ep.activeEnd != 0 {
		t.Fatal("zero-time renewal", at, ok, ep.activeEnd)
	}
	// An authenticated grant at the cut cancels the renewal before
	// Service. The sibling is serviced directly by its owner.
	if err := grant.Receive(1, []byte{byte(FrameMaxData), 1}, due); err != nil {
		t.Fatal(err)
	}
	report.Service(due)
	if got := slices.Collect(ep.activeSlots); !slices.Equal(got, []int{0, 1}) ||
		grant.conn.Scheduler.byteReportsDue() || !report.conn.Scheduler.byteReportsDue() {
		t.Fatal("lost wake or stale report", got)
	}
	for _, f := range []*ApplicationFlight{grant, report} {
		if err := f.conn.route.Abort(ErrIdleTimeout); err != nil {
			t.Fatal(err)
		}
	}
	if at, ok := ep.Service(due, true); !ok {
		t.Fatal("lost wide renewal")
	} else if want, _ := wide.NextDeadline(due); !at.Equal(want) {
		t.Fatal("wide renewal", at, want)
	}
}

func TestEndpointCreditBatch(t *testing.T) {
	const n = 129
	now := time.Unix(100, 0)
	ep, err := NewEndpoint(EndpointConfig{Capacity: n, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	var refs [n]ConnRef
	for j := range refs {
		timeout := uint64(4000 + (j*37%13)*500)
		if j%11 == 0 {
			timeout = 0
		}
		refs[j] = blockedClient(t, ep, j, now.Add(-time.Duration(j%5)*250*time.Millisecond), timeout)
	}
	dryTurns(t, ep, now)
	// An old wake cannot withdraw the replacement's clocks.
	old := refs[5]
	if err := old.Abort(ErrIdleTimeout); err != nil {
		t.Fatal(err)
	}
	refs[5] = blockedClient(t, ep, 5, now, MaxVarint)
	dryTurns(t, ep, now)
	old.wake()
	if ep.activeEnd != 0 || refs[5].slot != old.slot {
		t.Fatal("wake crossed a slot reuse")
	}
	for _, seconds := range []int{1, 3, 4, 6, 10} {
		cut := now.Add(time.Duration(seconds) * time.Second)
		var want []int
		for j, r := range refs {
			f, _ := r.Flight()
			if at, ok := f.NextDeadline(now); ok && !cut.Before(at) {
				want = append(want, j)
			}
		}
		ep.resumeDue(cut, true)
		if got := slices.Collect(ep.activeSlots); !slices.Equal(got, want) {
			t.Fatalf("cut %d: got %v, want %v", seconds, got, want)
		}
		for j, c := range ep.idle {
			if c.position != j+1 || j > 0 && ep.idle.Less(j, (j-1)/2) {
				t.Fatalf("cut %d: expiry at %d", seconds, j)
			}
		}
		for j, c := range ep.sendTimers {
			if c.flight.sendIndex != j+1 || c.position == 0 || j > 0 && ep.sendTimers.Less(j, (j-1)/2) {
				t.Fatalf("cut %d: renewal at %d", seconds, j)
			}
		}
	}
	ep.advance(now.Add(10*time.Second), true)
	for j, r := range refs {
		if _, live := r.Flight(); live != (j == 5 || j%11 == 0) {
			t.Fatalf("slot %d live after expiry: %t", j, live)
		}
	}
	ep.resumeAll()
	if len(ep.idle) != 0 || len(ep.sendTimers) != 0 || len(slices.Collect(ep.activeSlots)) != 1+(n+10)/11 {
		t.Fatal("shutdown missed parked writers")
	}
	for _, queue := range [][]*idleClock{ep.idle, ep.sendTimers} {
		for _, c := range queue[:cap(queue)] {
			if c != nil {
				t.Fatal("shutdown retained a flight")
			}
		}
	}
}

// Replay the owner cut with the same acknowledged reports. Renewal and
// expiry run in opposite orders. No deadline callback runs during the cut.
func BenchmarkEndpointCreditBatch(b *testing.B) {
	const n = 256
	now := time.Unix(100, 0)
	for _, due := range []int{1, n / 2, n} {
		b.Run(fmt.Sprint(due), func(b *testing.B) {
			ep, err := NewEndpoint(EndpointConfig{Capacity: n, LocalCIDLength: 2})
			if err != nil {
				b.Fatal(err)
			}
			for i := range n {
				// Renewal at 5s+i ms, expiry at 10s-i ms.
				blockedClient(b, ep, i, now.Add(time.Duration(3*i)*time.Millisecond), uint64(10000-4*i))
			}
			start := now.Add(time.Second)
			dryTurns(b, ep, start)
			cut := now.Add(5*time.Second + time.Duration(due-1)*time.Millisecond)
			b.ReportAllocs()
			for b.Loop() {
				ep.resumeDue(cut, true)
				for i := range due {
					ep.park(i, start)
				}
			}
			ep.resumeDue(cut, true)
			if len(ep.idle) != n-due || ep.activeEnd != due {
				b.Fatal("wrong renewal set")
			}
		})
	}
}

func BenchmarkEndpointCreditTurn(b *testing.B) {
	for _, tc := range []struct {
		name  string
		n     int
		input bool
	}{
		{"1", 1, false},
		{"256", 256, false},
		{"one-receipt", 256, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			n := tc.n
			ep, err := NewEndpoint(EndpointConfig{Capacity: n, LocalCIDLength: 2})
			if err != nil {
				b.Fatal(err)
			}
			now := time.Unix(100, 0)
			for i := range n {
				blockedClient(b, ep, i, now, uint64(10000+i))
			}
			dryTurns(b, ep, now)
			var buf [1200]byte
			var cursor int
			pn := int64(1)
			padding := []byte{0}
			b.ReportAllocs()
			for b.Loop() {
				if tc.input {
					if err := ep.slots[cursor].flight.Receive(pn, padding, now); err != nil {
						b.Fatal(err)
					}
					cursor++
					if cursor == n {
						cursor = 0
						pn++
					}
				}
				if at, ok := ep.Service(now, true); !ok || at.Sub(now) != 5*time.Second {
					b.Fatal("renewal", at, ok)
				}
				if _, err := ep.Prepare(buf[:], now); err != iox.ErrWouldBlock {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestEndpointIdleDeadline(t *testing.T) {
	// Check the interval comparison against the later absolute timestamp,
	// including fractional thirds and each side of the duration limit.
	const limit = math.MaxInt64 / uint64(time.Millisecond)
	from := time.Unix(100, 999999999)
	f := &ApplicationFlight{conn: new(Conn)}
	for _, ms := range []uint64{5, 6, limit, limit + 1, MaxVarint} {
		clock := idleClock{flight: f, millis: ms}
		timeout := time.Unix(from.Unix()+int64(ms/1000),
			int64(from.Nanosecond())+int64(ms%1000)*int64(time.Millisecond))
		for _, pto := range []time.Duration{
			5 * time.Millisecond / 3, 5*time.Millisecond/3 + 1,
			2 * time.Millisecond, 2*time.Millisecond + 1,
			math.MaxInt64 / 3, math.MaxInt64/3 + 1, math.MaxInt64,
		} {
			f.conn.Loss.smoothedRTT = pto - time.Millisecond
			want := from.Add(pto).Add(pto).Add(pto)
			if want.Before(timeout) {
				want = timeout
			}
			if got := clock.deadline(from); !got.Equal(want) {
				t.Fatalf("idle %d ms, PTO %v: got %v, want %v", ms, pto, got, want)
			}
		}
	}
}

func TestEndpointIdleClock(t *testing.T) {
	const count = 129
	ep, err := NewEndpoint(EndpointConfig{Capacity: count, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	path := DatagramPath{Local: netip.MustParseAddrPort("127.0.0.1:3000"), Peer: netip.MustParseAddrPort("127.0.0.1:3001")}
	var refs [count]ConnRef
	var buf [1200]byte
	// The first finite deadline is exactly time.Time{}.
	now := time.Time{}.Add(-5 * time.Second)
	check := func() {
		t.Helper()
		if _, err := ep.Prepare(buf[:], now); err != iox.ErrWouldBlock {
			t.Fatal("dry turn", err)
		}
		var want time.Time
		var armed bool
		for _, r := range refs {
			if f, ok := r.Flight(); ok {
				if at, ok := f.NextDeadline(now); ok && (!armed || at.Before(want)) {
					want, armed = at, true
				}
			}
		}
		if got, ok := ep.Service(now, false); ok != armed || !got.Equal(want) {
			t.Fatalf("at %v: owner %v, %t, scan %v, %t", now, got, ok, want, armed)
		}
	}
	for i := range refs {
		timeout := uint64(5000 + 100*(i*17%31))
		if i%4 == 0 {
			timeout = 0
		}
		refs[i] = idleClient(t, ep, path, []byte{0, byte(i)}, timeout)
	}
	check()
	for step := range 3 * count {
		now = now.Add(time.Millisecond)
		i := step * 61 % count
		r := refs[i]
		if step%5 == 0 {
			if err := r.Abort(ErrIdleTimeout); err != nil {
				t.Fatal(err)
			}
			check()
			refs[i] = idleClient(t, ep, path, []byte{byte(step/count + 1), byte(i)}, uint64(6000+step))
			check()
			r.wake() // a stale incarnation cannot reactivate its replacement
		} else {
			f, _ := r.Flight()
			if err := f.Receive(int64(step), []byte{0}, now); err != nil {
				t.Fatal(err)
			}
			check()
			check()
		}
		if ep.activeEnd != 0 {
			t.Fatalf("idle route still active at step %d", step)
		}
	}
	// Repeated activation and withdrawal use only provisioned storage.
	f, _ := refs[1].Flight()
	pn, padding := int64(1000), []byte{0}
	if n := testing.AllocsPerRun(100, func() {
		pn++
		if err := f.Receive(pn, padding, now); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if _, err := ep.Prepare(buf[:], now); err != iox.ErrWouldBlock {
				t.Fatal(err)
			}
		}
	}); n != 0 {
		t.Fatalf("idle timer replacement allocated %g times", n)
	}
}

func TestEndpointIdleBatch(t *testing.T) {
	// Enumerate every possible set of due positions in a heap of up to
	// four levels. A due child implies a due parent, even across ties.
	var clocks [15]idleClock
	for i := range clocks {
		clocks[i].flight = &ApplicationFlight{conn: &Conn{route: ConnRef{slot: i}}}
	}
	now := time.Time{}
	for n := 0; n <= len(clocks); n++ {
	masks:
		for mask := 0; mask < 1<<n; mask++ {
			for i := 1; i < n; i++ {
				if mask>>i&1 != 0 && mask>>((i-1)/2)&1 == 0 {
					continue masks
				}
			}
			q := make(idleQueue, n)
			var want []int
			for i := range q {
				c := &clocks[i]
				q[i], c.position, c.timed = c, i+1, true
				switch {
				case mask>>i&1 != 0:
					c.held = now
					want = append(want, i)
				case i >= (n+1)/2 && i%2 == 0:
					c.timed, c.held = false, time.Time{}
				default:
					c.held = now.Add(time.Duration(i + 1))
				}
			}
			ep := Endpoint{idle: q}
			ep.resumeDue(now, true)
			if got := slices.Collect(ep.activeSlots); !slices.Equal(got, want) || len(ep.idle) != n-len(want) {
				t.Fatalf("n=%d mask=%b: resumed %v, want %v, %d remain", n, mask, got, want, len(ep.idle))
			}
			for i, c := range clocks[:n] {
				if c.position == 0 {
					if mask>>i&1 == 0 {
						t.Fatalf("n=%d mask=%b: lost clock %d", n, mask, i)
					}
				} else if j := c.position - 1; ep.idle[j] != &clocks[i] || j > 0 && ep.idle.Less(j, (j-1)/2) {
					t.Fatalf("n=%d mask=%b: clock %d at %d", n, mask, i, j)
				}
			}
			for _, c := range q[len(ep.idle):] {
				if c != nil {
					t.Fatalf("n=%d mask=%b: stale queue reference", n, mask)
				}
			}
		}
	}
}

func BenchmarkEndpointIdleBatch(b *testing.B) {
	const n = 1024
	now := time.Unix(100, 0)
	q := make(idleQueue, n)
	for i := range q {
		f := &ApplicationFlight{conn: &Conn{route: ConnRef{slot: i}}}
		q[i] = &idleClock{flight: f, timed: true, held: now.Add(time.Duration(i))}
	}
	for _, due := range []int{1, n / 2, n} {
		b.Run(fmt.Sprint(due), func(b *testing.B) {
			ep := Endpoint{idle: slices.Clone(q), active: newSlotSet(n, false)}
			for i, c := range q {
				c.position = i + 1
			}
			cut := now.Add(time.Duration(due - 1))
			b.ReportAllocs()
			for b.Loop() {
				ep.resumeDue(cut, true)
				// Reinsert only the resumed clocks, in physical slot order.
				for i, c := range q[:due] {
					ep.deactivate(i)
					heap.Push(&ep.idle, c)
				}
			}
			ep.resumeDue(cut, true)
			if len(ep.idle) != n-due || ep.activeEnd != due {
				b.Fatal("wrong expiry set")
			}
		})
	}
}

func TestEndpointResetPeerReuse(t *testing.T) {
	// Four addresses exercise eviction from three stable path cells.
	// The reference list keeps the most recently visited peer first.
	var peers [4]netip.AddrPort
	for i := range peers {
		peers[i] = netip.AddrPortFrom(netip.IPv4Unspecified(), uint16(3000+i))
	}
	var ep Endpoint
	f := &ApplicationFlight{conn: &Conn{route: ConnRef{ep: &ep}}}
	var recent []netip.AddrPort
	for _, i := range []int{0, 1, 2, 1, 1, 0, 3, 2, 1, 0, 0, 2, 3} {
		peer := peers[i]
		if j := slices.Index(recent, peer); j >= 0 {
			recent = slices.Delete(recent, j, j+1)
		}
		recent = slices.Insert(recent, 0, peer)
		recent = recent[:min(len(recent), 3)]
		f.resetPath(peer)
		for _, addr := range peers {
			if _, live := ep.resetPeers[addr]; live != slices.Contains(recent, addr) {
				t.Fatalf("after visiting %v: peer %v live=%t, want %v", peer, addr, live, recent)
			}
		}
	}
}

func BenchmarkEndpointResetPeers(b *testing.B) {
	peer := netip.MustParseAddrPort("127.0.0.1:3001")
	for _, n := range []int{1, 1024} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			var ep Endpoint
			paths := make([]resetPath, n)
			for i := range paths {
				paths[i].peer = peer
			}
			b.ReportAllocs()
			for b.Loop() {
				for i := range paths {
					paths[i].link(&ep)
				}
				for i := range paths {
					paths[i].unlink(&ep)
				}
			}
			if len(ep.resetPeers) != 0 {
				b.Fatal("peer still registered")
			}
		})
	}
}

func BenchmarkEndpointIdleTurn(b *testing.B) {
	for _, test := range []struct {
		name                  string
		capacity, first, live int
		timed                 bool
		arrivals              int
	}{
		{"single", 1, 0, 1, false, 0},
		{"dense", 64, 0, 64, false, 0},
		{"dense-multiword", 256, 0, 256, false, 0},
		{"low", 65536, 0, 1, false, 0},
		{"high", 65536, 65535, 1, false, 0},
		{"timed", 256, 0, 256, true, 0},
		{"one-receipt", 256, 0, 256, true, 1},
		{"every-receipt", 64, 0, 64, true, 64},
		{"single-receipt", 1, 0, 1, true, 1},
	} {
		b.Run(test.name, func(b *testing.B) {
			ep, err := NewEndpoint(EndpointConfig{Capacity: test.capacity, LocalCIDLength: 2})
			if err != nil {
				b.Fatal(err)
			}
			path := DatagramPath{Local: netip.MustParseAddrPort("127.0.0.1:3000"), Peer: netip.MustParseAddrPort("127.0.0.1:3001")}
			var flights []*ApplicationFlight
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
				var timeout uint64
				if test.timed {
					timeout = 30000
				}
				f, _ := idleClient(b, ep, path, id, timeout).Flight()
				flights = append(flights, f)
			}
			now := time.Unix(100, 0)
			var buf [1200]byte
			padding := []byte{0}
			var pn int64
			cursor := 0
			b.ReportAllocs()
			for b.Loop() {
				if test.arrivals != 0 {
					// PADDING restarts the timer without eliciting a reply.
					now = now.Add(time.Nanosecond)
					for range test.arrivals {
						if err := flights[cursor].Receive(pn, padding, now); err != nil {
							b.Fatal(err)
						}
						cursor++
						if cursor == len(flights) {
							cursor = 0
							pn++
						}
					}
				}
				if _, ok := ep.Service(now, true); ok != test.timed {
					b.Fatal("unexpected deadline", ok)
				}
				if _, err := ep.Prepare(buf[:], now); err != iox.ErrWouldBlock {
					b.Fatal(err)
				}
			}
		})
	}
}
