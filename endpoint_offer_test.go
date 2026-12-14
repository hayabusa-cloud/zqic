// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"strconv"
	"testing"
	"time"

	"code.hybscloud.com/iox"
)

func readyEndpoint(t testing.TB, n int, now time.Time) *Endpoint {
	t.Helper()
	ep, err := NewEndpoint(EndpointConfig{Capacity: n, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	for i := range n {
		f, _ := feedbackClient(t, ep, i, now, false, false).Flight()
		if err := f.QueueDatagram([]byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	return ep
}

func TestEndpointSerialSend(t *testing.T) {
	// Start across a bitmap boundary. A local write between two sends
	// makes a later slot active while its predecessors still await a draft.
	const n = 129
	now := time.Unix(100, 0)
	ep := readyEndpoint(t, n, now)
	ep.next = 64
	var buf [MaxDatagramSize]byte
	visits := 0
	for j := range n {
		if j == 1 {
			if err := ep.slots[127].flight.QueueDatagram(nil); err != nil {
				t.Fatal(err)
			}
		}
		ep.advance(now, true)
		for range ep.activeSlots {
			visits++
		}
		out, err := ep.Prepare(buf[:], now)
		if err != nil || out.Conn.slot != (64+j)%n {
			t.Fatal("selection", j, out.Conn, err)
		}
		send, err := out.Published(now)
		if err != nil {
			t.Fatal(err)
		}
		for range ep.activeSlots {
			visits++
		}
		ep.nextDeadline(now, false)
		if _, err := send.Release(DatagramSent, out.Size); err != nil {
			t.Fatal(err)
		}
		now = now.Add(time.Microsecond)
	}
	// Two full passes initially. Thereafter only a selected or changed
	// connection needs another visit before the first timer.
	if visits > 6*n {
		t.Fatalf("%d visits for %d sends", visits, n)
	}
	ep.resumeAll()
	if len(ep.idle) != 0 || ep.activeEnd != n {
		t.Fatal("missing connection at shutdown")
	}
}

func TestEndpointOfferClocks(t *testing.T) {
	ep, err := NewEndpoint(EndpointConfig{Capacity: 3, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	a := feedbackClient(t, ep, 0, now, false, true)
	b := feedbackClient(t, ep, 1, now, false, true)
	c := feedbackClient(t, ep, 2, now.Add(time.Millisecond), false, true)
	f, _ := a.Flight()
	due, _ := f.NextDeadline(now)
	now = now.Add(time.Millisecond)
	if at, on := ep.Service(now, false); on {
		t.Fatal("blocked ACK", at)
	}
	// Query while the owner has a record, before any offer. Removing one
	// of two tied minima preserves the wake. Removing both exposes c.
	for _, r := range []ConnRef{a, b} {
		if at, on := ep.Service(now, true); !on || !at.Equal(due) {
			t.Fatal("first ACK", at, on)
		}
		if err := r.Abort(ErrIdleTimeout); err != nil {
			t.Fatal(err)
		}
	}
	due = due.Add(time.Millisecond)
	if at, on := ep.Service(now, true); !on || !at.Equal(due) {
		t.Fatal("last ACK", at, on)
	}
	// A connection in the reused slot must not inherit the old offer.
	last, _ := c.Flight()
	replacement := feedbackClient(t, ep, 3, now, false, false)
	if replacement.slot != a.slot {
		t.Fatal("expected reuse")
	}
	var buf [MaxDatagramSize]byte
	out, err := ep.Prepare(buf[:], due)
	if err != nil || out.Conn != c || !last.draft.autoACK {
		t.Fatal("last offer", out.Conn, err)
	}
	if err := out.Abandon(); err != nil {
		t.Fatal(err)
	}
}

func TestEndpointOfferRenewal(t *testing.T) {
	ep, err := NewEndpoint(EndpointConfig{Capacity: 2, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	f, _ := blockedClient(t, ep, 0, now, 4000).Flight()
	g, _ := feedbackClient(t, ep, 1, now, false, false).Flight()
	if err := g.QueueDatagram(nil); err != nil {
		t.Fatal(err)
	}
	// The host has not supplied even the first draft. The blocked wake
	// excludes the renewal but a turn supplied at that time must run it.
	for _, d := range []time.Duration{0, 2 * time.Second, 3 * time.Second} {
		if at, on := ep.Service(now.Add(d), false); !on || !at.Equal(now.Add(4*time.Second)) {
			t.Fatal(d, at, on)
		}
		if f.conn.Scheduler.byteReportsDue() != (d >= 2*time.Second) {
			t.Fatal("renewal", d)
		}
	}
	ep.Service(now.Add(4*time.Second), false)
	if f.CloseCause() != ErrIdleTimeout {
		t.Fatal("expiry", f.CloseCause())
	}
	var buf [MaxDatagramSize]byte
	out, err := ep.Prepare(buf[:], now.Add(4*time.Second))
	if err != nil || out.Conn != g.conn.route {
		t.Fatal("surviving offer", out.Conn, err)
	}
	if err := out.Abandon(); err != nil {
		t.Fatal(err)
	}
}

func TestEndpointOfferShutdown(t *testing.T) {
	ep, err := NewEndpoint(EndpointConfig{Capacity: 2, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	first, _ := blockedClient(t, ep, 0, now, 4000).Flight()
	last := feedbackClient(t, ep, 1, now, false, false)
	first.conn.handler = renewalObserver{closed: func() { ep.stopErr = ErrIdleTimeout }}
	ep.Service(now, false)

	// The first slot expires during preparation. Its callback stops the
	// owner before the next slot can take its turn or save another clock.
	var buf [MaxDatagramSize]byte
	if _, err := ep.Prepare(buf[:], now.Add(4*time.Second)); err != iox.ErrWouldBlock || ep.stopErr == nil {
		t.Fatal("shutdown", err, ep.stopErr)
	}
	if len(ep.idle) > 1 {
		t.Fatal("duplicate service clock", len(ep.idle))
	}
	ep.resumeAll()
	if ep.nextActive(0, 2) != last.slot {
		t.Fatal("missing connection during retirement")
	}
}

// Drive the endpoint at the same boundaries as the one-record host. Each
// completion returns capacity for just one more send.
func BenchmarkEndpointSerialSend(b *testing.B) {
	for _, n := range []int{1, 8, 64, 256} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			now := time.Unix(100, 0)
			ep := readyEndpoint(b, n, now)
			var buf [MaxDatagramSize]byte
			var ack [12]byte
			slot := 0
			b.ReportAllocs()
			for b.Loop() {
				ep.advance(now, true)
				out, err := ep.Prepare(buf[:], now)
				if err != nil || out.Conn.slot != slot {
					b.Fatal("selection", slot, out.Conn, err)
				}
				send, err := out.Published(now)
				if err != nil {
					b.Fatal(err)
				}
				ep.nextDeadline(now, false)
				if _, err := send.Release(DatagramSent, out.Size); err != nil {
					b.Fatal(err)
				}
				f, _ := out.Conn.Flight()
				pn := f.conn.nextPN - 1
				now = now.Add(time.Millisecond)
				frame := AppendVarint(ack[:0], uint64(FrameACK))
				frame = AppendVarint(frame, uint64(pn))
				if err := f.Receive(pn, append(frame, 0, 0, 0), now); err != nil {
					b.Fatal(err)
				}
				if err := f.QueueDatagram(buf[:1]); err != nil {
					b.Fatal(err)
				}
				slot = (slot + 1) % n
			}
		})
	}
}
