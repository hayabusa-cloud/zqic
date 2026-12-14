// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"net/netip"
	"testing"
	"time"

	"code.hybscloud.com/iox"
)

func sendFeedbackPacket(t testing.TB, f *ApplicationFlight, now time.Time) {
	t.Helper()
	var buf [MaxDatagramSize]byte
	p, n, err := f.Prepare(buf[:], now)
	if err != nil {
		t.Fatal(err)
	}
	send, err := p.Published(now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := send.Release(DatagramSent, n); err != nil {
		t.Fatal(err)
	}
}

// Leave a delayed ACK, a sent packet awaiting feedback, or both. The first
// stream packet carries the ACK of HANDSHAKE_DONE, so a later PING starts
// a fresh ACK epoch.
func feedbackClient(t testing.TB, ep *Endpoint, id int, now time.Time, sent, ping bool) ConnRef {
	t.Helper()
	path := DatagramPath{Local: netip.MustParseAddrPort("127.0.0.1:3000"), Peer: netip.MustParseAddrPort("127.0.0.1:3001")}
	peer := DefaultTransportParams()
	peer.InitialMaxStreamsUni, peer.InitialMaxStreamDataUni, peer.InitialMaxData = 1, 128, 128
	peer.MaxDatagramFrameSize = MaxDatagramSize
	ref := endpointClient(t, ep, path, []byte{byte(id >> 8), byte(id)}, 0, peer)
	f, _ := ref.Flight()
	var pn int64
	if sent {
		if err := f.Receive(pn, []byte{byte(FrameHandshakeDone)}, now); err != nil {
			t.Fatal(err)
		}
		pn++
		st, err := f.OpenUniStream()
		if err != nil || !f.SendStream(st.ID, 0, []byte{1}, false) {
			t.Fatal("send stream", err)
		}
		sendFeedbackPacket(t, f, now)
		if f.BytesInFlight() == 0 || f.conn.AckMgr.pending != 0 {
			t.Fatal("expected just the stream packet in flight")
		}
	}
	if ping {
		if err := f.Receive(pn, []byte{byte(FramePing)}, now); err != nil {
			t.Fatal(err)
		}
	}
	return ref
}

func TestEndpointFeedbackClocks(t *testing.T) {
	now := time.Time{}.Add(-25 * time.Millisecond)
	for _, tc := range []struct {
		name       string
		sent, ping bool
	}{
		{"ACK", false, true},
		{"PTO", true, false},
		{"both", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ep, err := NewEndpoint(EndpointConfig{Capacity: 1, LocalCIDLength: 2})
			if err != nil {
				t.Fatal(err)
			}
			ref := feedbackClient(t, ep, 0, now, tc.sent, tc.ping)
			f, _ := ref.Flight()
			due, ok := f.NextDeadline(now)
			if !ok || !due.After(now) || tc.ping && !due.IsZero() {
				t.Fatal("unexpected clock", due, ok)
			}
			dryTurns(t, ep, now)
			if got, ok := ep.Service(now, false); ok != tc.sent || ok && !got.Equal(now.Add(f.pto())) {
				t.Fatal("blocked host", got, ok)
			}
			if got, ok := ep.Service(now, true); !ok || !got.Equal(due) {
				t.Fatal("writable host", got, ok)
			}
			if ep.activeEnd != 0 || len(ep.idle) != 1 {
				t.Fatal("waiting connection still requires a visit")
			}
			if tc.ping {
				if _, err := ep.Prepare(nil, due); err != iox.ErrWouldBlock {
					t.Fatal("short draft", err)
				}
			} else {
				f.Service(due)
			}
			var buf [1200]byte
			out, err := ep.Prepare(buf[:], due)
			if err != nil || out.Conn != ref || f.draft.autoACK != tc.ping || f.draft.probe == tc.ping {
				t.Fatal("due output", err, f.draft.autoACK, f.draft.probe)
			}
			if err := out.Abandon(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestEndpointFeedbackOrder(t *testing.T) {
	ep, err := NewEndpoint(EndpointConfig{Capacity: 3, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	var due, last time.Time
	for i := range 3 {
		f, _ := feedbackClient(t, ep, i, now, true, false).Flight()
		// Place the ACK just before, at and just after the probe.
		due = now.Add(f.pto())
		last = due.Add(-f.conn.AckMgr.maxAckDelay + time.Duration(i-1))
		if err := f.Receive(1, []byte{byte(FramePing)}, last); err != nil {
			t.Fatal(err)
		}
	}
	dryTurns(t, ep, last)
	first := ep.slots[0].flight
	if len(ep.idle) != 3 || len(ep.sendTimers) != 1 || ep.sendTimers[0].flight != first {
		t.Fatal("only the first ACK advances the wake")
	}
	if at, ok := ep.Service(last, false); !ok || !at.Equal(due) {
		t.Fatal("service", at, ok)
	}
	if at, ok := ep.Service(last, true); !ok || !at.Equal(due.Add(-time.Nanosecond)) {
		t.Fatal("send", at, ok)
	}
	// A late turn spans both orders. Physical rotation still determines
	// the first packet, even though slot zero had the earliest timer.
	ep.next = 2
	var buf [1200]byte
	for _, slot := range []int{2, 0, 1} {
		out, err := ep.Prepare(buf[:], due)
		f := ep.slots[slot].flight
		if err != nil || out.Conn != f.conn.route || !f.draft.probe {
			t.Fatal("probe order", slot, out.Conn, err)
		}
		if err := out.Abandon(); err != nil {
			t.Fatal(err)
		}
	}
}

// Queue one byte behind a real flight of DATAGRAMs. Packet zero ACKs
// HANDSHAKE_DONE, so feedback for packet one always releases capacity.
func queuedWriter(t testing.TB, ep *Endpoint, id int, now time.Time, wait string) (*ApplicationFlight, *Stream) {
	t.Helper()
	f, _ := feedbackClient(t, ep, id, now, false, false).Flight()
	start := now
	if wait == "pace" {
		start = now.Add(-100 * time.Millisecond)
	}
	if err := f.Receive(0, []byte{byte(FrameHandshakeDone)}, start.Add(-f.conn.AckMgr.maxAckDelay)); err != nil {
		t.Fatal(err)
	}
	sendFeedbackPacket(t, f, start)
	send := func(data []byte, at time.Time) {
		if err := f.QueueDatagram(data); err != nil {
			t.Fatal(err)
		}
		sendFeedbackPacket(t, f, at)
	}
	switch wait {
	case "history":
		for range maxTrackedPackets {
			send(nil, now)
		}
	case "window":
		n, _ := f.MaxDatagramPayload()
		payload := make([]byte, n)
		for range InitialWindow() / MaxDatagramSize {
			send(payload, now)
		}
		if f.BytesInFlight() != InitialWindow() {
			t.Fatal("window", f.BytesInFlight())
		}
	case "pace":
		send(nil, start)
		if err := f.Receive(1, []byte{byte(FrameACK), 1, 0, 0, 0}, now); err != nil {
			t.Fatal(err)
		}
		send(nil, now)
	default:
		t.Fatal(wait)
	}
	st, err := f.OpenUniStream()
	if err != nil {
		t.Fatal(err)
	}
	w, err := f.StreamWriter(st.ID)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := w.Write([]byte{'x'}); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	return f, st
}

func TestEndpointFeedbackQueued(t *testing.T) {
	for _, wait := range []string{"window", "history", "pace"} {
		t.Run(wait, func(t *testing.T) {
			ep, err := NewEndpoint(EndpointConfig{Capacity: 1, LocalCIDLength: 2})
			if err != nil {
				t.Fatal(err)
			}
			now := time.Unix(500, 0)
			f, st := queuedWriter(t, ep, 0, now, wait)
			dryTurns(t, ep, now)
			if ep.activeEnd != 0 {
				t.Error("queued writer still requires a visit")
			}
			pto := now.Add(f.pto())
			if at, ok := ep.Service(now, false); !ok || !at.Equal(pto) {
				t.Fatal("service", at, ok)
			}
			due := pto
			if wait == "pace" {
				due = f.conn.Congestion.nextSend
				if !due.After(now) || !due.Before(pto) {
					t.Fatal("pacing", due, pto)
				}
			}
			if at, ok := ep.Service(now, true); !ok || !at.Equal(due) {
				t.Fatal("writable", at, ok)
			}
			if wait != "pace" {
				due = now.Add(time.Millisecond)
				if err := f.Receive(1, []byte{byte(FrameACK), 1, 0, 0, 0}, due); err != nil {
					t.Fatal(err)
				}
			}
			// At the wake, a short draft must leave the slot available.
			var buf [MaxDatagramSize]byte
			for _, dst := range [][]byte{nil, buf[:applicationOverhead(f.peer)+1]} {
				if _, err := ep.Prepare(dst, due); err != iox.ErrWouldBlock {
					t.Fatal("short draft", err)
				}
			}
			out, err := ep.Prepare(buf[:], due)
			if err != nil || out.Conn != f.conn.route || st.SendCredit != 1 || f.draft.probe {
				t.Fatal("resumed stream", err, st.SendCredit, f.draft.probe)
			}
			if err := out.Abandon(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestEndpointFeedbackQueuedPacing(t *testing.T) {
	ep, err := NewEndpoint(EndpointConfig{Capacity: 1, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(500, 0)
	f, _ := queuedWriter(t, ep, 0, now, "pace")
	var buf [MaxDatagramSize]byte
	for _, dst := range [][]byte{buf[:], nil} {
		if _, err := ep.Prepare(dst, now); err != iox.ErrWouldBlock {
			t.Fatal(err)
		}
		if at, ok := ep.Service(now, true); !ok || !at.Equal(f.conn.Congestion.nextSend) {
			t.Fatalf("draft of %d bytes: wake %v, want %v", len(dst), at, f.conn.Congestion.nextSend)
		}
	}
}

func TestEndpointFeedbackWithdrawStreamWait(t *testing.T) {
	ep, err := NewEndpoint(EndpointConfig{Capacity: 1, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(500, 0)
	f, _ := feedbackClient(t, ep, 0, now.Add(-100*time.Millisecond), true, false).Flight()
	if err := f.Receive(1, []byte{byte(FrameACK), 0, 0, 0, 0}, now); err != nil {
		t.Fatal(err)
	}
	if err := f.QueueDatagram(nil); err != nil {
		t.Fatal(err)
	}
	sendFeedbackPacket(t, f, now)
	// Both stream types need a STREAMS_BLOCKED report, paced behind
	// the DATAGRAM. Withdrawal cannot change the probe deadline.
	wait := func() { t.Fatal("withdrawn wait") }
	for _, kind := range []StreamType{StreamUni, StreamBidi} {
		if err := f.StreamAvailable(kind, wait); err != iox.ErrWouldBlock {
			t.Fatal(err)
		}
	}
	pace, probe := f.conn.Congestion.nextSend, now.Add(f.pto())
	if !now.Before(pace) || !pace.Before(probe) {
		t.Fatal("expected pacing before probe", pace, probe)
	}
	withdraw := func(kind StreamType, want time.Time) {
		t.Helper()
		dryTurns(t, ep, now)
		if at, ok := ep.Service(now, true); !ok || !at.Equal(pace) {
			t.Fatal("before withdrawal", kind, at, ok, "want", pace)
		}
		if err := f.StreamAvailable(kind, nil); err != iox.ErrWouldBlock {
			t.Fatal(err)
		}
		if at, ok := ep.Service(now, true); !ok || !at.Equal(want) {
			t.Fatal("after withdrawal", kind, at, ok, "want", want)
		}
		if at, ok := ep.Service(now, false); !ok || !at.Equal(probe) {
			t.Fatal("blocked host", kind, at, ok, "want", probe)
		}
	}
	withdraw(StreamUni, pace)
	withdraw(StreamBidi, probe)
}

func TestEndpointFeedbackQueuedACKAndProbe(t *testing.T) {
	for _, wait := range []string{"window", "history"} {
		t.Run(wait, func(t *testing.T) {
			ep, err := NewEndpoint(EndpointConfig{Capacity: 1, LocalCIDLength: 2})
			if err != nil {
				t.Fatal(err)
			}
			now := time.Unix(500, 0)
			f, st := queuedWriter(t, ep, 0, now, wait)
			if err := f.Receive(1, []byte{byte(FramePing)}, now); err != nil {
				t.Fatal(err)
			}
			dryTurns(t, ep, now)
			ack, probe := now.Add(f.conn.AckMgr.maxAckDelay), now.Add(f.pto())
			if at, ok := ep.Service(now, true); !ok || !at.Equal(ack) {
				t.Fatal("delayed ACK", at, ok)
			}
			if at, ok := ep.Service(now, false); !ok || !at.Equal(probe) {
				t.Fatal("probe", at, ok)
			}
			var buf [MaxDatagramSize]byte
			for _, due := range []time.Time{ack, probe} {
				if _, err := ep.Prepare(nil, due); err != iox.ErrWouldBlock {
					t.Fatal("short draft", err)
				}
				out, err := ep.Prepare(buf[:], due)
				if err != nil || f.draft.autoACK != due.Equal(ack) || f.draft.probe != due.Equal(probe) {
					t.Fatal("due output", due, err, f.draft.autoACK, f.draft.probe)
				}
				send, err := out.Published(due)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := send.Release(DatagramSent, out.Size); err != nil {
					t.Fatal(err)
				}
				if due.Equal(ack) {
					if st.SendCredit != 0 {
						t.Fatal("ordinary data escaped with ACK")
					}
					dryTurns(t, ep, due)
				}
			}
		})
	}
}

func TestEndpointFeedbackCapacity(t *testing.T) {
	// Cross a heap rebuild with both earlier and later ACKs. A probe and
	// a blocked report must advance even while no ACK can leave.
	const n = 64
	now := time.Unix(100, 0)
	ep, err := NewEndpoint(EndpointConfig{Capacity: n + 2, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	probe, _ := feedbackClient(t, ep, n, now, true, true).Flight()
	report, _ := blockedClient(t, ep, n+1, now, 4000).Flight()
	for i := range n {
		at := now
		if i >= n/2 {
			at = at.Add(time.Millisecond)
		}
		feedbackClient(t, ep, i, at, false, true)
	}
	dryTurns(t, ep, now.Add(time.Millisecond))
	ack, _ := probe.NextDeadline(now)
	pto := now.Add(probe.pto())
	for _, at := range []time.Time{ack, ack.Add(time.Millisecond), pto.Add(-time.Nanosecond)} {
		if got, on := ep.Service(at, false); !on || !got.Equal(pto) || ep.activeEnd != 0 {
			t.Fatalf("at %v: wake %v, armed %t, active end %d", at.Sub(now), got, on, ep.activeEnd)
		}
	}
	ep.Service(pto, false)
	if !probe.probe || len(ep.idle) != n+1 {
		t.Fatal("lost probe or revisited ACKs", probe.probe, len(ep.idle))
	}
	renew := now.Add(2 * time.Second)
	ep.Service(renew, false)
	if err := report.Receive(1, []byte{byte(FramePadding)}, renew); err != nil {
		t.Fatal(err)
	}
	if !report.conn.Scheduler.byteReportsDue() || len(ep.idle) != n {
		t.Fatal("input erased a renewal already observed by service")
	}
	// Withdraw a deferred slot, reuse it and resume at the original cursor.
	ep.next = 17
	old := ep.slots[ep.next].flight.conn.route
	if err := old.Abort(ErrIdleTimeout); err != nil {
		t.Fatal(err)
	}
	fresh := feedbackClient(t, ep, n+2, renew, false, true)
	if fresh.slot != old.slot {
		t.Fatal("slot not reused")
	}
	var buf [1200]byte
	out, err := ep.Prepare(buf[:], renew)
	if err != nil || out.Conn.slot != old.slot+1 || !ep.slots[out.Conn.slot].flight.draft.autoACK {
		t.Fatal("ACK order", out.Conn, err)
	}
	if err := out.Abandon(); err != nil {
		t.Fatal(err)
	}
	if at, on := ep.Service(renew, true); !on || !at.Equal(renew) {
		t.Fatal("missing writable wake", at, on)
	}
}

func TestEndpointFeedbackRenewal(t *testing.T) {
	// Two ACK batches cross the rebuild threshold. The last connection
	// renews first, independently of its position or ACK time.
	const n = 64
	ep, err := NewEndpoint(EndpointConfig{Capacity: n, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(500, 0)
	var refs [n]ConnRef
	for j := range refs {
		at := now.Add(time.Duration(j%2) * time.Millisecond)
		refs[j] = blockedClient(t, ep, j, at, uint64(4000+4*(n-1-j)))
		f, _ := refs[j].Flight()
		if err := f.Receive(1, []byte{byte(FramePing)}, at); err != nil {
			t.Fatal(err)
		}
	}
	dryTurns(t, ep, now.Add(time.Millisecond))
	ack := now.Add(ep.slots[0].flight.conn.AckMgr.maxAckDelay)
	expiry := now.Add(4001 * time.Millisecond)
	for _, cut := range []time.Time{ack, ack.Add(time.Millisecond), now.Add(2 * time.Second)} {
		if at, ok := ep.Service(cut, false); !ok || !at.Equal(expiry) || ep.activeEnd != 0 {
			t.Fatalf("at %v: blocked wake %v, armed %t, active end %d", cut.Sub(now), at, ok, ep.activeEnd)
		}
	}
	// Withdraw the first renewal while its ACK is deferred. The next
	// renewal must take effect before input restarts that flight's clock.
	if err := refs[n-1].Abort(ErrIdleTimeout); err != nil {
		t.Fatal(err)
	}
	due := now.Add(2002 * time.Millisecond)
	if at, ok := ep.Service(due, false); !ok || !at.Equal(now.Add(4004*time.Millisecond)) {
		t.Fatal("blocked wake after withdrawal", at, ok)
	}
	if ep.activeEnd != 0 || len(ep.idle) != n-1 {
		t.Fatal("renewal left a writer active without send capacity")
	}
	first, _ := refs[n-2].Flight()
	if err := first.Receive(2, []byte{byte(FramePadding)}, due); err != nil {
		t.Fatal(err)
	}
	if !first.conn.Scheduler.byteReportsDue() || len(ep.idle) != n-2 {
		t.Fatal("expected just the first surviving renewal")
	}
	// Capacity returns before the remaining renewals. Physical order
	// chooses a sender whose ACK is due and whose report is still early.
	var buf [1200]byte
	out, err := ep.Prepare(buf[:], due)
	f, _ := refs[0].Flight()
	if err != nil || out.Conn != refs[0] || !f.draft.autoACK || f.conn.Scheduler.byteReportsDue() {
		t.Fatal("first ACK after capacity returned", out.Conn.slot, err)
	}
	if err := out.Abandon(); err != nil {
		t.Fatal(err)
	}
}

type renewalObserver struct {
	Handler
	closed func()
}

func (h renewalObserver) OnConnectionClose(*ConnState, uint64, []byte) { h.closed() }

func TestEndpointCreditRenewalOrder(t *testing.T) {
	t.Run("input", func(t *testing.T) { testCreditRenewalOrder(t, false) })
	t.Run("shutdown", func(t *testing.T) { testCreditRenewalOrder(t, true) })
}

func testCreditRenewalOrder(t *testing.T, stop bool) {
	ep, err := NewEndpoint(EndpointConfig{Capacity: 3, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	cut := now.Add(4 * time.Second)
	first, _ := blockedClient(t, ep, 0, now, 8000).Flight()
	middle, _ := idleClient(t, ep, ep.slots[0].path, []byte{0, 1}, 4000).Flight()
	last, _ := blockedClient(t, ep, 3, now, 8000).Flight()
	if err := last.Receive(1, []byte{byte(FramePing)}, now); err != nil {
		t.Fatal(err)
	}
	// The middle slot expires at the renewal cut. Its callback can
	// postpone the later report, but the first is already pending.
	closed := false
	middle.conn.handler = renewalObserver{closed: func() {
		closed = true
		if !first.conn.Scheduler.byteReportsDue() || last.conn.Scheduler.byteReportsDue() {
			t.Fatal("renewed out of slot order")
		}
		if stop {
			ep.stopErr = ErrIdleTimeout
			return
		}
		if err := last.Receive(2, []byte{byte(FramePadding)}, cut); err != nil {
			t.Fatal(err)
		}
	}}
	dryTurns(t, ep, now)
	ep.Service(now.Add(25*time.Millisecond), false)
	if stop {
		ep.advance(cut, false)
		if !closed || last.conn.Scheduler.byteReportsDue() {
			t.Fatal("renewal crossed service shutdown")
		}
		ep.resumeAll()
		if len(ep.idle) != 0 || ep.deferred != 0 || ep.nextActive(0, 3) != 0 || ep.nextActive(1, 3) != 2 {
			t.Fatal("missing shutdown visit")
		}
		return
	}
	for _, at := range []time.Time{cut, cut.Add(time.Second)} {
		wake, ok := ep.Service(at, false)
		if !closed || !ok || !wake.Equal(now.Add(8*time.Second)) || last.conn.Scheduler.byteReportsDue() {
			t.Fatal("callback failed to postpone the second renewal", wake, ok)
		}
		if len(ep.idle) != 1 || first.tx.idle.position == 0 {
			t.Fatal("first renewal did not stay parked")
		}
	}
	var buf [1200]byte
	out, err := ep.Prepare(buf[:], cut.Add(time.Second))
	if err != nil || out.Conn != first.conn.route || !first.draft.eliciting {
		t.Fatal("missing report after capacity returned", err)
	}
	if err := out.Abandon(); err != nil {
		t.Fatal(err)
	}
}

func TestEndpointFeedbackCapacityReturn(t *testing.T) {
	for _, stop := range []bool{false, true} {
		ep, err := NewEndpoint(EndpointConfig{Capacity: 2, LocalCIDLength: 2})
		if err != nil {
			t.Fatal(err)
		}
		now := time.Unix(500, 0)
		f, _ := queuedWriter(t, ep, 0, now, "pace")
		feedbackClient(t, ep, 1, now, false, true)
		dryTurns(t, ep, now)
		at := now.Add(30 * time.Millisecond)
		if wake, ok := ep.Service(at, false); !ok || !wake.Equal(now.Add(f.pto())) || ep.activeEnd != 0 {
			t.Fatal("blocked", wake, ok, ep.activeEnd)
		}
		if stop {
			ep.resumeAll()
		} else if wake, ok := ep.Service(at, true); !ok || !wake.Equal(at) {
			t.Fatal("writable", wake, ok)
		}
		if ep.activeEnd != 2 || len(ep.idle) != 0 {
			t.Fatal("missing ready slot", ep.activeEnd, len(ep.idle))
		}
		for _, i := range ep.sendTimers[:cap(ep.sendTimers)] {
			if i != nil {
				t.Fatal("retained send timer")
			}
		}
	}
}

// Time another owner turn after a batch of ACKs became due while the
// host was waiting for storage. Keep a later service deadline armed.
func BenchmarkEndpointBlockedTurn(b *testing.B) {
	b.Run("separate", func(b *testing.B) { benchmarkBlockedTurn(b, false, false) })
	b.Run("overlap", func(b *testing.B) { benchmarkBlockedTurn(b, true, false) })
	b.Run("renewed", func(b *testing.B) { benchmarkBlockedTurn(b, true, true) })
}

func benchmarkBlockedTurn(b *testing.B, overlap, renewed bool) {
	const n = 256
	ep, err := NewEndpoint(EndpointConfig{Capacity: n + 1, LocalCIDLength: 2})
	if err != nil {
		b.Fatal(err)
	}
	now := time.Unix(100, 0)
	for i := range n {
		if overlap {
			f, _ := blockedClient(b, ep, i, now, 4000).Flight()
			if err := f.Receive(1, []byte{byte(FramePing)}, now); err != nil {
				b.Fatal(err)
			}
		} else {
			feedbackClient(b, ep, i, now, false, true)
		}
	}
	blockedClient(b, ep, n, now, 4000)
	dryTurns(b, ep, now)
	due, ok := ep.Service(now, true)
	if !ok || !due.After(now) {
		b.Fatal("missing ACK deadline")
	}
	ep.Service(due, false)
	if renewed {
		due = now.Add(2 * time.Second)
		ep.Service(due, false)
	}
	expiry := now.Add(4 * time.Second)
	b.ReportAllocs()
	for b.Loop() {
		if wake, on := ep.Service(due, false); !on || !wake.Equal(expiry) {
			b.Fatal("service deadline", wake, on)
		}
	}
}

func BenchmarkEndpointFeedbackTurn(b *testing.B) {
	for _, tc := range []struct {
		name              string
		n                 int
		sent, ping, input bool
	}{
		{"ACK-1", 1, false, true, false},
		{"ACK-256", 256, false, true, false},
		{"PTO-256", 256, true, false, false},
		{"both-256", 256, true, true, false},
		{"one-receipt", 256, true, true, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			ep, err := NewEndpoint(EndpointConfig{Capacity: tc.n, LocalCIDLength: 2})
			if err != nil {
				b.Fatal(err)
			}
			now := time.Unix(100, 0)
			for i := range tc.n {
				feedbackClient(b, ep, i, now, tc.sent, tc.ping)
			}
			benchmarkFeedbackTurn(b, ep, now, tc.input)
		})
	}
}

func BenchmarkEndpointQueuedTurn(b *testing.B) {
	for _, tc := range []struct {
		name, wait string
		n          int
		input      bool
	}{
		{"pace-1", "pace", 1, false},
		{"pace-256", "pace", 256, false},
		{"window-256", "window", 256, false},
		{"history-256", "history", 256, false},
		{"returning-peer", "pace", 256, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			ep, err := NewEndpoint(EndpointConfig{Capacity: tc.n, LocalCIDLength: 2})
			if err != nil {
				b.Fatal(err)
			}
			now := time.Unix(500, 0)
			for i := range tc.n {
				queuedWriter(b, ep, i, now, tc.wait)
			}
			benchmarkFeedbackTurn(b, ep, now, tc.input)
		})
	}
}

func benchmarkFeedbackTurn(b *testing.B, ep *Endpoint, now time.Time, input bool) {
	dryTurns(b, ep, now)
	due, ok := ep.slots[0].flight.NextDeadline(now)
	if !ok || !due.After(now) {
		b.Fatal("missing clock")
	}
	var buf [MaxDatagramSize]byte
	cursor, pn := 0, int64(2)
	padding := []byte{byte(FramePadding)}
	b.ReportAllocs()
	for b.Loop() {
		if input {
			if err := ep.slots[cursor].flight.Receive(pn, padding, now); err != nil {
				b.Fatal(err)
			}
			cursor++
			if cursor == len(ep.slots) {
				cursor, pn = 0, pn+1
			}
		}
		if at, ok := ep.Service(now, true); !ok || !at.Equal(due) {
			b.Fatal("clock", at, ok)
		}
		if _, err := ep.Prepare(buf[:], now); err != iox.ErrWouldBlock {
			b.Fatal("output", err)
		}
	}
}
