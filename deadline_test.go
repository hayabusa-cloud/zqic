// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func wantDeadline(t *testing.T, c *zqic.Conn, now, want time.Time) {
	t.Helper()
	if at, ok := c.NextDeadline(now); !ok || !at.Equal(want) {
		t.Fatalf("NextDeadline(%v) = %v, %v; want %v", now, at, ok, want)
	}
}

func TestNextDeadlineACKPolicy(t *testing.T) {
	var start time.Time
	local := zqic.DefaultTransportParams()
	local.MaxAckDelay, local.MinAckDelay = 5, 1
	c := ownerConn(t, local)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FramePadding}}, start)
	if at, ok := c.NextDeadline(start); ok || !at.IsZero() {
		t.Fatal("padding armed a deadline", at)
	}
	ping := []zqic.ParsedFrame{{Type: zqic.FramePing}}
	c.OnPacketReceived(1, ping, start)
	c.OnPacketReceived(1, ping, start.Add(time.Millisecond))
	due := start.Add(5 * time.Millisecond)
	wantDeadline(t, c, start, due)
	if _, ok := c.LossDeadline(); ok {
		t.Fatal("delayed ACK armed a loss timer")
	}
	before := due.Add(-time.Nanosecond)
	if b, _ := c.Tick(before); b != nil {
		t.Fatal("early ACK", b)
	}
	wantDeadline(t, c, before, due)
	if b, pn := c.TickPathWithLimit(0, due, 1); b != nil || pn != -1 {
		t.Fatal("short budget committed an ACK")
	}
	policy := zqic.AckFreqFrame{SequenceNumber: 1, AckElicitingThreshold: 8, RequestMaxAckDelay: 12_000}
	c.OnPacketReceived(2, []zqic.ParsedFrame{{Type: zqic.FrameACKFrequency, AckFreq: &policy}}, due)
	wantDeadline(t, c, due, start.Add(12*time.Millisecond))
	if b, _ := c.Tick(due); b != nil {
		t.Fatalf("superseded ACK after a short write: %x", b)
	}
	policy.SequenceNumber++
	policy.RequestMaxAckDelay = 2_000
	now := due.Add(time.Millisecond)
	c.OnPacketReceived(3, []zqic.ParsedFrame{{Type: zqic.FrameACKFrequency, AckFreq: &policy}}, now)
	wantDeadline(t, c, now, now)
	b, pn := c.Tick(now)
	f, n, err := zqic.ParseFrame(b)
	if err != nil || n != len(b) || pn != 0 || f.Type != zqic.FrameACK ||
		f.LargestAcked != 3 || f.AckRange(0).Range != 3 || f.AckDelay != 0 {
		t.Fatal("updated ACK history and timing", f, pn, err)
	}
	if _, ok := c.NextDeadline(now); ok {
		t.Fatal("committed epoch still armed")
	}
}

func TestNextDeadlineImmediate(t *testing.T) {
	var now time.Time
	for _, tc := range []struct {
		name  string
		pn    int64
		ft    zqic.FrameType
		after time.Duration
	}{
		{"count", 1, zqic.FramePing, 0},
		{"gap", 3, zqic.FramePing, 25 * time.Millisecond},
		{"request", 1, zqic.FrameImmediateACK, 25 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local := zqic.DefaultTransportParams()
			local.MinAckDelay = 1
			c := ownerConn(t, local)
			c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FramePing}}, now)
			at := now.Add(tc.after)
			if tc.after > 0 {
				if out, _ := c.Tick(at); len(out) == 0 {
					t.Fatal("first ACK did not close its epoch")
				}
			}
			c.OnPacketReceived(tc.pn, []zqic.ParsedFrame{{Type: tc.ft}}, at)
			wantDeadline(t, c, at, at)
			for _, state := range []zqic.ConnState{zqic.ConnClosing, zqic.ConnDraining, zqic.ConnClosed} {
				c.State = state
				if _, ok := c.NextDeadline(at); ok {
					t.Fatal("terminal connection reported an ACK timer")
				}
			}
		})
	}
}

func TestNextDeadlinePathACK(t *testing.T) {
	start := time.Unix(10, 0)
	local := zqic.DefaultTransportParams()
	local.MaxAckDelay, local.InitialMaxPathID = 7, 1
	c := ownerConn(t, local)
	c.PathMgr.Add(1, zqic.NewNewReno())
	ping := []zqic.ParsedFrame{{Type: zqic.FramePing}}
	c.OnPathPacketReceived(1, 0, ping, start)
	now := start.Add(3 * time.Millisecond)
	c.OnPacketReceived(0, ping, now)
	// An ACK from the unvalidated path can travel on the validated initial path.
	var packetSize int
	for i, tc := range []struct {
		subject uint64
		delay   time.Duration
	}{{1, 7 * time.Millisecond}, {0, 10 * time.Millisecond}} {
		at := start.Add(tc.delay)
		wantDeadline(t, c, now, at)
		if out, _ := c.TickPath(1, at); out != nil {
			t.Fatal("ordinary output on an unvalidated path")
		}
		wantDeadline(t, c, at, at)
		out, pn := c.Tick(at)
		f, n, err := zqic.ParseFrame(out)
		if err != nil || n != len(out) || pn != int64(i) || f.Type != zqic.FramePathACK || f.StreamID != tc.subject || f.LargestAcked != 0 {
			t.Fatal("path ACK subject", f, pn, err)
		}
		packetSize = n
		now = at
	}
	// Both epochs now expire together. One packet budget fits one PATH_ACK.
	c.OnPacketReceived(1, ping, now)
	c.OnPathPacketReceived(1, 1, ping, now)
	now = now.Add(7 * time.Millisecond)
	var sent [2]bool
	for range sent {
		wantDeadline(t, c, now, now)
		out, _ := c.TickPathWithLimit(0, now, packetSize)
		f, n, err := zqic.ParseFrame(out)
		if err != nil || n != len(out) || f.Type != zqic.FramePathACK ||
			f.StreamID >= uint64(len(sent)) || sent[f.StreamID] || f.LargestAcked != 1 {
			t.Fatal("partial ACK output", f, err)
		}
		sent[f.StreamID] = true
	}
	if _, ok := c.NextDeadline(now); ok {
		t.Fatal("path ACK timer survived commitment")
	}
}

func TestACKDeadlineOrderUnderLoad(t *testing.T) {
	start := time.Unix(40, 0)
	local := zqic.DefaultTransportParams()
	local.MaxAckDelay, local.InitialMaxPathID = 7, 2
	c := ownerConn(t, local)
	for id := uint64(1); id <= 2; id++ {
		c.PathMgr.Add(id, zqic.NewNewReno())
	}
	ping := []zqic.ParsedFrame{{Type: zqic.FramePing}}
	c.OnPathPacketReceived(2, 0, ping, start)
	c.OnPathPacketReceived(1, 0, ping, start.Add(time.Millisecond))
	now := start.Add(8 * time.Millisecond)
	for i, want := range []uint64{2, 1, 0} {
		c.OnPacketReceived(int64(2*i), ping, now)
		c.OnPacketReceived(int64(2*i+1), ping, now)
		wantDeadline(t, c, now, now)
		out, _ := c.TickPathWithLimit(0, now, 7)
		fs := decodedFrames(t, out)
		if len(fs) != 1 || fs[0].Type != zqic.FramePathACK || fs[0].StreamID != want {
			t.Fatal("earliest fitting ACK", want, fs)
		}
		now = now.Add(time.Millisecond)
	}
	// Identical timestamps and thresholds exercise tie rotation. Reopening
	// each serviced space must leave a turn for every still-pending space.
	var seen [3]bool
	for i := range 3 {
		for id := range uint64(3) {
			base := int64(10 + 2*i)
			c.OnPathPacketReceived(id, base, ping, now)
			c.OnPathPacketReceived(id, base+1, ping, now)
		}
		out, _ := c.TickPathWithLimit(0, now, 12)
		fs := decodedFrames(t, out)
		if len(fs) != 1 || fs[0].StreamID >= 3 || seen[fs[0].StreamID] {
			t.Fatal("deadline ties", fs, seen)
		}
		seen[fs[0].StreamID] = true
	}
}

func TestACKDeadlineSkipsFrameThatCannotFit(t *testing.T) {
	start := time.Unix(40, 0)
	local := zqic.DefaultTransportParams()
	local.MaxAckDelay, local.InitialMaxPathID = 7, 1
	c := ownerConn(t, local)
	c.PathMgr.Add(1, zqic.NewNewReno())
	ping := []zqic.ParsedFrame{{Type: zqic.FramePing}}
	c.OnPathPacketReceived(1, 0, ping, start)
	c.OnPathPacketReceived(1, 3, ping, start)
	now := start.Add(7 * time.Millisecond)
	c.OnPacketReceived(0, ping, now)
	c.OnPacketReceived(1, ping, now)
	out, _ := c.TickPathWithLimit(0, now, 7)
	if fs := decodedFrames(t, out); len(fs) != 1 || fs[0].Type != zqic.FramePathACK || fs[0].StreamID != 0 {
		t.Fatal("shorter ACK could fit", fs)
	}
	wantDeadline(t, c, now, now)
	out, _ = c.Tick(now)
	if fs := decodedFrames(t, out); len(fs) != 1 || fs[0].StreamID != 1 || fs[0].AckRangeCount != 2 {
		t.Fatal("larger pending ACK", fs)
	}
}

func TestQueuedACKAtShortBudget(t *testing.T) {
	c := ownerConn(t, zqic.DefaultTransportParams())
	now := time.Unix(40, 0)
	ping := []zqic.ParsedFrame{{Type: zqic.FramePing}}
	c.OnPacketReceived(0, ping, now)
	c.ScheduleACK(0, 0)
	c.OnPacketReceived(2, ping, now)

	// The queued ACK needs five bytes. Reporting both ranges needs seven.
	if out, pn := c.TickPathWithLimit(0, now, 4); out != nil || pn != -1 {
		t.Fatalf("four-byte budget returned %x, packet %d", out, pn)
	}
	out, pn := c.TickPathWithLimit(0, now, 5)
	f, n, err := zqic.ParseFrame(out)
	if err != nil || n != len(out) || pn != 0 || f.Type != zqic.FrameACK || f.LargestAcked != 0 {
		t.Fatalf("queued ACK: packet %d, wire %x, error %v", pn, out, err)
	}
	wantDeadline(t, c, now, now)

	// Filling the gap lets the current ACK cover all three packets in one range.
	c.ScheduleACK(2, 0)
	c.OnPacketReceived(1, ping, now)
	out, pn = c.Tick(now)
	f, n, err = zqic.ParseFrame(out)
	if err != nil || n != len(out) || pn != 1 || f.Type != zqic.FrameACK ||
		f.LargestAcked != 2 || f.NumAckRanges() != 1 || f.AckRange(0).Range != 2 {
		t.Fatalf("current ACK: packet %d, wire %x, error %v", pn, out, err)
	}
	if _, armed := c.NextDeadline(now); armed {
		t.Fatal("current ACK left the epoch due")
	}
	if out, pn := c.Tick(now); out != nil || pn != -1 {
		t.Fatalf("superseded ACK returned %x, packet %d", out, pn)
	}
}

func TestEndpointACKSendResult(t *testing.T) {
	for _, result := range []string{"full send", "exact retry", "abandon"} {
		t.Run(result, func(t *testing.T) {
			x := newRoutedCIDTest(t, 2)
			x.open("aa", x.ref, nil, byte(zqic.FramePing))
			x.open("aa", x.ref, nil, byte(zqic.FramePing))
			p := x.outbound()
			if p.largestACK != 1 {
				t.Fatalf("first ACK covers %d, want 1", p.largestACK)
			}
			attempt := appPublish(t, p.PreparedDatagram, x.now)
			x.now = x.now.Add(3 * time.Millisecond)
			x.open("aa", x.ref, nil, byte(zqic.FramePing))
			due := x.now.Add(25 * time.Millisecond)
			if result != "full send" {
				retry, err := attempt.Release(zqic.DatagramUnsent, 0)
				if err != nil || !retry.Eligible() {
					t.Fatal("retry", err)
				}
				p.PreparedDatagram = retry
			}
			x.now = x.now.Add(4 * time.Millisecond)
			x.open("aa", x.ref, nil, byte(zqic.FramePadding))
			paddingAt := x.now
			switch result {
			case "full send":
				appSent(t, attempt, p.Size)
			case "exact retry":
				x.sent(p)
			case "abandon":
				if err := p.Abandon(); err != nil {
					t.Fatal(err)
				}
				due = x.now
			}
			if at, ok := x.ep.Service(x.now, true); !ok || !at.Equal(due) {
				t.Fatalf("ACK deadline %v, %t; want %v", at, ok, due)
			}
			if due.After(x.now) {
				var wire [1200]byte
				if _, err := x.ep.Prepare(wire[:], due.Add(-time.Nanosecond)); err != iox.ErrWouldBlock {
					t.Fatalf("Prepare before deadline returned %v", err)
				}
			}
			x.now = due
			next := x.outbound()
			wantDelay := uint64(due.Sub(paddingAt).Microseconds()) >> 3
			if next.largestACK != 3 || next.ackDelay != wantDelay {
				t.Fatalf("next ACK covers %d, delay %d; want 3, %d", next.largestACK, next.ackDelay, wantDelay)
			}
			x.sent(next)
			if at, ok := x.ep.Service(x.now, true); ok {
				t.Fatalf("unexpected deadline after final send: %v", at)
			}
		})
	}
}

func TestEndpointACKInputBeforePublication(t *testing.T) {
	const noDeadline = -1
	for _, tc := range []struct {
		name      string
		second    int
		later     []int
		wantDelay time.Duration
	}{
		{"reported gap", 2, []int{3}, 25 * time.Millisecond},
		{"fill reported gap", 2, []int{1}, 0},
		{"new gap", 1, []int{3}, 0},
		{"two new packets", 1, []int{2, 3}, 0},
		{"duplicate", 1, []int{1}, noDeadline},
		{"padding only", 1, []int{4}, noDeadline},
		{"two-byte padding type", 1, []int{5}, noDeadline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := newRoutedCIDTest(t, 2)
			var packets [6][]byte
			for i := range packets[:4] {
				packets[i] = x.packet("aa", byte(zqic.FramePing))
			}
			packets[4] = x.packet("aa", byte(zqic.FramePadding))
			packets[5] = x.packet("aa", 0x40, 0)
			x.ingress(endpointPath(), packets[0], x.ref)
			x.ingress(endpointPath(), packets[tc.second], x.ref)
			p := x.outbound()
			x.now = x.now.Add(time.Millisecond)
			for _, pn := range tc.later {
				x.ingress(endpointPath(), packets[pn], x.ref)
			}
			x.sent(p)
			at, ok := x.ep.Service(x.now, true)
			if tc.wantDelay == noDeadline {
				if ok {
					t.Fatalf("unexpected ACK deadline %v", at)
				}
				return
			}
			if want := x.now.Add(tc.wantDelay); !ok || !at.Equal(want) {
				t.Fatalf("ACK deadline %v, %t; want %v", at, ok, want)
			}
		})
	}
}

func TestEndpointACKChallengeDuringSend(t *testing.T) {
	for _, tc := range []struct {
		name   string
		suffix []byte
	}{
		{"complete packet", nil},
		{"suffix awaits send result", handshakeACK(0, 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := routedCIDRole(t, zqic.ServerRole, 2)
			x.open("aa", x.ref, nil, byte(zqic.FramePing))
			x.open("aa", x.ref, nil, byte(zqic.FramePing))
			p := x.outbound()
			attempt := appPublish(t, p.PreparedDatagram, x.now)
			x.now = x.now.Add(time.Millisecond)
			challenge := append([]byte{byte(zqic.FramePathChallenge)}, "original"...)
			x.open("aa", x.ref, nil, append(challenge, tc.suffix...)...)
			appSent(t, attempt, p.Size)
			// Only the ACK fits. The challenge on the active path makes it due now.
			ack := x.outboundWithLimit(28)
			if ack.largestACK != 2 || len(ack.response) != 0 {
				t.Fatal("ACK after PATH_CHALLENGE", ack)
			}
			x.sent(ack)
		})
	}
}

func TestConnImmediateACKDuringDatagramCallback(t *testing.T) {
	now := time.Unix(100, 0)
	h := new(firstDatagramHandler)
	local, peer := zqic.DefaultTransportParams(), zqic.DefaultTransportParams()
	local.MinAckDelay, local.MaxDatagramFrameSize = 1, 16
	c, err := zqic.NewConnWithParams(h, &local, &peer, 8)
	if err != nil {
		t.Fatal(err)
	}
	c.State = zqic.ConnEstablished
	ping := []zqic.ParsedFrame{{Type: zqic.FramePing}}
	c.OnPacketReceived(0, ping, now)
	c.OnPacketReceived(1, ping, now)
	checkACK := func(want uint64) {
		t.Helper()
		b, _ := c.Tick(now)
		f, n, err := zqic.ParseFrame(b)
		if err != nil || n != len(b) || f.Type != zqic.FrameACK || f.LargestAcked != want {
			t.Fatalf("expected ACK for packet %d, got %x (%v)", want, b, err)
		}
	}
	h.onFirst = func() { checkACK(1) }
	c.OnPacketReceived(2, []zqic.ParsedFrame{{Type: zqic.FrameImmediateACK}, {Type: zqic.FrameDatagram}}, now)
	checkACK(2)
}

func TestEndpointFeedbackDuringReceive(t *testing.T) {
	for _, tc := range []struct {
		name      string
		role      zqic.Role
		challenge string
	}{
		{"delayed ACK", zqic.ClientRole, ""},
		{"challenge after callback", zqic.ClientRole, "original"},
		{"callback after send result", zqic.ServerRole, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := routedCIDRole(t, tc.role, 2)
			if tc.role == zqic.ServerRole {
				x.sent(x.outbound()) // sibling's HANDSHAKE_DONE
			}
			h := new(firstDatagramHandler)
			f := routedFlight(t, tc.role, "zz", "qq", 0, h)
			ref, err := x.ep.Adopt(endpointPath(), f)
			if err != nil {
				t.Fatal(err)
			}
			h.onFirst = func() {
				// The current packet cannot be acknowledged yet. A dry
				// pass here can set both this flight and its sibling aside.
				var buf [1200]byte
				if _, err := x.ep.Prepare(buf[:], x.now); err != iox.ErrWouldBlock {
					t.Fatal("prepare inside callback", err)
				}
			}
			payload := []byte{byte(zqic.FrameDatagramLen), 1, 'x'}
			due := x.now.Add(25 * time.Millisecond)
			if tc.challenge != "" {
				payload = append(payload, byte(zqic.FramePathChallenge))
				payload = append(payload, tc.challenge...)
				due = x.now
			}
			if tc.role == zqic.ServerRole {
				p := x.outbound() // ACK of HANDSHAKE_DONE defers the suffix.
				attempt := appPublish(t, p.PreparedDatagram, x.now)
				x.open("zz", ref, nil, append(handshakeACK(0, 0), payload...)...)
				if h.onFirst == nil {
					t.Fatal("delivered before send result")
				}
				appSent(t, attempt, p.Size)
			} else {
				x.open("zz", ref, nil, payload...)
			}
			if h.onFirst != nil {
				t.Fatal("missing datagram callback")
			}
			if at, ok := x.ep.Service(x.now, true); !ok || !at.Equal(due) {
				t.Fatalf("deadline after callback %v, %t, want %v", at, ok, due)
			}
			x.now = due
			reply := x.outbound()
			if reply.Conn != ref || reply.largestACK != 0 || string(reply.response) != tc.challenge {
				t.Fatal("reply after callback", reply)
			}
			x.sent(reply)
		})
	}
}

func TestEndpointACKPreparedDuringChallengePacket(t *testing.T) {
	ep, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	h := new(firstDatagramHandler)
	x := &routedCIDTest{t: t, ep: ep, now: time.Unix(100, 0)}
	x.flight = routedFlight(t, zqic.ServerRole, "aa", "pp", 0, h)
	x.peer = appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
	x.ref, err = ep.Adopt(endpointPath(), x.flight)
	if err != nil {
		t.Fatal(err)
	}
	x.open("aa", x.ref, nil, byte(zqic.FramePing))
	x.open("aa", x.ref, nil, byte(zqic.FramePing))
	var prior portPacket
	h.onFirst = func() { prior = x.outboundWithLimit(28) }
	challenge := append([]byte{byte(zqic.FramePathChallenge)}, "original"...)
	x.open("aa", x.ref, nil, append(challenge, byte(zqic.FrameDatagramLen), 1, 'x')...)
	if prior.largestACK != 1 || prior.Size != 28 {
		t.Fatalf("callback prepared %d bytes acknowledging %d, want ACK for packet 1", prior.Size, prior.largestACK)
	}
	x.sent(prior)
	current := x.outboundWithLimit(28)
	if current.largestACK != 2 {
		t.Fatalf("ACK after callback covers %d, want packet 2", current.largestACK)
	}
	x.sent(current)
	reply := x.outbound()
	if string(reply.response) != "original" || reply.largestACK >= 0 {
		t.Fatal("outstanding path response", reply)
	}
	x.sent(reply)
}

func TestEndpointPendingACKWithDatagram(t *testing.T) {
	for _, tc := range []struct {
		name        string
		capacity    int
		peerLimit   uint64
		wantLargest int64
	}{
		{"exact fit", 31, 1200, 0}, // 23-byte protection overhead, three-byte DATAGRAM, five-byte ACK
		{"one byte short", 30, 1200, -1},
		{"lengthless DATAGRAM", 1200, 2, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := appParams()
			peer.InitialSourceCID = []byte("pp")
			peer.MaxDatagramFrameSize = tc.peerLimit
			x := routedPeer(t, zqic.ClientRole, peer)
			x.open("aa", x.ref, nil, byte(zqic.FramePing))
			if err := x.flight.QueueDatagram([]byte("x")); err != nil {
				t.Fatal(err)
			}
			out := x.outboundWithLimit(tc.capacity)
			if string(out.datagram) != "x" || out.largestACK != tc.wantLargest {
				t.Fatalf("DATAGRAM %q, largest ACK %d, want x and %d", out.datagram, out.largestACK, tc.wantLargest)
			}
			x.sent(out)
			x.now = x.now.Add(25 * time.Millisecond)
			if tc.wantLargest < 0 {
				p := x.outbound()
				if p.largestACK != 0 {
					t.Fatal("missing deferred ACK", p)
				}
				x.sent(p)
			} else {
				var wire [1200]byte
				if _, err := x.ep.Prepare(wire[:], x.now); err != iox.ErrWouldBlock {
					t.Fatalf("Prepare after piggybacked ACK returned %v", err)
				}
			}
		})
	}
}

func TestNextDeadlineLossAndRetirement(t *testing.T) {
	start := time.Unix(50, 0)
	c, p := contractPaths(t, start)
	c.AckMgr = zqic.NewAckManager()
	p.RecordSent(40, true, start)
	p.RecordSent(83, true, start.Add(time.Millisecond))
	now := start.Add(11 * time.Millisecond)
	c.OnPacketReceived(0, []zqic.ParsedFrame{contractACK(1, 1, 1), {Type: zqic.FramePing}}, now)
	loss := start.Add(11250 * time.Microsecond)
	wantDeadline(t, c, now, loss)
	late := loss.Add(time.Millisecond)
	wantDeadline(t, c, late, late)
	if d, ok := c.LossDeadline(); !ok || !d.Equal(loss) {
		t.Fatal("loss-only query lost its original expiry", d)
	}
	c.TickPathWithLimit(0, late, 0)
	wantDeadline(t, c, late, now.Add(25*time.Millisecond))

	c.OnPathPacketReceived(1, 0, []zqic.ParsedFrame{{Type: zqic.FramePathAbandon, StreamID: 0}}, late)
	wantDeadline(t, c, late, late)
	retire, ok := c.LossDeadline()
	if !ok || !retire.After(late) {
		t.Fatal("missing retirement while ACK output is blocked")
	}
	c.TickPathWithLimit(1, retire, 0)
	if c.PathMgr.Get(0) != nil || p.CC().(*zqic.NewReno).BytesInFlight() != 0 {
		t.Fatal("zero-budget service did not settle loss and retire path zero")
	}
	wantDeadline(t, c, retire, retire) // space one still owes an ACK
	out, _ := c.TickPath(1, retire)
	fs := decodedFrames(t, out)
	if len(fs) == 0 || fs[0].Type != zqic.FramePathACK || fs[0].StreamID != 1 {
		t.Fatal("surviving space's ACK", fs)
	}
	if _, ok := c.NextDeadline(retire); ok {
		t.Fatal("removed initial space still armed")
	}
}

func TestPathRetirementWidePTO(t *testing.T) {
	start := time.Unix(50, 0)
	c, _ := contractPaths(t, start)
	const rtt = time.Duration(1 << 60)
	c.Loss.UpdateRTT(0, rtt)
	c.SetPeerMaxACKDelay(17)
	c.OnPathPacketReceived(1, 0, []zqic.ParsedFrame{{Type: zqic.FramePathAbandon, StreamID: 0}}, start)
	pto := 3*rtt + 17*time.Millisecond
	want := start.Add(pto).Add(pto).Add(pto)
	if got, ok := c.LossDeadline(); !ok || !got.Equal(want) {
		t.Fatalf("path retirement = %v, %t, want %v", got, ok, want)
	}
	c.TickPathWithLimit(1, want.Add(-time.Nanosecond), 0)
	if c.PathMgr.Get(0) == nil {
		t.Fatal("path retired before its deadline")
	}
	c.TickPathWithLimit(1, want, 0)
	if c.PathMgr.Get(0) != nil {
		t.Fatal("path still present at its retirement deadline")
	}
}

func TestNextDeadlineAllocations(t *testing.T) {
	now := time.Unix(70, 0)
	c, _ := contractPaths(t, now)
	ping := []zqic.ParsedFrame{{Type: zqic.FramePing}}
	var pn int64
	allocs := testing.AllocsPerRun(1000, func() {
		c.OnPathPacketReceived(1, pn, ping, now)
		at, ok := c.NextDeadline(now)
		if !ok || !at.Equal(now.Add(25*time.Millisecond)) {
			t.Fatal("delayed path ACK", at)
		}
		if out, _ := c.Tick(at); len(out) == 0 {
			t.Fatal("missing path ACK")
		}
		pn++
		now = at
	})
	if allocs != 0 {
		t.Fatal("receive, query and ACK allocations", allocs)
	}
}
