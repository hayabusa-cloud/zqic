// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"net/netip"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func portPath(port uint16) zqic.DatagramPath {
	p := endpointPath()
	p.Peer = netip.AddrPortFrom(p.Peer.Addr(), port)
	return p
}

func (x *routedCIDTest) ingress(p zqic.DatagramPath, wire []byte, want zqic.ConnRef) {
	x.t.Helper()
	var scratch [1200]byte
	if ref, err := x.ep.OpenPacket(scratch[:], wire, p, x.now); err != nil || ref != want {
		x.t.Fatal("routed input", p.Peer, ref, err)
	}
}

type portPacket struct {
	zqic.OutboundDatagram
	dcid        string
	challenge   []byte
	response    []byte
	datagram    []byte
	largestACK  int64
	smallestACK int64
	ackDelay    uint64
	maxData     uint64
	ordinary    bool
}

func (x *routedCIDTest) outbound() portPacket {
	x.t.Helper()
	return x.outboundWithLimit(1200)
}

func (x *routedCIDTest) outboundWithLimit(limit int) portPacket {
	x.t.Helper()
	var wire [1200]byte
	out, err := x.ep.Prepare(wire[:limit], x.now)
	if err != nil || !out.Eligible() {
		x.t.Fatal("prepare", out, err)
	}
	p := decodePortPacket(x.t, wire[:out.Size], x.peer, x.now)
	p.OutboundDatagram = out
	return p
}

func decodePortPacket(t *testing.T, wire []byte, peer *zqic.ApplicationKeys, now time.Time) portPacket {
	t.Helper()
	var scratch [1200]byte
	// The fixture uses two-byte local and peer CIDs throughout.
	b, _, err := peer.OpenTo(scratch[:], wire, 3, now, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	p := portPacket{dcid: string(wire[1:3]), largestACK: -1}
	p.Size = len(wire)
	for len(b) > 0 {
		f, n, err := zqic.ParseFrame(b)
		if err != nil {
			t.Fatal(err)
		}
		switch f.Type {
		case zqic.FramePadding:
		case zqic.FramePathChallenge:
			p.challenge = bytes.Clone(f.ParsedFrame().Data)
		case zqic.FramePathResponse:
			p.response = bytes.Clone(f.ParsedFrame().Data)
		default:
			p.ordinary = true
			if f.Type == zqic.FrameACK {
				parsed, err := f.ParsedFrameChecked()
				if err != nil {
					t.Fatal(err)
				}
				af := &parsed.AckFrameValue
				p.largestACK = af.LargestAcked
				p.smallestACK = af.Range(af.NumRanges() - 1).Smallest
				p.ackDelay = f.AckDelay
			} else if f.Type == zqic.FrameMaxData {
				p.maxData = f.Length
			} else if f.Type == zqic.FrameDatagram || f.Type == zqic.FrameDatagramLen {
				p.datagram = bytes.Clone(f.ParsedFrame().Data)
			}
		}
		b = b[n:]
	}
	return p
}

func (x *routedCIDTest) sent(p portPacket) {
	x.t.Helper()
	appSent(x.t, appPublish(x.t, p.PreparedDatagram, x.now), p.Size)
}

func (x *routedCIDTest) echo(token []byte, via zqic.DatagramPath) {
	x.t.Helper()
	if len(token) != 8 {
		x.t.Fatal("missing challenge", token)
	}
	x.ingress(via, x.packet("aa", append([]byte{byte(zqic.FramePathResponse)}, token...)...), x.ref)
}

func TestEndpointPortResponseACK(t *testing.T) {
	for _, when := range []string{"before adoption", "after adoption"} {
		t.Run(when, func(t *testing.T) {
			x := newPortHandoff(t, 0)
			old := endpointPath()
			var buf, scratch [1200]byte
			p, wire := appPrepare(t, x.flight, buf[:], x.now)
			appSent(t, appPublish(t, p, x.now), len(wire))
			if err := x.flight.OpenPacket(scratch[:], x.packet("sv", handshakeACK(0, 0)...), 3, x.now); err != nil {
				t.Fatal(err)
			}
			ask := x.packet("sv", append([]byte{byte(zqic.FramePathChallenge)}, "original"...)...)
			if when == "before adoption" {
				if err := x.flight.OpenPacket(scratch[:], ask, 3, x.now); err != nil {
					t.Fatal(err)
				}
			}
			var err error
			x.ref, err = x.ep.Adopt(old, x.flight)
			if err != nil {
				t.Fatal(err)
			}
			if when == "after adoption" {
				x.ingress(old, ask, x.ref)
			}
			ack := x.outboundWithLimit(28)
			if ack.largestACK != 1 || len(ack.response) != 0 {
				t.Fatal("challenge ACK in short buffer", ack)
			}
			if err := ack.Abandon(); err != nil {
				t.Fatal(err)
			}
			reply := x.outbound()
			if reply.Path != old || reply.Size != 1200 || string(reply.response) != "original" || reply.largestACK != 1 {
				t.Errorf("response on %v: %d bytes, echo %q, largest ACK %d", reply.Path.Peer, reply.Size, reply.response, reply.largestACK)
			}
			x.sent(reply)
			x.now = x.now.Add(25 * time.Millisecond)
			if out, err := x.ep.Prepare(buf[:], x.now); err != iox.ErrWouldBlock {
				if err != nil {
					t.Fatal(err)
				}
				again := decodePortPacket(t, buf[:out.Size], x.peer, x.now)
				t.Fatalf("extra %d-byte datagram with largest ACK %d", out.Size, again.largestACK)
			}
		})
	}
}

func TestEndpointPortResponseACKAcrossMove(t *testing.T) {
	old, next := endpointPath(), portPath(4000)
	for _, when := range []string{"prepared", "confirmed unsent", "sent"} {
		t.Run(when, func(t *testing.T) {
			x := routedCIDRole(t, zqic.ServerRole, 2)
			ask := append([]byte{byte(zqic.FramePathChallenge)}, "original"...)
			x.ingress(old, x.packet("aa", ask...), x.ref)
			first := x.outbound()
			if first.Path != old || string(first.response) != "original" || first.largestACK != 0 {
				t.Fatal("initial response and ACK", first)
			}
			draft := first.PreparedDatagram
			var attempt zqic.DatagramAttempt
			if when != "prepared" {
				attempt = appPublish(t, draft, x.now)
			}
			x.ingress(next, x.packet("aa", byte(zqic.FramePing)), x.ref)
			if when == "sent" {
				appSent(t, attempt, first.Size)
			} else {
				if when == "confirmed unsent" {
					var err error
					draft, err = attempt.Release(zqic.DatagramUnsent, 0)
					if err != nil {
						t.Fatal(err)
					}
				}
				if draft.EligibleAt(x.now) {
					t.Fatal("combined packet still eligible on the old port")
				}
				if err := draft.Abandon(); err != nil {
					t.Fatal(err)
				}
				reply := x.outbound()
				if reply.Path != old || string(reply.response) != "original" || reply.ordinary {
					t.Fatal("rebuilt response", reply)
				}
				x.sent(reply)
			}
			for range 3 { // up to two port validation probes precede the ACK
				p := x.outbound()
				x.sent(p)
				if len(p.response) != 0 {
					t.Fatal("repeated response", p)
				}
				if p.ordinary {
					if p.Path != next || p.largestACK != 1 {
						t.Fatal("ACK after port change", p)
					}
					return
				}
			}
			t.Fatal("missing ACK on the new port")
		})
	}
}

func TestEndpointPortShortResponseACK(t *testing.T) {
	// A 33-byte arrival funds 99 bytes. Both validation frames take 41
	// bytes with protection. Each gap adds two bytes to the five-byte ACK.
	for _, tc := range []struct {
		name     string
		gaps     int
		delay    time.Duration
		capacity int
		wantSize int
		wantACK  int64
	}{
		{"spare allowance", 0, 0, 1200, 46, 0},
		{"exact allowance", 26, 512 * time.Microsecond, 1200, 99, 52},
		{"allowance one byte short", 27, 0, 1200, 41, -1},
		{"buffer one byte short", 0, 0, 45, 41, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := routedCIDRole(t, zqic.ServerRole, 2)
			x.sent(x.outbound()) // HANDSHAKE_DONE on the original port
			old, next := endpointPath(), portPath(4000)
			for range tc.gaps {
				x.ingress(old, x.packet("aa", byte(zqic.FramePing)), x.ref)
				x.nextPN++ // leave one missing packet
			}
			ask := append([]byte{byte(zqic.FramePathChallenge)}, "new-port"...)
			wire := x.packet("aa", append(ask, byte(zqic.FramePing))...)
			x.ingress(next, wire, x.ref)
			x.now = x.now.Add(tc.delay)
			var buf [1200]byte
			out, err := x.ep.Prepare(buf[:tc.capacity], x.now)
			if err != nil || out.Path != next || !out.Eligible() {
				t.Fatal("prepare response", out, err)
			}
			reply := decodePortPacket(t, buf[:out.Size], x.peer, x.now)
			if reply.Size != tc.wantSize || string(reply.response) != "new-port" || len(reply.challenge) != 8 || reply.largestACK != tc.wantACK {
				t.Fatalf("response %q, challenge %x, %d bytes, largest ACK %d (want %d bytes, largest ACK %d)",
					reply.response, reply.challenge, reply.Size, reply.largestACK, tc.wantSize, tc.wantACK)
			}
			appSent(t, appPublish(t, out.PreparedDatagram, x.now), out.Size)
			probe := x.outbound()
			if probe.Path != old || len(probe.challenge) != 8 || probe.ordinary {
				t.Fatal("old port probe", probe)
			}
			x.sent(probe)
			x.ingress(next, wire, x.ref) // more allowance without new ACK work
			x.now = x.now.Add(25 * time.Millisecond)
			if tc.wantACK < 0 {
				ack := x.outbound()
				if ack.Path != next || ack.largestACK != int64(2*tc.gaps) || len(ack.response) != 0 {
					t.Fatal("deferred ACK", ack)
				}
				x.sent(ack)
			}
			if _, err := x.ep.Prepare(buf[:], x.now); err != iox.ErrWouldBlock {
				t.Fatal("extra output after ACK", err)
			}
		})
	}
}

func TestEndpointPortShortProofBeforeHostResult(t *testing.T) {
	for _, result := range []zqic.DatagramOutcome{zqic.DatagramUnsent, zqic.DatagramSent} {
		x := routedCIDRole(t, zqic.ServerRole, 2)
		old, next := endpointPath(), portPath(4000)
		x.ingress(next, x.packet("aa", byte(zqic.FramePing)), x.ref)
		short := x.outbound()
		if short.Path != next || short.Size != 32 || short.dcid != "pp" || short.ordinary {
			t.Fatalf("first rebinding probe %+v", short)
		}
		target := appPublish(t, short.PreparedDatagram, x.now)
		x.echo(short.challenge, old)
		if result == zqic.DatagramUnsent {
			retry, err := target.Release(result, 0)
			if err != nil || !retry.Eligible() {
				t.Fatal("zero-byte result granted reachability", retry, err)
			}
			appSent(t, appPublish(t, retry, x.now), short.Size)
			previous := x.outbound()
			if previous.Path != old || previous.Size != 1200 || previous.ordinary {
				t.Fatal("early echo validated an unsent probe", previous)
			}
			x.sent(previous)
			x.echo(short.challenge, old)
		} else {
			appSent(t, target, short.Size)
		}
		full := x.outbound()
		if full.Path != next || full.Size != 1200 || full.ordinary || bytes.Equal(short.challenge, full.challenge) {
			t.Fatal("short proof did not enable a fresh full-size challenge", full)
		}
		x.sent(full)
		x.echo(full.challenge, old)
		// A previously validated path is still challenged after the move.
		if result == zqic.DatagramSent {
			prior := x.outbound()
			if prior.Path != old || prior.Size != 1200 || prior.ordinary || bytes.Equal(prior.challenge, full.challenge) {
				t.Fatal("old path probe", prior)
			}
			x.sent(prior)
			x.echo(prior.challenge, next)
		}
		x.now = x.now.Add(5 * time.Second)
		if err := x.flight.QueueDatagram([]byte("after validation")); err != nil {
			t.Fatal(err)
		}
		out := x.outbound()
		if !out.ordinary || out.Path != next {
			t.Fatal("validated destination expired", out)
		}
	}
}

func TestEndpointPortSelectionWithOldSendOutstanding(t *testing.T) {
	for _, result := range []zqic.DatagramOutcome{zqic.DatagramUnsent, zqic.DatagramSent} {
		x := routedCIDRole(t, zqic.ServerRole, 2)
		old, next, third := endpointPath(), portPath(4000), portPath(4001)
		if err := x.flight.QueueDatagram([]byte("old address")); err != nil {
			t.Fatal(err)
		}
		out := x.outbound()
		target := appPublish(t, out.PreparedDatagram, x.now)
		delayed := x.packet("aa", 1)
		newer := x.packet("aa", 1)
		probe := append([]byte{byte(zqic.FramePathChallenge)}, []byte("thirdudp")...)
		x.ingress(third, x.packet("aa", probe...), x.ref)
		x.ingress(next, newer, x.ref)
		x.ingress(old, delayed, x.ref)
		x.ingress(old, newer, x.ref)
		var buf [1200]byte
		if _, _, err := x.flight.Prepare(buf[:], x.now); err != zqic.ErrDatagramPath {
			t.Fatal("addressless prepare", err)
		}
		if result == zqic.DatagramUnsent {
			retry, err := target.Release(result, 0)
			if err != nil || retry.Eligible() {
				t.Fatal("old ciphertext eligible for a different port", err)
			}
			if err := retry.Abandon(); err != nil {
				t.Fatal(err)
			}
		} else {
			appSent(t, target, out.Size)
		}
		proved := false
		responded := false
		for range 5 {
			p := x.outbound()
			x.sent(p)
			if p.Path == third {
				if p.ordinary || !bytes.Equal(p.response, []byte("thirdudp")) {
					t.Fatal("probe-only address received ordinary traffic or the wrong response", p)
				}
				responded = true
			}
			if p.Path == next && len(p.challenge) != 0 {
				x.echo(p.challenge, old)
			}
			if p.ordinary {
				if p.Path != next {
					t.Fatal("reordered or duplicated packet chose ordinary destination", p.Path)
				}
				proved = true
				break
			}
		}
		if !proved || !responded {
			t.Fatal("missing ordinary send or response", proved, responded)
		}
	}
}

func TestEndpointPortDifferentCIDWaitsForSpare(t *testing.T) {
	x := routedCIDRole(t, zqic.ServerRole, 2)
	x.issue("bb", 1, 1, nil)
	x.sent(x.outbound())
	probeAt, ok := x.ep.Service(x.now, false)
	if !ok {
		t.Fatal("missing initial probe deadline")
	}
	old, next := endpointPath(), portPath(4000)
	x.ingress(next, x.packet("bb", 1), x.ref)
	p := x.outbound()
	if p.Path != old || len(p.challenge) == 0 || p.ordinary {
		t.Fatal("reused a peer CID across an intentional change", p)
	}
	x.sent(p)
	var buf [1200]byte
	if _, err := x.ep.Prepare(buf[:], x.now); err != iox.ErrWouldBlock {
		t.Fatal("ordinary send without spare CID", err)
	}
	if at, ok := x.ep.Service(x.now, false); !ok || !at.After(probeAt) {
		t.Fatal("probe timer without a destination CID", at, ok)
	}
	original, _ := zqic.NewConnID([]byte("pp"))
	if err := x.flight.SetPeerCID(original); err != zqic.ErrDatagramPath {
		t.Fatal("explicitly reused original CID", err)
	}
	newID := append([]byte{byte(zqic.FrameNewConnectionID), 1, 0, 2, 'q', 'q'}, make([]byte, 16)...)
	x.ingress(old, x.packet("aa", newID...), x.ref)
	if at, ok := x.ep.Service(x.now, false); !ok || !at.Equal(probeAt) {
		t.Fatal("spare CID did not restore the probe deadline", at, ok)
	}
	p = x.outbound()
	if p.Path != next || p.dcid != "qq" || len(p.challenge) == 0 || p.ordinary {
		t.Fatal("spare CID did not unblock candidate", p)
	}
	x.sent(p)
	x.now = x.now.Add(4 * time.Second)
	if err := x.flight.QueueDatagram([]byte("after timeout")); err != nil {
		t.Fatal(err)
	}
	p = x.outbound()
	if p.Path != old || p.dcid != "pp" || !p.ordinary {
		t.Fatal("validation expiry did not restore original address and CID", p)
	}
}

func TestEndpointPortCreditAndEligibility(t *testing.T) {
	x := routedCIDRole(t, zqic.ServerRole, 2)
	old, next := endpointPath(), portPath(4000)
	w := x.packet("aa", 1)
	bad := bytes.Clone(w)
	bad[len(bad)-1] ^= 1
	x.ingress(next, bad, zqic.ConnRef{})
	for _, p := range []zqic.DatagramPath{
		{Local: old.Local, Peer: old.Peer}, {Local: old.Peer, Peer: next.Peer, Interface: 1},
		{Local: old.Local, Peer: netip.MustParseAddrPort("127.0.0.2:4000"), Interface: 1},
	} {
		x.ingress(p, w, zqic.ConnRef{})
	}
	x.ingress(next, w, x.ref)
	short := x.outbound()
	x.ingress(next, x.packet("aa", make([]byte, 400)...), x.ref)
	if short.Eligible() {
		t.Fatal("short probe stayed eligible after full padding became affordable")
	}
	if err := short.Abandon(); err != nil {
		t.Fatal(err)
	}
	var tiny [80]byte
	if out, err := x.ep.Prepare(tiny[:], x.now); err == nil {
		if out.Size == 0 || out.Path != next {
			t.Fatal("unexpected small output", out)
		}
		var scratch [80]byte
		body, _, err := x.peer.OpenTo(scratch[:], tiny[:out.Size], 3, x.now, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		for len(body) != 0 {
			frame, n, err := zqic.ParseFrame(body)
			if err != nil || frame.Type == zqic.FramePathChallenge || frame.Type == zqic.FramePathResponse {
				t.Fatal("caller capacity substituted for mandatory padding", frame.Type, err)
			}
			body = body[n:]
		}
		x.sent(portPacket{OutboundDatagram: out})
	} else if err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	full := x.outbound()
	if full.Size != 1200 || full.Path != next || len(full.challenge) != 8 {
		t.Fatal("full-size probe", full)
	}
	x.sent(full)
}

func TestEndpointPortAllowanceAndDeadline(t *testing.T) {
	x := routedCIDRole(t, zqic.ServerRole, 2)
	old, next := endpointPath(), portPath(4000)
	st, err := x.flight.OpenStream()
	if err != nil || !x.flight.SendStream(st.ID, 0, make([]byte, 64), true) {
		t.Fatal("queue reliable data", err)
	}
	ping := x.packet("aa", 1)
	x.ingress(next, ping, x.ref)
	x.ingress(old, x.packet("aa", make([]byte, 600)...), x.ref)
	var buf [1200]byte
	sent := 0
	for turn := 0; ; turn++ {
		out, err := x.ep.Prepare(buf[:], x.now)
		if err == iox.ErrWouldBlock {
			break
		}
		if err != nil || !out.Eligible() || turn > 6 {
			t.Fatal("send with bounded credit", turn, out.Size, err)
		}
		if out.Path == next {
			sent += out.Size
		}
		appSent(t, appPublish(t, out.PreparedDatagram, x.now), out.Size)
	}
	if sent != 3*len(ping) {
		t.Fatal("new port send budget", sent, 3*len(ping))
	}
	// Let the owner observe a second dry turn without new input.
	if _, err := x.ep.Prepare(buf[:], x.now); err != iox.ErrWouldBlock {
		t.Fatal("exhausted allowance", err)
	}
	x.now = x.now.Add(50 * time.Millisecond)
	for _, writable := range []bool{false, true} {
		if at, ok := x.ep.Service(x.now, writable); !ok || !at.After(x.now) {
			t.Fatal("deadline at exhausted allowance", writable, at, ok)
		}
	}
	// A second UDP receipt replenishes the allowance even when its packet
	// number was already accepted. The ACK and stream state need no replay.
	x.ingress(next, ping, x.ref)
	if p := x.outbound(); p.Path != next || !p.ordinary {
		t.Fatal("duplicate datagram did not resume reliable output", p)
	}
}

func (x *routedCIDTest) paddedDatagram(size int, value byte) []byte {
	const overhead = 1 + 2 + 4 + 16 // first byte, CID, packet number and tag
	body := make([]byte, size-overhead)
	body[0], body[1], body[2] = byte(zqic.FrameDatagramLen), 1, value
	return x.packet("aa", body...)
}

func TestEndpointPortDelayedACKAllowance(t *testing.T) {
	const overhead = 1 + 2 + 4 + 16 // first byte, CID, packet number and tag
	const maxDelay = 25 * time.Millisecond
	// With the default exponent of three, ACK Delay first needs four bytes here.
	const wider = (1 << 14) * 8 * time.Microsecond
	for _, tc := range []struct {
		name    string
		left    int
		wake    time.Duration
		ackSize int
	}{
		{"too small at deadline", 28, maxDelay, 29},
		{"last two-byte delay", 29, wider - time.Microsecond, 29},
		{"one byte short after widening", 30, wider, 31},
		{"exact fit after widening", 31, wider, 31},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := routedCIDRole(t, zqic.ServerRole, 2)
			x.sent(x.outbound()) // HANDSHAKE_DONE on the original port
			next := portPath(4000)
			wire := x.paddedDatagram(32, 'x')
			x.ingress(next, wire, x.ref)
			challenge := x.outbound()
			if challenge.Path != next || len(challenge.challenge) != 8 {
				t.Fatal("new port challenge", challenge)
			}
			x.sent(challenge)
			x.sent(x.outbound()) // challenge on the original port
			spend := 3*len(wire) - challenge.Size - tc.left
			if err := x.flight.QueueDatagram(make([]byte, spend-overhead-2)); err != nil {
				t.Fatal(err)
			}
			data := x.outboundWithLimit(spend)
			if data.Size != spend || data.Path != next {
				t.Fatal("send to new port", data.Size, data.Path)
			}
			x.sent(data)

			// Let the owner set this flight aside before the ACK timer.
			// A late wake must recheck the actual encoded size.
			var buf [1200]byte
			for range 2 {
				if _, err := x.ep.Prepare(buf[:], x.now); err != iox.ErrWouldBlock {
					t.Fatal("early output", err)
				}
			}
			due := x.now.Add(maxDelay)
			at, ok := x.ep.Service(x.now, true)
			if !ok || at.Before(due) || at.Equal(due) != (tc.left >= 29) {
				t.Fatalf("%d bytes left, next wake in %v (armed %t)", tc.left, at.Sub(x.now), ok)
			}
			x.now = x.now.Add(tc.wake)
			if tc.left < tc.ackSize {
				if _, err := x.ep.Prepare(buf[:], x.now); err != iox.ErrWouldBlock {
					t.Fatal("prepare at insufficient allowance", err)
				}
				if at, ok := x.ep.Service(x.now, true); !ok || !at.After(x.now) {
					t.Errorf("blocked ACK rearmed the owner at %v (armed %t), want a future deadline", at.Sub(x.now), ok)
				}
				x.ingress(next, wire, x.ref) // replenish allowance without restarting ACK Delay
			}
			if at, ok := x.ep.Service(x.now, true); !ok || !at.Equal(x.now) {
				t.Fatal("sendable ACK deadline", at.Sub(x.now), ok)
			}
			ack := x.outbound()
			if ack.Path != next || ack.Size != tc.ackSize || ack.largestACK != 0 || ack.ackDelay != uint64(tc.wake.Microseconds())>>3 {
				t.Fatal("delayed ACK", ack.Path, ack.Size, ack.largestACK, ack.ackDelay)
			}
			x.sent(ack)
		})
	}
}

func TestEndpointPortReceiptDoesNotRepeatDatagram(t *testing.T) {
	x := routedCIDRole(t, zqic.ServerRole, 2)
	next := portPath(4000)
	wire := x.paddedDatagram(200, 'x')
	x.ingress(next, wire, x.ref)
	short := x.outbound()
	if short.Path != next || short.Size >= 1200 || len(short.challenge) != 8 {
		t.Fatal("first 200-byte receipt", short)
	}
	if ref, err := x.ep.OpenPacket(nil, wire, next, x.now); ref != x.ref || err != zqic.ErrPacketTruncated || !short.Eligible() {
		t.Fatal("short scratch changed the allowance", ref, err)
	}
	x.ingress(next, wire, x.ref)
	if short.Eligible() {
		t.Fatal("two 200-byte receipts should fund a full-size challenge")
	}
	if err := short.Abandon(); err != nil {
		t.Fatal(err)
	}
	full := x.outbound()
	if full.Size != 1200 || full.Path != next || len(full.challenge) != 8 || string(x.handler.datagramData) != "x" {
		t.Fatal("repeated UDP receipt", full, string(x.handler.datagramData))
	}
}

func TestEndpointPortReceiptsPendingIdleExpiry(t *testing.T) {
	for _, tc := range []struct {
		name      string
		laterPort uint16
		receipts  []int
		wantProbe int // zero when the host reports an unsent datagram
	}{
		{"399 bytes", 4000, []int{199}, 32},
		{"400 bytes", 4000, []int{200}, 1200},
		{"three arrivals", 4000, []int{100, 100}, 1200},
		{"other port", 4001, []int{200}, 32},
		{"idle expiry", 4000, []int{200}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ep, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 2})
			if err != nil {
				t.Fatal(err)
			}
			x := &routedCIDTest{t: t, ep: ep, now: time.Unix(100, 0)}
			x.flight = routedFlight(t, zqic.ServerRole, "aa", "pp", 5000, &x.handler)
			x.peer = appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
			x.ref, err = ep.Adopt(endpointPath(), x.flight)
			if err != nil {
				t.Fatal(err)
			}
			x.flight.Service(x.now)
			x.now = x.now.Add(4 * time.Second)
			out := x.outbound()
			target := appPublish(t, out.PreparedDatagram, x.now)
			// At second six, only a successful send at second four can
			// keep this connection open past its five-second idle period.
			x.now = x.now.Add(2 * time.Second)
			next := portPath(4000)
			x.ingress(next, x.paddedDatagram(200, 'a'), x.ref)
			for _, size := range tc.receipts {
				x.ingress(portPath(tc.laterPort), x.paddedDatagram(size, 'b'), zqic.ConnRef{})
			}
			if len(x.handler.datagramData) != 0 {
				t.Fatalf("delivered %q before the send result", x.handler.datagramData)
			}
			if tc.wantProbe == 0 {
				if _, err := target.Release(zqic.DatagramUnsent, 0); err != zqic.ErrIdleTimeout || x.flight.State() != zqic.ConnClosed {
					t.Fatal("idle expiry", err, x.flight.State())
				}
				var buf [1200]byte
				if _, err := ep.Prepare(buf[:], x.now); err != iox.ErrWouldBlock || len(x.handler.datagramData) != 0 {
					t.Fatal("output or delivery after idle expiry", err, x.handler.datagramData)
				}
				return
			}
			appSent(t, target, out.Size)
			if got := string(x.handler.datagramData); got != "a" {
				t.Fatalf("delivered %q after the send result", got)
			}
			if p := x.outbound(); p.Path != next || p.Size != tc.wantProbe || len(p.challenge) != 8 {
				t.Fatalf("challenge on %v has %d bytes, want %v and %d", p.Path, p.Size, next, tc.wantProbe)
			}
		})
	}
}

func TestEndpointPortProbeAllowance(t *testing.T) {
	// The fixture uses a two-byte CID, a four-byte packet number and a 16-byte tag.
	const overhead = 1 + 2 + 4 + 16
	const pingSize = overhead + 1
	for _, tc := range []struct {
		name string
		left int
	}{{"exhausted", 0}, {"one byte short", pingSize - 1}, {"exact fit", pingSize}} {
		t.Run(tc.name, func(t *testing.T) {
			x := routedCIDRole(t, zqic.ServerRole, 2)
			x.sent(x.outbound()) // HANDSHAKE_DONE on the original port.
			probeAt, ok := x.ep.Service(x.now, false)
			if !ok || !probeAt.After(x.now) {
				t.Fatal("initial probe deadline", probeAt, ok)
			}
			// Both path checks start before the server has its first RTT sample.
			validationAt := x.now.Add(3 * probeAt.Sub(x.now))
			checkTimer := func(stage string, want time.Time) {
				t.Helper()
				if at, ok := x.ep.Service(x.now, false); !ok || !at.Equal(want) {
					t.Errorf("%s: next deadline %v (armed %t), want %v", stage, at.Sub(x.now), ok, want.Sub(x.now))
				}
			}
			if err := x.flight.QueueDatagram(make([]byte, 100)); err != nil {
				t.Fatal(err)
			}
			old := x.outbound()
			oldSend := appPublish(t, old.PreparedDatagram, x.now)
			next := portPath(4000)
			input := make([]byte, 10)
			input[0] = byte(zqic.FramePing)
			wire := x.packet("aa", input...)
			x.ingress(next, wire, x.ref)
			checkTimer("unsettled send to original port", probeAt)
			appSent(t, oldSend, old.Size)
			challenge := x.outbound()
			if challenge.Path != next || len(challenge.challenge) == 0 {
				t.Fatal("new port challenge", challenge)
			}
			x.sent(challenge)
			x.sent(x.outbound()) // The server also challenges the original port.

			spend := 3*len(wire) - challenge.Size - tc.left
			// A length-bearing DATAGRAM adds one byte for its type and one for its length.
			if err := x.flight.QueueDatagram(make([]byte, spend-overhead-2)); err != nil {
				t.Fatal(err)
			}
			out := x.outboundWithLimit(spend)
			if out.Size != spend || out.Path != next {
				t.Fatal("send to new port", out.Size, spend, out.Path)
			}
			want := probeAt
			if tc.left < pingSize {
				want = validationAt
			}
			checkTimer("prepared", probeAt)
			target := appPublish(t, out.PreparedDatagram, x.now)
			checkTimer("published", want)
			retry, err := target.Release(zqic.DatagramUnsent, 0)
			if err != nil {
				t.Fatal(err)
			}
			checkTimer("zero-byte result", probeAt)
			appSent(t, appPublish(t, retry, x.now), out.Size)
			checkTimer("full send", want)
			if tc.left < pingSize {
				x.ingress(endpointPath(), x.packet("aa", 0), x.ref)
				checkTimer("credit on original port", validationAt)
				if tc.left == 0 {
					x.now = probeAt.Add(time.Millisecond)
					checkTimer("overdue while blocked", validationAt)
				}
				x.ingress(next, x.packet("aa", 0), x.ref)
				if x.now.Before(probeAt) {
					checkTimer("credit on new port", probeAt)
				}
			}

			x.now = probeAt.Add(time.Millisecond)
			var buf, scratch [pingSize]byte
			probe, err := x.ep.Prepare(buf[:], x.now)
			if err != nil || probe.Path != next || probe.Size != pingSize {
				t.Fatal("overdue probe", probe.Path, probe.Size, err)
			}
			body, _, err := x.peer.OpenTo(scratch[:], buf[:], 3, x.now, time.Second)
			if err != nil || !bytes.Equal(body, []byte{byte(zqic.FramePing)}) {
				t.Fatal("probe payload", body, err)
			}
			appSent(t, appPublish(t, probe.PreparedDatagram, x.now), probe.Size)
		})
	}
}

func TestEndpointPortDelayedProofAndRetry(t *testing.T) {
	x := routedCIDRole(t, zqic.ServerRole, 2)
	old, next := endpointPath(), portPath(4000)
	input := make([]byte, 1000)
	input[0] = 1
	x.ingress(next, x.packet("aa", input...), x.ref)
	first := x.outbound()
	x.sent(first)
	prior := x.outbound()
	x.sent(prior)
	x.now = x.now.Add(1100 * time.Millisecond)
	second := x.outbound()
	if second.Path != next || first.Size != 1200 || second.Size != 1200 ||
		len(second.challenge) != 8 || bytes.Equal(first.challenge, second.challenge) {
		t.Fatal("retransmitted validation", first, second)
	}
	x.sent(second)
	x.echo(first.challenge, old)
	x.now = x.now.Add(5 * time.Second)
	if err := x.flight.QueueDatagram([]byte("new port")); err != nil {
		t.Fatal(err)
	}
	if p := x.outbound(); p.Path != next || !p.ordinary {
		t.Fatal("delayed first return did not confirm the path", p)
	}
}

func TestEndpointPortShortReturnPreservesFullChallenge(t *testing.T) {
	for _, pending := range []bool{false, true} {
		x := routedCIDRole(t, zqic.ServerRole, 2)
		old, next := endpointPath(), portPath(4000)
		x.ingress(next, x.packet("aa", 1), x.ref)
		short := x.outbound()
		x.sent(short)
		x.sent(x.outbound()) // revalidation of the original port
		x.ingress(next, x.packet("aa", make([]byte, 450)...), x.ref)
		x.now = x.now.Add(1100 * time.Millisecond)
		full := x.outbound()
		target := appPublish(t, full.PreparedDatagram, x.now)
		if full.Path != next || full.Size != 1200 || len(full.challenge) != 8 {
			t.Fatal("expected expanded retry", full)
		}
		if !pending {
			appSent(t, target, full.Size)
		}
		x.echo(short.challenge, old)
		x.echo(full.challenge, old)
		if pending {
			appSent(t, target, full.Size)
		}
		x.now = x.now.Add(5 * time.Second)
		if err := x.flight.QueueDatagram([]byte("after both returns")); err != nil {
			t.Fatal(err)
		}
		if p := x.outbound(); p.Path != next || !p.ordinary {
			t.Fatal("short return displaced an expanded challenge", pending, p)
		}
	}
}

func TestEndpointPortSameCIDAfterWaitingForSpare(t *testing.T) {
	x := routedCIDRole(t, zqic.ServerRole, 2)
	x.issue("bb", 1, 1, nil)
	x.sent(x.outbound())
	old, next := endpointPath(), portPath(4000)
	x.ingress(next, x.packet("bb", 1), x.ref)
	prior := x.outbound()
	if prior.Path != old {
		t.Fatal("new address used a reserved CID", prior)
	}
	x.sent(prior)
	x.ingress(next, x.packet("aa", 1), x.ref)
	if p := x.outbound(); p.Path != next || p.dcid != "pp" || len(p.challenge) != 8 {
		t.Fatal("same-CID input did not release the wait for a spare", p)
	}
}

func TestEndpointPortEvictionWithPublishedChallenge(t *testing.T) {
	x := routedCIDRole(t, zqic.ServerRole, 2)
	old, b, c, d := endpointPath(), portPath(4000), portPath(4001), portPath(4002)
	x.ingress(b, x.packet("aa", append([]byte{byte(zqic.FramePathChallenge)}, []byte("reserved")...)...), x.ref)
	out := x.outbound()
	target := appPublish(t, out.PreparedDatagram, x.now)
	x.ingress(c, x.packet("aa", 1), x.ref)
	x.ingress(d, x.packet("aa", 0), x.ref) // both other validations still run
	x.ingress(d, x.packet("aa", 1), x.ref)
	retry, err := target.Release(zqic.DatagramUnsent, 0)
	if err != nil || retry.Eligible() || out.Path != b {
		t.Fatal("evicted zero-byte target", out, err)
	}
	if err := retry.Abandon(); err != nil {
		t.Fatal(err)
	}
	x.echo(out.challenge, old)
	out = x.outbound()
	if out.Path != d || out.Size != 32 || len(out.response) != 0 {
		t.Fatal("evicted address affected its replacement", out)
	}
}

func newPortHandoff(t *testing.T, idleMillis uint64) *routedCIDTest {
	t.Helper()
	local := peerPreferredParams(t, "sv", [16]byte{1})
	local.MaxIdleTimeout = idleMillis
	ep, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	return &routedCIDTest{
		t: t, ep: ep, flight: handoffServer(t, local), now: time.Unix(100, 0),
		peer: appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys,
	}
}

func TestEndpointPortCIDAcrossHandoff(t *testing.T) {
	old, next := endpointPath(), portPath(4000)
	for cut, when := range []string{"before input", "before delayed packet", "after input"} {
		for _, tc := range []struct {
			delayed, latest, moved string
			want                   zqic.DatagramPath
		}{
			{"sv", "pa", "pa", next},
			{"sv", "pa", "sv", old},
			{"pa", "sv", "sv", next},
			{"pa", "sv", "pa", old},
		} {
			t.Run(when+"/"+tc.latest+" to "+tc.moved, func(t *testing.T) {
				x := newPortHandoff(t, 0)
				delayed := x.packet(tc.delayed, byte(zqic.FramePing))
				moved := x.packet(tc.moved, byte(zqic.FramePing))
				// PADDING has the highest packet number on the original path.
				// The new port carries the highest-numbered non-probing packet.
				original := [][]byte{x.packet(tc.latest, byte(zqic.FramePadding)), delayed}
				var scratch [1200]byte
				for _, packet := range original[:cut] {
					if err := x.flight.OpenPacket(scratch[:], packet, 3, x.now); err != nil {
						t.Fatal(err)
					}
				}
				var err error
				x.ref, err = x.ep.Adopt(old, x.flight)
				if err != nil {
					t.Fatal(err)
				}
				for _, packet := range original[cut:] {
					x.ingress(old, packet, x.ref)
				}
				x.ingress(next, moved, x.ref)
				probe := x.outbound()
				if probe.Path != tc.want || probe.dcid != "cl" || len(probe.challenge) != 8 || probe.ordinary {
					t.Fatalf("first probe on %v to CID %q, want %v to cl", probe.Path.Peer, probe.dcid, tc.want.Peer)
				}
			})
		}
	}
}

func TestEndpointPortHandoffWithHeldInput(t *testing.T) {
	x := newPortHandoff(t, 5000)
	if at, ok := x.flight.NextDeadline(x.now); !ok || !at.Equal(x.now.Add(5*time.Second)) {
		t.Fatal("initial idle deadline", at, ok)
	}
	var buf, scratch [1200]byte
	x.now = x.now.Add(4 * time.Second)
	draft, wire := appPrepare(t, x.flight, buf[:], x.now)
	target := appPublish(t, draft, x.now)

	// This receipt is timely only if the outstanding send succeeds.
	x.now = x.now.Add(2 * time.Second)
	if err := x.flight.OpenPacket(scratch[:], x.packet("pa", byte(zqic.FramePing)), 3, x.now); err != nil {
		t.Fatal(err)
	}
	var err error
	x.ref, err = x.ep.Adopt(endpointPath(), x.flight)
	if err != nil {
		t.Fatal(err)
	}
	appSent(t, target, len(wire))
	next := portPath(4000)
	x.ingress(next, x.packet("pa", byte(zqic.FramePing)), x.ref)
	probe := x.outbound()
	if probe.Path != next || probe.dcid != "cl" || len(probe.challenge) != 8 {
		t.Fatal("probe after the held packet was admitted", probe)
	}
}

func TestEndpointPortAdoptsPendingResponse(t *testing.T) {
	x := &routedCIDTest{t: t, now: time.Unix(100, 0), nextPN: 1}
	x.flight = routedFlight(t, zqic.ServerRole, "aa", "pp", 0, nil)
	x.peer = appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
	ask := append([]byte{byte(zqic.FramePathChallenge)}, []byte("original")...)
	if err := x.flight.Receive(0, ask, x.now); err != nil {
		t.Fatal(err)
	}
	var buf [1200]byte
	prep, wire := appPrepare(t, x.flight, buf[:], x.now)
	target := appPublish(t, prep, x.now)
	var err error
	x.ep, err = zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	old, next := endpointPath(), portPath(4000)
	x.ref, err = x.ep.Adopt(old, x.flight)
	if err != nil {
		t.Fatal(err)
	}
	x.ingress(next, x.packet("aa", 1), x.ref)
	appSent(t, target, len(wire))
	active := x.outbound()
	x.sent(active)
	previous := x.outbound()
	if active.Path != next || previous.Path != old || len(previous.challenge) != 8 || len(previous.response) != 0 {
		t.Fatal("adopted response sent twice or on the wrong path", active, previous)
	}
}

func TestEndpointPortAdoptDuringPacket(t *testing.T) {
	for _, tc := range []struct {
		name string
		wait bool
	}{
		{"during callback", false},
		{"suffix waits for send", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ep, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 2})
			if err != nil {
				t.Fatal(err)
			}
			h := new(firstDatagramHandler)
			x := &routedCIDTest{t: t, ep: ep, now: time.Unix(100, 0)}
			x.peer = appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
			x.flight = routedFlight(t, zqic.ServerRole, "aa", "pp", 0, h)
			old, next := endpointPath(), portPath(4000)
			h.onFirst = func() {
				x.ref, err = ep.Adopt(old, x.flight)
				if err != nil {
					t.Fatal(err)
				}
			}
			body := append([]byte{byte(zqic.FramePathChallenge)}, "before!!"...)
			body = append(body, byte(zqic.FrameDatagramLen), 1, 'x')
			var target zqic.DatagramAttempt
			var sent int
			if tc.wait {
				var buf [1200]byte
				draft, wire := appPrepare(t, x.flight, buf[:], x.now)
				target, sent = appPublish(t, draft, x.now), len(wire)
				body = append(body, byte(zqic.FrameACK), 0, 0, 0, 0)
			}
			body = append(body, byte(zqic.FramePathChallenge))
			body = append(body, "after!!!"...)
			body = append(body, byte(zqic.FrameDatagramLen), 1, 'y')
			var scratch [1200]byte
			if err := x.flight.OpenPacket(scratch[:], x.packet("aa", body...), 3, x.now); err != nil {
				t.Fatal(err)
			}
			if tc.wait {
				if string(h.datagramData) != "x" {
					t.Fatalf("delivered %q before the send result", h.datagramData)
				}
				appSent(t, target, sent)
			}
			if string(h.datagramData) != "xy" {
				t.Fatalf("delivered %q, want xy", h.datagramData)
			}
			x.ingress(next, x.packet("aa", byte(zqic.FramePing)), x.ref)
			for _, token := range []string{"before!!", "after!!!"} {
				response := x.outbound()
				if response.Path != old || string(response.response) != token || response.Size != 1200 {
					t.Fatalf("response to %q went to %v with %q in %d bytes", token, response.Path.Peer, response.response, response.Size)
				}
				x.sent(response)
				x.now = x.now.Add(time.Millisecond) // allow pacing after the ACK
			}
			probe := x.outbound()
			if probe.Path != next || len(probe.challenge) != 8 || len(probe.response) != 0 {
				t.Fatalf("next port %v, challenge %x, response %x", probe.Path.Peer, probe.challenge, probe.response)
			}
			x.sent(probe)
		})
	}
}

func TestEndpointPortChallengeOnPassivePathExpires(t *testing.T) {
	x := routedCIDRole(t, zqic.ServerRole, 2)
	old, next := endpointPath(), portPath(4000)
	body := make([]byte, 400)
	body[0] = byte(zqic.FramePathChallenge)
	copy(body[1:9], "eligible")
	x.ingress(next, x.packet("aa", body...), x.ref)
	first := x.outbound()
	x.sent(first)
	x.echo(first.challenge, old)
	if first.Path != next || !bytes.Equal(first.response, []byte("eligible")) || first.ordinary || first.Size != 1200 {
		t.Fatal("passive response", first)
	}
	x.now = x.now.Add(5 * time.Second)
	x.ingress(next, x.packet("aa", 1), x.ref)
	first = x.outbound()
	if first.Path != next || first.Size != 32 || len(first.challenge) != 8 || first.ordinary {
		t.Fatal("old passive proof continued to fund a new migration", first)
	}
}

func TestEndpointPortUnchangedIngressAllocs(t *testing.T) {
	x := routedCIDRole(t, zqic.ServerRole, 2)
	p := portPath(4000)
	x.ingress(p, x.packet("aa", 1), x.ref)
	short := x.outbound()
	x.sent(short)
	x.echo(short.challenge, endpointPath())
	full := x.outbound()
	x.sent(full)
	x.echo(full.challenge, endpointPath())
	var buf, scratch [1200]byte
	allocs := testing.AllocsPerRun(1000, func() {
		buf[0], buf[1], buf[2], buf[7] = 0x43, 'a', 'a', 1
		wire, err := x.peer.Seal(buf[:8], 3, x.nextPN)
		if err != nil {
			t.Fatal(err)
		}
		x.nextPN++
		if ref, err := x.ep.OpenPacket(scratch[:], wire, p, x.now); ref != x.ref || err != nil {
			t.Fatal(ref, err)
		}
	})
	if allocs != 0 {
		t.Fatal("seal and receive on the validated port", allocs)
	}
}
