// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"errors"
	"net/netip"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func routedFlight(t *testing.T, role zqic.Role, localID, peerID string, idle uint64, h zqic.Handler) *zqic.ApplicationFlight {
	t.Helper()
	local, peer := appParams(), appParams()
	local.InitialSourceCID, peer.InitialSourceCID = []byte(localID), []byte(peerID)
	local.MaxIdleTimeout = idle
	cfg := appConfig(t, role, local, peer, h)
	cfg.PeerCID, _ = zqic.NewConnID(peer.InitialSourceCID)
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func endpointPath() zqic.DatagramPath {
	return zqic.DatagramPath{Local: netip.MustParseAddrPort("127.0.0.1:3000"), Peer: netip.MustParseAddrPort("127.0.0.1:3001"), Interface: 1}
}

func TestEndpointRoutingAndReuse(t *testing.T) {
	ep, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 2, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	path, now := endpointPath(), time.Unix(100, 0)
	a := routedFlight(t, zqic.ClientRole, "aa", "xx", 0, nil)
	h := new(testHandler)
	b := routedFlight(t, zqic.ClientRole, "bb", "yy", 0, h)
	c := routedFlight(t, zqic.ClientRole, "cc", "zz", 0, nil)
	ra, err := ep.Adopt(path, a)
	if err != nil {
		t.Fatal(err)
	}
	rb, err := ep.Adopt(path, b)
	if err != nil || rb == ra {
		t.Fatal("sibling", err)
	}
	if _, err := ep.Adopt(path, c); err != iox.ErrWouldBlock {
		t.Fatal("full admission", err)
	}
	for _, f := range []*zqic.ApplicationFlight{a, b, c} {
		if err := f.QueueDatagram([]byte("out")); err != nil {
			t.Fatal(err)
		}
	}
	var draft, scratch [1200]byte
	first, err := ep.Prepare(draft[:], now)
	if err != nil || first.Conn != ra || first.Path != path || first.Size == 0 {
		t.Fatal("first turn", first, err)
	}
	target := appPublish(t, first.PreparedDatagram, now)
	cause := errors.New("host removed route")
	if err := ra.Abort(cause); err != nil {
		t.Fatal(err)
	}
	rc, err := ep.Adopt(path, c)
	if err != nil || rc == ra || ra.Abort(cause) != zqic.ErrInvalidTransition {
		t.Fatal("reused slot", rc, err)
	}
	if _, live := ra.Flight(); live || a.Err() != cause {
		t.Fatal("old reference was live")
	}
	if _, err := target.Release(zqic.DatagramSent, first.Size); err != cause || c.BytesInFlight() != 0 {
		t.Fatal("late released target", err, c.BytesInFlight())
	}
	for _, ref := range []zqic.ConnRef{rb, rc} {
		out, err := ep.Prepare(draft[:], now)
		if err != nil || out.Conn != ref {
			t.Fatal("fair turn", out.Conn, ref, err)
		}
		appSent(t, appPublish(t, out.PreparedDatagram, now), out.Size)
	}
	remote := routedFlight(t, zqic.ServerRole, "yy", "bb", 0, nil)
	if err := remote.QueueDatagram([]byte("in")); err != nil {
		t.Fatal(err)
	}
	p, wire := appPrepare(t, remote, draft[:], now)
	appSent(t, appPublish(t, p, now), len(wire))
	for _, wrong := range []zqic.DatagramPath{
		{}, {Local: path.Local, Peer: path.Peer}, {Local: path.Peer, Peer: path.Local, Interface: 1},
	} {
		if ref, err := ep.OpenPacket(scratch[:], wire, wrong, now); err != nil || ref != (zqic.ConnRef{}) {
			t.Fatal("accepted another path", wrong, err)
		}
	}
	if ref, err := ep.OpenPacket(nil, wire, path, now); ref != rb || err != zqic.ErrPacketTruncated {
		t.Fatal("short caller scratch", ref, err)
	}
	wire[len(wire)-1] ^= 1
	if ref, err := ep.OpenPacket(scratch[:], wire, path, now); err != nil || ref != (zqic.ConnRef{}) {
		t.Fatal("failed authentication addressed the application", ref, err)
	}
	wire[len(wire)-1] ^= 1
	wire[1], wire[2] = 'a', 'a'
	if ref, err := ep.OpenPacket(scratch[:], wire, path, now); err != nil || ref != (zqic.ConnRef{}) {
		t.Fatal("retired destination", ref, err)
	}
	wire[1], wire[2] = 'b', 'b'
	if ref, err := ep.OpenPacket(scratch[:], wire, path, now); err != nil || ref != rb || string(h.datagramData) != "in" {
		t.Fatal("live destination", ref, err, h.datagramData)
	}
}

func TestEndpointSkippedInput(t *testing.T) {
	t.Run("waiting for send result", func(t *testing.T) {
		x := newRoutedCIDTest(t, 2)
		if err := x.flight.QueueDatagram(nil); err != nil {
			t.Fatal(err)
		}
		var draft, scratch [1200]byte
		out, err := x.ep.Prepare(draft[:], x.now)
		if err != nil {
			t.Fatal(err)
		}
		attempt := appPublish(t, out.PreparedDatagram, x.now)
		x.open("aa", x.ref, nil, handshakeACK(0, 0)...)
		wire := x.packet("aa", byte(zqic.FrameDatagramLen), 1, 'x')
		path := endpointPath()
		if ref, err := x.ep.OpenPacket(scratch[:], wire, path, x.now); ref != (zqic.ConnRef{}) || err != nil {
			t.Errorf("input while ACK is pending returned %v, %v", ref, err)
		}
		if err := x.flight.OpenPacket(scratch[:], wire, 3, x.now); err != nil || len(x.handler.datagramData) != 0 {
			t.Fatal("direct flight input while ACK is pending", err, x.handler.datagramData)
		}
		appSent(t, attempt, out.Size)
		if n := x.flight.BytesInFlight(); n != 0 {
			t.Fatal("pending ACK did not settle", n)
		}
		for range 2 {
			ref, err := x.ep.OpenPacket(scratch[:], wire, path, x.now)
			if ref != x.ref || err != nil || string(x.handler.datagramData) != "x" {
				t.Fatal("repeated input after settlement", ref, err, x.handler.datagramData)
			}
		}
	})
	t.Run("draining and retired", func(t *testing.T) {
		x := newRoutedCIDTest(t, 2)
		x.open("aa", x.ref, nil, byte(zqic.FrameApplicationClose), 0, 0)
		until, ok := x.flight.NextDeadline(x.now)
		if !ok || x.flight.State() != zqic.ConnDraining {
			t.Fatal("missing draining deadline", until, x.flight.State())
		}
		x.open("aa", zqic.ConnRef{}, nil, byte(zqic.FramePing))
		x.now = until
		x.open("aa", zqic.ConnRef{}, nil, byte(zqic.FramePing))
		if x.flight.State() != zqic.ConnClosed {
			t.Fatal("flight did not retire", x.flight.State())
		}
	})
}

func TestEndpointAdmissionAndDeadline(t *testing.T) {
	for _, cfg := range []zqic.EndpointConfig{{}, {Capacity: 1}, {Capacity: 1, LocalCIDLength: 21}} {
		if _, err := zqic.NewEndpoint(cfg); err != zqic.ErrTransportParam {
			t.Fatal(cfg, err)
		}
	}
	ep, _ := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 2, LocalCIDLength: 2})
	a := routedFlight(t, zqic.ClientRole, "aa", "xx", 5000, nil)
	dup := routedFlight(t, zqic.ServerRole, "aa", "zz", 0, nil)
	short := routedFlight(t, zqic.ClientRole, "a", "x", 0, nil)
	path := endpointPath()
	if _, err := ep.Adopt(zqic.DatagramPath{}, a); err != zqic.ErrDatagramPath {
		t.Fatal("path", err)
	}
	if _, err := ep.Adopt(path, short); err != zqic.ErrTransportParam {
		t.Fatal("CID policy", err)
	}
	ref, err := ep.Adopt(path, a)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []*zqic.ApplicationFlight{nil, a, dup} {
		if _, err := ep.Adopt(path, f); err != zqic.ErrInvalidTransition {
			t.Fatal("conflicting admission", err)
		}
	}
	if ref.Abort(nil) != zqic.ErrInvalidTransition {
		t.Fatal("missing cause")
	}
	now := time.Time{}
	if err := a.Receive(0, []byte{byte(zqic.FramePing)}, now); err != nil {
		t.Fatal(err)
	}
	ackAt, _ := ep.Service(now, true)
	idleAt, ok := ep.Service(ackAt, false)
	if !ok || !idleAt.Equal(now.Add(5*time.Second)) || !ackAt.Before(idleAt) {
		t.Fatal("storage wait repeated due ACK", ackAt, idleAt)
	}
	if ref2, err := ep.OpenPacket(nil, nil, path, now); err != nil || ref2 != (zqic.ConnRef{}) {
		t.Fatal("empty input")
	}
	if at, armed := ep.Service(idleAt, false); armed || !at.IsZero() || a.Err() != zqic.ErrIdleTimeout {
		t.Fatal("terminal route", at, armed, a.Err())
	}
	if _, ok := ref.Flight(); ok {
		t.Fatal("expired route has a live reference")
	}
	if _, err := ep.Prepare(nil, idleAt); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
}

func TestEndpointTurnAcrossVacantSlots(t *testing.T) {
	const capacity = 130
	ep, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: capacity, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	path, now := endpointPath(), time.Unix(100, 0)
	var refs [capacity]zqic.ConnRef
	adopt := func(id string) zqic.ConnRef {
		t.Helper()
		ref, err := ep.Adopt(path, routedFlight(t, zqic.ClientRole, id, "xx", 0, nil))
		if err != nil {
			t.Fatal(err)
		}
		return ref
	}
	queue := func(ref zqic.ConnRef) {
		t.Helper()
		f, live := ref.Flight()
		if !live || f.QueueDatagram(nil) != nil {
			t.Fatal("could not queue a send on a live connection")
		}
	}
	var buf [1200]byte
	send := func(want zqic.ConnRef) {
		t.Helper()
		out, err := ep.Prepare(buf[:], now)
		if err != nil || out.Conn != want {
			t.Fatal("wrong round-robin turn", out.Conn, want, err)
		}
		appSent(t, appPublish(t, out.PreparedDatagram, now), out.Size)
	}
	for i := range refs {
		refs[i] = adopt(string([]byte{0, byte(i)}))
	}
	queue(refs[63])
	send(refs[63]) // the next physical slot is 64
	cause := errors.New("retired by owner")
	for _, ref := range refs[64:129] {
		if err := ref.Abort(cause); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ep.Prepare(buf[:], now); err != iox.ErrWouldBlock {
		t.Fatal("idle turn", err)
	}
	fresh := adopt("ab")
	if _, live := refs[64].Flight(); live || fresh == refs[64] {
		t.Fatal("readmission revived an old reference")
	}
	queue(refs[0])
	queue(refs[129])
	queue(fresh)
	send(fresh)
	send(refs[129])
	send(refs[0])
}

func TestEndpointMembershipDuringCloseCallback(t *testing.T) {
	for _, operation := range []string{"Prepare", "Service"} {
		t.Run(operation, func(t *testing.T) {
			path, now := endpointPath(), time.Unix(100, 0)
			ep, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 128, LocalCIDLength: 2})
			if err != nil {
				t.Fatal(err)
			}
			var old, sibling, first, second zqic.ConnRef
			adopt := func(f *zqic.ApplicationFlight) zqic.ConnRef {
				t.Helper()
				ref, err := ep.Adopt(path, f)
				if err != nil {
					t.Fatal(err)
				}
				return ref
			}
			a := routedFlight(t, zqic.ClientRole, "cc", "xx", 5000, nil)
			b := routedFlight(t, zqic.ClientRole, "dd", "xx", 10000, nil)
			closed := 0
			observer := &closeObserver{notify: func(zqic.ConnState, uint64, []byte) {
				closed++
				if err := old.Abort(zqic.ErrIdleTimeout); err != nil {
					t.Fatal(err)
				}
				if err := sibling.Abort(zqic.ErrIdleTimeout); err != nil {
					t.Fatal(err)
				}
				first, second = adopt(a), adopt(b)
				if err := a.QueueDatagram(nil); err != nil {
					t.Fatal(err)
				}
				if err := b.QueueDatagram(nil); err != nil {
					t.Fatal(err)
				}
			}}
			old = adopt(routedFlight(t, zqic.ClientRole, "aa", "xx", 5000, observer))
			sibling = adopt(routedFlight(t, zqic.ClientRole, "bb", "xx", 0, nil))
			at, ok := ep.Service(now, true)
			if !ok || !at.Equal(now.Add(5*time.Second)) {
				t.Fatal("first idle deadline", at, ok)
			}
			if operation == "Prepare" {
				var buf [1200]byte
				out, err := ep.Prepare(buf[:], at)
				if err != nil || out.Conn != second {
					t.Fatal("replacement ahead of the cursor", out.Conn, second, err)
				}
				appSent(t, appPublish(t, out.PreparedDatagram, at), out.Size)
				out, err = ep.Prepare(buf[:], at)
				if err != nil || out.Conn != first {
					t.Fatal("replacement behind the cursor", out.Conn, first, err)
				}
				appSent(t, appPublish(t, out.PreparedDatagram, at), out.Size)
			} else {
				due, ok := ep.Service(at, true)
				if !ok || !due.Equal(at.Add(5*time.Second)) {
					t.Fatal("earliest deadline after both admissions", due, ok)
				}
			}
			if closed != 1 || old == first || sibling == second {
				t.Fatal("connection incarnation or close count", closed)
			}
		})
	}
}

func TestEndpointDeadlineAfterServiceCallback(t *testing.T) {
	for _, action := range []string{"arm", "remove", "fail send"} {
		t.Run(action, func(t *testing.T) {
			ep, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 2, LocalCIDLength: 2})
			if err != nil {
				t.Fatal(err)
			}
			start := time.Unix(100, 0)
			now := start.Add(5 * time.Second)
			var idle uint64
			if action != "arm" {
				idle = 20000
			}
			earlier := routedFlight(t, zqic.ClientRole, "aa", "xx", idle, nil)
			ref, err := ep.Adopt(endpointPath(), earlier)
			if err != nil {
				t.Fatal(err)
			}
			var target zqic.DatagramAttempt
			if action == "fail send" {
				var buf [1200]byte
				if err := earlier.QueueDatagram(nil); err != nil {
					t.Fatal(err)
				}
				p, _ := appPrepare(t, earlier, buf[:], start)
				target = appPublish(t, p, start)
			}
			observer := &closeObserver{notify: func(zqic.ConnState, uint64, []byte) {
				switch action {
				case "arm":
					if err := earlier.Receive(0, []byte{byte(zqic.FramePing)}, now); err != nil {
						t.Fatal(err)
					}
				case "remove":
					if err := ref.Abort(zqic.ErrIdleTimeout); err != nil {
						t.Fatal(err)
					}
				case "fail send":
					if _, err := target.Release(zqic.DatagramIndeterminate, 0); err == nil {
						t.Fatal("indeterminate send kept the flight live")
					}
				}
			}}
			if _, err := ep.Adopt(endpointPath(), routedFlight(t, zqic.ClientRole, "bb", "xx", 5000, observer)); err != nil {
				t.Fatal(err)
			}
			if at, armed := ep.Service(start, true); !armed || !at.Equal(now) {
				t.Fatal("first expiry", at, armed)
			}
			at, armed := ep.Service(now, true)
			if action != "arm" {
				if _, live := ref.Flight(); live || armed || !at.IsZero() {
					t.Fatal("retired connection kept its route or alarm", live, at, armed)
				}
				return
			}
			want, ok := earlier.NextDeadline(now)
			if !ok || !armed || !at.Equal(want) {
				t.Fatal("missing ACK alarm on the surviving connection", at, armed, want, ok)
			}
		})
	}
}
