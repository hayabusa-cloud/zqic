// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"net/netip"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func TestStatelessResetAfterHandoff(t *testing.T) {
	local, peer := appParams(), appParams()
	local.InitialSourceCID, peer.InitialSourceCID = []byte("aa"), []byte("bb")
	peer.HasStatelessResetToken, peer.StatelessResetToken = true, [16]byte{0x31, 0x53}
	wire := append([]byte{0x40, '?', '?', 1, 2, 3, 4, 5}, peer.StatelessResetToken[:]...)
	var scratch [1200]byte
	for _, registered := range []bool{false, true} {
		for _, used := range []bool{false, true} {
			cfg := appConfig(t, zqic.ClientRole, local, peer, nil)
			cfg.PeerCID, _ = zqic.NewConnID(peer.InitialSourceCID)
			cfg.PeerCIDUsed = used
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if registered {
				e, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 2})
				if err != nil {
					t.Fatal(err)
				}
				if _, err = e.Adopt(endpointPath(), f); err != nil {
					t.Fatal(err)
				}
			}
			short := wire[len(wire)-20:]
			if err := f.OpenPacket(scratch[:], short, 3, time.Unix(100, 0)); err == zqic.ErrStatelessReset || f.State() != zqic.ConnEstablished {
				t.Fatal("accepted a 20-byte datagram as a stateless reset", err)
			}
			err = f.OpenPacket(scratch[:], wire, 3, time.Unix(100, 0))
			if (err == zqic.ErrStatelessReset) != used || (f.State() == zqic.ConnDraining) != used {
				t.Fatalf("registered %v, prior send %v: state %v, error %v", registered, used, f.State(), err)
			}
		}
	}
}

func TestEndpointStatelessReset(t *testing.T) {
	token := [16]byte{0x18, 0x42}
	for _, outcome := range []string{"sent", "pending full", "pending zero", "retired"} {
		t.Run(outcome, func(t *testing.T) {
			params := peerPreferredParams(t, "sv", token)
			x := routedPeer(t, zqic.ClientRole, params)
			path := endpointPath()
			wire := append([]byte{0x40, '?', '?', 0, 0, 0, 0, 0}, token[:]...)
			var scratch [1200]byte
			check := func(from zqic.DatagramPath, want error) {
				t.Helper()
				ref, err := x.ep.OpenPacket(scratch[:], wire, from, x.now)
				if err != want || (want != nil) != (ref == x.ref) {
					t.Fatalf("reset on %v: reference %v, error %v", from.Peer, ref, err)
				}
			}
			cid, _ := params.PreferredAddressCID()
			if err := x.flight.SetPeerCID(cid); err != nil {
				t.Fatal(err)
			}
			check(path, nil)
			if err := x.flight.QueueDatagram([]byte("data")); err != nil {
				t.Fatal(err)
			}
			out, err := x.ep.Prepare(scratch[:], x.now)
			if err != nil {
				t.Fatal(err)
			}
			check(path, nil)
			attempt, err := out.Published(x.now)
			if err != nil {
				t.Fatal(err)
			}
			if outcome == "pending full" || outcome == "pending zero" {
				check(path, nil)
				if x.flight.State() != zqic.ConnEstablished {
					t.Fatal("unresolved send changed connection state")
				}
			}
			if outcome == "pending zero" {
				retry, err := attempt.Release(zqic.DatagramUnsent, 0)
				if err != nil || !retry.Eligible() {
					t.Fatal("zero-byte send", retry, err)
				}
				check(path, nil)
				if err := retry.Abandon(); err != nil || x.flight.State() != zqic.ConnEstablished {
					t.Fatal(err, x.flight.State())
				}
				return
			}
			if _, err := attempt.Release(zqic.DatagramSent, out.Size); err != nil && err != zqic.ErrStatelessReset {
				t.Fatal(err)
			}
			if outcome == "retired" {
				next := append([]byte{byte(zqic.FrameNewConnectionID), 2, 2, 2, 'q', 'q'}, make([]byte, 16)...)
				x.open("aa", x.ref, nil, next...)
				check(path, nil)
				if x.flight.State() != zqic.ConnEstablished {
					t.Fatal("retired token matched")
				}
				return
			}
			if outcome == "sent" {
				other := path
				other.Peer = netip.AddrPortFrom(path.Peer.Addr(), path.Peer.Port()+1)
				check(other, nil)
				check(path, zqic.ErrStatelessReset)
			}
			if x.flight.Err() != zqic.ErrStatelessReset || x.flight.CloseCause() != zqic.ErrStatelessReset || x.flight.State() != zqic.ConnDraining || !x.handler.connClosed {
				t.Fatal("reset disposition", x.flight.Err(), x.flight.CloseCause(), x.flight.State())
			}
			if _, err := x.ep.Prepare(scratch[:], x.now); !iox.IsWouldBlock(err) {
				t.Fatal("draining produced output", err)
			}
			at, ok := x.ep.Service(x.now, true)
			if !ok {
				t.Fatal("missing draining deadline")
			}
			x.ep.Service(at, true)
			if _, live := x.ref.Flight(); live {
				t.Fatal("drained connection still routed")
			}
		})
	}
}

func resetFlight(t *testing.T, id string, token [16]byte, at time.Time, idleMillis uint64) *zqic.ApplicationFlight {
	t.Helper()
	local, peer := appParams(), appParams()
	local.InitialSourceCID, peer.InitialSourceCID = []byte(id), []byte("peer-"+id)
	local.MaxIdleTimeout = idleMillis
	peer.HasStatelessResetToken, peer.StatelessResetToken = true, token
	cfg := appConfig(t, zqic.ClientRole, local, peer, nil)
	cfg.PeerCID, _ = zqic.NewConnID(peer.InitialSourceCID)
	cfg.PeerCIDUsed, cfg.EstablishedAt = true, at
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func resetPacket(prefixID string, token [16]byte) []byte {
	var wire [32]byte
	wire[0] = 0x40
	copy(wire[1:], prefixID)
	copy(wire[len(wire)-len(token):], token[:])
	return wire[:]
}

func TestEndpointStatelessResetSharedPeer(t *testing.T) {
	for _, tc := range []struct {
		name          string
		expire, match bool
	}{
		{"draining", false, true},
		{"idle deadline with reset", true, true},
		{"idle deadline without reset", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at, path := time.Unix(100, 0), endpointPath()
			aToken, bToken := [16]byte{1}, [16]byte{2}
			a := resetFlight(t, "aa", aToken, at, 6000)
			b := resetFlight(t, "bb", bToken, at, 0)
			e, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 2, LocalCIDLength: 2})
			if err != nil {
				t.Fatal(err)
			}
			ra, err := e.Adopt(path, a)
			if err != nil {
				t.Fatal(err)
			}
			rb, err := e.Adopt(path, b)
			if err != nil {
				t.Fatal(err)
			}
			check := func(dst []byte, id string, token [16]byte, want zqic.ConnRef, cause error) {
				t.Helper()
				got, err := e.OpenPacket(dst, resetPacket(id, token), path, at)
				if got != want || err != cause {
					t.Fatalf("prefix %q, token %x: got (%v, %v), want (%v, %v)", id, token, got, err, want, cause)
				}
			}
			var scratch [1200]byte
			check(nil, "aa", bToken, ra, zqic.ErrPacketTruncated)
			if tc.expire {
				deadline, ok := a.NextDeadline(at)
				if !ok {
					t.Fatal("missing idle deadline")
				}
				at = deadline
			} else {
				check(scratch[:], "xx", aToken, ra, zqic.ErrStatelessReset)
			}
			if tc.match {
				check(scratch[:], "aa", bToken, rb, zqic.ErrStatelessReset)
				if b.State() != zqic.ConnDraining || b.Err() != zqic.ErrStatelessReset {
					t.Fatal("second connection", b.State(), b.Err())
				}
				check(nil, "aa", bToken, zqic.ConnRef{}, nil)
			} else {
				check(scratch[:], "aa", [16]byte{}, ra, zqic.ErrIdleTimeout)
				if b.State() != zqic.ConnEstablished {
					t.Fatal("second connection", b.State())
				}
			}
			if tc.expire && (a.State() != zqic.ConnClosed || a.Err() != zqic.ErrIdleTimeout) {
				t.Fatal("idle connection", a.State(), a.Err())
			}
			check(scratch[:], "aa", [16]byte{}, zqic.ConnRef{}, nil)
		})
	}
}

func TestEndpointResetPeerRetirement(t *testing.T) {
	at, path := time.Unix(100, 0), endpointPath()
	ep, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 5, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	// Equal tokens make the order of the surviving candidates observable.
	token := [16]byte{1}
	adopt := func(id string, timeout uint64) zqic.ConnRef {
		t.Helper()
		r, err := ep.Adopt(path, resetFlight(t, id, token, at, timeout))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	adopt("aa", 7000)
	b := adopt("bb", 0)
	adopt("cc", 5000)
	d := adopt("dd", 0)
	adopt("ee", 6000)
	var scratch [1200]byte
	if _, err := ep.Prepare(scratch[:], at); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	at = at.Add(7 * time.Second)
	if _, armed := ep.Service(at, true); armed {
		t.Fatal("retired clock still armed")
	}
	// Reusing the first physical slot appends a new candidate after d.
	f := adopt("ff", 0)
	for _, want := range []zqic.ConnRef{b, d, f} {
		got, err := ep.OpenPacket(scratch[:], resetPacket("xx", token), path, at)
		if err != zqic.ErrStatelessReset || got != want {
			t.Fatalf("matched %v, %v, want %v", got, err, want)
		}
		if err := want.Abort(zqic.ErrStatelessReset); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := ep.OpenPacket(scratch[:], resetPacket("xx", token), path, at); err != nil || got != (zqic.ConnRef{}) {
		t.Fatal("retired peer", got, err)
	}
}

func TestEndpointAuthenticatedPacketBeforeReset(t *testing.T) {
	for _, tc := range []struct {
		name  string
		frame byte
		want  error
	}{
		{"ping", byte(zqic.FramePing), nil},
		{"incomplete ACK", byte(zqic.FrameACK), zqic.TransportCloseError{Code: zqic.FrameEncodingError}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := newRoutedCIDTest(t, 2)
			wire := x.packet("aa", tc.frame)
			// Give the other connection this packet's exact authentication tag as its token.
			token := [16]byte(wire[len(wire)-16:])
			b := resetFlight(t, "bb", token, x.now, 0)
			if _, err := x.ep.Adopt(endpointPath(), b); err != nil {
				t.Fatal(err)
			}
			var scratch [1200]byte
			if ref, err := x.ep.OpenPacket(scratch[:], wire, endpointPath(), x.now); ref != x.ref || err != tc.want || b.State() != zqic.ConnEstablished {
				t.Fatal("authenticated packet", ref, err, b.State())
			}
		})
	}
}

func TestStatelessResetWithOutstandingHandshakeSend(t *testing.T) {
	for _, tc := range []struct {
		name    string
		outcome zqic.DatagramOutcome
		written int // -1 means the complete datagram
		reuse   bool
	}{
		{"full", zqic.DatagramSent, -1, false},
		{"unsent", zqic.DatagramUnsent, 0, false},
		{"short", zqic.DatagramSent, 1, false},
		{"indeterminate", zqic.DatagramIndeterminate, 0, false},
		{"short after slot reuse", zqic.DatagramSent, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(100, 0)
			c, _ := handshakePeers(t, 64)
			var buf [1200]byte
			writeHandshake(t, c.f, zqic.PNSpaceInitial, "hello")
			first, wire := prepareHandshake(t, c.f, buf[:], now)
			sentHandshake(t, publishHandshake(t, first, now), len(wire))
			now = now.Add(100 * time.Millisecond)
			writeHandshake(t, c.f, zqic.PNSpaceHandshake, "finished")
			pending, wire := prepareHandshake(t, c.f, buf[:], now)
			attempt := publishHandshake(t, pending, now)

			peer := appParams()
			peer.InitialSourceCID = []byte("server01")
			peer.HasStatelessResetToken, peer.StatelessResetToken = true, [16]byte{3}
			handler := &closeObserver{}
			cfg := appConfig(t, zqic.ClientRole, appParams(), peer, handler)
			cfg.Handshake = c.f
			cfg.PeerCID, _ = zqic.NewConnID(peer.InitialSourceCID)
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			handler.notify = func(state zqic.ConnState, _ uint64, _ []byte) {
				calls++
				if state != zqic.ConnDraining || f.CloseCause() != zqic.ErrStatelessReset {
					t.Fatal("reset callback", state, f.CloseCause())
				}
				if n, err := c.f.WriteCrypto(zqic.PNSpaceHandshake, []byte("more")); n != 0 || err != zqic.ErrStatelessReset {
					t.Fatal("Handshake write during reset callback", n, err)
				}
			}
			ep, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 8})
			if err != nil {
				t.Fatal(err)
			}
			path := endpointPath()
			ref, err := ep.Adopt(path, f)
			if err != nil {
				t.Fatal(err)
			}
			var scratch [1200]byte
			if got, err := ep.OpenPacket(scratch[:], resetPacket("unknown", peer.StatelessResetToken), path, now); got != ref || err != zqic.ErrStatelessReset {
				t.Fatal("reset after handoff", got, err)
			}
			until, ok := f.NextDeadline(now)
			if calls != 1 || !ok || f.State() != zqic.ConnDraining {
				t.Fatal("reset notification and draining period", calls, f.State(), until)
			}
			var replacement zqic.ConnRef
			if tc.reuse {
				ep.Service(until, true)
				next := routedFlight(t, zqic.ClientRole, "client01", "server02", 0, nil)
				replacement, err = ep.Adopt(path, next)
				if err != nil || replacement == ref {
					t.Fatal("slot reuse", err)
				}
				if err := next.QueueDatagram([]byte("new")); err != nil {
					t.Fatal(err)
				}
			}
			n := tc.written
			if n < 0 {
				n = len(wire)
			}
			if retry, err := attempt.Release(tc.outcome, n); retry != (zqic.PreparedDatagram{}) || err != zqic.ErrStatelessReset || f.Err() != err {
				t.Fatalf("late completion returned %v, %v, flight cause %v", retry, err, f.Err())
			}
			if _, err := attempt.Release(tc.outcome, n); err != zqic.ErrInvalidTransition {
				t.Fatal("duplicate completion", err)
			}
			if tc.reuse {
				out, err := ep.Prepare(buf[:], until)
				if err != nil || out.Conn != replacement || f.State() != zqic.ConnClosed {
					t.Fatal("replacement send", out.Conn, err, f.State())
				}
				appSent(t, appPublish(t, out.PreparedDatagram, until), out.Size)
			} else if at, ok := ep.Service(now, true); !ok || !at.Equal(until) || f.State() != zqic.ConnDraining || f.BytesInFlight() != 0 {
				t.Fatal("draining after release", f.State(), at, f.BytesInFlight())
			}
		})
	}
}
