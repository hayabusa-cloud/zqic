// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package zqic_test

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/sock"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/uring"
	"code.hybscloud.com/zqic"
)

type servicePair struct {
	runtime *urex.Runtime
	ends    [2]*zqic.Service
	flights [2]*zqic.ApplicationFlight
	refs    [2]zqic.ConnRef
}

func serviceRuntimeOptions() urex.RuntimeOptions {
	opts := urex.DefaultRuntimeOptions()
	opts.Options = []func(*uring.Options){func(o *uring.Options) {
		o.Entries = uring.EntriesPico
		o.LockedBufferMem = 1 << 18
	}}
	return opts
}

func newServicePair(t *testing.T, network string, read func(zqic.StreamReader)) *servicePair {
	t.Helper()
	p := new(servicePair)
	for i := range p.ends {
		var err error
		p.ends[i], err = zqic.NewService(zqic.ServiceConfig{
			EndpointConfig: zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 2},
			MaxPacket:      1500, Receives: 1,
			OnError: func(_ zqic.ConnRef, err error) { t.Errorf("service error: %v", err) },
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	rt, err := urex.NewRuntime(urex.Apply(urex.NoopHandler{}, p.ends[0].Middleware(), p.ends[1].Middleware()), serviceRuntimeOptions())
	if err != nil {
		t.Fatal(err)
	}
	p.runtime = rt
	t.Cleanup(func() {
		if err := rt.Shutdown(); err != nil {
			t.Error(err)
		}
	})
	ip := net.IPv4(127, 0, 0, 1)
	if network == "udp6" {
		ip = net.IPv6loopback
	}
	for _, end := range p.ends {
		fd, err := sock.ListenUDP(network, &sock.UDPAddr{IP: ip})
		if err != nil {
			t.Fatal(err)
		}
		if err := end.BindFD(int32(fd.FD().Raw())); err != nil {
			_ = fd.Close()
			t.Fatal(err)
		}
	}
	for i, role := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
		local, peer := appParams(), appParams()
		ids := [2]string{"cl", "sv"}
		local.InitialSourceCID, peer.InitialSourceCID = []byte(ids[i]), []byte(ids[1-i])
		cfg := appConfig(t, role, local, peer, nil)
		cfg.PeerCID, _ = zqic.NewConnID(peer.InitialSourceCID)
		cfg.StreamSendBufferSize = 4
		if i == 1 {
			cfg.OnReadable = read
		}
		p.flights[i], err = zqic.NewApplicationFlight(cfg)
		if err != nil {
			t.Fatal(err)
		}
		path := zqic.DatagramPath{Local: p.ends[i].LocalAddr(), Peer: p.ends[1-i].LocalAddr()}
		if p.refs[i], err = p.ends[i].Adopt(path, p.flights[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := rt.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	return p
}

func (p *servicePair) pollUntil(t *testing.T, done func() bool) {
	t.Helper()
	until := time.Now().Add(4 * time.Second)
	for !done() {
		if time.Now().After(until) {
			t.Fatal("timed out driving QUIC")
		}
		if err := p.runtime.Poll(); err != nil && !iox.IsWouldBlock(err) {
			t.Fatal(err)
		}
	}
}

func (p *servicePair) writer(t *testing.T) zqic.StreamWriter {
	t.Helper()
	stream, err := p.flights[0].OpenUniStream()
	if err != nil {
		t.Fatal(err)
	}
	w, err := p.flights[0].StreamWriter(stream.ID)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestServiceGuardedAppend(t *testing.T) {
	for _, tc := range []struct {
		name, network, want string
		revoke              bool
	}{{"retain", "udp4", "abcdef", false}, {"revoke", "udp6", "abcd", true}} {
		t.Run(tc.name, func(t *testing.T) {
			var received []byte
			grant := true
			var eof bool
			pair := newServicePair(t, tc.network, func(r zqic.StreamReader) {
				a, b, err := r.Peek()
				if err == io.EOF {
					eof = true
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				received = append(received, a...)
				received = append(received, b...)
				if err := r.Consume(len(a) + len(b)); err != nil {
					t.Fatal(err)
				}
				_, _, err = r.Peek()
				eof = err == io.EOF
				if tc.revoke {
					grant = false
				}
			})
			w := pair.writer(t)
			completed := 0
			err := pair.ends[0].Append(w, []byte("abcdef"), func(zqic.StreamWriter) bool { return grant }, func(n int, err error) {
				completed++
				if n != len(tc.want) || tc.revoke && !errors.Is(err, zqic.ErrAppendDenied) || !tc.revoke && err != nil {
					t.Errorf("append: count %d, error %v", n, err)
				}
				if err := w.CloseWrite(); err != nil {
					t.Fatal(err)
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := pair.ends[0].Append(w, nil, nil, func(int, error) { t.Error("duplicate completion") }); err != iox.ErrWouldBlock {
				t.Fatal("overlapping append", err)
			}
			pair.pollUntil(t, func() bool { return completed != 0 && eof })
			if got := string(received); got != tc.want || completed != 1 {
				t.Fatalf("received %q, completions %d", got, completed)
			}
		})
	}
}

func TestServiceAppendAfterACK(t *testing.T) {
	var received []byte
	p := newServicePair(t, "udp4", func(r zqic.StreamReader) {
		a, b, err := r.Peek()
		if err != nil {
			t.Fatal(err)
		}
		received = append(received, a...)
		received = append(received, b...)
		if err := r.Consume(len(a) + len(b)); err != nil {
			t.Fatal(err)
		}
	})
	w := p.writer(t)
	if n, err := w.Write([]byte("abcd")); n != 4 || err != nil || w.Writable() != iox.ErrWouldBlock {
		t.Fatal("fill write window", n, err)
	}
	if err := p.ends[0].Wake(); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return w.Writable() == nil })
	if string(received) != "abcd" {
		t.Fatalf("peer received %q before registration", received)
	}
	// No further capacity notification is needed. The first callback can
	// register another append on this writer after its slot has been vacated.
	var replies []int
	err := p.ends[0].Append(w, []byte("e"), nil, func(n int, err error) {
		if err != nil {
			t.Error(err)
		}
		replies = append(replies, n)
		if err := p.ends[0].Append(w, []byte("f"), nil, func(n int, err error) {
			if err != nil {
				t.Error(err)
			}
			replies = append(replies, n)
		}); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return len(received) >= 6 && len(replies) == 2 })
	if string(received) != "abcdef" || replies[0] != 1 || replies[1] != 1 {
		t.Fatalf("received %q, replies %v", received, replies)
	}
}

func TestServiceCloseWithPendingAppend(t *testing.T) {
	p := newServicePair(t, "udp4", nil)
	w := p.writer(t)
	settled := 0
	if err := p.ends[0].Append(w, []byte("abcdef"), nil, func(n int, err error) {
		settled++
		if n != 4 || !errors.Is(err, urex.ErrClosed) {
			t.Errorf("close settled %d, %v", n, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	// The first owner turn submits the protected prefix. The service must
	// still reap that target when closed before its next turn.
	if err := p.runtime.Poll(); err != nil {
		t.Fatal(err)
	}
	if w.Writable() != iox.ErrWouldBlock || settled != 0 {
		t.Fatal("expected a parked suffix")
	}
	p.ends[0].Close()
	if err := p.ends[0].Wake(); err != urex.ErrClosed {
		t.Fatal("closed wake", err)
	}
	p.pollUntil(t, func() bool { return settled != 0 && p.flights[0].State() == zqic.ConnClosed })
	if err := p.runtime.Shutdown(); err != nil || settled != 1 {
		t.Fatalf("retirement: %v, replies %d", err, settled)
	}
}

func TestServiceAbortWithParkedAppend(t *testing.T) {
	for _, tc := range []struct {
		name         string
		wrappedCause bool
		fromGrant    bool
		allow        bool
		stopService  bool
	}{
		{name: "idle owner"},
		{name: "backpressure cause", wrappedCause: true},
		{name: "grant permits", fromGrant: true, allow: true},
		{name: "grant refuses", fromGrant: true},
		{name: "service stops before reply", stopService: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newServicePair(t, "udp4", nil)
			for _, ref := range p.refs {
				if err := ref.Abort(urex.ErrClosed); err != nil {
					t.Fatal(err)
				}
			}
			local, peer := appParams(), appParams()
			local.InitialSourceCID, peer.InitialSourceCID = []byte("aa"), []byte("bb")
			peer.InitialMaxData = 0
			cfg := appConfig(t, zqic.ClientRole, local, peer, nil)
			cfg.PeerCID, _ = zqic.NewConnID(peer.InitialSourceCID)
			cfg.StreamSendBufferSize = 4
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			s := p.ends[0]
			path := zqic.DatagramPath{Local: s.LocalAddr(), Peer: p.ends[1].LocalAddr()}
			ref, err := s.Adopt(path, f)
			if err != nil {
				t.Fatal(err)
			}
			p.flights[0] = f
			w := p.writer(t)
			cause := errors.New("owner retired the connection")
			if tc.wrappedCause {
				cause = fmt.Errorf("owner retired the connection: %w", iox.ErrWouldBlock)
			}
			armed := false
			grant := func(zqic.StreamWriter) bool {
				if armed {
					if err := ref.Abort(cause); err != nil {
						t.Fatal(err)
					}
					return tc.allow
				}
				return true
			}
			var calls, accepted int
			var outcome error
			if err := s.Append(w, []byte("abcdef"), grant, func(n int, err error) {
				calls++
				accepted, outcome = n, err
			}); err != nil {
				t.Fatal(err)
			}
			p.pollUntil(t, func() bool { return iox.IsWouldBlock(w.Writable()) })
			if _, hasDeadline := f.NextDeadline(time.Now()); hasDeadline || calls != 0 {
				t.Fatal("expected a parked suffix with no deadline")
			}
			if tc.fromGrant {
				armed = true
				err = s.Wake()
			} else {
				err = ref.Abort(cause)
				if err == nil && tc.wrappedCause {
					// Check terminal classification independently of the retirement wake.
					err = s.Wake()
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			want := cause
			if tc.stopService {
				s.Close()
				want = urex.ErrClosed
			}
			if err := p.runtime.Poll(); err != nil && !iox.IsWouldBlock(err) {
				t.Fatal(err)
			}
			if calls != 1 || accepted != 4 || outcome != want {
				t.Fatalf("retirement returned %d, %v in %d callbacks", accepted, outcome, calls)
			}
			if err := p.runtime.Shutdown(); err != nil || calls != 1 {
				t.Fatal("after shutdown", calls, err)
			}
		})
	}
}

func TestServiceHandoffRefusesLiveReservation(t *testing.T) {
	p := newServicePair(t, "udp4", nil)
	local, peer := appParams(), appParams()
	local.InitialSourceCID, peer.InitialSourceCID = []byte("xx"), []byte("yy")
	cfg := appConfig(t, zqic.ServerRole, local, peer, nil)
	cfg.PeerCID, _ = zqic.NewConnID(peer.InitialSourceCID)
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := zqic.DatagramPath{Local: p.ends[0].LocalAddr(), Peer: p.ends[1].LocalAddr()}
	var wire [1200]byte
	draft, _, err := f.Prepare(wire[:], time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.ends[0].Adopt(path, f); err != zqic.ErrInvalidTransition || !draft.Eligible() {
		t.Fatal("previous owner must keep the reservation", err)
	}
	if err := draft.Abandon(); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ends[0].Adopt(path, f); err != iox.ErrWouldBlock {
		t.Fatal("occupied slot", err)
	}
}

func TestServiceHandoffAfterOpening(t *testing.T) {
	p := newServicePair(t, "udp4", nil)
	if err := p.refs[0].Abort(urex.ErrClosed); err != nil {
		t.Fatal(err)
	}
	local, peer := appParams(), appParams()
	local.InitialSourceCID, peer.InitialSourceCID = []byte("cl"), []byte("sv")
	cfg := appConfig(t, zqic.ClientRole, local, peer, nil)
	localID, _ := zqic.NewConnID(local.InitialSourceCID)
	cfg.PeerCID, _ = zqic.NewConnID(peer.InitialSourceCID)
	opening, err := zqic.NewHandshakeFlight(zqic.ClientRole, localID, cfg.PeerCID, 128)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Handshake = opening
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := zqic.DatagramPath{Local: p.ends[0].LocalAddr(), Peer: p.ends[1].LocalAddr()}
	for _, space := range []zqic.PacketNumberSpace{zqic.PNSpaceInitial, zqic.PNSpaceHandshake} {
		if _, err := p.ends[0].Adopt(path, f); err != zqic.ErrInvalidTransition {
			t.Fatal("active opening space", space, err)
		}
		opening.DiscardSpace(space)
	}
	if _, err := p.ends[0].Adopt(path, f); err != nil {
		t.Fatal("retired opening", err)
	}
}

func TestServiceExpiryBeforeAppend(t *testing.T) {
	p := newServicePair(t, "udp4", nil)
	if err := p.refs[0].Abort(urex.ErrClosed); err != nil {
		t.Fatal(err)
	}
	local, peer := appParams(), appParams()
	local.InitialSourceCID, peer.InitialSourceCID = []byte("xx"), []byte("yy")
	local.MaxIdleTimeout = 1000
	cfg := appConfig(t, zqic.ClientRole, local, peer, nil)
	cfg.EstablishedAt = time.Now().Add(-time.Minute)
	cfg.PeerCID, _ = zqic.NewConnID(peer.InitialSourceCID)
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := zqic.DatagramPath{Local: p.ends[0].LocalAddr(), Peer: p.ends[1].LocalAddr()}
	if _, err := p.ends[0].Adopt(path, f); err != nil {
		t.Fatal(err)
	}
	p.flights[0] = f
	done := false
	if err := p.ends[0].Append(p.writer(t), []byte("late"), nil, func(n int, err error) {
		done = true
		if n != 0 || !errors.Is(err, zqic.ErrIdleTimeout) {
			t.Errorf("expired append accepted %d, error %v", n, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return done })
}

func TestServiceWildcardSocketFamily(t *testing.T) {
	for _, only := range []bool{true, false} {
		s, err := zqic.NewService(zqic.ServiceConfig{EndpointConfig: zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 2}, Receives: 1, MaxPacket: 1200})
		if err != nil {
			t.Fatal(err)
		}
		rt, err := urex.NewRuntime(urex.Apply(urex.NoopHandler{}, s.Middleware()), serviceRuntimeOptions())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := rt.Shutdown(); err != nil {
				t.Error(err)
			}
		})
		fd, err := sock.NewUDPSocket6()
		if err != nil {
			t.Fatal(err)
		}
		if err = sock.SetIPv6Only(fd.FD(), only); err == nil {
			err = fd.Bind(sock.NewSockaddrInet6([16]byte{}, 0, 0))
		}
		if err == nil {
			err = s.BindFD(int32(fd.FD().Raw()))
		}
		if err != nil {
			_ = fd.Close()
			t.Fatal(err)
		}
		path := zqic.DatagramPath{
			Local: netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), s.LocalAddr().Port()),
			Peer:  netip.MustParseAddrPort("127.0.0.1:443"),
		}
		f := routedFlight(t, zqic.ClientRole, "cl", "sv", 0, nil)
		_, err = s.Adopt(path, f)
		if only && err != zqic.ErrDatagramPath || !only && err != nil {
			t.Errorf("IPV6_V6ONLY %v, IPv4 handoff %v", only, err)
		}
	}
}

func TestServiceCoalescedPeer(t *testing.T) {
	p := newServicePair(t, "udp4", nil)
	if err := p.refs[1].Abort(urex.ErrClosed); err != nil {
		t.Fatal(err)
	}
	peer, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	handler := new(testHandler)
	server := routedFlight(t, zqic.ServerRole, "sv", "cl", 0, handler)
	path := zqic.DatagramPath{Local: p.ends[1].LocalAddr(), Peer: peer.LocalAddr().(*net.UDPAddr).AddrPort()}
	if _, err := p.ends[1].Adopt(path, server); err != nil {
		t.Fatal(err)
	}
	client := routedFlight(t, zqic.ClientRole, "cl", "sv", 0, nil)
	// The receiver has retired the Handshake space. Its Length still
	// delimits the following application packet. The receiver grants 1200
	// bytes per UDP datagram even though the shared socket can receive 1500.
	send := func(payload string, retiredSize int, ids ...string) {
		t.Helper()
		if err := client.QueueDatagram([]byte(payload)); err != nil {
			t.Fatal(err)
		}
		var buf [1200]byte
		at := time.Now()
		draft, packet := appPrepare(t, client, buf[:], at)
		var wire []byte
		for _, id := range ids {
			wire = append(wire, 0xe0, 0, 0, 0, 1, byte(len(id)))
			wire = append(wire, id...)
			wire = append(wire, 2, 'c', 'l')
			wire = zqic.AppendVarint(wire, uint64(retiredSize))
			wire = append(wire, make([]byte, retiredSize)...)
		}
		wire = append(wire, packet...)
		if _, err := peer.WriteToUDPAddrPort(wire, path.Local); err != nil {
			t.Fatal(err)
		}
		appSent(t, appPublish(t, draft, at), len(packet))
	}
	send("oversize", 1200, "sv")
	send("other", 20, "xx", "sv")
	send("empty", 20, "")
	send("payload", 20, "sv", "xx")
	p.pollUntil(t, func() bool { return len(handler.datagramData) > 0 })
	if got := string(handler.datagramData); got != "payload" {
		t.Fatalf("coalesced DATAGRAM %q", got)
	}
}
