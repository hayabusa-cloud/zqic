// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package zqic_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strings"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/sock"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/uring"
	"code.hybscloud.com/zqic"
)

const serviceTestMaxPacket = 1500

type servicePair struct {
	runtime *urex.Runtime
	ends    [2]*zqic.Service
	flights [2]*zqic.ApplicationFlight
	refs    [2]zqic.ConnRef
	events  [2]testHandler
}

func serviceRuntimeOptions() urex.RuntimeOptions {
	opts := urex.DefaultRuntimeOptions()
	opts.Options = []func(*uring.Options){func(o *uring.Options) {
		o.Entries = uring.EntriesPico
		o.ReadBufferNum = 2 * o.Entries
		// The UDP host owns its packet buffers. Reserve one registered buffer.
		o.LockedBufferMem = uring.BufferSizeLarge
	}}
	return opts
}

func TestServiceAdmissionBeforeBind(t *testing.T) {
	ep := zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 2}
	for _, cfg := range []zqic.ServiceConfig{
		{},
		{EndpointConfig: ep, MaxPacket: zqic.MaxDatagramSize - 1},
		{EndpointConfig: ep, MaxPacket: 65536},
		{EndpointConfig: ep, PendingAppends: -1},
	} {
		if s, err := zqic.NewService(cfg); s != nil || err != zqic.ErrTransportParam {
			t.Fatal("invalid service limits", cfg, err)
		}
	}
	if s, err := zqic.NewService(zqic.ServiceConfig{EndpointConfig: ep, Receives: -1}); s != nil || err != urex.ErrInvalidParam {
		t.Fatal("invalid receive count", err)
	}

	s, err := zqic.NewService(zqic.ServiceConfig{EndpointConfig: ep})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.BindFD(-1); err == nil || s.LocalAddr().IsValid() || s.Err() != nil {
		t.Fatal("failed bind changed service state", err)
	}
	if _, err := s.Accept(nil); err != zqic.ErrDatagramPath {
		t.Fatal("accept before bind", err)
	}
	if _, err := s.Dial(zqic.DatagramPath{}, nil); err != zqic.ErrDatagramPath {
		t.Fatal("dial before bind", err)
	}
	// An unmounted service must leave a valid descriptor with its caller.
	fd, err := sock.NewNetUDPSocket(false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := fd.Close(); err != nil {
			t.Error("caller lost descriptor", err)
		}
	}()
	if err := fd.Bind(sock.NewSockaddrInet4([4]byte{127, 0, 0, 1}, 0)); err != nil {
		t.Fatal(err)
	}
	if err := s.BindFD(fd.FD().Raw()); err != urex.ErrClosed || s.LocalAddr().IsValid() {
		t.Fatal("bind before mounting", err)
	}
	s.Close()
	if err := s.BindFD(fd.FD().Raw()); err != urex.ErrClosed {
		t.Fatal("bind after close", err)
	}
}

func newServicePair(t *testing.T, network string, read func(zqic.StreamReader)) *servicePair {
	t.Helper()
	return newServicePairWithParams(t, network, appParams(), read)
}

func newServicePairWithParams(t *testing.T, network string, params zqic.TransportParams, read func(zqic.StreamReader)) *servicePair {
	t.Helper()
	return newServicePairWithLimits(t, network, params, params, read, 4, 0)
}

func boundServicePair(t testing.TB, network string, capacity, pendingAppends int, onError func(zqic.ConnRef, error), middleware ...urex.Middleware) *servicePair {
	t.Helper()
	return boundServicePairWithConfig(t, network, zqic.ServiceConfig{
		EndpointConfig: zqic.EndpointConfig{Capacity: capacity, LocalCIDLength: 2},
		MaxPacket:      serviceTestMaxPacket,
		Receives:       1,
		PendingAppends: pendingAppends,
		OnError:        onError,
	}, middleware...)
}

func boundServicePairWithConfig(t testing.TB, network string, cfg zqic.ServiceConfig, middleware ...urex.Middleware) *servicePair {
	t.Helper()
	p := new(servicePair)
	for i := range p.ends {
		var err error
		p.ends[i], err = zqic.NewService(cfg)
		if err != nil {
			t.Fatal(err)
		}
	}
	h := urex.Apply(urex.NoopHandler{}, middleware...)
	rt, err := urex.NewRuntime(urex.Apply(h, p.ends[0].Middleware(), p.ends[1].Middleware()), serviceRuntimeOptions())
	if err != nil {
		t.Fatal(err)
	}
	p.runtime = rt
	t.Cleanup(func() {
		if err := rt.Shutdown(); err != nil {
			t.Error(err)
		}
	})
	ipv6 := network == "udp6"
	var local sock.Sockaddr = sock.NewSockaddrInet4([4]byte{127, 0, 0, 1}, 0)
	if ipv6 {
		local = sock.NewSockaddrInet6(netip.IPv6Loopback().As16(), 0, 0)
	}
	for _, end := range p.ends {
		// Each service needs its own receiving port while both are live.
		fd, err := sock.NewNetUDPSocket(ipv6)
		if err != nil {
			t.Fatal(err)
		}
		if err = fd.Bind(local); err == nil {
			err = end.BindFD(fd.FD().Raw())
		}
		if err != nil {
			_ = fd.Close()
			t.Fatal(err)
		}
	}
	return p
}

func newServicePairWithLimits(t testing.TB, network string, client, server zqic.TransportParams, read func(zqic.StreamReader), window, pendingAppends int, middleware ...urex.Middleware) *servicePair {
	t.Helper()
	p := boundServicePair(t, network, 1, pendingAppends, func(_ zqic.ConnRef, err error) { t.Errorf("service error: %v", err) }, middleware...)
	p.adopt(t, client, server, window, read, nil)
	return p
}

func (p *servicePair) adopt(t testing.TB, client, server zqic.TransportParams, window int, read func(zqic.StreamReader), writable func(zqic.StreamWriter)) {
	t.Helper()
	var err error
	for i, role := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
		local, peer := client, server
		if role == zqic.ServerRole {
			local, peer = server, client
		}
		ids := [2]string{"cl", "sv"}
		local.InitialSourceCID, peer.InitialSourceCID = []byte(ids[i]), []byte(ids[1-i])
		// Give each flight the parameters its peer put on the wire.
		wire := make([]byte, zqic.MarshalTransportParamsSize(&peer))
		if n := zqic.MarshalTransportParams(&peer, wire); n != len(wire) {
			t.Fatalf("wrote %d of %d peer parameter bytes", n, len(wire))
		}
		peer, err = zqic.ParseTransportParams(wire)
		if err != nil {
			t.Fatal(err)
		}
		cfg := appConfig(t, role, local, peer, &p.events[i])
		cfg.PeerCID, _ = zqic.NewConnID(peer.InitialSourceCID)
		cfg.StreamSendBufferSize = window
		if role == zqic.ClientRole {
			cfg.OnWritable = writable
		} else {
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
	if err := p.runtime.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func (p *servicePair) pollUntil(t testing.TB, done func() bool) {
	t.Helper()
	until := time.Now().Add(4 * time.Second)
	for !done() {
		if time.Now().After(until) {
			t.Fatalf("timed out driving QUIC between %v and %v", p.ends[0].LocalAddr(), p.ends[1].LocalAddr())
		}
		if err := p.runtime.Poll(); err != nil && !iox.IsWouldBlock(err) {
			t.Fatal(err)
		}
	}
}

// Drain confirmation, acknowledgments and host completions before testing a
// local operation as the only source of another owner turn.
func (p *servicePair) awaitIdle(t testing.TB) {
	t.Helper()
	p.pollUntil(t, func() bool {
		for _, f := range p.flights {
			if _, due := f.NextDeadline(time.Now()); due || f.BytesInFlight() != 0 || !f.HandshakeConfirmed() {
				return false
			}
		}
		return p.pollIdle(t)
	})
}

func (p *servicePair) pollIdle(t testing.TB) bool {
	t.Helper()
	err := p.runtime.Poll()
	if err != nil && !iox.IsWouldBlock(err) {
		t.Fatal(err)
	}
	return iox.IsWouldBlock(err)
}

func (p *servicePair) writer(t testing.TB) zqic.StreamWriter {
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

func TestServiceWriterAtZeroCredit(t *testing.T) {
	params := appParams()
	params.InitialMaxData, params.InitialMaxStreamDataUni = 0, 0
	var got []byte
	var fin bool
	p := newServicePairWithParams(t, "udp4", params, func(r zqic.StreamReader) {
		a, b, err := r.Peek()
		if err == io.EOF {
			fin = true
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(append(got, a...), b...)
		if err := r.Consume(len(a) + len(b)); err != nil {
			t.Fatal(err)
		}
		_, _, err = r.Peek()
		fin = err == io.EOF
	})
	p.awaitIdle(t)
	w := p.writer(t)
	var replies int
	if err := p.ends[0].Append(w, []byte("pingpong"), nil, func(n int, err error) {
		if n != 8 || err != nil || w.CloseWrite() != nil {
			t.Fatal("completion", n, err)
		}
		replies++
	}); err != nil {
		t.Fatal(err)
	}
	receiver := p.flights[1]
	p.pollUntil(t, func() bool {
		_, err := receiver.StreamReader(w.ID())
		return err == nil
	})
	p.awaitIdle(t)
	if replies != 0 || len(got) != 0 || fin {
		t.Fatal("advanced at zero credit", replies, string(got), fin)
	}
	if err := receiver.RaiseStreamReceiveWindow(w.ID(), 2); err != nil {
		t.Fatal(err)
	}
	p.awaitIdle(t)
	if replies != 0 || len(got) != 0 || fin {
		t.Fatal("advanced with only stream credit", replies, string(got), fin)
	}
	if err := receiver.RaiseReceiveWindow(3); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return fin })
	p.awaitIdle(t)
	if string(got) != "pingpong" || replies != 1 {
		t.Fatal(string(got), replies)
	}
}

func TestServicePairOwnsDistinctPorts(t *testing.T) {
	for _, network := range []string{"udp4", "udp6"} {
		t.Run(network, func(t *testing.T) {
			p := boundServicePair(t, network, 1, 0, nil)
			if p.ends[0].LocalAddr() == p.ends[1].LocalAddr() {
				t.Fatalf("both services bound %v", p.ends[0].LocalAddr())
			}
			for _, end := range p.ends {
				addr := end.LocalAddr()
				other, err := sock.ListenUDP(network, net.UDPAddrFromAddrPort(addr))
				if err == nil {
					_ = other.Close()
					t.Errorf("a second socket bound service address %v", addr)
				} else if !errors.Is(err, sock.ErrAddressInUse) {
					t.Errorf("binding %v returned %v, want address in use", addr, err)
				}
			}
		})
	}
}

func TestServiceGuardedAppend(t *testing.T) {
	const body = "abcdef"
	for _, tc := range []struct {
		name, network, header string
		initialGrant, revoke  bool
		wantAccepted          int
	}{
		{name: "retain", network: "udp4", initialGrant: true, wantAccepted: 6},
		{name: "revoke", network: "udp6", initialGrant: true, revoke: true, wantAccepted: 4},
		{name: "denied after header", network: "udp4", header: "\x00\x00\x00\x06"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var received []byte
			grant := tc.initialGrant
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
			if tc.header != "" {
				if n, err := w.Write([]byte(tc.header)); n != len(tc.header) || err != nil {
					t.Fatalf("header write accepted %d bytes, error %v", n, err)
				}
			}
			var wantErr error
			if tc.wantAccepted < len(body) {
				wantErr = zqic.ErrAppendDenied
			}
			completed := 0
			err := pair.ends[0].Append(w, []byte(body), func(zqic.StreamWriter) bool { return grant }, func(n int, err error) {
				completed++
				if n != tc.wantAccepted || !errors.Is(err, wantErr) {
					t.Errorf("append returned (%d, %v), want (%d, %v)", n, err, tc.wantAccepted, wantErr)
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
			if want := tc.header + body[:tc.wantAccepted]; string(received) != want || completed != 1 {
				t.Fatalf("received %q, want %q through FIN, completions %d", received, want, completed)
			}
		})
	}
}

func TestServiceFramedAppend(t *testing.T) {
	// One stream at a time. The first header spends all four bytes of credit.
	params := appParams()
	params.InitialMaxStreamsUni = 1
	params.InitialMaxData, params.InitialMaxStreamDataUni = 4, 4
	var sender *zqic.Service
	allowed := true
	var received [2][]byte
	var finished int
	p := newServicePairWithParams(t, "udp4", params, func(r zqic.StreamReader) {
		for {
			a, b, err := r.Peek()
			if err == iox.ErrWouldBlock {
				return
			}
			if err == io.EOF {
				finished++
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			received[finished] = append(append(received[finished], a...), b...)
			if err := r.Consume(len(a) + len(b)); err != nil {
				t.Fatal(err)
			}
			// Both endpoints run on the same urex owner. Revoke before the ACK
			// can make room for the payload in the sender's four-byte window.
			if allowed && len(received[0]) == 4 {
				allowed = false
				if err := sender.Wake(); err != nil {
					t.Fatal(err)
				}
			}
		}
	})
	sender = p.ends[0]
	setWindow(t, p.flights[1], zqic.StreamUni, 1)

	send := func(data string, grant func(zqic.StreamWriter) bool, want int, wantErr error) {
		w := p.writer(t)
		err := sender.Append(w, []byte(data), grant, func(n int, err error) {
			if n != want || err != wantErr {
				t.Fatalf("stream %d accepted (%d, %v), want (%d, %v)", w.ID(), n, err, want, wantErr)
			}
			if err := w.CloseWrite(); err != nil {
				t.Fatal(err)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	const header = "\x00\x00\x00\x02"
	send(header+"no", func(zqic.StreamWriter) bool { return allowed }, 4, zqic.ErrAppendDenied)
	waitStream(t, p.flights[0], zqic.StreamUni, func() {
		if finished != 1 || string(received[0]) != header {
			t.Fatalf("replacement granted after %d streams, first bytes %q", finished, received[0])
		}
		send(header+"ok", nil, 6, nil)
	})
	p.pollUntil(t, func() bool { return finished == 2 })
	if string(received[1]) != header+"ok" {
		t.Fatalf("replacement through FIN = %q", received[1])
	}
}

func TestServiceAppendWritable(t *testing.T) {
	for _, tc := range []struct {
		name         string
		wait, revoke bool
		wantWakes    int
	}{
		{name: "guarded only"},
		{name: "explicit wait", wait: true, wantWakes: 1},
		{name: "denied suffix", revoke: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := boundServicePair(t, "udp4", 1, 0, func(_ zqic.ConnRef, err error) { t.Fatal(err) })
			var wakes []zqic.StreamWriter
			p.adopt(t, appParams(), appParams(), 4, nil, func(w zqic.StreamWriter) { wakes = append(wakes, w) })
			p.awaitIdle(t)
			w := p.writer(t)
			if n, err := w.Write([]byte("abcd")); n != 4 || err != nil {
				t.Fatal(n, err)
			}
			if tc.wait && w.Writable() != iox.ErrWouldBlock {
				t.Fatal("expected a full window")
			}

			// The first attempt has no space. The next window holds only efgh.
			const suffix = "efghij"
			var offers, replies int
			grant := func(zqic.StreamWriter) bool {
				offers++
				return !tc.revoke || offers == 1
			}
			want := len(suffix)
			var wantErr error
			if tc.revoke {
				want, wantErr = 0, zqic.ErrAppendDenied
			}
			if err := p.ends[0].Append(w, []byte(suffix), grant, func(n int, err error) {
				replies++
				if n != want || err != wantErr {
					t.Errorf("accepted %d, %v, want %d, %v", n, err, want, wantErr)
				}
			}); err != nil {
				t.Fatal(err)
			}
			p.pollUntil(t, func() bool { return replies != 0 })
			p.awaitIdle(t)
			if got := string(p.events[1].streamData); got != "abcd"+suffix[:want] || replies != 1 {
				t.Fatalf("peer received %q, completions %d", got, replies)
			}
			if len(wakes) != tc.wantWakes {
				t.Fatalf("OnWritable called %d times, want %d", len(wakes), tc.wantWakes)
			}
			if tc.wait && wakes[0] != w {
				t.Fatal("OnWritable returned a different writer")
			}
		})
	}
}

func TestServiceAppendIndependentWriters(t *testing.T) {
	readers := make(map[zqic.StreamID]zqic.StreamReader)
	params := appParams()
	p := newServicePairWithLimits(t, "udp4", params, params, func(r zqic.StreamReader) {
		readers[r.ID()] = r
	}, 4, 2)
	s := p.ends[0]
	a, b, c := p.writer(t), p.writer(t), p.writer(t)
	alias, err := p.flights[0].StreamWriter(a.ID())
	if err != nil {
		t.Fatal(err)
	}
	replies := 0
	done := func(want int) func(int, error) {
		return func(n int, err error) {
			if n != want || err != nil {
				t.Fatalf("accepted %d, error %v, want %d bytes", n, err, want)
			}
			replies++
		}
	}
	offers := 0
	grant := func(zqic.StreamWriter) bool {
		offers++
		return offers == 1
	}
	if err := s.Append(a, []byte("abcdef"), grant, func(n int, err error) {
		if n != 4 || err != zqic.ErrAppendDenied {
			t.Fatalf("withdrawn append accepted %d, error %v", n, err)
		}
		replies++
		if err := s.Append(alias, []byte("!"), nil, done(1)); err != nil {
			t.Fatal("reuse writer in completion", err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	refused := func(int, error) { t.Error("refused append received a callback") }
	if err := s.Append(alias, nil, nil, refused); err != iox.ErrWouldBlock {
		t.Fatal("second handle with a spare socket slot", err)
	}
	if err := s.Append(b, []byte("UVWXYZ"), nil, done(6)); err != nil {
		t.Fatal("independent writer", err)
	}
	if err := s.Append(c, nil, nil, refused); err != iox.ErrWouldBlock {
		t.Fatal("full socket", err)
	}
	p.pollUntil(t, func() bool { return replies == 3 })
	if err := s.Append(c, []byte("3"), nil, done(1)); err != nil {
		t.Fatal("retry after a socket slot opened", err)
	}
	p.pollUntil(t, func() bool { return replies == 4 && len(readers) == 3 })
	p.awaitIdle(t)
	for w, want := range map[zqic.StreamWriter]string{a: "abcd!", b: "UVWXYZ", c: "3"} {
		first, second, err := readers[w.ID()].Peek()
		if got := string(first) + string(second); err != nil || got != want {
			t.Errorf("peer stream %d read %q, error %v, want %q", w.ID(), got, err, want)
		}
	}
}

func TestServiceAppendFromGrant(t *testing.T) {
	params := appParams()
	readers := make(map[zqic.StreamID]zqic.StreamReader)
	p := newServicePairWithLimits(t, "udp4", params, params, func(r zqic.StreamReader) {
		readers[r.ID()] = r
	}, 4, 4)
	s, first := p.ends[0], p.writer(t)
	others := [...]zqic.StreamWriter{p.writer(t), p.writer(t), p.writer(t)}
	checks, completed := 0, 0
	grant := func(zqic.StreamWriter) bool {
		checks++
		if checks != 1 {
			return false
		}
		for _, w := range others {
			err := s.Append(w, []byte("x"), nil, func(n int, err error) {
				if n != 1 || err != nil {
					t.Fatalf("independent append returned (%d, %v)", n, err)
				}
				completed++
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		return true
	}
	err := s.Append(first, []byte("abcdef"), grant, func(n int, err error) {
		if n != 4 || err != zqic.ErrAppendDenied {
			t.Fatalf("withdrawn append returned (%d, %v), want (4, ErrAppendDenied)", n, err)
		}
		completed++
	})
	if err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return completed == 4 && len(readers) == 4 })
	p.awaitIdle(t)
	for id, r := range readers {
		want := "x"
		if id == first.ID() {
			want = "abcd"
		}
		a, b, err := r.Peek()
		if got := string(a) + string(b); got != want || err != nil {
			t.Fatalf("stream %d delivered %q, error %v, want %q", id, got, err, want)
		}
	}
}

func BenchmarkServiceAppendAndACK(b *testing.B) {
	for _, method := range []string{"direct", "guarded"} {
		b.Run(method, func(b *testing.B) {
			params := appParams()
			params.MaxAckDelay = 0
			data := []byte{'x'}
			received, completed := 0, 0
			var pending func()
			driver, err := urex.NewDriver(urex.DriverOptions{Step: func(_ time.Time, stopping bool) urex.DriverState {
				if pending != nil && !stopping {
					run := pending
					pending = nil
					run()
				}
				return urex.DriverState{Retired: stopping}
			}})
			if err != nil {
				b.Fatal(err)
			}
			p := newServicePairWithLimits(b, "udp4", params, params, func(r zqic.StreamReader) {
				a, rest, err := r.Peek()
				if err != nil || !bytes.Equal(a, data) || len(rest) != 0 {
					b.Fatal("peer read", a, rest, err)
				}
				if err := r.Consume(1); err != nil {
					b.Fatal(err)
				}
				received++
			}, 1, 1, driver.Middleware())
			w := p.writer(b)
			p.awaitIdle(b)
			grant := func(writer zqic.StreamWriter) bool { return writer == w }
			done := func(n int, err error) {
				if n != 1 || err != nil {
					b.Fatal(n, err)
				}
				completed++
			}
			direct := func() {
				if !grant(w) {
					done(0, zqic.ErrAppendDenied)
					return
				}
				done(w.Write(data))
			}
			b.ReportAllocs()
			b.SetBytes(1)
			for b.Loop() {
				want := completed + 1
				if method == "guarded" {
					if err := p.ends[0].Append(w, data, grant, done); err != nil {
						b.Fatal(err)
					}
				} else {
					pending = direct
					if err := driver.Wake(); err != nil {
						b.Fatal(err)
					}
				}
				p.pollUntil(b, func() bool {
					return completed == want && received == want && w.Writable() == nil
				})
			}
		})
	}
}

func BenchmarkServiceAppendBusyWriter(b *testing.B) {
	for _, pending := range []int{1, 64, 1024} {
		b.Run(fmt.Sprintf("pending=%d", pending), func(b *testing.B) {
			params := appParams()
			params.InitialMaxStreamsUni = uint64(pending)
			p := newServicePairWithLimits(b, "udp4", params, params, nil, 4, pending+1)
			s := p.ends[0]
			done := func(int, error) {}
			var w zqic.StreamWriter
			for range pending {
				w = p.writer(b)
				if err := s.Append(w, nil, nil, done); err != nil {
					b.Fatal(err)
				}
			}
			// A free socket slot makes the retry depend on this writer alone.
			b.ReportAllocs()
			for b.Loop() {
				if err := s.Append(w, nil, nil, done); err != iox.ErrWouldBlock {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestServiceBlockedAppendAllocations(t *testing.T) {
	const window = 512
	params := appParams()
	params.InitialMaxData = 0
	p := newServicePairWithLimits(t, "udp4", params, params, nil, window, 2)
	p.awaitIdle(t)
	s, w := p.ends[0], p.writer(t)
	grant := true
	var checks, completions, accepted int
	var cause error
	err := s.Append(w, make([]byte, window+1), func(zqic.StreamWriter) bool {
		checks++
		return grant
	}, func(n int, err error) {
		completions++
		accepted, cause = n, err
	})
	if err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return checks != 0 })
	if err := w.Writable(); err != iox.ErrWouldBlock {
		t.Fatal("expected a full writer", err)
	}
	if err := s.Append(w, nil, nil, func(int, error) { t.Error("parked writer accepted a second request") }); err != iox.ErrWouldBlock {
		t.Fatal("retry while the suffix is parked", err)
	}
	// Recheck the grant on the owner while the same suffix is still parked.
	until := time.Now().Add(4 * time.Second)
	allocs := testing.AllocsPerRun(100, func() {
		before := checks
		if err := s.Wake(); err != nil {
			t.Fatal(err)
		}
		for checks == before {
			if time.Now().After(until) {
				t.Fatal("timed out waiting for the grant check")
			}
			if err := p.runtime.Poll(); err != nil && err != iox.ErrWouldBlock {
				t.Fatal(err)
			}
		}
	})
	grant = false
	if err := s.Wake(); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return completions != 0 })
	if accepted != window || cause != zqic.ErrAppendDenied || completions != 1 {
		t.Fatal("withdrawal after retries", accepted, cause, completions)
	}
	if allocs != 0 {
		t.Fatalf("blocked owner wake and retry: %g allocations", allocs)
	}
}

func TestServiceFreshAppendAllocations(t *testing.T) {
	params := appParams()
	params.InitialMaxData = 0
	p := newServicePairWithLimits(t, "udp4", params, params, nil, 512, 0)
	p.awaitIdle(t)
	s, w := p.ends[0], p.writer(t)
	data := []byte{'x'}
	complete := false
	done := func(n int, err error) {
		if n != len(data) || err != nil {
			t.Fatal(n, err)
		}
		complete = true
	}
	ready := func() bool { return complete }
	// Every byte fits in the writer. Zero peer credit keeps network I/O idle.
	allocs := testing.AllocsPerRun(100, func() {
		complete = false
		if err := s.Append(w, data, nil, done); err != nil {
			t.Fatal(err)
		}
		p.pollUntil(t, ready)
	})
	if allocs != 0 {
		t.Fatalf("one-byte append and completion: %g allocations", allocs)
	}
}

func TestServiceFirstAppendAllocations(t *testing.T) {
	params := appParams()
	params.InitialMaxData = 0
	p := newServicePairWithParams(t, "udp4", params, nil)
	p.awaitIdle(t)
	var writers [2]zqic.StreamWriter
	for i, f := range p.flights {
		stream, err := f.OpenUniStream()
		if err != nil {
			t.Fatal(err)
		}
		writers[i], err = f.StreamWriter(stream.ID)
		if err != nil {
			t.Fatal(err)
		}
	}
	accepted := 0
	done := func(n int, err error) {
		if n != 1 || err != nil {
			t.Fatal(n, err)
		}
		accepted++
	}
	data := []byte{'x'}
	i := 0
	// AllocsPerRun warms up on the first service and measures the first
	// admission on the other, before either owner has serviced a write.
	allocs := testing.AllocsPerRun(1, func() {
		if err := p.ends[i].Append(writers[i], data, nil, done); err != nil {
			t.Fatal(err)
		}
		i++
	})
	if allocs != 0 {
		t.Fatalf("first append in a provisioned slot: %g allocations", allocs)
	}
	p.pollUntil(t, func() bool { return accepted == 2 })
}

func TestServiceAppendAfterACK(t *testing.T) {
	var received []byte
	var eof bool
	p := newServicePair(t, "udp4", func(r zqic.StreamReader) {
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
	})
	w := p.writer(t)
	p.awaitIdle(t)
	if n, err := w.Write([]byte("abcd")); n != 4 || err != nil || w.Writable() != iox.ErrWouldBlock {
		t.Fatal("fill write window", n, err)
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
	p.awaitIdle(t)
	if err := w.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return eof })
}

func TestServiceReplyAfterReceiveEnd(t *testing.T) {
	var reader zqic.StreamReader
	p := newServicePair(t, "udp4", func(r zqic.StreamReader) { reader = r })
	st, err := p.flights[0].OpenStream()
	if err != nil || !p.flights[0].SendStream(st.ID, 0, []byte("get"), true) {
		t.Fatal("send request", err)
	}
	p.pollUntil(t, func() bool { return reader != (zqic.StreamReader{}) })
	first, second, err := reader.Peek()
	if err != nil || string(first) != "get" || len(second) != 0 || reader.Consume(3) != nil {
		t.Fatal("request", err)
	}
	if _, _, err := reader.Peek(); err != io.EOF {
		t.Fatal("request FIN", err)
	}
	w, err := p.flights[1].StreamWriter(reader.ID())
	if err != nil {
		t.Fatal(err)
	}
	// The four-byte writer must wait for an ACK to finish the reply.
	const reply = "value"
	if err := p.ends[1].Append(w, []byte(reply), nil, func(n int, err error) {
		if err != nil || n != len(reply) {
			t.Fatal("reply", n, err)
		}
		if err := w.CloseWrite(); err != nil {
			t.Fatal(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return p.events[0].streamFin })
	if _, _, err := reader.Peek(); err != io.EOF || string(p.events[0].streamData) != reply {
		t.Fatal("completed exchange", err, string(p.events[0].streamData))
	}
}

func TestServiceReassemblyAcrossWrap(t *testing.T) {
	params := appParams()
	params.InitialMaxStreamDataUni = 128
	var reader zqic.StreamReader
	calls := 0
	p := newServicePairWithParams(t, "udp4", params, func(r zqic.StreamReader) {
		reader = r
		calls++
	})
	client := p.flights[0]
	st, err := client.OpenUniStream()
	if err != nil || !client.SendStream(st.ID, 0, bytes.Repeat([]byte{'x'}, 112), false) {
		t.Fatal("prefix", err)
	}
	p.pollUntil(t, func() bool { return calls > 0 })
	if err := reader.Consume(112); err != nil {
		t.Fatal(err)
	}
	const suffix = "abcdefghijklmnopqrstuvwxyz012345"
	if err := reader.Readable(len(suffix)); err != iox.ErrWouldBlock {
		t.Fatal("wait for suffix", err)
	}
	p.pollUntil(t, func() bool { return st.SendMaxData >= 112+uint64(len(suffix)) })
	for i := 1; i < len(suffix); i += 2 {
		if !client.SendStream(st.ID, uint64(112+i), []byte(suffix[i:i+1]), false) {
			t.Fatal("sparse byte", i)
		}
	}
	p.awaitIdle(t)
	if _, _, err := reader.Peek(); calls != 1 || err != iox.ErrWouldBlock {
		t.Fatal("read across gap", calls, err)
	}
	if !client.SendStream(st.ID, 112, []byte(suffix), true) {
		t.Fatal("repair")
	}
	p.pollUntil(t, func() bool { return calls > 1 })
	a, b, err := reader.Peek()
	if err != nil || calls != 2 || string(a) != suffix[:16] || string(b) != suffix[16:] {
		t.Fatal("wrapped suffix", string(a), string(b), calls, err)
	}
	if err := reader.Consume(len(suffix)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := reader.Peek(); err != io.EOF {
		t.Fatal("FIN", err)
	}
}

func TestServiceRetainedReaderReturnsCredit(t *testing.T) {
	params := appParams()
	t.Run("stream", func(t *testing.T) { testRetainedReaderCredit(t, params) })
	params.InitialMaxData = 8
	t.Run("connection", func(t *testing.T) { testRetainedReaderCredit(t, params) })
}

func TestServiceReliableResetReturnsCredit(t *testing.T) {
	p := boundServicePair(t, "udp4", 1, 0, func(_ zqic.ConnRef, err error) { t.Error(err) })
	peer := openingPeer(t)
	path := zqic.DatagramPath{Local: p.ends[0].LocalAddr(), Peer: peer.LocalAddr().(*net.UDPAddr).AddrPort()}
	local, remote := appParams(), appParams()
	local.InitialSourceCID, remote.InitialSourceCID = []byte("cl"), []byte("sv")
	local.InitialMaxData, local.ReliableResetEnabled = 8, true
	cfg := appConfig(t, zqic.ClientRole, local, remote, nil)
	cfg.PeerCID, _ = zqic.NewConnID(remote.InitialSourceCID)
	var order []zqic.StreamID
	cfg.OnReadable = func(r zqic.StreamReader) {
		order = append(order, r.ID())
	}
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.ends[0].Adopt(path, f); err != nil {
		t.Fatal(err)
	}
	if err := p.runtime.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	keys := appConfig(t, zqic.ServerRole, remote, local, nil).Keys
	send := func(pn uint64, body []byte) {
		t.Helper()
		if _, err := peer.WriteToUDPAddrPort(sealApplicationPacket(t, keys, "cl", pn, body), path.Local); err != nil {
			t.Fatal(err)
		}
	}
	// The peer needs six bytes of new connection credit before it can
	// send on stream 7. Stream 3 still has a gap at its first byte.
	send(0, append([]byte{byte(zqic.FrameHandshakeDone)}, resetAtEight(t, 3, 2)...))
	if limit := p.readPortPacket(t, peer, path.Local, keys).maxData; limit != 14 || len(order) != 0 {
		t.Fatal("credit before gap fill", limit, order)
	}
	send(1, appStream(7, 0, "123456", true))
	p.pollUntil(t, func() bool { return len(order) != 0 })
	send(2, appStream(3, 0, "ab", false))
	p.pollUntil(t, func() bool { return len(order) >= 2 })
	if len(order) != 2 || order[0] != 7 || order[1] != 3 {
		t.Fatal("read order", order)
	}
}

func TestServiceGuardedAppendsShareReceiveCredit(t *testing.T) {
	params := appParams()
	params.InitialMaxData, params.InitialMaxStreamDataUni = 6, 4
	params.MaxAckDelay = 0
	type message struct {
		reader zqic.StreamReader
		saved  string
		value  string
	}
	messages := make(map[zqic.StreamID]*message)
	p := newServicePairWithLimits(t, "udp4", params, params, func(r zqic.StreamReader) {
		m := messages[r.ID()]
		m.reader = r
		if err := r.Readable(4 - len(m.saved)); err == iox.ErrWouldBlock {
			return
		} else if err != nil {
			t.Fatal(err)
		}
		a, b, err := r.Peek()
		if err != nil {
			t.Fatal(err)
		}
		if m.value != "" {
			t.Fatal("duplicate message on stream", r.ID())
		}
		m.value = m.saved + string(a) + string(b)
		if err := r.Consume(len(a) + len(b)); err != nil {
			t.Fatal(err)
		}
	}, 4, 2)
	writers := [...]zqic.StreamWriter{p.writer(t), p.writer(t)}
	bodies := [...]string{"abcd", "WXYZ"}
	accepted := 0
	send := func(w zqic.StreamWriter, part string) {
		t.Helper()
		if err := p.ends[0].Append(w, []byte(part), nil, func(n int, err error) {
			if n != len(part) || err != nil {
				t.Fatalf("append on %d accepted %d, error %v", w.ID(), n, err)
			}
			accepted++
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i, w := range writers {
		messages[w.ID()] = new(message)
		send(w, bodies[i][:3])
	}
	p.pollUntil(t, func() bool {
		return accepted == 2 && messages[writers[0].ID()].reader != (zqic.StreamReader{}) &&
			messages[writers[1].ID()].reader != (zqic.StreamReader{})
	})
	p.awaitIdle(t)
	for i, w := range writers {
		send(w, bodies[i][3:])
	}
	p.pollUntil(t, func() bool { return accepted == 4 })
	p.awaitIdle(t)
	for i, w := range writers {
		m := messages[w.ID()]
		a, b, err := m.reader.Peek()
		if got := string(a) + string(b); got != bodies[i][:3] || err != nil || m.value != "" {
			t.Fatalf("stream %d at full connection window: %q, %v, message %q", w.ID(), got, err, m.value)
		}
	}
	// Both final bytes are queued. Returning one byte of shared credit lets
	// either message finish, releasing enough space to finish the other.
	first := messages[writers[0].ID()]
	a, _, err := first.reader.Peek()
	if err != nil {
		t.Fatal(err)
	}
	first.saved = string(a[:1])
	if err := first.reader.Consume(1); err != nil {
		t.Fatal(err)
	}
	p.awaitIdle(t)
	for i, w := range writers {
		if got := messages[w.ID()].value; got != bodies[i] {
			t.Fatalf("stream %d delivered %q after one byte was returned, want %q", w.ID(), got, bodies[i])
		}
	}
}

func TestServiceStreamAvailableFromIdle(t *testing.T) {
	params := appParams()
	params.InitialMaxStreamsBidi, params.InitialMaxStreamsUni = 0, 0
	p := newServicePairWithParams(t, "udp4", params, nil)
	p.awaitIdle(t)
	var wakes, replies [2]int
	for i, f := range p.flights {
		kind, open, id := zqic.StreamUni, f.OpenUniStream, zqic.StreamID(2)
		if i == 1 {
			kind, open, id = zqic.StreamBidi, f.OpenStream, 1
		}
		if _, err := open(); err != zqic.ErrStreamLimit {
			t.Fatal("initial limit", i, err)
		}
		err := f.StreamAvailable(kind, func() {
			wakes[i]++
			st, err := open()
			if err != nil || st.ID != id {
				t.Fatalf("side %d opened %v, %v", i, st, err)
			}
			w, err := f.StreamWriter(id)
			if err != nil {
				t.Fatal(err)
			}
			if err := p.ends[i].Append(w, []byte{byte(id)}, func(v zqic.StreamWriter) bool {
				return v.ID() == id
			}, func(n int, err error) {
				replies[i]++
				if n != 1 || err != nil {
					t.Fatal("append", i, n, err)
				}
				if err := w.CloseWrite(); err != nil {
					t.Fatal(err)
				}
			}); err != nil {
				t.Fatal(err)
			}
		})
		if !iox.IsWouldBlock(err) {
			t.Fatal("wait", i, err)
		}
	}
	p.pollUntil(t, func() bool { return p.events[0].streamFin && p.events[1].streamFin })
	p.awaitIdle(t)
	if wakes != [2]int{1, 1} || replies != wakes ||
		!bytes.Equal(p.events[0].streamData, []byte{1}) || !bytes.Equal(p.events[1].streamData, []byte{2}) {
		t.Fatal(wakes, replies, p.events[0].streamData, p.events[1].streamData)
	}
}

func TestServiceReplyOnFirstGrant(t *testing.T) {
	params := appParams()
	params.InitialMaxStreamDataBL = 0
	p := newServicePairWithParams(t, "udp4", params, nil)
	client, server := p.flights[0], p.flights[1]
	st, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	p.events[1].onStream = func(id zqic.StreamID) {
		calls++
		if id != st.ID || !server.SendStream(id, 0, []byte("r"), true) {
			t.Fatal("cannot reply on first grant", id)
		}
	}
	// The client grants a reply without sending any request bytes.
	p.awaitIdle(t)
	if err := client.RaiseStreamReceiveWindow(st.ID, 1); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return p.events[0].streamFin })
	p.awaitIdle(t)
	if calls != 1 || string(p.events[0].streamData) != "r" || len(p.events[1].streamData) != 0 {
		t.Fatal("first reply", calls, p.events[0].streamData, p.events[1].streamData)
	}
}

func TestServiceStopDuringReply(t *testing.T) {
	server := appParams()
	server.ReliableResetEnabled = true
	server.InitialMaxStreamDataBL = 2
	var reader zqic.StreamReader
	p := newServicePairWithLimits(t, "udp4", appParams(), server, func(r zqic.StreamReader) { reader = r }, 4, 0)
	st, err := p.flights[1].OpenStream()
	if err != nil || !p.flights[1].SendStream(st.ID, 0, []byte("q"), true) {
		t.Fatal("request", err)
	}
	p.pollUntil(t, func() bool { return p.events[0].streamFin })
	w, err := p.flights[0].StreamWriter(st.ID)
	if err != nil {
		t.Fatal(err)
	}
	var checks, replies int
	err = p.ends[0].Append(w, []byte("abcdefgh"), func(zqic.StreamWriter) bool {
		checks++
		return true
	}, func(n int, err error) {
		replies++
		if n != 6 || err != io.ErrClosedPipe {
			t.Errorf("stopped append returned (%d, %v)", n, err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	// The first two bytes free two slots in the four-byte writer on ACK.
	// Holding the reader keeps the reply's stream credit at two.
	p.pollUntil(t, func() bool { return checks >= 2 })
	if err := reader.StopRead(19); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return replies != 0 && st.IsTerminal() })
	p.awaitIdle(t)
	if checks != 2 || replies != 1 || !st.ReliableSizeKnown || st.ReliableSize != 0 || st.ResetErrorCode != 19 {
		t.Fatal("reply stop", checks, replies, st.ReliableSizeKnown, st.ReliableSize, st.ResetErrorCode)
	}
	if size, ok := w.FinalSize(); !ok || size != 2 || st.FinalSize != size {
		t.Fatal("reply size", size, ok, st.FinalSize)
	}
}

func TestServicePeerStreamWindow(t *testing.T) {
	params := appParams()
	params.InitialMaxStreamsUni = 0
	var reader zqic.StreamReader
	p := newServicePairWithParams(t, "udp4", params, func(r zqic.StreamReader) { reader = r })
	client, server := p.flights[0], p.flights[1]
	setWindow(t, server, zqic.StreamUni, 0)
	p.awaitIdle(t)
	// A silent client never requests a batch. The owner alone wakes the service.
	setWindow(t, server, zqic.StreamUni, 1)
	p.pollUntil(t, func() bool { return client.StreamAvailable(zqic.StreamUni, nil) == nil })
	w := p.writer(t)
	if n, err := w.Write([]byte("x")); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if err := w.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return reader != (zqic.StreamReader{}) })
	wakes := 0
	waitStream(t, client, zqic.StreamUni, func() { wakes++ })
	p.awaitIdle(t)
	if wakes != 0 {
		t.Fatal("blocked report bypassed the held read")
	}
	if err := reader.Consume(1); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return wakes != 0 })
	st, err := client.OpenUniStream()
	if wakes != 1 || err != nil || st.ID != w.ID()+4 {
		t.Fatal("replacement stream", wakes, st, err)
	}
	if _, err := client.OpenUniStream(); err != zqic.ErrStreamLimit {
		t.Fatal("more than one slot returned", err)
	}
}

func TestServiceRetainedReaderReturnsStreamSlot(t *testing.T) {
	params := appParams()
	params.InitialMaxStreamsUni = 1
	var reader zqic.StreamReader
	p := newServicePairWithParams(t, "udp4", params, func(r zqic.StreamReader) { reader = r })
	w := p.writer(t)
	if n, err := w.Write([]byte("x")); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if err := w.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return reader != (zqic.StreamReader{}) })
	p.awaitIdle(t)
	client := p.flights[0]
	if _, err := client.OpenUniStream(); err != zqic.ErrStreamLimit {
		t.Fatal("expected the sole stream slot to be occupied", err)
	}
	if err := reader.Consume(1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := reader.Peek(); err != io.EOF {
		t.Fatal("consumed FIN", err)
	}
	p.pollUntil(t, func() bool {
		st, err := client.OpenUniStream()
		if err == zqic.ErrStreamLimit {
			return false
		}
		if err != nil || st.ID != w.ID()+4 {
			t.Fatalf("next unidirectional stream %v, %v", st, err)
		}
		return true
	})
}

func testRetainedReaderCredit(t *testing.T, params zqic.TransportParams) {
	t.Helper()
	var reader zqic.StreamReader
	p := newServicePairWithParams(t, "udp4", params, func(r zqic.StreamReader) { reader = r })
	w := p.writer(t)
	prefix := strings.Repeat("a", int(min(params.InitialMaxData, params.InitialMaxStreamDataUni)))
	data := []byte(prefix + "tail")
	accepted := false
	if err := p.ends[0].Append(w, data, nil, func(n int, err error) {
		if err != nil || n != len(data) {
			t.Fatalf("local append accepted %d, %v", n, err)
		}
		accepted = true
		if err := w.CloseWrite(); err != nil {
			t.Fatal(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool {
		a, b, err := reader.Peek()
		return accepted && err == nil && len(a)+len(b) == len(prefix)
	})
	p.awaitIdle(t)
	a, b, _ := reader.Peek()
	if string(a)+string(b) != prefix {
		t.Fatalf("received prefix %q %q", a, b)
	}
	if err := reader.Consume(len(prefix)); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool {
		a, b, err := reader.Peek()
		return err == nil && len(a)+len(b) == len("tail")
	})
	a, b, _ = reader.Peek()
	if string(a)+string(b) != "tail" {
		t.Fatalf("received suffix %q %q", a, b)
	}
	if err := reader.Consume(len(a) + len(b)); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool {
		_, _, err := reader.Peek()
		return err == io.EOF
	})
}

func TestServiceIdleGuardedAppend(t *testing.T) {
	p := newServicePair(t, "udp4", nil)
	p.awaitIdle(t)
	if err := p.ends[0].Wake(); err != nil {
		t.Fatal(err)
	}
	p.awaitIdle(t)
	w := p.writer(t)
	replies := 0
	err := p.ends[0].Append(w, []byte("ping"), func(zqic.StreamWriter) bool { return true }, func(n int, err error) {
		replies++
		if n != 4 || err != nil {
			t.Errorf("append accepted %d bytes, error %v", n, err)
		}
		// Leave the stream open. Only the append can wake this flight.
	})
	if err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return len(p.events[1].streamData) >= 4 })
	if got := string(p.events[1].streamData); got != "ping" || replies != 1 {
		t.Fatalf("received %q, replies %d", got, replies)
	}
	p.awaitIdle(t)
	p.ends[0].Close()
	p.pollUntil(t, func() bool { _, live := p.refs[0].Flight(); return !live })
}

func TestServiceIdleFlightOutput(t *testing.T) {
	p := newServicePair(t, "udp6", nil)
	client, server := p.flights[0], p.flights[1]
	p.awaitIdle(t)
	st, err := client.OpenUniStream()
	if err != nil || !client.SendStream(st.ID, 0, []byte("ordered"), true) {
		t.Fatal("stream admission", err)
	}
	p.pollUntil(t, func() bool { return p.events[1].streamFin })
	if got := string(p.events[1].streamData); got != "ordered" {
		t.Fatalf("stream delivered %q", got)
	}

	p.awaitIdle(t)
	if err := server.QueueDatagram([]byte("message")); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return len(p.events[0].datagramData) != 0 })
	if got := string(p.events[0].datagramData); got != "message" {
		t.Fatalf("DATAGRAM delivered %q", got)
	}

	p.awaitIdle(t)
	cid, _ := zqic.NewConnID([]byte("c2"))
	if _, err := p.refs[0].IssueCID(cid, [16]byte{1}); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return server.SetPeerCID(cid) == nil })

	p.awaitIdle(t)
	if n, err := server.WriteCrypto([]byte("record")); n != 6 || err != nil {
		t.Fatal("CRYPTO admission", n, err)
	}
	var record []byte
	p.pollUntil(t, func() bool {
		record = client.ReadCrypto()
		return len(record) != 0
	})
	if string(record) != "record" {
		t.Fatalf("CRYPTO delivered %q", record)
	}

	p.awaitIdle(t)
	w := p.writer(t)
	if err := w.ResetWrite(17); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return p.events[1].resetCode != 0 })
	if h := &p.events[1]; h.resetStreamID != w.ID() || h.resetCode != 17 {
		t.Fatalf("stream %d reset with %d", h.resetStreamID, h.resetCode)
	}
}

func TestServiceIdleStreamStop(t *testing.T) {
	var reader zqic.StreamReader
	p := newServicePair(t, "udp4", func(r zqic.StreamReader) { reader = r })
	w := p.writer(t)
	if n, err := w.Write([]byte("ab")); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	p.pollUntil(t, func() bool { return reader != (zqic.StreamReader{}) })
	p.awaitIdle(t)
	if n, err := w.Write(nil); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	if err := reader.Consume(3); err != zqic.ErrOutOfWindow {
		t.Fatal("oversize consume", err)
	}
	if err := reader.Consume(1); err != nil {
		t.Fatal(err)
	}
	if err := p.runtime.Poll(); !iox.IsWouldBlock(err) {
		t.Fatal("empty write and read below the credit threshold woke the service", err)
	}
	if err := reader.StopRead(31); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return w.Writable() == io.ErrClosedPipe })
	p.awaitIdle(t)
	if err := reader.StopRead(31); err != nil {
		t.Fatal(err)
	}
	if err := w.ResetWrite(31); err != nil {
		t.Fatal(err)
	}
	if err := p.runtime.Poll(); !iox.IsWouldBlock(err) {
		t.Fatal("repeating the settled stop and reset woke the service", err)
	}
}

func TestServiceStopReadAfterPeerFIN(t *testing.T) {
	for _, tc := range []struct {
		name string
		uni  bool
	}{{"bidirectional send half open", false}, {"peer stream slot due", true}} {
		t.Run(tc.name, func(t *testing.T) {
			var reader zqic.StreamReader
			params := appParams()
			params.InitialMaxStreamsUni = 1
			p := newServicePairWithParams(t, "udp4", params, func(r zqic.StreamReader) { reader = r })
			client := p.flights[0]
			open := client.OpenStream
			if tc.uni {
				open = client.OpenUniStream
			}
			st, err := open()
			if err != nil || !client.SendStream(st.ID, 0, []byte("x"), true) {
				t.Fatal("send through FIN", err)
			}
			p.pollUntil(t, func() bool { return reader != (zqic.StreamReader{}) })
			p.awaitIdle(t)
			if err := reader.StopRead(31); err != nil {
				t.Fatal(err)
			}
			if !tc.uni {
				if err := p.runtime.Poll(); !iox.IsWouldBlock(err) {
					t.Fatal("discarding buffered FIN woke the still-open stream", err)
				}
				return
			}
			p.pollUntil(t, func() bool {
				next, err := open()
				if err == zqic.ErrStreamLimit {
					return false
				}
				if err != nil || next.ID != st.ID+4 {
					t.Fatalf("next stream %v, %v", next, err)
				}
				return true
			})
		})
	}
}

func TestServiceBlockedAppendWaitsForGrantWake(t *testing.T) {
	params := appParams()
	params.InitialMaxData = 0
	p := newServicePairWithParams(t, "udp4", params, nil)
	p.awaitIdle(t)
	w := p.writer(t)
	allowed := true
	var checks, replies int
	if err := p.ends[0].Append(w, []byte("abcdef"), func(zqic.StreamWriter) bool {
		checks++
		return allowed
	}, func(n int, err error) {
		replies++
		if n != 4 || err != zqic.ErrAppendDenied {
			t.Fatalf("parked append returned %d, %v", n, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return checks != 0 })
	if n, err := w.Write([]byte("z")); n != 0 || !iox.IsWouldBlock(err) {
		t.Fatal("full local window", n, err)
	}
	allowed = false
	// The admitted prefix can elicit an ACK for DATA_BLOCKED. Neither
	// that ACK nor the host completion should recheck the parked suffix.
	p.awaitIdle(t)
	if err := p.runtime.Poll(); !iox.IsWouldBlock(err) || checks != 1 || replies != 0 {
		t.Fatalf("idle poll returned %v with %d checks and %d replies", err, checks, replies)
	}
	if err := p.ends[0].Wake(); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return replies != 0 })
	if checks != 2 || replies != 1 {
		t.Fatalf("explicit grant wake produced %d checks and %d replies", checks, replies)
	}
}

func TestServiceAppendRefusal(t *testing.T) {
	p := newServicePair(t, "udp4", nil)
	w := p.writer(t)
	done := func(int, error) { t.Error("refused append called done") }
	if err := p.ends[1].Append(w, nil, nil, done); err != zqic.ErrInvalidTransition {
		t.Fatal("foreign writer", err)
	}
	s := p.ends[0]
	if err := s.Append(w, nil, nil, nil); err != zqic.ErrInvalidTransition {
		t.Fatal("missing completion", err)
	}
	if err := w.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(w, nil, nil, done); err != io.ErrClosedPipe {
		t.Fatal("finished writer", err)
	}
	s.Close()
	if err := s.Append(w, nil, nil, done); err != urex.ErrClosed {
		t.Fatal("closed owner", err)
	}
}

func TestServiceAppendOnClosedWriter(t *testing.T) {
	for _, tc := range []struct {
		name        string
		end         func(zqic.StreamWriter) error
		duringGrant bool
	}{
		{"FIN before retry", zqic.StreamWriter.CloseWrite, false},
		{"reset before retry", func(w zqic.StreamWriter) error { return w.ResetWrite(23) }, false},
		{"prefix before retry", func(w zqic.StreamWriter) error { return w.ResetWriteAt(23, 2) }, false},
		{"FIN during grant", zqic.StreamWriter.CloseWrite, true},
		{"reset during grant", func(w zqic.StreamWriter) error { return w.ResetWrite(23) }, true},
		{"prefix during grant", func(w zqic.StreamWriter) error { return w.ResetWriteAt(23, 2) }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := appParams()
			params.InitialMaxData = 0
			params.ReliableResetEnabled = true
			p := newServicePairWithParams(t, "udp4", params, nil)
			p.awaitIdle(t)
			s, w := p.ends[0], p.writer(t)
			var checks, replies int
			err := s.Append(w, []byte("abcdef"), func(w zqic.StreamWriter) bool {
				checks++
				if checks == 1 {
					return true
				}
				if tc.duringGrant {
					if err := tc.end(w); err != nil {
						t.Fatal(err)
					}
				}
				return false
			}, func(n int, err error) {
				replies++
				if n != 4 || err != io.ErrClosedPipe {
					t.Errorf("closed writer returned %d, %v", n, err)
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			p.pollUntil(t, func() bool { return checks != 0 })
			wantChecks := 1
			if tc.duringGrant {
				wantChecks++
				err = s.Wake()
			} else {
				err = tc.end(w)
			}
			if err != nil {
				t.Fatal(err)
			}
			p.pollUntil(t, func() bool { return replies != 0 })
			if checks != wantChecks || replies != 1 {
				t.Fatalf("got %d grant checks and %d replies", checks, replies)
			}
		})
	}
}

func TestServiceCloseRevokesLocalWork(t *testing.T) {
	var reader zqic.StreamReader
	p := newServicePair(t, "udp4", func(r zqic.StreamReader) { reader = r })
	if n, err := p.writer(t).Write([]byte("in")); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	p.pollUntil(t, func() bool { return reader != (zqic.StreamReader{}) })
	p.awaitIdle(t)
	f := p.flights[1]
	st, err := f.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	w, err := f.StreamWriter(st.ID)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := f.OpenUniStream()
	if err != nil {
		t.Fatal(err)
	}
	p.ends[1].Close()
	check := func(op string, err error) {
		t.Helper()
		if err != zqic.ErrInvalidTransition {
			t.Errorf("%s after service close returned %v", op, err)
		}
	}
	n, err := w.Write([]byte("late"))
	check("write", err)
	if n != 0 {
		t.Errorf("writer accepted %d bytes after service close", n)
	}
	if f.SendStream(raw.ID, 0, []byte("late"), true) {
		t.Error("SendStream accepted data after service close")
	}
	check("writable", w.Writable())
	check("FIN", w.CloseWrite())
	check("reset", w.ResetWrite(19))
	_, _, err = reader.Peek()
	check("peek", err)
	check("consume", reader.Consume(1))
	check("stop", reader.StopRead(19))
	_, err = f.StreamReader(reader.ID())
	check("reader lookup", err)
	_, err = f.StreamWriter(st.ID)
	check("writer lookup", err)
	_, err = f.OpenStream()
	check("open", err)
	check("DATAGRAM", f.QueueDatagram(nil))
	n, err = f.WriteCrypto([]byte("late"))
	check("CRYPTO", err)
	if n != 0 {
		t.Errorf("accepted %d CRYPTO bytes", n)
	}
	cid, _ := zqic.NewConnID([]byte("s2"))
	_, err = p.refs[1].IssueCID(cid, [16]byte{1})
	check("issue CID", err)
	peer, _ := zqic.NewConnID([]byte("cl"))
	check("select CID", f.SetPeerCID(peer))
	check("key update", f.InitiateKeyUpdate(time.Now()))
	check("application close", f.Close(0, nil, time.Now()))
	check("transport close", f.CloseTransport(zqic.NoError, time.Now()))
	body := []byte{byte(zqic.FrameDatagram), 'x'}
	keys := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
	packet := sealApplicationPacket(t, keys, "sv", 100, body)
	var scratch [1200]byte
	if err := f.OpenPacket(scratch[:], packet, 3, time.Now()); err != urex.ErrClosed {
		t.Errorf("protected input after shutdown returned %v", err)
	}
	if err := f.Receive(101, body, time.Now()); err != urex.ErrClosed || len(p.events[1].datagramData) != 0 {
		t.Errorf("authenticated input after shutdown returned %v, datagram %q", err, p.events[1].datagramData)
	}
	p.pollUntil(t, func() bool { return f.State() == zqic.ConnClosed })
	if f.Err() != urex.ErrClosed || !p.events[1].connClosed {
		t.Fatalf("retirement returned %v, close callback %v", f.Err(), p.events[1].connClosed)
	}
}

func TestServiceCloseDuringStreamDelivery(t *testing.T) {
	for _, tc := range []struct {
		name, data, want string
		offset, reliable uint64
	}{
		{"stream introduction", "abc", "", 0, 0},
		{"first of two spans", "ghij", "abcdefgh", 6, 0},
		{"end of reliable prefix", "gh", "abcdefgh", 6, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := boundServicePair(t, "udp4", 1, 0, nil)
			s := p.ends[0]
			h := new(closingStreamHandler)
			f := smallReceiveFlight(t, h)
			now := time.Now()
			if tc.offset > 0 {
				if err := f.Receive(0, appStream(1, 0, "abcdef", false), now); err != nil {
					t.Fatal(err)
				}
				var buf [1200]byte
				draft, wire := appPrepare(t, f, buf[:], now)
				appSent(t, appPublish(t, draft, now), len(wire))
				if tc.reliable != 0 {
					n := zqic.EncodeResetStreamAtFrame(buf[:], zqic.ResetStreamAtFrame{StreamID: 1, ErrorCode: 7, FinalSize: tc.reliable, ReliableSize: tc.reliable})
					if err := f.Receive(1, buf[:n], now); err != nil {
						t.Fatal(err)
					}
				}
				h.onData = s.Close
			} else {
				h.onOpen = s.Close
			}
			peer, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			path := zqic.DatagramPath{Local: s.LocalAddr(), Peer: peer.LocalAddr().(*net.UDPAddr).AddrPort()}
			if _, err := s.Adopt(path, f); err != nil {
				t.Fatal(err)
			}
			if err := p.runtime.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			body := appStream(1, tc.offset, tc.data, tc.reliable == 0)
			body = append(body, byte(zqic.FrameDatagramLen), 1, 'x', byte(zqic.FrameApplicationClose), 17, 0)
			keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
			wire := sealApplicationPacket(t, keys, "rx", 2, body)
			if _, err := peer.WriteToUDPAddrPort(wire, path.Local); err != nil {
				t.Fatal(err)
			}
			p.pollUntil(t, func() bool { return f.State() == zqic.ConnClosed })
			if string(h.streamData) != tc.want || h.streamFin || h.resetCode != 0 || len(h.datagramData) != 0 {
				t.Errorf("got data %q, FIN %t, reset %d, datagram %q", h.streamData, h.streamFin, h.resetCode, h.datagramData)
			}
			if h.closeCalls != 1 || h.closeCode != uint64(zqic.InternalError) || f.Err() != urex.ErrClosed {
				t.Fatalf("connection close: %d callbacks, code %d, cause %v", h.closeCalls, h.closeCode, f.Err())
			}
		})
	}
}

func TestServiceCloseWithHeldInput(t *testing.T) {
	for _, stop := range []bool{false, true} {
		t.Run(fmt.Sprintf("close=%t", stop), func(t *testing.T) {
			p := boundServicePair(t, "udp4", 1, 0, nil)
			s := p.ends[0]
			h := new(testHandler)
			f := routedFlight(t, zqic.ClientRole, "cl", "sv", 0, h)
			path := zqic.DatagramPath{Local: s.LocalAddr(), Peer: p.ends[1].LocalAddr()}
			if _, err := s.Adopt(path, f); err != nil {
				t.Fatal(err)
			}
			if err := p.runtime.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := f.QueueDatagram([]byte("out")); err != nil {
				t.Fatal(err)
			}
			if err := p.runtime.Poll(); err != nil {
				t.Fatal(err)
			}
			// Packet zero is published. Its ACK and the following DATAGRAM
			// must both wait for the host to report the send.
			var ack [32]byte
			body := append(appSingleACK(ack[:], 0), byte(zqic.FrameDatagram), 'x')
			if err := f.Receive(0, body, time.Now()); err != nil || len(h.datagramData) != 0 {
				t.Fatalf("input before host completion: %q, %v", h.datagramData, err)
			}
			if stop {
				s.Close()
				p.pollUntil(t, func() bool { return f.State() == zqic.ConnClosed })
				if len(h.datagramData) != 0 || !h.connClosed || f.Err() != urex.ErrClosed {
					t.Fatalf("input after shutdown: %q, close %t, cause %v", h.datagramData, h.connClosed, f.Err())
				}
			} else {
				p.pollUntil(t, func() bool { return len(h.datagramData) != 0 })
				if string(h.datagramData) != "x" || f.BytesInFlight() != 0 {
					t.Fatalf("live service: datagram %q, %d bytes in flight", h.datagramData, f.BytesInFlight())
				}
			}
		})
	}
}

func TestServiceRuntimeStopAfterAppend(t *testing.T) {
	p := newServicePair(t, "udp4", nil)
	p.awaitIdle(t)
	w := p.writer(t)
	calls := 0
	if err := p.ends[0].Append(w, []byte("data"), nil, func(n int, err error) {
		calls++
		if n != 4 || err != nil {
			t.Errorf("append returned %d, %v", n, err)
		}
		// The host will refuse the packet before the driver's stop callback.
		// The fixture rejects any extra OnError report.
		p.runtime.Stop()
	}); err != nil {
		t.Fatal(err)
	}
	if err := p.runtime.Poll(); err != nil {
		t.Fatal(err)
	}
	if err := p.runtime.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || p.flights[0].CloseCause() != urex.ErrClosed || len(p.events[1].streamData) != 0 {
		t.Fatalf("replies %d, cause %v, peer received %q", calls, p.flights[0].CloseCause(), p.events[1].streamData)
	}
}

func TestServiceSubmissionCapacity(t *testing.T) {
	for _, action := range []string{"resume", "reset", "close"} {
		t.Run(action, func(t *testing.T) {
			p := newServicePair(t, "udp4", nil)
			p.awaitIdle(t)
			w := p.writer(t)

			// Leave the receives armed but hold every request context
			// that TrySubmit could use for the first protected packet.
			ring := p.runtime.Ring()
			var held []*uring.ExtSQE
			for ext := ring.ExtSQE(); ext != nil; ext = ring.ExtSQE() {
				held = append(held, ext)
			}
			release := func() {
				for _, ext := range held {
					ring.PutExtSQE(ext)
				}
				held = nil
			}
			defer release()
			if len(held) == 0 {
				t.Fatal("no submission capacity to withhold")
			}
			var checks, replies, accepted int
			var result error
			err := p.ends[0].Append(w, []byte("abcdef"), func(zqic.StreamWriter) bool {
				checks++
				return true
			}, func(n int, err error) {
				replies++
				accepted, result = n, err
			})
			if err != nil {
				t.Fatal(err)
			}
			p.pollUntil(t, func() bool { return checks > 0 && p.pollIdle(t) })
			peer := &p.events[1]
			if checks != 1 || replies != 0 || p.flights[0].BytesInFlight() != 0 || len(peer.streamData) != 0 {
				t.Fatalf("blocked send advanced: checks %d, replies %d, peer received %q", checks, replies, peer.streamData)
			}

			var want error
			switch action {
			case "reset":
				if err := w.ResetWrite(19); err != nil {
					t.Fatal(err)
				}
				want = io.ErrClosedPipe
			case "close":
				p.ends[0].Close()
				want = urex.ErrClosed
			}
			if want != nil {
				// The suffix can retire even while the host is blocked.
				p.pollUntil(t, func() bool { return replies > 0 })
			}
			release()
			wantData, wantN := "", 4
			switch action {
			case "resume":
				wantData, wantN = "abcdef", 6
				p.pollUntil(t, func() bool { return len(peer.streamData) >= wantN })
			case "reset":
				p.pollUntil(t, func() bool { return peer.resetCode == 19 })
			}
			if err := p.runtime.Shutdown(); err != nil {
				t.Fatal(err)
			}
			if replies != 1 || accepted != wantN || result != want || string(peer.streamData) != wantData {
				t.Fatalf("replies %d, append (%d, %v), peer received %q", replies, accepted, result, peer.streamData)
			}
		})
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
	if n, err := w.Write([]byte("x")); n != 0 || err != zqic.ErrInvalidTransition {
		t.Fatalf("write while the target awaits release returned %d, %v", n, err)
	}
	if err := p.ends[0].Wake(); err != urex.ErrClosed {
		t.Fatal("closed wake", err)
	}
	p.pollUntil(t, func() bool { return settled != 0 && p.flights[0].State() == zqic.ConnClosed })
	if err := p.runtime.Shutdown(); err != nil || settled != 1 || p.flights[0].CloseCause() != urex.ErrClosed {
		t.Fatalf("retirement: %v, replies %d, connection cause %v", err, settled, p.flights[0].CloseCause())
	}
}

func TestServiceCloseDuringGrant(t *testing.T) {
	t.Run("deny", func(t *testing.T) { testServiceCloseDuringGrant(t, false) })
	t.Run("permit", func(t *testing.T) { testServiceCloseDuringGrant(t, true) })
}

func testServiceCloseDuringGrant(t *testing.T, allow bool) {
	params := appParams()
	params.InitialMaxData = 0
	p := newServicePairWithLimits(t, "udp4", params, params, nil, 4, 2)
	s := p.ends[0]
	var replies [2]int
	done := func(i, want int) func(int, error) {
		return func(n int, err error) {
			replies[i]++
			if n != want || err != urex.ErrClosed || replies[i] != 1 {
				t.Fatalf("writer %d returned (%d, %v), replies %v", i, n, err, replies)
			}
		}
	}
	// Park an unguarded suffix before the next writer's first grant check.
	w := p.writer(t)
	if err := s.Append(w, []byte("abcde"), nil, done(0, 4)); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return w.Writable() == iox.ErrWouldBlock })
	if replies[0] != 0 {
		t.Fatal("parked append completed before service close")
	}
	grant := func(zqic.StreamWriter) bool {
		s.Close()
		return allow
	}
	if err := s.Append(p.writer(t), []byte("x"), grant, done(1, 0)); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return replies == [2]int{1, 1} })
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
			if calls != 1 || accepted != 4 || outcome != want || f.CloseCause() != cause {
				t.Fatalf("retirement returned %d, %v in %d callbacks, connection cause %v", accepted, outcome, calls, f.CloseCause())
			}
			if err := p.runtime.Shutdown(); err != nil || calls != 1 {
				t.Fatal("after shutdown", calls, err)
			}
		})
	}
}

func TestServiceCloseCauseWithParkedAppend(t *testing.T) {
	for _, tc := range []struct {
		name        string
		closer      int
		application bool
		want        error
	}{
		{"local application", 0, true, zqic.ApplicationCloseError{Code: 7}},
		{"peer application", 1, true, zqic.ApplicationCloseError{Code: 7, Remote: true}},
		{"local transport", 0, false, zqic.TransportCloseError{Code: 7}},
		{"peer transport", 1, false, zqic.TransportCloseError{Code: 7, Remote: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := appParams()
			server.InitialMaxData = 0
			p := newServicePairWithLimits(t, "udp4", appParams(), server, nil, 4, 1)
			w := p.writer(t)
			calls := 0
			if err := p.ends[0].Append(w, []byte("abcdef"), nil, func(n int, err error) {
				calls++
				if n != 4 || err != tc.want {
					t.Errorf("append = (%d, %v), want (4, %v)", n, err, tc.want)
				}
			}); err != nil {
				t.Fatal(err)
			}
			p.pollUntil(t, func() bool { return w.Writable() == iox.ErrWouldBlock })
			closer := p.flights[tc.closer]
			var err error
			if tc.application {
				err = closer.Close(7, nil, time.Now())
			} else {
				err = closer.CloseTransport(7, time.Now())
			}
			if err != nil {
				t.Fatal(err)
			}
			p.pollUntil(t, func() bool { return calls != 0 })
			f := p.flights[0]
			if calls != 1 || f.CloseCause() != tc.want || f.Err() != nil || p.events[0].closeCode != 7 {
				t.Fatal("owner close", calls, f.CloseCause(), f.Err(), p.events[0].closeCode)
			}
			if err := p.runtime.Shutdown(); err != nil || calls != 1 || f.CloseCause() != tc.want {
				t.Fatal("shutdown", err, calls, f.CloseCause())
			}
		})
	}
}

func TestServiceShorterPeerCID(t *testing.T) {
	p := boundServicePair(t, "udp4", 1, 0, nil)
	peer := openingPeer(t)
	path := zqic.DatagramPath{Local: p.ends[0].LocalAddr(), Peer: peer.LocalAddr().(*net.UDPAddr).AddrPort()}
	f, short := clientWithCIDChoice(t, time.Now(), shortCIDPacketSize)
	if _, err := p.ends[0].Adopt(path, f); err != nil {
		t.Fatal(err)
	}
	if err := p.runtime.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return p.pollIdle(t) })
	if at, ok := f.NextDeadline(time.Now()); ok {
		t.Fatal("unexpected wake", at)
	}
	if err := f.SetPeerCID(short); err != nil {
		t.Fatal(err)
	}
	keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
	packet := p.readPortPacket(t, peer, path.Local, keys)
	if packet.dcid != "sv" || packet.Size != shortCIDPacketSize || !packet.ordinary {
		t.Fatalf("sent %d bytes to %q", packet.Size, packet.dcid)
	}
}

func TestServiceHandoffPreferredAddressCID(t *testing.T) {
	token := [16]byte{1, 2, 3, 4}
	server := peerPreferredParams(t, "sv", token)
	if err := server.ValidatePeer(zqic.ServerRole, []byte("sv"), []byte("original"), nil); err != nil {
		t.Fatal(err)
	}
	p := newServicePairWithLimits(t, "udp4", appParams(), server, nil, 4, 0)
	cid, ok := server.PreferredAddressCID()
	if !ok {
		t.Fatal("missing preferred-address CID")
	}
	if err := p.flights[0].SetPeerCID(cid); err != nil {
		t.Fatal("select CID from the authenticated parameters before any NEW_CONNECTION_ID", err)
	}
	if err := p.flights[0].QueueDatagram([]byte("same path")); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return len(p.events[1].datagramData) != 0 })
	if got := string(p.events[1].datagramData); got != "same path" {
		t.Fatalf("peer received %q", got)
	}
	p.awaitIdle(t)
}

func TestServicePortChangeAfterHandoff(t *testing.T) {
	p := boundServicePair(t, "udp4", 1, 0, nil)
	path := zqic.DatagramPath{Local: p.ends[1].LocalAddr(), Peer: p.ends[0].LocalAddr()}
	peer := openingPeer(t)
	keys := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
	f := handoffServer(t, peerPreferredParams(t, "sv", [16]byte{1}))
	ping := []byte{byte(zqic.FramePing)}
	var scratch [1200]byte
	if err := f.OpenPacket(scratch[:], sealApplicationPacket(t, keys, "pa", 0, ping), 3, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ends[1].Adopt(path, f); err != nil {
		t.Fatal(err)
	}
	if err := p.runtime.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	ask := append([]byte{byte(zqic.FramePathChallenge)}, "new-port"...)
	wire := sealApplicationPacket(t, keys, "pa", 1, append(ask, ping...))
	if _, err := peer.WriteToUDPAddrPort(wire, path.Local); err != nil {
		t.Fatal(err)
	}
	probe := p.readPortPacket(t, peer, path.Local, keys)
	if probe.dcid != "cl" || len(probe.challenge) != 8 || string(probe.response) != "new-port" || probe.largestACK != 1 || probe.Size > 3*len(wire) {
		t.Fatalf("%d bytes to CID %q with challenge %x, response %q and largest ACK %d", probe.Size, probe.dcid, probe.challenge, probe.response, probe.largestACK)
	}
}

func TestServiceACKAfterEviction(t *testing.T) {
	p := boundServicePair(t, "udp4", 1, 0, nil)
	peer := openingPeer(t)
	path := zqic.DatagramPath{Local: p.ends[0].LocalAddr(), Peer: peer.LocalAddr().(*net.UDPAddr).AddrPort()}
	keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
	h := new(datagramObserver)
	f := routedFlight(t, zqic.ClientRole, "cl", "sv", 0, h)
	packet := func(pn uint64, data byte) []byte {
		return sealApplicationPacket(t, keys, "cl", pn, []byte{byte(zqic.FrameDatagram), data})
	}
	padding := func(pn uint64) []byte {
		return sealApplicationPacket(t, keys, "cl", pn, []byte{byte(zqic.FramePadding)})
	}
	var scratch [1200]byte
	open := func(wire []byte) {
		t.Helper()
		if err := f.OpenPacket(scratch[:], wire, 3, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	// Seal in number order and delay delivery of packets 1 and 3.
	original := packet(0, 'a')
	open(original)
	delayed := packet(1, 'b')
	open(padding(2))
	merge := packet(3, 'c')
	for pn := uint64(4); pn <= 64; pn += 2 {
		open(padding(pn))
	}
	open(delayed)
	if _, err := p.ends[0].Adopt(path, f); err != nil {
		t.Fatal(err)
	}
	if err := p.runtime.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		if ack := p.readPortPacket(t, peer, path.Local, keys); ack.smallestACK != 1 || ack.largestACK != 64 {
			t.Fatal("ACK across handoff", ack)
		}
	}
	check()
	// Replay the discarded packet on the socket, then merge the two
	// lowest runs. Only the new DATAGRAM should reach the handler.
	for _, wire := range [][]byte{original, merge} {
		if _, err := peer.WriteToUDPAddrPort(wire, path.Local); err != nil {
			t.Fatal(err)
		}
	}
	check()
	if h.calls != 3 || string(h.datagramData) != "abc" {
		t.Fatalf("received %d callbacks with %q", h.calls, h.datagramData)
	}
}

func TestServiceAdoptDuringPacket(t *testing.T) {
	p := boundServicePair(t, "udp4", 1, 0, nil)
	peer := openingPeer(t)
	path := zqic.DatagramPath{Local: p.ends[1].LocalAddr(), Peer: peer.LocalAddr().(*net.UDPAddr).AddrPort()}
	h := new(firstDatagramHandler)
	f := routedFlight(t, zqic.ServerRole, "sv", "cl", 0, h)
	h.onFirst = func() {
		if _, err := p.ends[1].Adopt(path, f); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.runtime.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	body := append([]byte{byte(zqic.FrameDatagramLen), 1, 'x', byte(zqic.FramePathChallenge)}, "original"...)
	if err := f.Receive(0, body, time.Now()); err != nil {
		t.Fatal(err)
	}
	keys := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
	reply := p.readPortPacket(t, peer, path.Local, keys)
	if reply.dcid != "cl" || string(reply.response) != "original" || reply.Size != 1200 || reply.largestACK != 0 {
		t.Fatalf("received %d bytes to CID %q with response %q and largest ACK %d", reply.Size, reply.dcid, reply.response, reply.largestACK)
	}
}

func (p *servicePair) readPortPacket(t *testing.T, peer *net.UDPConn, local netip.AddrPort, keys *zqic.ApplicationKeys) portPacket {
	t.Helper()
	var packet portPacket
	p.pollUntil(t, func() bool {
		if err := peer.SetReadDeadline(time.Now().Add(time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		var wire [1200]byte
		n, from, err := peer.ReadFromUDPAddrPort(wire[:])
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return false
		}
		if err != nil || from != local {
			t.Fatal("packet source", from, err)
		}
		packet = decodePortPacket(t, wire[:n], keys, time.Now())
		return true
	})
	return packet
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

func TestServiceHandoffReceiveCapacity(t *testing.T) {
	p := newServicePair(t, "udp4", nil)
	if err := p.refs[0].Abort(urex.ErrClosed); err != nil {
		t.Fatal(err)
	}
	path := zqic.DatagramPath{Local: p.ends[0].LocalAddr(), Peer: p.ends[1].LocalAddr()}
	flight := func(cid string, localMax, peerMax uint64) *zqic.ApplicationFlight {
		t.Helper()
		local, peer := appParams(), appParams()
		local.InitialSourceCID, peer.InitialSourceCID = []byte(cid), []byte("sv")
		local.MaxUDPPayloadSize, peer.MaxUDPPayloadSize = localMax, peerMax
		cfg := appConfig(t, zqic.ClientRole, local, peer, nil)
		cfg.PeerCID, _ = zqic.NewConnID(peer.InitialSourceCID)
		f, err := zqic.NewApplicationFlight(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}

	large := flight("lg", serviceTestMaxPacket+1, serviceTestMaxPacket)
	if ref, err := p.ends[0].Adopt(path, large); err != zqic.ErrTransportParam || ref != (zqic.ConnRef{}) {
		t.Fatalf("one byte short: got reference %v and error %v", ref, err)
	}
	owner, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Adopt(path, large); err != nil {
		t.Fatal("caller could not register its flight after refusal", err)
	}

	exact := flight("eq", serviceTestMaxPacket, serviceTestMaxPacket+1)
	ref, err := p.ends[0].Adopt(path, exact)
	if err != nil {
		t.Fatal("exact local receive capacity and larger peer limit", err)
	}
	if got, ok := ref.Flight(); !ok || got != exact {
		t.Fatal("service did not register the supplied flight")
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

func TestServiceCloseDuringDeadline(t *testing.T) {
	p := boundServicePair(t, "udp4", 2, 0, nil)
	s := p.ends[0]
	path := zqic.DatagramPath{Local: s.LocalAddr(), Peer: p.ends[1].LocalAddr()}
	var causes []error
	for _, id := range []string{"aa", "bb"} {
		var f *zqic.ApplicationFlight
		h := &closeObserver{notify: func(_ zqic.ConnState, _ uint64, _ []byte) {
			causes = append(causes, f.Err())
			s.Close()
			if err := f.Receive(0, []byte{byte(zqic.FramePing)}, time.Now()); err != f.Err() {
				t.Errorf("input on terminated flight returned %v, want %v", err, f.Err())
			}
		}}
		f = routedFlight(t, zqic.ClientRole, id, "sv", 1000, h)
		f.Service(time.Now().Add(-time.Minute))
		if _, err := s.Adopt(path, f); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.runtime.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return len(causes) >= 2 })
	if len(causes) != 2 || causes[0] != zqic.ErrIdleTimeout || causes[1] != urex.ErrClosed {
		t.Fatalf("close causes in delivery order: %v", causes)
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
		if n != 0 || !errors.Is(err, zqic.ErrIdleTimeout) || f.CloseCause() != zqic.ErrIdleTimeout {
			t.Errorf("expired append accepted %d, error %v, connection cause %v", n, err, f.CloseCause())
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

func TestServiceStatelessResetSharedPeer(t *testing.T) {
	var reports []zqic.ConnRef
	p := boundServicePair(t, "udp4", 2, 0, func(ref zqic.ConnRef, err error) {
		if err != zqic.ErrStatelessReset {
			t.Errorf("unexpected service error: %v", err)
		}
		reports = append(reports, ref)
	})
	peer, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	path := zqic.DatagramPath{Local: p.ends[0].LocalAddr(), Peer: peer.LocalAddr().(*net.UDPAddr).AddrPort()}
	tokens := [2][16]byte{{1}, {2}}
	for i, id := range []string{"aa", "bb"} {
		p.flights[i] = resetFlight(t, id, tokens[i], time.Now(), 0)
		p.refs[i], err = p.ends[0].Adopt(path, p.flights[i])
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := p.runtime.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	for i, prefix := range []string{"xx", "aa"} {
		if _, err := peer.WriteToUDPAddrPort(resetPacket(prefix, tokens[i]), path.Local); err != nil {
			t.Fatal(err)
		}
		p.pollUntil(t, func() bool { return len(reports) > i })
		if reports[i] != p.refs[i] || p.flights[i].State() != zqic.ConnDraining {
			t.Fatalf("reset %d: reference %v, want %v, state %v", i, reports[i], p.refs[i], p.flights[i].State())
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
			wire = appendRetiredHandshake(wire, id, retiredSize)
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

func appendRetiredHandshake(b []byte, dcid string, payload int) []byte {
	b = append(b, 0xe0, 0, 0, 0, 1, byte(len(dcid)))
	b = append(b, dcid...)
	b = append(b, 2, 'c', 'l')
	b = zqic.AppendVarint(b, uint64(payload))
	return append(b, make([]byte, payload)...)
}

func TestServiceCoalescedPortAllowance(t *testing.T) {
	for _, tc := range []struct {
		name, network        string
		bytes, foreign, want int
	}{
		{"below", "udp4", 399, 0, 32},
		{"full", "udp6", 400, 0, 1200},
		{"other CID", "udp4", 399, 100, 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newServicePair(t, tc.network, nil)
			p.awaitIdle(t)
			server := p.ends[1].LocalAddr()
			peer, err := net.ListenUDP(tc.network, &net.UDPAddr{IP: server.Addr().AsSlice()})
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			client := p.flights[0]
			if err := client.QueueDatagram([]byte("port")); err != nil {
				t.Fatal(err)
			}
			var buf [1200]byte
			at := time.Now()
			draft, packet := appPrepare(t, client, buf[:], at)
			// Both CIDs are two bytes and the matching packet uses a two-byte Length.
			const header = 1 + 4 + 1 + 2 + 1 + 2 + 2
			wire := appendRetiredHandshake(nil, "sv", tc.bytes-header-len(packet))
			if tc.foreign != 0 {
				wire = appendRetiredHandshake(wire, "xx", tc.foreign)
			}
			wire = append(wire, packet...)
			if _, err := peer.WriteToUDPAddrPort(wire, server); err != nil {
				t.Fatal(err)
			}
			appSent(t, appPublish(t, draft, at), len(packet))
			// The client has moved. Its old port must no longer send newer ACKs.
			if err := p.refs[0].Abort(urex.ErrClosed); err != nil {
				t.Fatal(err)
			}
			read := func(accept func([]byte) bool) {
				t.Helper()
				p.pollUntil(t, func() bool {
					if err := peer.SetReadDeadline(time.Now().Add(time.Millisecond)); err != nil {
						t.Fatal(err)
					}
					n, _, err := peer.ReadFromUDPAddrPort(buf[:])
					if errors.Is(err, os.ErrDeadlineExceeded) {
						return false
					}
					if err != nil {
						t.Fatal(err)
					}
					return accept(buf[:n])
				})
			}
			read(func(packet []byte) bool {
				if len(packet) != tc.want || string(p.events[1].datagramData) != "port" {
					t.Fatalf("received %d-byte probe and delivered %q, want %d and port", len(packet), p.events[1].datagramData, tc.want)
				}
				return true
			})

			// After the challenge, each case has at most 1,165 bytes left.
			// Only a retired-space packet arrives to fund and wake this send.
			message := bytes.Repeat([]byte{'q'}, 1170)
			if err := p.flights[1].QueueDatagram(message); err != nil {
				t.Fatal(err)
			}
			p.pollUntil(t, func() bool {
				err := p.runtime.Poll()
				if err != nil && !iox.IsWouldBlock(err) {
					t.Fatal(err)
				}
				return iox.IsWouldBlock(err)
			})
			if _, err := peer.WriteToUDPAddrPort(appendRetiredHandshake(nil, "sv", 400), server); err != nil {
				t.Fatal(err)
			}
			keys := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
			read(func(packet []byte) bool {
				var scratch [1200]byte
				body, _, err := keys.OpenTo(scratch[:], packet, 3, time.Now(), time.Second)
				if err != nil {
					t.Fatal(err)
				}
				for len(body) != 0 {
					frame, n, err := zqic.ParseFrame(body)
					if err != nil {
						t.Fatal(err)
					}
					if frame.Type == zqic.FrameDatagram || frame.Type == zqic.FrameDatagramLen {
						if !bytes.Equal(frame.ParsedFrame().Data, message) {
							t.Fatal("unexpected application datagram")
						}
						return true
					}
					body = body[n:]
				}
				return false
			})
		})
	}
}

func TestServiceParkedAppendOffers(t *testing.T) {
	params := appParams()
	params.InitialMaxStreamDataUni = 0
	p := newServicePairWithLimits(t, "udp4", params, params, nil, 4, 3)
	p.awaitIdle(t)
	s := p.ends[0]
	a, b := p.writer(t), p.writer(t)
	var checks, replies [2]int
	revoke := false
	for i, w := range []zqic.StreamWriter{a, b} {
		err := s.Append(w, []byte("abcdef"), func(zqic.StreamWriter) bool {
			checks[i]++
			return !revoke
		}, func(n int, err error) {
			replies[i]++
			want := io.ErrClosedPipe
			if i == 1 {
				want = zqic.ErrAppendDenied
			}
			if n != 4 || err != want {
				t.Errorf("writer %d returned (%d, %v), want (4, %v)", i, n, err, want)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	p.pollUntil(t, func() bool { return checks[0] != 0 && checks[1] != 0 })

	// Only the bidirectional stream can send. Its ACK must resume its own suffix.
	stream, err := p.flights[0].OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	active, err := p.flights[0].StreamWriter(stream.ID)
	if err != nil {
		t.Fatal(err)
	}
	var offers, completed int
	if err := s.Append(active, []byte("123456"), func(zqic.StreamWriter) bool {
		offers++
		return true
	}, func(n int, err error) {
		completed++
		if n != 6 || err != nil {
			t.Errorf("active append returned (%d, %v)", n, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return completed != 0 && len(p.events[1].streamData) >= 6 })
	p.awaitIdle(t)
	if got := string(p.events[1].streamData); got != "123456" || offers != 2 || completed != 1 {
		t.Errorf("active stream delivered %q in %d offers and %d completions", got, offers, completed)
	}

	// Finishing a moves b into its slot. A later wake must still find b.
	if err := a.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return replies[0] != 0 })
	if checks != [2]int{1, 1} || replies != [2]int{1, 0} {
		t.Errorf("unrelated work reached parked writers: checks %v, replies %v", checks, replies)
	}
	revoke = true
	for range 2 {
		if err := s.Wake(); err != nil {
			t.Fatal(err)
		}
	}
	p.pollUntil(t, func() bool { return replies[1] != 0 })
	if checks != [2]int{1, 2} || replies != [2]int{1, 1} {
		t.Fatalf("after grant wake: checks %v, replies %v", checks, replies)
	}
}

func TestServiceAppendWakeDuringGrant(t *testing.T) {
	params := appParams()
	params.InitialMaxData = 0
	p := newServicePairWithParams(t, "udp4", params, nil)
	p.awaitIdle(t)
	s, w := p.ends[0], p.writer(t)
	var checks, replies int
	if err := s.Append(w, []byte("abcdef"), func(zqic.StreamWriter) bool {
		checks++
		if checks == 1 {
			if err := s.Wake(); err != nil {
				t.Fatal(err)
			}
			return true
		}
		return false
	}, func(n int, err error) {
		replies++
		if n != 4 || err != zqic.ErrAppendDenied {
			t.Errorf("withdrawn suffix returned (%d, %v)", n, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return replies != 0 })
	if checks != 2 || replies != 1 {
		t.Fatalf("got %d grant checks and %d completions", checks, replies)
	}
}

func TestServiceAppendRetireDuringGrant(t *testing.T) {
	params := appParams()
	params.InitialMaxData = 0
	p := newServicePairWithLimits(t, "udp4", params, params, nil, 4, 3)
	p.awaitIdle(t)
	cause := errors.New("aborted during grant")
	var replies [3]int
	var checks int
	for i := range replies {
		w := p.writer(t)
		if err := p.ends[0].Append(w, []byte("abcde"), func(zqic.StreamWriter) bool {
			checks++
			// On the second pass one suffix has parked again, one is
			// in this grant and one is still waiting in the batch.
			if checks == len(replies)+2 {
				if err := p.refs[0].Abort(cause); err != nil {
					t.Fatal(err)
				}
			}
			return true
		}, func(n int, err error) {
			replies[i]++
			if n != 4 || err != cause || replies[i] != 1 {
				t.Fatalf("writer %d reply %d returned (%d, %v)", i, replies[i], n, err)
			}
		}); err != nil {
			t.Fatal(err)
		}
	}
	p.pollUntil(t, func() bool { return checks >= len(replies) })
	if err := p.ends[0].Wake(); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return replies == [3]int{1, 1, 1} })
	if checks != len(replies)+2 {
		t.Fatalf("got %d grant checks", checks)
	}
}

func TestServiceAppendSharedACKAbort(t *testing.T) {
	p := boundServicePair(t, "udp4", 1, 2, nil)
	cause := errors.New("aborted from OnWritable")
	var wakes int
	p.adopt(t, appParams(), appParams(), 4, nil, func(zqic.StreamWriter) {
		wakes++
		if err := p.refs[0].Abort(cause); err != nil {
			t.Fatal(err)
		}
	})
	p.awaitIdle(t)

	// The two windows fit in one packet. The first writable callback can
	// detach their shared route before either parked suffix gets an offer.
	var checks, replies [2]int
	for i := range checks {
		w := p.writer(t)
		if n, err := w.Write([]byte("abcd")); n != 4 || err != nil {
			t.Fatal(n, err)
		}
		if err := w.Writable(); err != iox.ErrWouldBlock {
			t.Fatal(err)
		}
		if err := p.ends[0].Append(w, []byte("!"), func(zqic.StreamWriter) bool {
			checks[i]++
			return true
		}, func(n int, err error) {
			replies[i]++
			if n != 0 || err != cause {
				t.Errorf("writer %d returned (%d, %v)", i, n, err)
			}
		}); err != nil {
			t.Fatal(err)
		}
	}
	p.pollUntil(t, func() bool { return replies[0] != 0 && replies[1] != 0 })
	if wakes != 1 || checks != [2]int{1, 1} || replies != [2]int{1, 1} {
		t.Fatalf("wakes %d, grant checks %v, replies %v", wakes, checks, replies)
	}
}

func (p *servicePair) adoptAppendClient(t testing.TB, params zqic.TransportParams) (zqic.ConnRef, *zqic.ApplicationFlight) {
	t.Helper()
	local, peer := params, params
	local.InitialSourceCID, peer.InitialSourceCID = []byte("aa"), []byte("bb")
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
	return ref, f
}

func TestServiceAppendUnrelatedRetirement(t *testing.T) {
	// Retiring an idle connection should leave the same notifications in
	// place, whichever order the owner uses for them.
	run := func(retire bool) [3]zqic.StreamID {
		var order [3]zqic.StreamID
		p := boundServicePair(t, "udp4", 2, len(order), nil)
		params := appParams()
		params.InitialMaxData = 0
		p.adopt(t, params, params, 4, nil, nil)
		other, _ := p.adoptAppendClient(t, params)
		var checks, replies int
		a, b, c := p.writer(t), p.writer(t), p.writer(t)
		for _, w := range []zqic.StreamWriter{a, b, c} {
			var replied bool
			err := p.ends[0].Append(w, []byte("abcde"), func(zqic.StreamWriter) bool {
				checks++
				return true
			}, func(n int, err error) {
				if n != 4 || err != io.ErrClosedPipe || replied {
					t.Fatalf("writer %d returned (%d, %v) after %d replies", w.ID(), n, err, replies)
				}
				replied = true
				order[replies] = w.ID()
				replies++
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		p.pollUntil(t, func() bool { return checks >= len(order) })
		// Remove the middle writer first, then its successor.
		for _, w := range []zqic.StreamWriter{b, c, a} {
			if err := w.CloseWrite(); err != nil {
				t.Fatal(err)
			}
		}
		if retire {
			if err := other.Abort(urex.ErrClosed); err != nil {
				t.Fatal(err)
			}
		}
		p.pollUntil(t, func() bool { return replies == len(order) })
		if checks != len(order) {
			t.Fatal("grant checks", checks, "replies", order)
		}
		return order
	}
	if live, retired := run(false), run(true); live != retired {
		t.Fatalf("unrelated retirement changed ready writers from %v to %v", live, retired)
	}
}

func TestServiceAppendMixedGrants(t *testing.T) {
	params := appParams()
	params.InitialMaxData = 0
	p := newServicePairWithLimits(t, "udp4", params, params, nil, 4, 4)
	p.awaitIdle(t)
	s := p.ends[0]
	a, b, c, d := p.writer(t), p.writer(t), p.writer(t), p.writer(t)
	var replies [5]int
	done := func(i, want int, cause error) func(int, error) {
		return func(n int, err error) {
			replies[i]++
			if n != want || err != cause || replies[i] != 1 {
				t.Fatalf("request %d returned (%d, %v), replies %v", i, n, err, replies)
			}
		}
	}
	queue := func(w zqic.StreamWriter, grant func(zqic.StreamWriter) bool, reply func(int, error)) {
		if err := s.Append(w, []byte("abcde"), grant, reply); err != nil {
			t.Fatal(err)
		}
	}
	var checks [2]int
	queue(a, nil, done(0, 4, urex.ErrClosed))
	queue(b, func(zqic.StreamWriter) bool {
		checks[0]++
		if checks[0] == 1 {
			// Grow the table and move a while it still awaits its first offer.
			queue(d, nil, done(3, 4, io.ErrClosedPipe))
			queue(c, func(zqic.StreamWriter) bool {
				checks[1]++
				return checks[1] < 3
			}, done(2, 4, zqic.ErrAppendDenied))
			return true
		}
		return false
	}, func(n int, err error) {
		done(1, 4, zqic.ErrAppendDenied)(n, err)
		// Reuse b without a grant. Its window is still full.
		queue(b, nil, done(4, 0, urex.ErrClosed))
		if err := d.CloseWrite(); err != nil {
			t.Fatal(err)
		}
	})
	p.pollUntil(t, func() bool { return checks == [2]int{1, 1} })
	for _, i := range []int{3, 2} {
		if err := s.Wake(); err != nil {
			t.Fatal(err)
		}
		p.pollUntil(t, func() bool { return replies[i] != 0 })
	}
	if checks != [2]int{2, 3} || replies != [5]int{0, 1, 1, 1, 0} {
		t.Fatal("grant checks", checks, "replies", replies)
	}
	s.Close()
	p.pollUntil(t, func() bool { return replies == [5]int{1, 1, 1, 1, 1} })
}

func TestServiceAppendAfterSlotReuse(t *testing.T) {
	t.Run("parked", func(t *testing.T) { testAppendSlotReuse(t, false) })
	t.Run("during grant", func(t *testing.T) { testAppendSlotReuse(t, true) })
}

func testAppendSlotReuse(t *testing.T, duringGrant bool) {
	params := appParams()
	params.InitialMaxData = 0
	p := newServicePairWithLimits(t, "udp4", params, params, nil, 4, 2)
	p.awaitIdle(t)
	s, old := p.ends[0], p.writer(t)
	cause := errors.New("replaced connection")
	var next zqic.StreamWriter
	var replies [2]int
	replace := func() {
		if err := p.refs[0].Abort(cause); err != nil {
			t.Fatal(err)
		}
		// Reuse the only connection slot and grow the one-entry append
		// table before the original request has completed.
		_, p.flights[0] = p.adoptAppendClient(t, params)
		next = p.writer(t)
		if next.ID() != old.ID() {
			t.Fatal("expected the same stream ID")
		}
		if err := s.Append(next, []byte("next"), nil, func(n int, err error) {
			replies[1]++
			if n != 4 || err != nil {
				t.Errorf("replacement writer returned (%d, %v)", n, err)
			}
		}); err != nil {
			t.Fatal(err)
		}
	}
	checks := 0
	grant := func(zqic.StreamWriter) bool {
		checks++
		if duringGrant && checks == 2 {
			replace()
			return false // The abort takes precedence over this refusal.
		}
		return true
	}
	if err := s.Append(old, []byte("abcdef"), grant, func(n int, err error) {
		replies[0]++
		if n != 4 || err != cause {
			t.Errorf("old writer returned (%d, %v)", n, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return old.Writable() == iox.ErrWouldBlock })
	wantChecks := 1
	if duringGrant {
		wantChecks++
		if err := s.Wake(); err != nil {
			t.Fatal(err)
		}
	} else {
		replace()
	}
	p.pollUntil(t, func() bool { return replies[0] != 0 && replies[1] != 0 })
	if checks != wantChecks || replies != [2]int{1, 1} || next.Writable() != iox.ErrWouldBlock {
		t.Fatalf("after reuse: grants %d, replies %v, writable %v", checks, replies, next.Writable())
	}
	if _, live := p.refs[0].Flight(); live || old.Writable() != zqic.ErrInvalidTransition {
		t.Fatal("retired handle reached the replacement connection")
	}
}

func BenchmarkServiceParkedAppends(b *testing.B) {
	benchmarkServiceParkedAppends(b, false)
}

func BenchmarkServiceConnectionBlockedAppends(b *testing.B) {
	benchmarkServiceParkedAppends(b, true)
}

func benchmarkServiceParkedAppends(b *testing.B, connectionBlocked bool) {
	for _, parked := range []int{0, 64, 1024} {
		b.Run(fmt.Sprintf("parked=%d", parked), func(b *testing.B) {
			params := appParams()
			params.InitialMaxStreamsUni = uint64(parked)
			if connectionBlocked {
				params.InitialMaxData = 0
			} else {
				params.InitialMaxStreamDataUni = 0
			}
			params.MaxAckDelay = 0
			p := newServicePairWithLimits(b, "udp4", params, params, nil, 4, parked+1)
			p.awaitIdle(b)
			checks := 0
			grant := func(zqic.StreamWriter) bool {
				checks++
				return true
			}
			for range parked {
				if err := p.ends[0].Append(p.writer(b), []byte("abcdef"), grant, func(int, error) {}); err != nil {
					b.Fatal(err)
				}
			}
			p.pollUntil(b, func() bool { return checks >= parked })
			p.awaitIdle(b)
			checks = 0
			data := []byte{'x'}
			peer := &p.events[1]
			peer.datagramData = make([]byte, 0, len(data))
			b.ReportAllocs()
			for b.Loop() {
				peer.datagramData = peer.datagramData[:0]
				if err := p.flights[0].QueueDatagram(data); err != nil {
					b.Fatal(err)
				}
				p.pollUntil(b, func() bool { return len(peer.datagramData) != 0 })
				p.awaitIdle(b)
			}
			b.ReportMetric(float64(checks)/float64(b.N), "checks/op")
		})
	}
}
