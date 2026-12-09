// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package zqic_test

import (
	"crypto/tls"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zqic"
)

func TestServiceDirectOpening(t *testing.T) {
	if !hasOwnerTLS(t) {
		t.Skip("direct opening requires the prepared TLS compiler")
	}
	for _, network := range []string{"udp4", "udp6"} {
		t.Run(network, func(t *testing.T) {
			p := boundServicePair(t, network, 1, 0, func(_ zqic.ConnRef, err error) { t.Fatalf("service: %v", err) })
			cfg := openingCredentials(t)
			params := appParams()
			params.MaxUDPPayloadSize, params.MaxDatagramFrameSize = 1200, 1200
			var order [2]int
			for i, role := range []zqic.Role{zqic.ServerRole, zqic.ClientRole} {
				side := 1 - i
				open, err := zqic.PrepareOpening(zqic.OpeningConfig{Role: role, TLS: cfg, Params: &params, LocalCIDLength: 2, CryptoBufferSize: 256,
					Handler: &p.events[side], OnEstablished: func(ref zqic.ConnRef, state tls.ConnectionState) {
						f, ok := ref.Flight()
						if !ok || ref != p.refs[side] || state.NegotiatedProtocol != "zqic-test" || len(state.VerifiedChains) == 0 {
							t.Fatal("authenticated owner", ok, ref, state.NegotiatedProtocol)
						}
						p.flights[side] = f
						order[side]++
						if err := f.QueueDatagram([]byte("authenticated")); err != nil {
							t.Fatal(err)
						}
					}})
				if err != nil {
					t.Fatal(err)
				}
				if i == 0 {
					p.refs[side], err = p.ends[side].Accept(open)
				} else {
					p.refs[side], err = p.ends[side].Dial(zqic.DatagramPath{Local: p.ends[side].LocalAddr(), Peer: p.ends[1-side].LocalAddr()}, open)
				}
				if err != nil {
					t.Fatal(err)
				}
				if _, ok := p.refs[side].Flight(); ok || open.Close() != zqic.ErrInvalidTransition {
					t.Fatal("premature application flight or reusable preparation")
				}
			}
			if err := p.runtime.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			p.pollUntil(t, func() bool { return len(p.events[0].datagramData) != 0 && len(p.events[1].datagramData) != 0 })
			if order != [2]int{1, 1} || string(p.events[0].datagramData) != "authenticated" || string(p.events[1].datagramData) != "authenticated" {
				t.Fatal("application exchange", order, p.events)
			}
			w := p.writer(t)
			if n, err := w.Write([]byte("ordered")); n != 7 || err != nil {
				t.Fatal(n, err)
			}
			if err := w.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			p.pollUntil(t, func() bool { return string(p.events[1].streamData) == "ordered" })
			p.awaitIdle(t)
		})
	}
}

func TestServiceOpeningAdmission(t *testing.T) {
	if !hasOwnerTLS(t) {
		t.Skip("direct opening requires the prepared TLS compiler")
	}
	var expired zqic.ConnRef
	p := boundServicePair(t, "udp4", 1, 0, func(ref zqic.ConnRef, err error) {
		if !errors.Is(err, zqic.ErrIdleTimeout) {
			t.Fatalf("unexpected opening result %v", err)
		}
		expired = ref
	})
	cfg := openingCredentials(t)
	makeOpening := func(role zqic.Role) *zqic.PreparedOpening {
		o, err := zqic.PrepareOpening(zqic.OpeningConfig{Role: role, TLS: cfg, LocalCIDLength: 2, Timeout: 25 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		return o
	}
	s := p.ends[0]
	path := zqic.DatagramPath{Local: s.LocalAddr(), Peer: p.ends[1].LocalAddr()}
	client, server := makeOpening(zqic.ClientRole), makeOpening(zqic.ServerRole)
	if _, err := s.Dial(path, server); err != zqic.ErrInvalidTransition {
		t.Fatal(err)
	}
	a, err := s.Accept(server)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Dial(path, client); !iox.IsWouldBlock(err) {
		t.Fatal("shared capacity", err)
	}
	if err := a.Abort(urex.ErrClosed); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Accept(server); err != zqic.ErrInvalidTransition {
		t.Fatal("spent accept", err)
	}
	r, err := s.Dial(path, client)
	if err != nil || r == a {
		t.Fatal(r, err)
	}
	if err := a.Abort(urex.ErrClosed); err != zqic.ErrInvalidTransition {
		t.Fatal("stale reference", err)
	}
	if err := p.runtime.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return expired == r })
	if err := r.Abort(urex.ErrClosed); err != zqic.ErrInvalidTransition {
		t.Fatal("expired route", err)
	}
}

func TestServiceOpeningDeadlineOnInput(t *testing.T) {
	if !hasOwnerTLS(t) {
		t.Skip("direct opening requires the prepared TLS compiler")
	}
	for _, tc := range []struct {
		name string
		side int
		late bool
	}{
		{"client/before", 0, false}, {"client/after", 0, true},
		{"server/before", 1, false}, {"server/after", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var failed zqic.ConnRef
			var cause error
			p := boundServicePair(t, "udp4", 1, 0, func(ref zqic.ConnRef, err error) {
				if cause != nil {
					t.Errorf("second opening error: %v", err)
				}
				failed, cause = ref, err
			})
			relay := openingPeer(t)
			cfg := openingCredentials(t)
			var established [2]bool
			const timeout = 300 * time.Millisecond
			for i, role := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
				open := zqic.OpeningConfig{Role: role, TLS: cfg, LocalCIDLength: 2,
					OnEstablished: func(zqic.ConnRef, tls.ConnectionState) { established[i] = true }}
				if i == tc.side {
					open.Timeout = timeout
				}
				prep, err := zqic.PrepareOpening(open)
				if err != nil {
					t.Fatal(err)
				}
				if role == zqic.ClientRole {
					path := zqic.DatagramPath{Local: p.ends[i].LocalAddr(), Peer: relay.LocalAddr().(*net.UDPAddr).AddrPort()}
					p.refs[i], err = p.ends[i].Dial(path, prep)
				} else {
					p.refs[i], err = p.ends[i].Accept(prep)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := p.runtime.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			forwardOpeningHandshake(t, p, relay, tc.side)
			if established[tc.side] || cause != nil {
				t.Fatalf("opening finished before the queued Handshake: %v", cause)
			}
			if tc.late {
				time.Sleep(timeout)
			}
			p.pollUntil(t, func() bool { return established[tc.side] || cause != nil })
			if !tc.late {
				if !established[tc.side] || cause != nil {
					t.Fatalf("timely Handshake: established %v, error %v", established[tc.side], cause)
				}
				return
			}
			if established[tc.side] || failed != p.refs[tc.side] || cause != zqic.ErrIdleTimeout {
				t.Fatalf("late Handshake: established %v, error %v for %v, want timeout for %v", established[tc.side], cause, failed, p.refs[tc.side])
			}
			if err := failed.Abort(urex.ErrClosed); err != zqic.ErrInvalidTransition {
				t.Fatalf("expired opening still owns a slot: %v", err)
			}
		})
	}
}

func openingPeer(t *testing.T) *net.UDPConn {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// Stop polling after the relay queues the selected peer's Handshake datagram.
// The next owner turn determines its observation time.
func forwardOpeningHandshake(t *testing.T, p *servicePair, relay *net.UDPConn, receiver int) {
	t.Helper()
	var buf [serviceTestMaxPacket]byte
	p.pollUntil(t, func() bool {
		if err := relay.SetReadDeadline(time.Now().Add(time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		n, from, err := relay.ReadFromUDPAddrPort(buf[:])
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		to := p.ends[0].LocalAddr()
		if from == to {
			to = p.ends[1].LocalAddr()
		}
		if _, err := relay.WriteToUDPAddrPort(buf[:n], to); err != nil {
			t.Fatal(err)
		}
		for wire := buf[:n]; to == p.ends[receiver].LocalAddr() && len(wire) != 0; {
			h, part, err := zqic.ParseProtectedPacket(wire, 2)
			if err != nil {
				t.Fatal(err)
			}
			if h.Type == zqic.PacketHandshake {
				return true
			}
			wire = wire[len(part):]
		}
		return false
	})
}

func TestServiceOpeningSendCompletion(t *testing.T) {
	if !hasOwnerTLS(t) {
		t.Skip("direct opening requires the prepared TLS compiler")
	}
	const timeout = 300 * time.Millisecond
	for _, tc := range []struct {
		name    string
		settled bool
		delay   time.Duration
		want    error
	}{
		{"pending", false, 0, zqic.ErrNoCompatibleVersion},
		{"settled", true, 0, zqic.ErrNoCompatibleVersion},
		{"expired", false, timeout, zqic.ErrIdleTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := openingCredentials(t)
			spare, err := zqic.PrepareOpening(zqic.OpeningConfig{Role: zqic.ServerRole, TLS: cfg, LocalCIDLength: 2})
			if err != nil {
				t.Fatal(err)
			}
			var svc *zqic.Service
			var client, replacement zqic.ConnRef
			var reports int
			p := boundServicePair(t, "udp4", 1, 0, func(ref zqic.ConnRef, err error) {
				reports++
				if reports != 1 || ref != client || err != tc.want {
					t.Errorf("opening error %d for %v: %v, want one %v for %v", reports, ref, err, tc.want, client)
					return
				}
				if replacement, err = svc.Accept(spare); err != nil {
					t.Errorf("reuse opening slot in OnError: %v", err)
				}
			})
			svc = p.ends[0]
			peer := openingPeer(t)
			open, err := zqic.PrepareOpening(zqic.OpeningConfig{Role: zqic.ClientRole, TLS: cfg, LocalCIDLength: 2, Timeout: timeout})
			if err != nil {
				t.Fatal(err)
			}
			path := zqic.DatagramPath{Local: svc.LocalAddr(), Peer: peer.LocalAddr().(*net.UDPAddr).AddrPort()}
			if client, err = svc.Dial(path, open); err != nil {
				t.Fatal(err)
			}
			if err := p.runtime.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := p.runtime.Poll(); err != nil {
				t.Fatal(err)
			}
			// Submit the Initial to the kernel while leaving its completion
			// for the same owner turn that receives the version reply.
			if _, err := p.runtime.Ring().WaitExtended(nil); err != nil {
				t.Fatal(err)
			}
			if err := peer.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			var buf [serviceTestMaxPacket]byte
			n, from, err := peer.ReadFromUDPAddrPort(buf[:])
			if err != nil {
				t.Fatal(err)
			}
			h, _, err := zqic.ParseProtectedPacket(buf[:n], 2)
			if err != nil || h.Type != zqic.PacketInitial {
				t.Fatal("client Initial", h.Type, err)
			}
			if tc.settled {
				if err := p.runtime.Poll(); err != nil && !iox.IsWouldBlock(err) {
					t.Fatal(err)
				}
			}
			reply := binary.BigEndian.AppendUint32(versionHeader(0x80, 0, h.SCID, h.DCID), zqic.Version2)
			if _, err := peer.WriteToUDPAddrPort(reply, from); err != nil {
				t.Fatal(err)
			}
			time.Sleep(tc.delay)
			p.pollUntil(t, func() bool { return reports != 0 })
			if err := replacement.Abort(urex.ErrClosed); err != nil {
				t.Fatalf("replacement after send completion: %v", err)
			}
		})
	}
}
