// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package zqic_test

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zqic"
)

func TestServiceDirectOpening(t *testing.T) {
	for _, network := range []string{"udp4", "udp6"} {
		t.Run(network, func(t *testing.T) {
			p := boundServicePair(t, network, 1, 0, func(_ zqic.ConnRef, err error) { t.Fatalf("service: %v", err) })
			creds := [2]*tls.Config{openingCredentials(t), openingCredentials(t)}
			creds[0].RootCAs = creds[1].RootCAs
			creds[1].ClientCAs = creds[0].ClientCAs
			params := appParams()
			params.MaxUDPPayloadSize, params.MaxDatagramFrameSize = 1200, 1200
			var order [2]int
			var sizes [2]uint64
			for i, role := range []zqic.Role{zqic.ServerRole, zqic.ClientRole} {
				side := 1 - i
				local := params
				local.ReliableResetEnabled = role == zqic.ServerRole
				events := &finalSizeHandler{testHandler: &p.events[side], observe: func(_ zqic.StreamID, size uint64) {
					sizes[side] += size
				}}
				open, err := zqic.PrepareOpening(zqic.OpeningConfig{Role: role, TLS: creds[side], Params: &local, LocalCIDLength: 2, CryptoBufferSize: 256,
					Handler: events, OnEstablished: func(ref zqic.ConnRef, state zqic.PeerState) {
						f, ok := ref.Flight()
						if !ok || ref != p.refs[side] || state.NegotiatedProtocol != "zqic-test" {
							t.Fatal("authenticated owner", ok, ref, state.NegotiatedProtocol)
						}
						if f.PeerSupportsReliableReset() != (role == zqic.ClientRole) {
							t.Fatal("wrong peer permission", role)
						}
						peer := creds[1-side].Certificates[0].Leaf
						if len(state.PeerCertificates) != 1 || !state.PeerCertificates[0].Equal(peer) ||
							len(state.VerifiedChains) != 1 || len(state.VerifiedChains[0]) != 1 || !state.VerifiedChains[0][0].Equal(peer) {
							t.Fatalf("role %v did not report the peer's verified leaf", role)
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
			if n, ok := w.FinalSize(); !ok || n != 7 || sizes != [2]uint64{0, 7} {
				t.Fatal("final sizes", n, ok, sizes)
			}
		})
	}
}

func TestServiceOpeningVersionInformation(t *testing.T) {
	absent := appParams()
	empty := absent
	empty.ChosenVersion = zqic.Version1
	deployed := empty
	deployed.CompatibleVersions = []uint32{0x2a2a2a2a, zqic.Version1}
	for _, tc := range []struct {
		name           string
		client, server *zqic.TransportParams
		chosen         uint32
		available      []uint32
	}{
		{"default", nil, nil, zqic.Version1, []uint32{zqic.Version1}},
		{"client omits", &absent, nil, 0, nil},
		{"server omits", nil, &absent, 0, nil},
		{"both omit", &absent, &absent, 0, nil},
		{"empty server list", nil, &empty, zqic.Version1, nil},
		{"configured server list", nil, &deployed, zqic.Version1, deployed.CompatibleVersions},
		{"unoffered server list", &absent, &deployed, 0, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var failure error
			p := boundServicePair(t, "udp4", 1, 0, func(_ zqic.ConnRef, err error) { failure = err })
			creds := openingCredentials(t)
			var established [2]bool
			var chosen uint32
			var available []uint32
			for i, cfg := range []zqic.OpeningConfig{
				{Role: zqic.ClientRole, TLS: creds, Params: tc.client},
				{Role: zqic.ServerRole, TLS: creds, Params: tc.server},
			} {
				cfg.LocalCIDLength = 2
				cfg.OnEstablished = func(ref zqic.ConnRef, _ zqic.PeerState) {
					established[i] = true
					if i == 0 {
						chosen, available = zqic.PeerOpeningVersionForTest(ref)
					}
				}
				open, err := zqic.PrepareOpening(cfg)
				if err != nil {
					t.Fatal(err)
				}
				if cfg.Role == zqic.ClientRole {
					_, err = p.ends[i].Dial(zqic.DatagramPath{Local: p.ends[0].LocalAddr(), Peer: p.ends[1].LocalAddr()}, open)
				} else {
					_, err = p.ends[i].Accept(open)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := p.runtime.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			p.pollUntil(t, func() bool { return failure != nil || established[0] && established[1] })
			if failure != nil {
				t.Fatalf("opening failed: %v", failure)
			}
			if chosen != tc.chosen || !slices.Equal(available, tc.available) {
				t.Fatalf("server sent (%#x, %x), want (%#x, %x)", chosen, available, tc.chosen, tc.available)
			}
		})
	}
}

func TestServiceOpeningClientAuthentication(t *testing.T) {
	ca := openingCertificate(t, &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "Client issuer"},
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}, nil)
	client, server := openingCredentialsFrom(t, &ca), openingCredentials(t)
	client.RootCAs = server.RootCAs
	for _, tc := range []struct {
		name  string
		admit bool
	}{{"accepted", true}, {"refused", false}} {
		t.Run(tc.name, func(t *testing.T) {
			// Both servers advertise the same issuer. Only the local policy differs.
			checked := false
			var refusedAt time.Time
			server := server.Clone()
			server.ClientCAs = x509.NewCertPool()
			server.ClientCAs.AddCertWithConstraint(ca.Leaf, func(chain []*x509.Certificate) error {
				checked = true
				if !chain[0].Equal(client.Certificates[0].Leaf) {
					t.Fatal("unexpected client certificate")
				}
				if !tc.admit {
					refusedAt = time.Now()
					return errors.New("client admission declined")
				}
				return nil
			})
			reports := make(map[zqic.ConnRef]error)
			const unknownCA tls.AlertError = 48
			p := boundServicePair(t, "udp4", 1, 1, func(ref zqic.ConnRef, err error) {
				reports[ref] = err
				if !refusedAt.IsZero() && errors.Is(err, unknownCA) {
					until, pto := zqic.OpeningCloseTimerForTest(ref)
					if until.Before(refusedAt.Add(3 * pto)) {
						t.Errorf("closing period from certificate refusal = %v, want at least %v", until.Sub(refusedAt), 3*pto)
					}
				}
			})
			const payload = "abcde"
			const window = 4
			var established [2]int
			var completions, accepted int
			var result error
			write := func(ref zqic.ConnRef, state zqic.PeerState) {
				established[0]++
				f, ok := ref.Flight()
				if !ok || f.HandshakeConfirmed() || checked || len(state.VerifiedChains) == 0 ||
					!state.VerifiedChains[0][0].Equal(server.Certificates[0].Leaf) {
					t.Fatal("expected a verified server and a pending client certificate check")
				}
				p.flights[0] = f
				if err := p.ends[0].Append(p.writer(t), []byte(payload), nil, func(n int, err error) {
					completions++
					accepted, result = n, err
				}); err != nil {
					t.Fatal(err)
				}
			}
			for i, cfg := range []zqic.OpeningConfig{
				{Role: zqic.ClientRole, TLS: client, StreamSendBufferSize: window, OnEstablished: write},
				{Role: zqic.ServerRole, TLS: server, OnEstablished: func(zqic.ConnRef, zqic.PeerState) { established[1]++ }},
			} {
				cfg.LocalCIDLength, cfg.Handler = 2, &p.events[i]
				open, err := zqic.PrepareOpening(cfg)
				if err != nil {
					t.Fatal(err)
				}
				if cfg.Role == zqic.ClientRole {
					path := zqic.DatagramPath{Local: p.ends[0].LocalAddr(), Peer: p.ends[1].LocalAddr()}
					p.refs[i], err = p.ends[i].Dial(path, open)
				} else {
					p.refs[i], err = p.ends[i].Accept(open)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := p.runtime.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			p.pollUntil(t, func() bool {
				if tc.admit {
					if len(reports) != 0 {
						t.Fatal(reports)
					}
					return completions != 0 && len(p.events[1].streamData) >= len(payload) && p.flights[0].HandshakeConfirmed()
				}
				return completions != 0 && p.events[0].connClosed && reports[p.refs[1]] != nil
			})
			if !checked || completions != 1 || established[0] != 1 {
				t.Fatal("certificate checks, completions and establishments", checked, completions, established)
			}
			if tc.admit {
				if established[1] != 1 || accepted != len(payload) || result != nil || string(p.events[1].streamData) != payload {
					t.Fatal("accepted client", established, accepted, result, string(p.events[1].streamData))
				}
				return
			}
			want := zqic.TransportCloseError{Code: zqic.TLSAlertCode(uint8(unknownCA)), Remote: true}
			if established[1] != 0 || len(p.events[1].streamData) != 0 || !errors.Is(reports[p.refs[1]], unknownCA) ||
				accepted != window || result != want || p.flights[0].CloseCause() != want {
				t.Fatalf("refused client: establishments %v, data %q, accepted %d, append %v, reports %v", established, p.events[1].streamData, accepted, result, reports)
			}
		})
	}
}

type openingConnectionHandler struct {
	testHandler
	connections int
}

func (h *openingConnectionHandler) OnConnection(*zqic.ConnState) { h.connections++ }

func TestServiceOpeningVerificationWithdrawal(t *testing.T) {
	ca := openingCertificate(t, &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "Test issuer"},
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}, nil)
	creds := openingCredentialsFrom(t, &ca)
	for side, role := range []string{"client", "server"} {
		for _, tc := range []struct {
			name                      string
			atConstraint, abort, fail bool
		}{
			{name: "abort from clock", abort: true},
			{name: "close from clock"},
			{name: "close at certificate expiry", fail: true},
			{name: "abort from trust constraint", atConstraint: true, abort: true},
			{name: "close during trust refusal", atConstraint: true, fail: true},
		} {
			t.Run(role+"/"+tc.name, func(t *testing.T) {
				var old, replacement zqic.ConnRef
				var reports []error
				p := boundServicePair(t, "udp4", 1, 0, func(ref zqic.ConnRef, err error) {
					if ref == old {
						reports = append(reports, err)
					}
				})
				prepare := func(cfg zqic.OpeningConfig) *zqic.PreparedOpening {
					t.Helper()
					cfg.LocalCIDLength = 2
					o, err := zqic.PrepareOpening(cfg)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = o.Close() })
					return o
				}
				spare := prepare(zqic.OpeningConfig{Role: zqic.ServerRole, TLS: creds})
				withdraw := func() {
					if !tc.abort {
						p.ends[side].Close()
						return
					}
					if err := old.Abort(urex.ErrClosed); err != nil {
						t.Fatal(err)
					}
					var err error
					replacement, err = p.ends[side].Accept(spare)
					if err != nil {
						t.Fatal(err)
					}
				}
				var handler openingConnectionHandler
				var clockCalls, constraints, established int
				for i, r := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
					cfg := zqic.OpeningConfig{Role: r, TLS: creds.Clone()}
					if i == side {
						cfg.Handler = &handler
						cfg.OnEstablished = func(zqic.ConnRef, zqic.PeerState) { established++ }
						cfg.TLS.Time = func() time.Time {
							clockCalls++
							if !tc.atConstraint {
								withdraw()
								if tc.fail {
									return ca.Leaf.NotAfter.Add(time.Hour)
								}
							}
							return time.Now()
						}
						trust := x509.NewCertPool()
						trust.AddCertWithConstraint(ca.Leaf, func([]*x509.Certificate) error {
							constraints++
							if tc.atConstraint {
								withdraw()
							}
							if tc.fail {
								return errors.New("issuer refused the chain")
							}
							return nil
						})
						cfg.TLS.RootCAs, cfg.TLS.ClientCAs = trust, trust
					}
					o := prepare(cfg)
					var err error
					if r == zqic.ServerRole {
						p.refs[i], err = p.ends[i].Accept(o)
					} else {
						path := zqic.DatagramPath{Local: p.ends[i].LocalAddr(), Peer: p.ends[1-i].LocalAddr()}
						p.refs[i], err = p.ends[i].Dial(path, o)
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				old = p.refs[side]
				if err := p.runtime.Start(t.Context()); err != nil {
					t.Fatal(err)
				}
				p.pollUntil(t, func() bool { return clockCalls != 0 })
				if tc.abort {
					if replacement == old || replacement.Abort(urex.ErrClosed) != nil {
						t.Fatal("lost the replacement opening")
					}
				}
				if err := p.runtime.Shutdown(); err != nil {
					t.Fatal(err)
				}
				wantConstraints := 0
				if tc.atConstraint {
					wantConstraints = 1
				}
				if clockCalls != 1 || constraints != wantConstraints || handler.connections != 0 || established != 0 || old.Abort(urex.ErrClosed) != zqic.ErrInvalidTransition {
					t.Fatalf("clock calls %d, constraints %d, connections %d, establishments %d", clockCalls, constraints, handler.connections, established)
				}
				if tc.abort && len(reports) != 0 || !tc.abort && (len(reports) != 1 || reports[0] != urex.ErrClosed) {
					t.Fatalf("opening reports %v", reports)
				}
			})
		}
	}
}

func TestServiceOpeningProtocolMismatch(t *testing.T) {
	failures := make(map[zqic.ConnRef]error)
	p := boundServicePairWithConfig(t, "udp4", zqic.ServiceConfig{
		EndpointConfig: zqic.EndpointConfig{Capacity: 2, LocalCIDLength: 8},
		MaxPacket:      serviceTestMaxPacket,
		Receives:       1,
		OnError: func(ref zqic.ConnRef, err error) {
			if previous, ok := failures[ref]; ok {
				t.Errorf("opening reported %v after %v", err, previous)
			}
			failures[ref] = err
		},
	})
	negotiated := make(map[zqic.ConnRef]string)
	creds := openingCredentials(t)
	prepare := func(role zqic.Role, protocol string) *zqic.PreparedOpening {
		t.Helper()
		cfg := creds.Clone()
		cfg.NextProtos = []string{protocol}
		opening, err := zqic.PrepareOpening(zqic.OpeningConfig{
			Role: role, TLS: cfg,
			OnEstablished: func(ref zqic.ConnRef, state zqic.PeerState) {
				if _, ok := negotiated[ref]; ok {
					t.Error("opening reported establishment twice")
				}
				negotiated[ref] = state.NegotiatedProtocol
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = opening.Close() })
		return opening
	}
	// Arm both accepts before the first client arrives on the shared socket.
	var accepts [2]zqic.ConnRef
	for i := range accepts {
		ref, err := p.ends[1].Accept(prepare(zqic.ServerRole, "example/1"))
		if err != nil {
			t.Fatal(err)
		}
		accepts[i] = ref
	}
	path := zqic.DatagramPath{Local: p.ends[0].LocalAddr(), Peer: p.ends[1].LocalAddr()}
	next := prepare(zqic.ClientRole, "example/1")
	refused, err := p.ends[0].Dial(path, prepare(zqic.ClientRole, "different/1"))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.runtime.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return len(failures) >= 2 })
	const noApplicationProtocol tls.AlertError = 120
	var alert tls.AlertError
	if !errors.As(failures[accepts[0]], &alert) || alert != noApplicationProtocol {
		t.Fatalf("server rejected the first opening with %v", failures[accepts[0]])
	}
	var remote zqic.TransportCloseError
	if !errors.As(failures[refused], &remote) || !remote.Remote || remote.Code != zqic.TLSAlertCode(uint8(alert)) {
		t.Fatalf("client observed %v for server alert %v", failures[refused], alert)
	}
	client, err := p.ends[0].Dial(path, next)
	if err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return len(negotiated) >= 2 })
	if len(failures) != 2 || len(negotiated) != 2 || negotiated[client] != "example/1" || negotiated[accepts[1]] != "example/1" {
		t.Fatalf("second opening: negotiated %v, failures %v", negotiated, failures)
	}
}

func TestServiceOpeningAdmission(t *testing.T) {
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
	if _, err := s.Dial(zqic.DatagramPath{Local: path.Local}, client); err != zqic.ErrDatagramPath {
		t.Fatal("missing peer", err)
	}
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

func TestServiceOpeningRefusalPreservesPreparation(t *testing.T) {
	p := boundServicePair(t, "udp4", 1, 0, nil)
	s := p.ends[0]
	path := zqic.DatagramPath{Local: s.LocalAddr(), Peer: p.ends[1].LocalAddr()}
	params := appParams()
	params.MaxUDPPayloadSize = serviceTestMaxPacket + 1
	cfg := zqic.OpeningConfig{Role: zqic.ServerRole, TLS: openingCredentials(t), LocalCIDLength: 2, Params: &params}
	server, err := zqic.PrepareOpening(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Accept(server); err != zqic.ErrTransportParam {
		t.Fatal("advertised receive limit exceeds packet capacity", err)
	}
	cfg.Role, cfg.Params = zqic.ClientRole, nil
	client, err := zqic.PrepareOpening(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	if _, err := s.Accept(server); err != urex.ErrClosed {
		t.Fatal("accept after close", err)
	}
	if _, err := s.Dial(path, client); err != urex.ErrClosed {
		t.Fatal("dial after close", err)
	}
	if _, err := s.Adopt(path, nil); err != urex.ErrClosed {
		t.Fatal("adopt after close", err)
	}
	if err := server.Close(); err != nil {
		t.Fatal("refused accept consumed the preparation", err)
	}
	if err := client.Close(); err != nil {
		t.Fatal("refused dial consumed the preparation", err)
	}
}

func TestServiceOpeningArmedAccepts(t *testing.T) {
	const capacity = 65
	var expired, closed []zqic.ConnRef
	var cancelOnShutdown zqic.ConnRef
	p := boundServicePairWithConfig(t, "udp4", zqic.ServiceConfig{
		EndpointConfig: zqic.EndpointConfig{Capacity: capacity, LocalCIDLength: 8},
		MaxPacket:      1500, Receives: 1,
		OnError: func(ref zqic.ConnRef, err error) {
			switch err {
			case zqic.ErrIdleTimeout:
				expired = append(expired, ref)
			case urex.ErrClosed:
				closed = append(closed, ref)
				if len(closed) == 1 && cancelOnShutdown != (zqic.ConnRef{}) {
					if err := cancelOnShutdown.Abort(urex.ErrClosed); err != nil {
						t.Error(err)
					}
				}
			default:
				t.Errorf("opening returned %v", err)
			}
		},
	})
	if err := p.runtime.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool { return iox.IsWouldBlock(p.runtime.Poll()) })

	server := p.ends[1]
	creds := openingCredentials(t)
	arm := func(limit uint64) zqic.ConnRef {
		t.Helper()
		params := appParams()
		params.MaxUDPPayloadSize = limit
		o, err := zqic.PrepareOpening(zqic.OpeningConfig{
			Role: zqic.ServerRole, TLS: creds, Params: &params, Timeout: 150 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		r, err := server.Accept(o)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	var refs [capacity]zqic.ConnRef
	for i := range refs[:capacity-1] {
		refs[i] = arm(1200)
	}
	refs[capacity-1] = arm(1500)
	if err := p.runtime.Poll(); !iox.IsWouldBlock(err) {
		t.Errorf("arming accepts on an idle socket made Poll return %v", err)
	}
	if err := refs[1].Abort(urex.ErrClosed); err != nil {
		t.Fatal(err)
	}
	if err := p.runtime.Poll(); !iox.IsWouldBlock(err) {
		t.Errorf("cancelling an unbound accept made Poll return %v", err)
	}
	replacement := arm(1500)
	if err := refs[1].Abort(urex.ErrClosed); err != zqic.ErrInvalidTransition {
		t.Fatalf("cancelled reference affected its replacement: %v", err)
	}

	peer := openingPeer(t)
	// A listening socket can answer version negotiation before any accept binds.
	dest, src := []byte("original"), []byte("client")
	var offer [zqic.MaxDatagramSize]byte
	copy(offer[:], versionHeader(0xc0, zqic.Version2, dest, src))
	if _, err := peer.WriteToUDPAddrPort(offer[:], server.LocalAddr()); err != nil {
		t.Fatal(err)
	}
	p.pollUntil(t, func() bool {
		var reply [128]byte
		if err := peer.SetReadDeadline(time.Now().Add(time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		n, from, err := peer.ReadFromUDPAddrPort(reply[:])
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return false
		}
		want := versionHeader(0xc0, 0, src, dest)
		if err != nil || from != server.LocalAddr() || n != len(want)+8 ||
			!bytes.Equal(reply[1:len(want)], want[1:]) || binary.BigEndian.Uint32(reply[len(want):]) != zqic.Version1 {
			t.Fatalf("version reply from %v: %x, %v", from, reply[:n], err)
		}
		return true
	})
	probe := func(id string, size int, want zqic.ConnRef) {
		t.Helper()
		original := retryCID(id)
		wire := serverTestInitial(t, original, retryCID("client"), nil, []byte{byte(zqic.FramePing)}, 0, size)
		if _, err := peer.WriteToUDPAddrPort(wire, server.LocalAddr()); err != nil {
			t.Fatal(err)
		}
		_, readKey, err := zqic.InitialPacketKeys(original.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		readOpeningInitial(t, p, peer, readKey)
		p.pollUntil(t, func() bool { return len(expired) != 0 })
		if len(expired) != 1 || expired[0] != want {
			t.Fatalf("%d-byte Initial expired %v, want %v", size, expired, want)
		}
		expired = expired[:0]
	}
	// The older large accept is beyond the first bitmap word. Its successor
	// reused a lower slot. Either can take a big Initial ahead of a small accept.
	probe("original1", 1500, refs[capacity-1])
	probe("original2", 1500, replacement)
	probe("original3", 1200, refs[0])
	// The newest accept now occupies the first physical slot. Cancel two
	// others before and during the first shutdown callback.
	first := arm(1200)
	cancelOnShutdown = refs[capacity-3]
	server.Close()
	if err := refs[capacity-2].Abort(urex.ErrClosed); err != nil {
		t.Fatal(err)
	}
	want := append([]zqic.ConnRef{first}, refs[2:capacity-3]...)
	p.pollUntil(t, func() bool { return len(closed) >= len(want) })
	if !slices.Equal(closed, want) {
		t.Fatalf("shutdown reported %v, want %v", closed, want)
	}
}

func TestServiceFirstAcceptAllocations(t *testing.T) {
	p := boundServicePair(t, "udp4", 64, 0, nil)
	cfg := zqic.OpeningConfig{Role: zqic.ServerRole, TLS: openingCredentials(t), LocalCIDLength: 2}
	var prepared [2]*zqic.PreparedOpening
	for i := range prepared {
		open, err := zqic.PrepareOpening(cfg)
		if err != nil {
			t.Fatal(err)
		}
		prepared[i] = open
	}
	// Warm up on one listener and measure the first reservation on the other.
	i := 0
	allocs := testing.AllocsPerRun(1, func() {
		ref, err := p.ends[i].Accept(prepared[i])
		if err != nil {
			t.Fatal(err)
		}
		p.refs[i] = ref
		i++
	})
	for _, ref := range p.refs {
		if err := ref.Abort(urex.ErrClosed); err != nil {
			t.Fatal(err)
		}
	}
	if allocs != 0 {
		t.Fatalf("first prepared accept on a provisioned listener: %g allocations", allocs)
	}
}

func BenchmarkServiceArmedAccepts(b *testing.B) {
	const capacity = 1024
	creds := openingCredentials(b)
	for _, pending := range []int{0, 64, capacity} {
		b.Run(fmt.Sprintf("pending=%d", pending), func(b *testing.B) {
			p := boundServicePairWithConfig(b, "udp4", zqic.ServiceConfig{
				EndpointConfig: zqic.EndpointConfig{Capacity: capacity, LocalCIDLength: 8},
				MaxPacket:      1200, Receives: 1,
			})
			server := p.ends[1]
			for range pending {
				o, err := zqic.PrepareOpening(zqic.OpeningConfig{Role: zqic.ServerRole, TLS: creds})
				if err != nil {
					b.Fatal(err)
				}
				if _, err := server.Accept(o); err != nil {
					b.Fatal(err)
				}
			}
			if err := p.runtime.Start(b.Context()); err != nil {
				b.Fatal(err)
			}
			p.pollUntil(b, func() bool { return iox.IsWouldBlock(p.runtime.Poll()) })
			b.ReportAllocs()
			for b.Loop() {
				if err := server.Wake(); err != nil {
					b.Fatal(err)
				}
				if err := p.runtime.Poll(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestServiceOpeningShutdown(t *testing.T) {
	for _, stop := range []string{"service", "runtime", "before first poll"} {
		t.Run(stop, func(t *testing.T) {
			reports := make(map[zqic.ConnRef]int)
			p := boundServicePair(t, "udp4", 2, 0, func(ref zqic.ConnRef, err error) {
				reports[ref]++
				if err != urex.ErrClosed || ref.Abort(err) != zqic.ErrInvalidTransition {
					t.Errorf("opening still live or unexpected shutdown cause: %v", err)
				}
			})
			s := p.ends[0]
			tlsConfig := openingCredentials(t)
			prepare := func(role zqic.Role) *zqic.PreparedOpening {
				open, err := zqic.PrepareOpening(zqic.OpeningConfig{
					Role: role, TLS: tlsConfig, LocalCIDLength: 2,
					OnEstablished: func(zqic.ConnRef, zqic.PeerState) { t.Error("unexpected authentication") },
				})
				if err != nil {
					t.Fatal(err)
				}
				return open
			}
			accept, err := s.Accept(prepare(zqic.ServerRole))
			if err != nil {
				t.Fatal(err)
			}
			dial, err := s.Dial(zqic.DatagramPath{Local: s.LocalAddr(), Peer: p.ends[1].LocalAddr()}, prepare(zqic.ClientRole))
			if err != nil {
				t.Fatal(err)
			}
			if err := p.runtime.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			if stop != "before first poll" {
				if err := p.runtime.Poll(); err != nil {
					t.Fatal(err)
				}
			}
			if stop == "service" {
				s.Close()
				if err := p.runtime.Poll(); err != nil && !iox.IsWouldBlock(err) {
					t.Fatal(err)
				}
				if reports[accept] != 1 || reports[dial] != 1 {
					t.Errorf("service close reported %d accepts and %d dials", reports[accept], reports[dial])
				}
			}
			if err := p.runtime.Shutdown(); err != nil {
				t.Fatal(err)
			}
			if len(reports) != 2 || reports[accept] != 1 || reports[dial] != 1 {
				t.Fatalf("shutdown reported %d accepts and %d dials across %d references", reports[accept], reports[dial], len(reports))
			}
		})
	}
}

func TestServiceOpeningDeadlineOnInput(t *testing.T) {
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
			for i, role := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
				open := zqic.OpeningConfig{Role: role, TLS: cfg, LocalCIDLength: 2,
					OnEstablished: func(zqic.ConnRef, zqic.PeerState) { established[i] = true }}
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
				zqic.ReachOpeningDeadlineForTest(t, p.refs[tc.side])
			}
			p.pollUntil(t, func() bool { return established[tc.side] || cause != nil })
			// The relay stops at this observation. Cancel the other role explicitly.
			if err := p.refs[1-tc.side].Abort(urex.ErrClosed); err != nil {
				t.Fatal(err)
			}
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

func openingClientHello(t *testing.T, cfg *tls.Config, client zqic.ConnID) (*tls.QUICConn, []byte) {
	t.Helper()
	cfg = cfg.Clone()
	cfg.MinVersion = tls.VersionTLS13
	cfg.CurvePreferences = []tls.CurveID{tls.X25519}
	q := tls.QUICClient(&tls.QUICConfig{TLSConfig: cfg})
	t.Cleanup(func() { q.Close() })
	q.SetTransportParameters(append([]byte{byte(zqic.ParamInitialSourceCID), byte(client.Len())}, client.Bytes()...))
	if err := q.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	event := q.NextEvent()
	if event.Kind != tls.QUICWriteData || event.Level != tls.QUICEncryptionLevelInitial {
		t.Fatalf("first TLS event = %v at %v", event.Kind, event.Level)
	}
	return q, event.Data
}

func TestServiceOpeningSendFailure(t *testing.T) {
	const noApplicationProtocol tls.AlertError = 120
	for _, tc := range []struct {
		name, protocol string
		want, admitErr error
	}{
		{"server hello", "zqic-test", zqic.ErrKeyLimit, nil},
		{"close after ALPN mismatch", "other", noApplicationProtocol, iox.ErrWouldBlock},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := openingCredentials(t)
			prepare := func() *zqic.PreparedOpening {
				t.Helper()
				o, err := zqic.PrepareOpening(zqic.OpeningConfig{Role: zqic.ServerRole, TLS: cfg, LocalCIDLength: 2})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = o.Close() })
				return o
			}
			spare := prepare()
			var ref, replacement zqic.ConnRef
			var server *zqic.Service
			var reports int
			p := boundServicePair(t, "udp4", 1, 0, func(failed zqic.ConnRef, err error) {
				reports++
				if reports != 1 || failed != ref || !errors.Is(err, tc.want) {
					t.Errorf("OnError call %d for %v: %v, want one %v for %v", reports, failed, err, tc.want, ref)
					return
				}
				replacement, err = server.Accept(spare)
				if err != tc.admitErr {
					t.Errorf("admission from OnError: %v, want %v", err, tc.admitErr)
				}
			})
			server = p.ends[1]
			var err error
			if ref, err = server.Accept(prepare()); err != nil {
				t.Fatal(err)
			}
			if err := p.runtime.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			peer := openingPeer(t)
			original, client := retryCID("original"), retryCID("cl")
			send := func(pn uint64, frames []byte) {
				t.Helper()
				wire := serverTestInitial(t, original, client, nil, frames, pn, zqic.MaxDatagramSize)
				if _, err := peer.WriteToUDPAddrPort(wire, server.LocalAddr()); err != nil {
					t.Fatal(err)
				}
			}
			// Bind the accept and observe its ACK before exhausting the key
			// that will seal either the ServerHello or the closing reply.
			send(0, []byte{byte(zqic.FramePing)})
			_, key, err := zqic.InitialPacketKeys(original.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			readOpeningInitial(t, p, peer, key)
			zqic.ExhaustInitialWriteKeyForTest(ref)
			clientCfg := cfg.Clone()
			clientCfg.NextProtos = []string{tc.protocol}
			_, hello := openingClientHello(t, clientCfg, client)
			send(1, cryptoAt(0, string(hello)))

			p.pollUntil(t, func() bool { return reports != 0 })
			if replacement == (zqic.ConnRef{}) {
				p.pollUntil(t, func() bool {
					replacement, err = server.Accept(spare)
					if err != nil && !iox.IsWouldBlock(err) {
						t.Fatal(err)
					}
					return err == nil
				})
			}
			if err := ref.Abort(urex.ErrClosed); err != zqic.ErrInvalidTransition {
				t.Errorf("retired opening: %v", err)
			}
			if err := replacement.Abort(urex.ErrClosed); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestServiceOpeningCryptoEnd(t *testing.T) {
	for _, tc := range []string{"reordered", "trailing byte", "gap past end", "late extension"} {
		t.Run(tc, func(t *testing.T) {
			var cause error
			p := boundServicePair(t, "udp4", 1, 0, func(_ zqic.ConnRef, err error) { cause = err })
			creds := openingCredentials(t)
			open, err := zqic.PrepareOpening(zqic.OpeningConfig{
				Role: zqic.ServerRole, TLS: creds, LocalCIDLength: 2, CryptoBufferSize: 256,
			})
			if err != nil {
				t.Fatal(err)
			}
			ref, err := p.ends[1].Accept(open)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = ref.Abort(urex.ErrClosed) })
			if err := p.runtime.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			peer := openingPeer(t)
			original, client := retryCID("original"), retryCID("cl")
			q, hello := openingClientHello(t, creds, client)
			_, key, err := zqic.InitialPacketKeys(original.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			var pn uint64
			send := func(frames []byte) {
				t.Helper()
				wire := serverTestInitial(t, original, client, nil, frames, pn, zqic.MaxDatagramSize)
				pn++
				if _, err := peer.WriteToUDPAddrPort(wire, p.ends[1].LocalAddr()); err != nil {
					t.Fatal(err)
				}
			}
			var frames []byte
			if tc == "reordered" {
				// Leave the odd bytes solely in the first datagram. The
				// second can complete the ClientHello only with those bytes.
				var pieces []byte
				for i := 1; i < 20; i += 2 {
					pieces = append(pieces, cryptoAt(uint64(i), string(hello[i:i+1]))...)
					frames = append(frames, cryptoAt(uint64(i-1), string(hello[i-1:i]))...)
				}
				send(pieces)
				if _, _, reply := readOpeningInitial(t, p, peer, key); len(reply) != 0 || cause != nil {
					t.Fatal("incomplete ClientHello", len(reply), cause)
				}
				frames = append(frames, cryptoAt(20, string(hello[20:]))...)
			} else {
				frames = cryptoAt(0, string(hello))
			}
			end := uint64(len(hello))
			switch tc {
			case "trailing byte":
				frames = append(frames, cryptoAt(end, "x")...)
			case "gap past end":
				frames = append(frames, cryptoAt(end+1, "x")...)
			}
			send(frames)
			if tc == "reordered" || tc == "late extension" {
				_, _, reply := readOpeningInitial(t, p, peer, key)
				checkServerHello(t, q, reply)
				if tc == "reordered" {
					return
				}
				// Initial keys are still live. A matching retransmission is
				// allowed, but the completed input cannot grow through a gap.
				send(frames)
				readOpeningInitial(t, p, peer, key)
				if cause != nil {
					t.Fatal("duplicate ClientHello", cause)
				}
				send(cryptoAt(end+1, "x"))
			}
			p.pollUntil(t, func() bool { return cause != nil })
			if cause != (zqic.TransportCloseError{Code: zqic.ProtocolViolation}) {
				t.Fatalf("excess CRYPTO: %v", cause)
			}
		})
	}
}

func TestServiceOpeningDatagramCredit(t *testing.T) {
	type packetOrder uint8
	const (
		initialFirst packetOrder = iota
		earlyDataFirst
		unreadableInitialFirst
	)
	for _, tc := range []struct {
		name   string
		credit int
		order  packetOrder
	}{
		{"coalesced", 1200, initialFirst}, {"exact fit", 400, initialFirst},
		{"original ID", 399, initialFirst}, {"issued ID", 399, initialFirst}, {"short header", 399, initialFirst},
		{"0-RTT before Initial", 400, earlyDataFirst}, {"unreadable Initial first", 400, unreadableInitialFirst},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := boundServicePair(t, "udp4", 1, 0, func(_ zqic.ConnRef, err error) { t.Errorf("opening: %v", err) })
			creds := openingCredentials(t)
			open, err := zqic.PrepareOpening(zqic.OpeningConfig{Role: zqic.ServerRole, TLS: creds, LocalCIDLength: 2})
			if err != nil {
				t.Fatal(err)
			}
			ref, err := p.ends[1].Accept(open)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = ref.Abort(urex.ErrClosed) })
			if err := p.runtime.Start(t.Context()); err != nil {
				t.Fatal(err)
			}

			original, client := retryCID("original"), retryCID("cl")
			q, hello := openingClientHello(t, creds, client)
			wire := serverTestInitial(t, original, client, nil, cryptoAt(0, string(hello)), 0, 350)
			// Section 14.1 permits padding a UDP datagram with a packet the
			// receiver will discard. Use a two-byte Length even for short padding.
			padding := func(dcid []byte, size int) []byte {
				h := versionHeader(0xd0, zqic.Version1, dcid, client.Bytes())
				h = binary.BigEndian.AppendUint16(h, 0x4000|uint16(size-len(h)-2))
				return append(h, make([]byte, size-len(h))...)
			}
			discardedSize := tc.credit - len(wire)
			switch tc.order {
			case initialFirst:
				wire = append(wire, padding(original.Bytes(), discardedSize)...)
			case earlyDataFirst:
				wire = append(padding(original.Bytes(), discardedSize), wire...)
			case unreadableInitialFirst:
				discarded := serverTestInitial(t, original, client, nil, []byte{byte(zqic.FramePing)}, 7, discardedSize)
				discarded[len(discarded)-1] ^= 1
				wire = append(discarded, wire...)
			}
			if len(wire) < zqic.MaxDatagramSize {
				wire = append(wire, padding([]byte("other-id"), zqic.MaxDatagramSize-len(wire))...)
			}
			peer := openingPeer(t)
			send := func(wire []byte) {
				t.Helper()
				if _, err := peer.WriteToUDPAddrPort(wire, p.ends[1].LocalAddr()); err != nil {
					t.Fatal(err)
				}
			}
			_, key, err := zqic.InitialPacketKeys(original.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			send(wire)
			size, issued, hello := readOpeningInitial(t, p, peer, key)
			if tc.credit < 400 {
				if size > 3*tc.credit || len(hello) != 0 {
					t.Fatalf("%d attributable bytes funded a %d-byte reply, ServerHello length %d", tc.credit, size, len(hello))
				}
				switch tc.name {
				case "original ID":
					send(padding(original.Bytes(), zqic.MaxDatagramSize))
				case "issued ID":
					send(padding(issued, zqic.MaxDatagramSize))
				case "short header":
					short := make([]byte, zqic.MaxDatagramSize)
					short[0] = 0x40
					copy(short[1:], issued)
					send(short)
				}
				size, _, hello = readOpeningInitial(t, p, peer, key)
			}
			if size != zqic.MaxDatagramSize || len(hello) == 0 {
				t.Fatalf("funded reply carried %d bytes, ServerHello length %d", size, len(hello))
			}
			checkServerHello(t, q, hello)
		})
	}
}

func checkServerHello(t *testing.T, q *tls.QUICConn, hello []byte) {
	t.Helper()
	if err := q.HandleData(tls.QUICEncryptionLevelInitial, hello); err != nil {
		t.Fatal(err)
	}
	for e := q.NextEvent(); e.Kind != tls.QUICNoEvent; e = q.NextEvent() {
		if e.Kind == tls.QUICSetReadSecret && e.Level == tls.QUICEncryptionLevelHandshake {
			return
		}
	}
	t.Fatal("client did not derive its Handshake read key")
}

func readOpeningInitial(t *testing.T, p *servicePair, peer *net.UDPConn, key *zqic.PacketKeys) (size int, sourceID, crypto []byte) {
	t.Helper()
	var wire, scratch [serviceTestMaxPacket]byte
	p.pollUntil(t, func() bool {
		if err := peer.SetReadDeadline(time.Now().Add(time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		n, _, err := peer.ReadFromUDPAddrPort(wire[:])
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		h, part, err := zqic.ParseProtectedPacket(wire[:n], 2)
		if err != nil {
			t.Fatal(err)
		}
		if h.Type != zqic.PacketInitial {
			return false
		}
		size, sourceID = n, h.SCID
		plain, _, err := key.OpenTo(scratch[:], part, h.PacketNumOff, -1)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range decodedFrames(t, plain) {
			if f.Type == zqic.FrameCrypto {
				crypto = append(crypto, f.Data...)
			}
		}
		return true
	})
	return size, sourceID, crypto
}

func TestServiceOpeningCoalescedAdmission(t *testing.T) {
	var reported zqic.ConnRef
	var cause error
	p := boundServicePair(t, "udp4", 1, 0, func(ref zqic.ConnRef, err error) { reported, cause = ref, err })
	open, err := zqic.PrepareOpening(zqic.OpeningConfig{Role: zqic.ServerRole, TLS: openingCredentials(t), LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := p.ends[1].Accept(open)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ref.Abort(urex.ErrClosed) })
	if err := p.runtime.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	peer := openingPeer(t)
	send := func(wire []byte) {
		t.Helper()
		if _, err := peer.WriteToUDPAddrPort(wire, p.ends[1].LocalAddr()); err != nil {
			t.Fatal(err)
		}
	}
	original, client, other := retryCID("original"), retryCID("cl"), retryCID("xx")
	ping := []byte{byte(zqic.FramePing)}
	closeFrame := func(code zqic.TransportError) []byte {
		return []byte{byte(zqic.FrameConnectionClose), byte(code), 0, 0}
	}
	discarded := serverTestInitial(t, original, other, nil, ping, 7, 400)
	discarded[len(discarded)-1] ^= 1
	send(append(discarded, serverTestInitial(t, retryCID("other-id"), other, nil, closeFrame(zqic.InternalError), 0, 800)...))

	// The Length extends past the UDP payload. There is no next packet boundary.
	incomplete := serverTestInitial(t, original, other, nil, ping, 7, 400)
	h, _, err := zqic.ParseProtectedPacket(incomplete, 2)
	if err != nil {
		t.Fatal(err)
	}
	binary.BigEndian.PutUint16(incomplete[h.PacketNumOff-2:], 0x7fff)
	send(append(incomplete, serverTestInitial(t, original, other, nil, closeFrame(zqic.InternalError), 0, 800)...))

	// The middle Initial binds the peer's source ID. Its successor closes that opening.
	wire := append(discarded, serverTestInitial(t, original, client, nil, ping, 0, 400)...)
	send(append(wire, serverTestInitial(t, original, client, nil, closeFrame(zqic.NoError), 1, 400)...))
	p.pollUntil(t, func() bool { return cause != nil })
	if reported != ref || cause != (zqic.TransportCloseError{Code: zqic.NoError, Remote: true}) {
		t.Fatalf("opening close = %v, %v", reported, cause)
	}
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

func openingPeerClose(t *testing.T, initial zqic.PacketHeader) []byte {
	t.Helper()
	_, key, err := zqic.InitialPacketKeys(initial.DCID)
	if err != nil {
		t.Fatal(err)
	}
	body := append(handshakeACK(0, 0), byte(zqic.FrameConnectionClose), byte(zqic.NoError), 0, 0)
	packet := make([]byte, 0, zqic.MaxDatagramSize)
	packet = append(packet, versionHeader(0xc3, zqic.Version1, initial.SCID, []byte("peer"))...)
	packet = append(packet, 0) // empty token
	packet = zqic.AppendVarint(packet, uint64(4+len(body)+16))
	offset := len(packet)
	packet = binary.BigEndian.AppendUint32(packet, 0)
	sealed, err := key.Seal(append(packet, body...), offset, 0)
	if err != nil {
		t.Fatal(err)
	}
	return sealed
}

func TestServiceOpeningSendCompletion(t *testing.T) {
	for _, tc := range []struct {
		name      string
		settled   bool
		peerClose bool
		expired   bool
		want      error
	}{
		{name: "pending", want: zqic.ErrNoCompatibleVersion},
		{name: "settled", settled: true, want: zqic.ErrNoCompatibleVersion},
		{name: "expired", expired: true, want: zqic.ErrIdleTimeout},
		{name: "peer close pending", peerClose: true, want: zqic.TransportCloseError{Code: zqic.NoError, Remote: true}},
		{name: "peer close settled", settled: true, peerClose: true, want: zqic.TransportCloseError{Code: zqic.NoError, Remote: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := openingCredentials(t)
			spare, err := zqic.PrepareOpening(zqic.OpeningConfig{Role: zqic.ServerRole, TLS: cfg, LocalCIDLength: 2})
			if err != nil {
				t.Fatal(err)
			}
			defer spare.Close()
			var svc *zqic.Service
			var client, replacement zqic.ConnRef
			var reports int
			p := boundServicePair(t, "udp4", 1, 0, func(ref zqic.ConnRef, err error) {
				reports++
				if reports != 1 || ref != client || err != tc.want {
					t.Errorf("opening error %d for %v: %v, want one %v for %v", reports, ref, err, tc.want, client)
					return
				}
				if tc.peerClose {
					svc.Close()
				} else if replacement, err = svc.Accept(spare); err != nil {
					t.Errorf("reuse opening slot in OnError: %v", err)
				}
			})
			svc = p.ends[0]
			peer := openingPeer(t)
			open, err := zqic.PrepareOpening(zqic.OpeningConfig{Role: zqic.ClientRole, TLS: cfg, LocalCIDLength: 2})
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
			// for the same owner turn that receives the peer's reply.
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
			if tc.peerClose {
				reply = openingPeerClose(t, h)
			}
			if _, err := peer.WriteToUDPAddrPort(reply, from); err != nil {
				t.Fatal(err)
			}
			if tc.expired {
				zqic.ReachOpeningDeadlineForTest(t, client)
			}
			p.pollUntil(t, func() bool { return reports != 0 })
			if tc.peerClose {
				if err := p.runtime.Shutdown(); err != nil {
					t.Fatal(err)
				}
			} else if err := replacement.Abort(urex.ErrClosed); err != nil {
				t.Fatalf("replacement after send completion: %v", err)
			}
		})
	}
}
