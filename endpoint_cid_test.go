// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

// One flag byte, a two-byte ID, four packet-number bytes, a 16-byte
// tag and five bytes for a STREAM frame carrying one byte at offset zero.
const shortCIDPacketSize = 1 + 2 + 4 + 16 + 5

// Queue a stream byte behind a flight of DATAGRAMs. Before HANDSHAKE_DONE
// the client has no application probe timer. Settle the ACK first so the
// destination change is the only reason for another turn.
func clientWithCIDChoice(t *testing.T, now time.Time, remaining int) (*zqic.ApplicationFlight, zqic.ConnID) {
	t.Helper()
	f := routedFlight(t, zqic.ClientRole, "cl", "long-peer-id", 0, nil)
	short, _ := zqic.NewConnID([]byte("sv"))
	frame := append([]byte{byte(zqic.FrameNewConnectionID), 1, 0, 2, 's', 'v'}, make([]byte, 16)...)
	if err := f.Receive(0, frame, now.Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	var buf [zqic.MaxDatagramSize]byte
	p, wire := appPrepare(t, f, buf[:], now)
	appSent(t, appPublish(t, p, now), len(wire))

	n, _ := f.MaxDatagramPayload()
	overhead := len(buf) - n
	payload := make([]byte, n)
	for left := zqic.InitialWindow() - remaining; left > 0; left -= len(buf) {
		size := min(left, len(buf))
		if err := f.QueueDatagram(payload[:size-overhead]); err != nil {
			t.Fatal(err)
		}
		p, wire := appPrepare(t, f, buf[:size], now)
		appSent(t, appPublish(t, p, now), len(wire))
	}
	if got := zqic.InitialWindow() - f.BytesInFlight(); got != remaining {
		t.Fatalf("remaining window = %d, want %d", got, remaining)
	}
	st, err := f.OpenUniStream()
	if err != nil {
		t.Fatal(err)
	}
	w, err := f.StreamWriter(st.ID)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := w.Write([]byte("x")); n != 1 || err != nil {
		t.Fatal("queue stream byte", n, err)
	}
	return f, short
}

func TestEndpointShorterPeerCID(t *testing.T) {
	for _, tc := range []struct {
		name string
		room int
	}{
		{"one byte short", shortCIDPacketSize - 1},
		{"exact fit", shortCIDPacketSize},
		{"old header and one byte fit", 1 + len("long-peer-id") + 4 + 16 + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(100, 0)
			f, short := clientWithCIDChoice(t, now, tc.room)
			ep, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 2})
			if err != nil {
				t.Fatal(err)
			}
			ref, err := ep.Adopt(endpointPath(), f)
			if err != nil {
				t.Fatal(err)
			}
			var buf [zqic.MaxDatagramSize]byte
			if _, err := ep.Prepare(buf[:], now); err != iox.ErrWouldBlock {
				t.Fatal("long destination", err)
			}
			if err := f.SetPeerCID(zqic.ConnID{}); err != zqic.ErrInvalidTransition {
				t.Fatal("unknown destination", err)
			}
			long, _ := zqic.NewConnID([]byte("long-peer-id"))
			if err := f.SetPeerCID(long); err != nil {
				t.Fatal(err)
			}
			if _, err := ep.Prepare(buf[:], now); err != iox.ErrWouldBlock {
				t.Fatal("unchanged destination", err)
			}
			if err := f.SetPeerCID(short); err != nil {
				t.Fatal(err)
			}
			out, err := ep.Prepare(buf[:], now)
			if tc.room < shortCIDPacketSize {
				if err != iox.ErrWouldBlock {
					t.Fatal("insufficient window", err)
				}
				return
			}
			if err != nil || out.Conn != ref || out.Size != shortCIDPacketSize || !bytes.Equal(buf[1:3], short.Bytes()) {
				t.Fatal("short destination", out.Size, out.Conn, err)
			}
			keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
			var scratch [zqic.MaxDatagramSize]byte
			body, _, err := keys.OpenTo(scratch[:], buf[:out.Size], 3, now, time.Second)
			if err != nil || !bytes.Equal(body, appStream(2, 0, "x", false)) {
				t.Fatalf("stream payload = %x, err = %v", body, err)
			}
			appSent(t, appPublish(t, out.PreparedDatagram, now), out.Size)
		})
	}
}

type routedCIDTest struct {
	t       *testing.T
	ep      *zqic.Endpoint
	ref     zqic.ConnRef
	flight  *zqic.ApplicationFlight
	peer    *zqic.ApplicationKeys
	handler testHandler
	now     time.Time
	nextPN  uint64
}

func newRoutedCIDTest(t *testing.T, limit uint64) *routedCIDTest {
	return routedCIDRole(t, zqic.ClientRole, limit)
}

func routedCIDRole(t *testing.T, role zqic.Role, limit uint64) *routedCIDTest {
	t.Helper()
	peer := appParams()
	peer.InitialSourceCID = []byte("pp")
	peer.ActiveCIDLimit = limit
	return routedPeer(t, role, peer)
}

func routedPeer(t *testing.T, role zqic.Role, peer zqic.TransportParams) *routedCIDTest {
	t.Helper()
	x := &routedCIDTest{t: t, now: time.Unix(100, 0)}
	local := appParams()
	local.InitialSourceCID = []byte("aa")
	cfg := appConfig(t, role, local, peer, &x.handler)
	cfg.PeerCID, _ = zqic.NewConnID(peer.InitialSourceCID)
	var err error
	x.flight, err = zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	other := zqic.ServerRole
	if role == zqic.ServerRole {
		other = zqic.ClientRole
	}
	x.peer = appConfig(t, other, peer, local, nil).Keys
	x.ep, err = zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 2, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	x.ref, err = x.ep.Adopt(endpointPath(), x.flight)
	if err != nil {
		t.Fatal(err)
	}
	return x
}

func (x *routedCIDTest) issue(id string, token byte, want uint64, wantErr error) {
	x.t.Helper()
	cid, _ := zqic.NewConnID([]byte(id))
	seq, err := x.ref.IssueCID(cid, [16]byte{token})
	if seq != want || err != wantErr {
		x.t.Fatalf("issue %q returned (%d, %v), want (%d, %v)", id, seq, err, want, wantErr)
	}
}

func (x *routedCIDTest) packet(dst string, payload ...byte) []byte {
	x.t.Helper()
	wire := sealApplicationPacket(x.t, x.peer, dst, x.nextPN, payload)
	x.nextPN++
	return wire
}

func sealApplicationPacket(t *testing.T, keys *zqic.ApplicationKeys, dst string, pn uint64, payload []byte) []byte {
	t.Helper()
	offset := 1 + len(dst)
	b := make([]byte, offset+4+len(payload), offset+4+len(payload)+16)
	b[0] = 0x43
	copy(b[1:], dst)
	copy(b[offset+4:], payload)
	wire, err := keys.Seal(b, offset, pn)
	if err != nil {
		t.Fatal(err)
	}
	return wire
}

func (x *routedCIDTest) open(dst string, want zqic.ConnRef, wantErr error, payload ...byte) {
	x.t.Helper()
	var scratch [1200]byte
	got, err := x.ep.OpenPacket(scratch[:], x.packet(dst, payload...), endpointPath(), x.now)
	if got != want || err != wantErr {
		x.t.Fatalf("open on %q returned (%v, %v), want (%v, %v)", dst, got, err, want, wantErr)
	}
}

func TestEndpointPreferredAddressCID(t *testing.T) {
	token := [16]byte{1, 2, 3, 4}
	peer := peerPreferredParams(t, "sv", token)
	if err := peer.ValidatePeer(zqic.ServerRole, []byte("sv"), []byte("original"), nil); err != nil {
		t.Fatal(err)
	}
	preferred, ok := peer.PreferredAddressCID()
	if !ok || string(preferred.Bytes()) != "pa" {
		t.Fatal("preferred CID from reused TLS buffer", preferred, ok)
	}
	for _, tc := range []struct {
		name   string
		seq    byte
		retire byte
		cid    string
		token  [16]byte
		want   error
	}{
		{"same ID and token", 1, 0, "pa", token, nil},
		{"changed ID", 1, 0, "qq", token, zqic.TransportCloseError{Code: zqic.ProtocolViolation}},
		{"changed token", 1, 0, "pa", [16]byte{9}, zqic.TransportCloseError{Code: zqic.ProtocolViolation}},
		{"active ID limit", 2, 0, "qq", [16]byte{9}, zqic.TransportCloseError{Code: zqic.ConnectionIDLimitError}},
		{"retire both IDs", 2, 2, "qq", [16]byte{9}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := routedPeer(t, zqic.ClientRole, peer)
			frame := append([]byte{byte(zqic.FrameNewConnectionID), tc.seq, tc.retire, byte(len(tc.cid))}, tc.cid...)
			frame = append(frame, tc.token[:]...)
			x.open("aa", x.ref, tc.want, frame...)
			if tc.want == nil {
				var want error
				if tc.retire == 2 {
					want = zqic.ErrInvalidTransition
				}
				if err := x.flight.SetPeerCID(preferred); err != want {
					t.Fatalf("select sequence 1 after retire_prior_to %d: %v", tc.retire, err)
				}
			}
		})
	}
}

func TestEndpointRetiresUnusedPreferredAddressCID(t *testing.T) {
	peer := peerPreferredParams(t, "sv", [16]byte{1})
	x := routedPeer(t, zqic.ClientRole, peer)
	if err := x.flight.QueueDatagram([]byte("original path")); err != nil {
		t.Fatal(err)
	}
	first := x.outbound()
	if first.dcid != "sv" || first.Path != endpointPath() {
		t.Fatal("initial destination", first.dcid, first.Path)
	}
	x.sent(first)

	// Withdraw both handshake IDs before the client uses sequence 1.
	next := append([]byte{byte(zqic.FrameNewConnectionID), 2, 2, 2, 'q', 'q'}, make([]byte, 16)...)
	x.open("aa", x.ref, nil, next...)
	var wire, scratch [1200]byte
	out, err := x.ep.Prepare(wire[:], x.now)
	if err != nil || out.Path != endpointPath() || string(wire[1:3]) != "qq" {
		t.Fatal("replacement destination", out.Path, wire[1:3], err)
	}
	payload, _, err := x.peer.OpenTo(scratch[:], wire[:out.Size], 3, x.now, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var retired [2]int
	for len(payload) != 0 {
		frame, n, err := zqic.ParseFrame(payload)
		if err != nil {
			t.Fatal(err)
		}
		if frame.Type == zqic.FrameRetireConnectionID {
			seq := frame.ParsedFrame().Sequence
			if seq > 1 {
				t.Fatal("unexpected RETIRE_CONNECTION_ID", seq)
			}
			retired[seq]++
		}
		payload = payload[n:]
	}
	if retired != [2]int{1, 1} {
		t.Fatal("retirements for the initial and preferred IDs", retired)
	}
	appSent(t, appPublish(t, out.PreparedDatagram, x.now), out.Size)
}

func handoffServer(t *testing.T, local zqic.TransportParams) *zqic.ApplicationFlight {
	t.Helper()
	client := appParams()
	client.InitialSourceCID = []byte("cl")
	cfg := appConfig(t, zqic.ServerRole, local, client, nil)
	cfg.PeerCID, _ = zqic.NewConnID(client.InitialSourceCID)
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestServerPreferredCIDHandoff(t *testing.T) {
	token := [16]byte{1}
	newServer := func(t *testing.T, source string) *zqic.ApplicationFlight {
		t.Helper()
		return handoffServer(t, peerPreferredParams(t, source, token))
	}
	now := time.Unix(100, 0)
	for _, tc := range []struct {
		carrier, retired string
		sequence         byte
	}{
		{"sv", "pa", 1},
		{"pa", "sv", 0},
	} {
		for _, when := range []string{"before handoff", "after handoff"} {
			t.Run(tc.retired+"/"+when, func(t *testing.T) {
				f := newServer(t, "sv")
				ep, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 2})
				if err != nil {
					t.Fatal(err)
				}
				x := &routedCIDTest{t: t, ep: ep, now: now, peer: appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys}
				retire := []byte{byte(zqic.FrameRetireConnectionID), tc.sequence}
				if when == "before handoff" {
					var scratch [1200]byte
					if err := f.OpenPacket(scratch[:], x.packet(tc.carrier, retire...), 3, now); err != nil {
						t.Fatal("retire before adoption", err)
					}
				}
				x.ref, err = ep.Adopt(endpointPath(), f)
				if err != nil {
					t.Fatal(err)
				}
				if when == "after handoff" {
					x.issue("bb", 3, 0, iox.ErrWouldBlock)
					x.open(tc.carrier, x.ref, nil, retire...)
				}
				x.open(tc.retired, zqic.ConnRef{}, nil, byte(zqic.FramePing))
				x.open(tc.carrier, x.ref, nil, byte(zqic.FramePing))
				if tc.sequence == 0 {
					x.issue("bb", token[0], 0, zqic.ErrInvalidTransition)
				}
				x.issue("bb", 3, 2, nil)
			})
		}
	}

	t.Run("retirement on its own preferred ID", func(t *testing.T) {
		f := newServer(t, "sv")
		peer := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
		packet := sealApplicationPacket(t, peer, "pa", 0, []byte{byte(zqic.FrameRetireConnectionID), 1})
		var scratch [1200]byte
		if err := f.OpenPacket(scratch[:], packet, 3, now); err != (zqic.TransportCloseError{Code: zqic.ProtocolViolation}) {
			t.Fatal("retiring the packet's destination", err)
		}
	})

	t.Run("conflict and retry", func(t *testing.T) {
		x := newRoutedCIDTest(t, 2)
		x.issue("pa", 8, 1, nil)
		f := newServer(t, "sv")
		if ref, err := x.ep.Adopt(endpointPath(), f); err != zqic.ErrInvalidTransition || ref != (zqic.ConnRef{}) {
			t.Fatalf("conflicting preferred ID returned %v, %v", ref, err)
		}
		x.open("pa", x.ref, nil, byte(zqic.FramePing))
		x.open("sv", zqic.ConnRef{}, nil, byte(zqic.FramePing))
		if err := x.ref.Abort(errors.New("retired")); err != nil {
			t.Fatal(err)
		}
		ref, err := x.ep.Adopt(endpointPath(), f)
		if err != nil {
			t.Fatal("retry after conflict", err)
		}
		if err := ref.Abort(errors.New("done")); err != nil {
			t.Fatal(err)
		}
		if _, err := x.ep.Adopt(endpointPath(), newServer(t, "sv")); err != nil {
			t.Fatal("both routes should be free", err)
		}
	})
	t.Run("preferred ID length", func(t *testing.T) {
		ep, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 3})
		if err != nil {
			t.Fatal(err)
		}
		if ref, err := ep.Adopt(endpointPath(), newServer(t, "srv")); err != zqic.ErrTransportParam || ref != (zqic.ConnRef{}) {
			t.Fatalf("two-byte preferred ID on three-byte endpoint returned %v, %v", ref, err)
		}
		if _, err := ep.Adopt(endpointPath(), routedFlight(t, zqic.ServerRole, "srv", "cl", 0, nil)); err != nil {
			t.Fatal("refusal consumed the reservation", err)
		}
	})
}

func TestApplicationLocalPreferredCID(t *testing.T) {
	for _, tc := range []struct {
		name   string
		role   zqic.Role
		source string
		token  byte
		limit  uint64
	}{
		{"client parameter", zqic.ClientRole, "sv", 1, 2},
		{"empty source ID", zqic.ServerRole, "", 1, 2},
		{"duplicate ID", zqic.ServerRole, "pa", 1, 2},
		{"duplicate token", zqic.ServerRole, "sv", 0xab, 2},
		{"insufficient peer limit", zqic.ServerRole, "sv", 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local := peerPreferredParams(t, tc.source, [16]byte{tc.token})
			peer := appParams()
			peer.ActiveCIDLimit = tc.limit
			cfg := appConfig(t, tc.role, local, peer, nil)
			if f, err := zqic.NewApplicationFlight(cfg); err != zqic.ErrTransportParam || f != nil {
				t.Fatal("invalid handoff", f, err)
			}
			*cfg.Local, *cfg.Peer = appParams(), appParams()
			if _, err := zqic.NewApplicationFlight(cfg); err != nil {
				t.Fatal("failed handoff consumed the keys", err)
			}
		})
	}
}

func TestEndpointCIDLifecycle(t *testing.T) {
	x := newRoutedCIDTest(t, 2)
	sibling, err := x.ep.Adopt(endpointPath(), routedFlight(t, zqic.ServerRole, "zz", "qq", 0, nil))
	if err != nil {
		t.Fatal(err)
	}
	x.issue("a", 1, 0, zqic.ErrTransportParam)
	x.issue("zz", 1, 0, zqic.ErrInvalidTransition)
	x.issue("aa", 1, 0, zqic.ErrInvalidTransition)
	x.issue("bb", 1, 1, nil)
	x.issue("cc", 1, 0, zqic.ErrInvalidTransition)
	x.issue("cc", 2, 0, iox.ErrWouldBlock)

	var buf, scratch [1200]byte
	for attempt := range 2 {
		out, err := x.ep.Prepare(buf[:], x.now)
		if err != nil || out.Conn != x.ref || !out.Eligible() {
			t.Fatal("advertisement", attempt, err)
		}
		payload, pn, err := x.peer.OpenTo(scratch[:], buf[:out.Size], 3, x.now, time.Second)
		want := append([]byte{byte(zqic.FrameNewConnectionID), 1, 0, 2, 'b', 'b', 1}, make([]byte, 15)...)
		if err != nil || pn != int64(attempt) || !bytes.Equal(payload, want) {
			t.Fatalf("advertisement %d: %x, packet %d, %v", attempt, payload, pn, err)
		}
		if attempt == 0 {
			if err := out.Abandon(); err != nil {
				t.Fatal(err)
			}
			// Give the other connection its pending HANDSHAKE_DONE turn.
			next, err := x.ep.Prepare(buf[:], x.now)
			if err != nil || next.Conn != sibling {
				t.Fatal("sibling turn", err)
			}
			appSent(t, appPublish(t, next.PreparedDatagram, x.now), next.Size)
			continue
		}
		a := appPublish(t, out.PreparedDatagram, x.now)
		// The ACK precedes the retirement. Resumption needs the original
		// destination sequence even when the host result arrives later.
		x.open("bb", x.ref, nil, byte(zqic.FrameACK), 1, 0, 0, 0, byte(zqic.FrameRetireConnectionID), 0)
		appSent(t, a, out.Size)
	}
	x.open("aa", zqic.ConnRef{}, nil, byte(zqic.FramePing))
	x.open("bb", x.ref, nil, byte(zqic.FrameRetireConnectionID), 0)
	x.issue("cc", 2, 2, nil)
	x.open("bb", x.ref, nil, byte(zqic.FrameDatagramLen), 1, 'x')
	if string(x.handler.datagramData) != "x" {
		t.Fatal("switched destination lost application delivery")
	}
	if err := x.ref.Abort(errors.New("owner stopped")); err != nil {
		t.Fatal(err)
	}
	x.issue("dd", 3, 0, zqic.ErrInvalidTransition)
	for _, id := range []string{"bb", "cc"} {
		x.open(id, zqic.ConnRef{}, nil, byte(zqic.FramePing))
	}
	if _, ok := sibling.Flight(); !ok {
		t.Fatal("sibling route was removed")
	}
}

func TestEndpointCIDPublication(t *testing.T) {
	violation := zqic.TransportCloseError{Code: zqic.ProtocolViolation}
	for _, tc := range []struct {
		name       string
		dst        string
		retire     byte
		publish    bool
		outcome    zqic.DatagramOutcome
		inputError error
		sendError  error
	}{
		{"prepared", "aa", 1, false, 0, violation, nil},
		{"full", "aa", 1, true, zqic.DatagramSent, nil, nil},
		{"zero", "aa", 1, true, zqic.DatagramUnsent, nil, violation},
		{"own-destination", "bb", 1, true, zqic.DatagramSent, violation, nil},
		{"queued-in-next-packet", "aa", 2, true, zqic.DatagramSent, violation, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := newRoutedCIDTest(t, 3)
			x.issue("bb", 1, 1, nil)
			x.issue("cc", 2, 2, nil)
			var onlyOne [45]byte
			out, err := x.ep.Prepare(onlyOne[:], x.now)
			if err != nil || out.Size != len(onlyOne) {
				t.Fatal("one advertisement", out.Size, err)
			}
			var a zqic.DatagramAttempt
			if tc.publish {
				a = appPublish(t, out.PreparedDatagram, x.now)
			}
			x.open(tc.dst, x.ref, tc.inputError, byte(zqic.FrameDatagramLen), 1, 'a',
				byte(zqic.FrameRetireConnectionID), tc.retire, byte(zqic.FrameDatagramLen), 1, 'b')
			if string(x.handler.datagramData) != "a" {
				t.Fatal("independent prefix", x.handler.datagramData)
			}
			if !tc.publish {
				if err := out.Abandon(); err != nil {
					t.Fatal(err)
				}
				return
			}
			n := out.Size
			if tc.outcome == zqic.DatagramUnsent {
				n = 0
			}
			retry, err := a.Release(tc.outcome, n)
			if err != tc.sendError || retry.Eligible() {
				t.Fatal("released advertisement", err)
			}
			if tc.inputError != nil || tc.sendError != nil {
				if !x.handler.connClosed || x.handler.closeCode != uint64(zqic.ProtocolViolation) ||
					string(x.handler.datagramData) != "a" {
					t.Fatal("protocol close", x.handler.closeCode, x.handler.datagramData)
				}
				return
			}
			if string(x.handler.datagramData) != "ab" {
				t.Fatal("retained suffix", x.handler.datagramData)
			}
			x.open("bb", zqic.ConnRef{}, nil, byte(zqic.FramePing))
			x.open("aa", x.ref, nil, byte(zqic.FramePing))
		})
	}
}

func TestEndpointCIDLocalLimitAndCompaction(t *testing.T) {
	x := newRoutedCIDTest(t, 64)
	for i, id := range []string{"b1", "b2", "b3", "b4", "b5", "b6", "b7"} {
		x.issue(id, byte(i+1), uint64(i+1), nil)
	}
	x.issue("b8", 8, 0, iox.ErrWouldBlock)
	var buf [1200]byte
	out, err := x.ep.Prepare(buf[:], x.now)
	if err != nil {
		t.Fatal(err)
	}
	appSent(t, appPublish(t, out.PreparedDatagram, x.now), out.Size)
	// The protected flight entry point also resolves the carrier from its
	// header. The plaintext entry point is qualified by the handshake CID.
	wire := x.packet("b7", byte(zqic.FrameRetireConnectionID), 0)
	if err := x.flight.OpenPacket(buf[:], wire, 3, x.now); err != nil {
		t.Fatal(err)
	}
	x.issue("b8", 8, 8, nil)
	x.open("aa", zqic.ConnRef{}, nil, byte(zqic.FramePing))
	if err := x.flight.OpenPacket(buf[:], x.packet("aa", byte(zqic.FramePing)), 3, x.now); err != zqic.ErrPacketHeader {
		t.Fatal("retired direct route", err)
	}
	if err := x.flight.Receive(100, []byte{byte(zqic.FrameDatagramLen), 1, 'x'}, x.now); err != nil ||
		len(x.handler.datagramData) != 0 {
		t.Fatal("retired plaintext route", err, x.handler.datagramData)
	}
	x.open("b7", x.ref, nil, byte(zqic.FramePing))
}

func TestEndpointCIDNetworkLoss(t *testing.T) {
	x := newRoutedCIDTest(t, 2)
	x.issue("bb", 1, 1, nil)
	var buf, scratch [1200]byte
	var announcement []byte
	for i := range 4 {
		if i > 0 {
			if err := x.flight.QueueDatagram([]byte{byte(i)}); err != nil {
				t.Fatal(err)
			}
		}
		out, err := x.ep.Prepare(buf[:], x.now)
		if err != nil {
			t.Fatal(err)
		}
		data, pn, err := x.peer.OpenTo(scratch[:], buf[:out.Size], 3, x.now, time.Second)
		if err != nil || pn != int64(i) {
			t.Fatal(pn, err)
		}
		if i == 0 {
			announcement = bytes.Clone(data)
		}
		appSent(t, appPublish(t, out.PreparedDatagram, x.now), out.Size)
	}
	x.open("aa", x.ref, nil, byte(zqic.FrameACK), 3, 0, 0, 0)
	out, err := x.ep.Prepare(buf[:], x.now)
	if err != nil {
		t.Fatal("missing replacement after packet-threshold loss", err)
	}
	data, pn, err := x.peer.OpenTo(scratch[:], buf[:out.Size], 3, x.now, time.Second)
	if err != nil || pn != 4 || len(announcement) == 0 || announcement[0] != byte(zqic.FrameNewConnectionID) ||
		!bytes.Equal(data, announcement) {
		t.Fatalf("lost advertisement %x, retransmission %x, packet %d, %v", announcement, data, pn, err)
	}
	// The first full send already authorized retirement. A second carrier
	// for that announcement does not make the retirement depend on its result.
	a := appPublish(t, out.PreparedDatagram, x.now)
	x.open("aa", x.ref, nil, byte(zqic.FrameRetireConnectionID), 1, byte(zqic.FrameDatagramLen), 1, 'x')
	if string(x.handler.datagramData) != "x" {
		t.Fatal("retirement waited for a redundant advertisement")
	}
	retry, err := a.Release(zqic.DatagramUnsent, 0)
	if err != nil || retry.EligibleAt(x.now) {
		t.Fatal("retired ID still eligible for advertisement", err)
	}
	if err := retry.Abandon(); err != nil {
		t.Fatal(err)
	}
	x.open("bb", zqic.ConnRef{}, nil, byte(zqic.FramePing))
}

type firstDatagramHandler struct {
	testHandler
	onFirst func()
}

func (h *firstDatagramHandler) OnDatagram(state *zqic.ConnState, p []byte) {
	h.testHandler.OnDatagram(state, p)
	if run := h.onFirst; run != nil {
		h.onFirst = nil
		run()
	}
}

func TestEndpointCIDAbortDuringInput(t *testing.T) {
	x := newRoutedCIDTest(t, 2)
	h := new(firstDatagramHandler)
	ref, err := x.ep.Adopt(endpointPath(), routedFlight(t, zqic.ClientRole, "zz", "qq", 0, h))
	if err != nil {
		t.Fatal(err)
	}
	cid, _ := zqic.NewConnID([]byte("yy"))
	if _, err := ref.IssueCID(cid, [16]byte{8}); err != nil {
		t.Fatal(err)
	}
	// This is the caller's abort cause after opening, even though the packet
	// decoder can return the same error before authentication.
	cause := zqic.ErrPacketTruncated
	h.onFirst = func() {
		if err := ref.Abort(cause); err != nil {
			t.Fatal(err)
		}
	}
	x.open("yy", ref, cause, byte(zqic.FrameDatagramLen), 1, 'a',
		byte(zqic.FrameRetireConnectionID), 0, byte(zqic.FrameDatagramLen), 1, 'b')
	if string(h.datagramData) != "a" {
		t.Fatal("application delivery continued after abort", h.datagramData)
	}
	for _, dst := range []string{"zz", "yy"} {
		x.open(dst, zqic.ConnRef{}, nil, byte(zqic.FramePing))
	}
	x.open("aa", x.ref, nil, byte(zqic.FramePing))
}

func TestEndpointCIDIssueAllocs(t *testing.T) {
	// Give the warm-up and measured runs separate, fully occupied sockets.
	var sockets [2][2]zqic.ConnRef
	for i := range sockets {
		ep, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 2, LocalCIDLength: 2})
		if err != nil {
			t.Fatal(err)
		}
		for j := range sockets[i] {
			local, peer := appParams(), appParams()
			local.InitialSourceCID = []byte{byte(j), 0}
			peer.ActiveCIDLimit = 8
			f := appFlight(t, zqic.ClientRole, local, peer, nil)
			sockets[i][j], err = ep.Adopt(endpointPath(), f)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	run := 0
	allocs := testing.AllocsPerRun(1, func() {
		for owner, ref := range sockets[run] {
			for n := byte(1); n < 8; n++ {
				cid, _ := zqic.NewConnID([]byte{byte(owner), n})
				seq, err := ref.IssueCID(cid, [16]byte{byte(owner), n})
				if err != nil || seq != uint64(n) {
					t.Fatal(owner, n, seq, err)
				}
			}
		}
		run++
	})
	if allocs != 0 {
		t.Fatalf("issuing all remaining IDs on a full endpoint: %g allocations", allocs)
	}
}

func TestEndpointCIDIngressAllocs(t *testing.T) {
	x := newRoutedCIDTest(t, 2)
	x.issue("bb", 1, 1, nil)
	var buf, scratch [1200]byte
	out, err := x.ep.Prepare(buf[:], x.now)
	if err != nil {
		t.Fatal(err)
	}
	appSent(t, appPublish(t, out.PreparedDatagram, x.now), out.Size)
	path := endpointPath()
	allocs := testing.AllocsPerRun(1000, func() {
		buf[0], buf[1], buf[2], buf[7] = 0x43, 'b', 'b', byte(zqic.FramePing)
		wire, err := x.peer.Seal(buf[:8], 3, x.nextPN)
		if err != nil {
			t.Fatal(err)
		}
		x.nextPN++
		if got, err := x.ep.OpenPacket(scratch[:], wire, path, x.now); got != x.ref || err != nil {
			t.Fatal(got, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("seal and route through an active CID: %g allocations", allocs)
	}
}
