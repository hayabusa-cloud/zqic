// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

// Check every protected packet and every payload byte, including Initial padding.
func checkOpeningClose(t *testing.T, wire []byte, peer handshakePeer, code zqic.TransportError, trigger uint64, types ...zqic.PacketType) {
	t.Helper()
	for _, typ := range types {
		h, packet, err := zqic.ParseProtectedPacket(wire, 0)
		if err != nil || h.Type != typ {
			t.Fatalf("packet type %v, want %v, err %v", h.Type, typ, err)
		}
		space := zqic.PNSpaceInitial
		if typ == zqic.PacketHandshake {
			space = zqic.PNSpaceHandshake
		}
		var scratch [1200]byte
		body, _, err := peer.read[space].OpenTo(scratch[:], packet, h.PacketNumOff, -1)
		if err != nil {
			t.Fatal(err)
		}
		fr, n, err := zqic.ParseFrame(body)
		if err != nil || fr.Type != zqic.FrameConnectionClose || fr.ErrorCode != uint64(code) ||
			fr.FrameTypeVal != trigger || len(fr.ReasonPhrase) != 0 || len(bytes.Trim(body[n:], "\x00")) != 0 {
			t.Fatalf("close body %x, err %v", body, err)
		}
		wire = wire[len(packet):]
	}
	if len(wire) != 0 {
		t.Fatalf("%d unexpected coalesced bytes", len(wire))
	}
}

func TestOpeningCloseProtection(t *testing.T) {
	now := time.Unix(100, 0)
	code := zqic.TLSAlertCode(120)
	if code != 0x178 || zqic.TLSAlertCode(255) != 0x1ff {
		t.Fatal("TLS alert projection")
	}
	var buf [1200]byte
	t.Run("server amplification and split levels", func(t *testing.T) {
		c, s := handshakePeers(t, 8)
		if err := s.f.CloseTransport(code, now); err != nil || s.f.State() != zqic.ConnClosing {
			t.Fatal("close", err)
		}
		if _, _, err := s.f.Prepare(buf[:], now); err != iox.ErrWouldBlock {
			t.Fatal("no amplification credit", err)
		}
		// A Handshake close is 50 bytes with these CIDs and a two-byte error code.
		s.f.RecordReceived(17)
		p, b := prepareHandshake(t, s.f, buf[:], now)
		checkOpeningClose(t, b, c, code, 0, zqic.PacketHandshake)
		sentHandshake(t, publishHandshake(t, p, now), len(b))
		if _, _, err := s.f.Prepare(buf[:], now); err != iox.ErrWouldBlock {
			t.Fatal("spent amplification credit", err)
		}
		s.f.RecordReceived(17)
		p, b = prepareHandshake(t, s.f, buf[:], now)
		checkOpeningClose(t, b, c, code, 0, zqic.PacketInitial)
		sentHandshake(t, publishHandshake(t, p, now), len(b))
	})
	t.Run("server coalesces and identifies offending frame", func(t *testing.T) {
		c, s := handshakePeers(t, 8)
		// An unknown multi-byte frame type still has an exact triggering ID.
		const trigger = 0x1234
		want := zqic.TransportCloseError{Code: zqic.FrameEncodingError}
		s.f.RecordReceived(1200)
		if err := s.f.Receive(0, 1, zqic.AppendVarint(nil, trigger), now); err != want {
			t.Fatal(err)
		}
		p, b := prepareHandshake(t, s.f, buf[:], now)
		checkOpeningClose(t, b, c, want.Code, trigger, zqic.PacketInitial, zqic.PacketHandshake)
		sentHandshake(t, publishHandshake(t, p, now), len(b))
	})
	t.Run("client pads Initial", func(t *testing.T) {
		c, s := handshakePeers(t, 8)
		c.f.DiscardSpace(zqic.PNSpaceHandshake)
		if err := c.f.CloseTransport(zqic.NoError, now); err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.f.Prepare(buf[:1199], now); err != iox.ErrWouldBlock {
			t.Fatal("short Initial", err)
		}
		p, b := prepareHandshake(t, c.f, buf[:], now)
		if len(b) != 1200 {
			t.Fatal("client Initial size", len(b))
		}
		checkOpeningClose(t, b, s, zqic.NoError, 0, zqic.PacketInitial)
		sentHandshake(t, publishHandshake(t, p, now), len(b))
	})
}

func TestOpeningClosePublicationOrder(t *testing.T) {
	for _, order := range []string{"before publication", "after publication", "zero then retry"} {
		t.Run(order, func(t *testing.T) {
			c, s := handshakePeers(t, 32)
			now := time.Unix(100, 0)
			var buf [1200]byte
			writeHandshake(t, c.f, 1, "old target")
			p, b := prepareHandshake(t, c.f, buf[:], now)
			old := publishHandshake(t, p, now)
			if err := c.f.CloseTransport(zqic.InternalError, now); err != nil {
				t.Fatal(err)
			}
			if _, _, err := c.f.Prepare(buf[:], now); err != iox.ErrWouldBlock {
				t.Fatal("old target still outstanding", err)
			}
			sentHandshake(t, old, len(b))
			if c.f.BytesInFlight() != 0 {
				t.Fatal("old target revived recovery")
			}
			deadline, ok := c.f.NextDeadline()
			if !ok {
				t.Fatal("missing closing deadline")
			}
			tick := now.Add(deadline.Sub(now) / 3)
			p, b = prepareHandshake(t, c.f, buf[:], now)
			checkOpeningClose(t, b, s, zqic.InternalError, 0, zqic.PacketHandshake)
			frozen := bytes.Clone(b)
			hear := func() {
				t.Helper()
				if err := c.f.Receive(1, 9, []byte{byte(zqic.FramePing)}, tick); err != nil {
					t.Fatal(err)
				}
			}
			if order == "before publication" {
				hear()
			}
			attempt := publishHandshake(t, p, tick)
			if order != "before publication" {
				hear()
			}
			if order == "zero then retry" {
				retry, err := attempt.Release(zqic.DatagramUnsent, 0)
				if err != nil || !retry.EligibleAt(tick) || !bytes.Equal(frozen, b) {
					t.Fatal("zero result changed the reply", err)
				}
				attempt = publishHandshake(t, retry, tick)
			}
			sentHandshake(t, attempt, len(b))
			if order == "after publication" {
				p, b = prepareHandshake(t, c.f, buf[:], tick)
				checkOpeningClose(t, b, s, zqic.InternalError, 0, zqic.PacketHandshake)
				if bytes.Equal(frozen, b) {
					t.Fatal("fresh reply reused the old packet number")
				}
				sentHandshake(t, publishHandshake(t, p, tick), len(b))
			}
			if err := c.f.Receive(1, 9, []byte{byte(zqic.FramePing)}, tick.Add(tick.Sub(now))); err != nil {
				t.Fatal(err)
			}
			if _, _, err := c.f.Prepare(buf[:], deadline.Add(-1)); err != iox.ErrWouldBlock {
				t.Fatal("timer or duplicate regenerated a reply", err)
			}
			c.f.Service(deadline)
			if _, ok := c.f.NextDeadline(); ok || c.f.State() != zqic.ConnClosed {
				t.Fatal("retirement")
			}
		})
	}
}

func TestUnconfirmedCloseProjection(t *testing.T) {
	for _, mode := range []string{"application", "transport", "confirmed", "crossing peer close"} {
		t.Run(mode, func(t *testing.T) {
			c, s := handshakePeers(t, 64)
			cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil)
			cfg.Handshake = c.f
			cfg.PeerCID, _ = zqic.NewConnID([]byte("server01"))
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Unix(100, 0)
			if mode == "confirmed" {
				if err := f.Receive(0, []byte{byte(zqic.FrameHandshakeDone)}, now); err != nil || !f.HandshakeConfirmed() {
					t.Fatal("confirmation", err)
				}
			}
			const code = 3000
			if mode == "transport" {
				err = c.f.CloseTransport(code, now)
			} else {
				err = f.Close(code, []byte("private explanation"), now)
			}
			if err != nil {
				t.Fatal(err)
			}
			var first error = zqic.ApplicationCloseError{Code: code}
			if mode == "transport" {
				first = zqic.TransportCloseError{Code: code}
			}
			if f.CloseCause() != first || f.Err() != nil {
				t.Fatal("application close observation", f.CloseCause(), f.Err())
			}
			if _, err := c.f.WriteCrypto(zqic.PNSpaceHandshake, nil); err != first {
				t.Fatal("opening flight close observation", err)
			}
			var buf [1200]byte
			if mode != "confirmed" {
				p, b := prepareHandshake(t, c.f, buf[:], now)
				lower := zqic.ApplicationError
				if mode == "transport" {
					lower = code
				}
				checkOpeningClose(t, b, s, lower, 0, zqic.PacketHandshake)
				if mode == "crossing peer close" {
					expiry, _ := f.NextDeadline(now)
					remote := zqic.TransportCloseError{Code: zqic.NoError, Remote: true}
					if err := c.f.Receive(1, 10, []byte{0x1c, 0, 0, 0}, now); err != remote || p.Eligible() || p.Abandon() != nil || f.State() != zqic.ConnDraining {
						t.Fatal("peer close", err, f.State())
					}
					if next, ok := f.NextDeadline(now); !ok || next != expiry {
						t.Fatal("extended retirement")
					}
					if _, err := c.f.WriteCrypto(zqic.PNSpaceHandshake, nil); err != remote || f.CloseCause() != first {
						t.Fatal("crossed close observations", err, f.CloseCause())
					}
					if _, _, err = f.Prepare(buf[:], now); err != zqic.ErrInvalidTransition {
						t.Fatal("draining output", err)
					}
					return
				}
				sentHandshake(t, publishHandshake(t, p, now), len(b))
			} else if _, _, err := c.f.Prepare(buf[:], now); err != iox.ErrWouldBlock {
				t.Fatal("confirmed opening keys", err)
			}
			p, b := appPrepare(t, f, buf[:], now)
			d := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil)
			var scratch [1200]byte
			body, _, err := d.Keys.OpenTo(scratch[:], b, 9, now, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			fr, n, err := zqic.ParseFrame(body)
			want, reason := zqic.FrameApplicationClose, "private explanation"
			if mode == "transport" {
				want, reason = zqic.FrameConnectionClose, ""
			}
			if err != nil || n != len(body) || fr.Type != want || fr.ErrorCode != code || string(fr.ReasonPhrase) != reason {
				t.Fatal("1-RTT close", fr.Type, fr.ErrorCode, string(fr.ReasonPhrase), err)
			}
			appSent(t, appPublish(t, p, now), len(b))
		})
	}
}

func TestPeerApplicationCloseRetiresOpening(t *testing.T) {
	c, _ := handshakePeers(t, 64)
	cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil)
	cfg.Handshake = c.f
	cfg.PeerCID, _ = zqic.NewConnID([]byte("server01"))
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	want := zqic.ApplicationCloseError{Code: 7, Remote: true}
	if err := f.Receive(0, []byte{0x1d, 7, 0}, now); err != nil {
		t.Fatal(err)
	}
	until, ok := f.NextDeadline(now)
	if !ok {
		t.Fatal("missing drain deadline")
	}
	for _, at := range []time.Time{now, until} {
		f.Service(at)
		if _, err := c.f.WriteCrypto(zqic.PNSpaceHandshake, nil); err != want || f.CloseCause() != want || f.Err() != nil {
			t.Fatal("peer close across retirement", err, f.CloseCause(), f.Err())
		}
	}
}

func TestCloseCallbackRetiresHandshake(t *testing.T) {
	now := time.Unix(100, 0)
	for _, tc := range []struct {
		name string
		want error
	}{
		{"local application", zqic.ApplicationCloseError{Code: 7}},
		{"local transport", zqic.TransportCloseError{Code: 7}},
		{"stream state error", zqic.TransportCloseError{Code: zqic.StreamStateError}},
		{"peer application", zqic.ApplicationCloseError{Code: 7, Remote: true}},
		{"peer handshake", zqic.TransportCloseError{Code: 7, Remote: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := handshakePeers(t, 64)
			handler := &closeObserver{}
			cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), handler)
			cfg.Handshake = c.f
			cfg.PeerCID, _ = zqic.NewConnID([]byte("server01"))
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			writeHandshake(t, c.f, zqic.PNSpaceHandshake, "queued")
			var buf [1200]byte
			p, _ := prepareHandshake(t, c.f, buf[:], now)
			if !p.Eligible() {
				t.Fatal("ordinary Handshake draft should be eligible before close")
			}
			calls := 0
			var until time.Time
			handler.notify = func(state zqic.ConnState, _ uint64, _ []byte) {
				calls++
				if c.f.State() != state || f.CloseCause() != tc.want {
					t.Errorf("opening state %v, callback state %v, cause %v", c.f.State(), state, f.CloseCause())
				}
				if p.Eligible() {
					t.Error("ordinary Handshake draft is still eligible")
				}
				if n, err := c.f.WriteCrypto(zqic.PNSpaceHandshake, []byte("more")); n != 0 || err != tc.want {
					t.Errorf("Handshake write = (%d, %v), want (0, %v)", n, err, tc.want)
				}
				until, _ = f.NextDeadline(now)
				at, ok := c.f.NextDeadline()
				if !ok || !at.Equal(until) || !until.After(now) {
					t.Errorf("opening deadline %v, application deadline %v", at, until)
				}
			}
			var wantResult error
			switch tc.name {
			case "local application":
				err = f.Close(7, nil, now)
			case "local transport":
				err = c.f.CloseTransport(7, now)
			case "stream state error":
				// MAX_STREAM_DATA names a local stream the client has yet to open.
				err = f.Receive(0, []byte{byte(zqic.FrameMaxStreamData), 0, 1}, now)
				wantResult = tc.want
			case "peer application":
				err = f.Receive(0, []byte{byte(zqic.FrameApplicationClose), 7, 0}, now)
			case "peer handshake":
				err = c.f.Receive(zqic.PNSpaceHandshake, 0, []byte{byte(zqic.FrameConnectionClose), 7, 0, 0}, now)
				wantResult = tc.want
			}
			if calls != 1 || err != wantResult {
				t.Fatalf("close callbacks %d, result %v, want %v", calls, err, wantResult)
			}
			at, ok := f.NextDeadline(now)
			if !ok || !at.Equal(until) || p.Abandon() != nil {
				t.Fatal("retirement changed after the handler returned")
			}
		})
	}
}

func TestCloseCallbackSettlesHandshakeSend(t *testing.T) {
	c, peer := handshakePeers(t, 64)
	handler := &closeObserver{}
	cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), handler)
	cfg.Handshake = c.f
	cfg.PeerCID, _ = zqic.NewConnID([]byte("server01"))
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	var buf [1200]byte
	writeHandshake(t, c.f, zqic.PNSpaceHandshake, "in the host")
	p, b := prepareHandshake(t, c.f, buf[:], now)
	attempt := publishHandshake(t, p, now)

	// HANDSHAKE_DONE is permitted only at 1-RTT. The close identifies that frame.
	const trigger = zqic.FrameHandshakeDone
	calls := 0
	handler.notify = func(_ zqic.ConnState, _ uint64, _ []byte) {
		calls++
		sentHandshake(t, attempt, len(b))
		if n := f.BytesInFlight(); n != 0 {
			t.Errorf("settled Handshake send charged %d bytes after closing", n)
		}
		p, closePacket := prepareHandshake(t, c.f, buf[:], now)
		checkOpeningClose(t, closePacket, peer, zqic.ProtocolViolation, uint64(trigger), zqic.PacketHandshake)
		sentHandshake(t, publishHandshake(t, p, now), len(closePacket))
	}
	err = c.f.Receive(zqic.PNSpaceHandshake, 0, []byte{byte(trigger)}, now)
	if calls != 1 || err != (zqic.TransportCloseError{Code: zqic.ProtocolViolation}) {
		t.Fatalf("close callbacks %d, result %v", calls, err)
	}
	if _, err := attempt.Release(zqic.DatagramSent, len(b)); err != zqic.ErrInvalidTransition {
		t.Fatal("second release", err)
	}
}

func TestApplicationTransportCloseTrigger(t *testing.T) {
	now := time.Unix(100, 0)
	for _, tc := range []struct {
		name    string
		payload []byte
		code    zqic.TransportError
		trigger zqic.FrameType
	}{
		{"stream state", []byte{0x01, 0x11, 0, 1}, zqic.StreamStateError, zqic.FrameMaxStreamData},
		{"ACK", []byte{0x02, 0, 0, 0, 0}, zqic.ProtocolViolation, zqic.FrameACK},
		{"ACK_ECN", []byte{0x03, 0, 0, 0, 0, 0, 0, 0}, zqic.ProtocolViolation, zqic.FrameACKECN},
		{"CID retirement", []byte{0x19, 0}, zqic.ProtocolViolation, zqic.FrameRetireConnectionID},
		{"extension", []byte{0x1f}, zqic.FrameEncodingError, zqic.FrameImmediateACK},
		{"incomplete body", []byte{0x10}, zqic.FrameEncodingError, zqic.FrameMaxData},
		{"unknown type", zqic.AppendVarint(nil, zqic.MaxVarint), zqic.FrameEncodingError, zqic.MaxVarint},
		{"incomplete type", []byte{0xc0}, zqic.FrameEncodingError, 0},
		{"empty packet", nil, zqic.ProtocolViolation, 0},
		{"incomplete suffix after stream error", []byte{0x11, 0, 1, 0x10}, zqic.StreamStateError, zqic.FrameMaxStreamData},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := new(closeObserver)
			f := appFlight(t, zqic.ClientRole, appParams(), appParams(), h)
			peer := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
			calls := 0
			h.notify = func(state zqic.ConnState, code uint64, _ []byte) {
				calls++
				if state != zqic.ConnClosing || code != uint64(tc.code) {
					t.Fatalf("close callback state %v, code %#x", state, code)
				}
				var wire, scratch [1200]byte
				draft, b := appPrepare(t, f, wire[:], now)
				body, _, err := peer.OpenTo(scratch[:], b, 1, now, time.Second)
				if err != nil {
					t.Fatal(err)
				}
				fr, _, err := zqic.ParseFrame(body)
				if err != nil || fr.Type != zqic.FrameConnectionClose || fr.ErrorCode != code || fr.FrameTypeVal != uint64(tc.trigger) {
					t.Errorf("close body %x, want code %#x and frame %#x, err %v", body, code, tc.trigger, err)
				}
				appSent(t, appPublish(t, draft, now), len(b))
			}
			want := zqic.TransportCloseError{Code: tc.code}
			wire := sealApplicationPacket(t, peer, "", 0, tc.payload)
			var scratch [1200]byte
			wire[len(wire)-1] ^= 1
			if err := f.OpenPacket(scratch[:], wire, 1, now); err != zqic.ErrPacketProtection || f.CloseCause() != nil || calls != 0 {
				t.Fatalf("unverified packet returned %v, cause %v, callbacks %d", err, f.CloseCause(), calls)
			}
			wire[len(wire)-1] ^= 1
			if err := f.OpenPacket(scratch[:], wire, 1, now); err != want || f.CloseCause() != want || calls != 1 {
				t.Fatalf("authenticated packet returned %v, cause %v, callbacks %d", err, f.CloseCause(), calls)
			}
		})
	}
}

func TestDeferredACKCloseTrigger(t *testing.T) {
	client, server := handshakePeers(t, 64)
	cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil)
	cfg.Handshake = client.f
	cfg.PeerCID, _ = zqic.NewConnID([]byte("server01"))
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	if err := f.QueueDatagram([]byte("pending")); err != nil {
		t.Fatal(err)
	}
	var buf [1200]byte
	p, _ := appPrepare(t, f, buf[:], now)
	a := appPublish(t, p, now)
	feedback := []byte{byte(zqic.FramePing), byte(zqic.FrameACKECN), 0, 0, 0, 0, 0, 0, 0}
	if err := f.Receive(0, feedback, now); err != nil || f.CloseCause() != nil {
		t.Fatal("feedback before send completion", err, f.CloseCause())
	}
	clear(feedback)
	want := zqic.TransportCloseError{Code: zqic.ProtocolViolation}
	if retry, err := a.Release(zqic.DatagramUnsent, 0); err != want || retry.Eligible() || f.CloseCause() != want {
		t.Fatal("feedback after zero-byte send", err, retry.Eligible(), f.CloseCause())
	}
	p, wire := prepareHandshake(t, client.f, buf[:], now)
	checkOpeningClose(t, wire, server, want.Code, uint64(zqic.FrameACKECN), zqic.PacketHandshake)
	sentHandshake(t, publishHandshake(t, p, now), len(wire))
}

func TestApplicationCloseReasonCapacity(t *testing.T) {
	const peerCID = "sv"
	const pnOffset = 1 + len(peerCID)
	// The packet needs four bytes for its number and 16 for its tag.
	// The close frame needs one for its type and two each for code 64 and the reason length.
	const limit = zqic.MaxDatagramSize - pnOffset - 4 - 16 - (1 + 2 + 2)
	now := time.Unix(100, 0)
	for _, n := range []int{limit - 1, limit, limit + 1} {
		reason := bytes.Repeat([]byte{'r'}, n)
		want := reason
		if n > limit {
			want = nil
		}
		calls := 0
		handler := &closeObserver{notify: func(state zqic.ConnState, code uint64, got []byte) {
			calls++
			if state != zqic.ConnDraining || code != 64 || !bytes.Equal(got, want) {
				t.Errorf("closing with %d bytes: peer state %v, code %d, reason length %d, want %d", n, state, code, len(got), len(want))
			}
		}}
		sender := routedFlight(t, zqic.ClientRole, "cl", peerCID, 0, nil)
		peer := routedFlight(t, zqic.ServerRole, peerCID, "cl", 0, handler)
		if err := sender.Close(64, reason, now); err != nil {
			t.Fatal(err)
		}
		var wire, scratch [zqic.MaxDatagramSize]byte
		if n == limit {
			if _, _, err := sender.Prepare(wire[:len(wire)-1], now); err != iox.ErrWouldBlock {
				t.Fatalf("one-byte-short draft returned %v", err)
			}
		}
		draft, packet := appPrepare(t, sender, wire[:], now)
		appSent(t, appPublish(t, draft, now), len(packet))
		if err := peer.OpenPacket(scratch[:], packet, pnOffset, now); err != nil || calls != 1 {
			t.Fatalf("closing with %d bytes: %d peer callbacks, error %v", n, calls, err)
		}
	}
}

func TestDatagramReleaseAfterPeerClose(t *testing.T) {
	for _, space := range []string{"opening", "application"} {
		for _, tc := range []struct {
			name    string
			outcome zqic.DatagramOutcome
		}{{"known zero", zqic.DatagramUnsent}, {"unknown", zqic.DatagramIndeterminate}} {
			t.Run(space+"/"+tc.name, func(t *testing.T) {
				now := time.Unix(100, 0)
				var buf [1200]byte
				closeFrame := []byte{byte(zqic.FrameConnectionClose), 17, 0, 0}
				var attempt zqic.DatagramAttempt
				var state func() zqic.ConnState
				var deadline func() (time.Time, bool)
				if space == "opening" {
					c, _ := handshakePeers(t, 64)
					writeHandshake(t, c.f, zqic.PNSpaceInitial, "hello")
					p, _ := prepareHandshake(t, c.f, buf[:], now)
					attempt = publishHandshake(t, p, now)
					if err := c.f.Receive(zqic.PNSpaceHandshake, 0, closeFrame, now); err != (zqic.TransportCloseError{Code: 17, Remote: true}) {
						t.Fatal(err)
					}
					state, deadline = c.f.State, c.f.NextDeadline
				} else {
					f := appFlight(t, zqic.ClientRole, appParams(), appParams(), nil)
					if err := f.QueueDatagram(nil); err != nil {
						t.Fatal(err)
					}
					p, _ := appPrepare(t, f, buf[:], now)
					attempt = appPublish(t, p, now)
					if err := f.Receive(0, closeFrame, now); err != nil {
						t.Fatal(err)
					}
					state, deadline = f.State, func() (time.Time, bool) { return f.NextDeadline(now) }
				}
				until, ok := deadline()
				if !ok || state() != zqic.ConnDraining {
					t.Fatal("missing draining deadline", until, state())
				}
				if retry, err := attempt.Release(tc.outcome, 0); err != nil || retry != (zqic.PreparedDatagram{}) {
					t.Fatal("settling an old send", retry, err)
				}
				if at, ok := deadline(); !ok || !at.Equal(until) || state() != zqic.ConnDraining {
					t.Fatal("lost draining deadline", at, state())
				}
			})
		}
	}
}

func TestEndpointCloseAfterPublication(t *testing.T) {
	c, s := handshakePeers(t, 64)
	cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil)
	cfg.Handshake = c.f
	cfg.PeerCID, _ = zqic.NewConnID([]byte("server01"))
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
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
	now := time.Unix(100, 0)
	if err = f.Close(99, []byte("private"), now); err != nil {
		t.Fatal(err)
	}
	var wire [1200]byte
	next := func(long bool, at time.Time) zqic.OutboundDatagram {
		t.Helper()
		out, err := ep.Prepare(wire[:], at)
		if err != nil || !out.EligibleAt(at) || out.Path != path || out.Conn != ref || zqic.IsLongHeader(wire[0]) != long {
			t.Fatal("addressed close", out, err)
		}
		if long {
			checkOpeningClose(t, wire[:out.Size], s, zqic.ApplicationError, 0, zqic.PacketHandshake)
		}
		return out
	}
	out := next(true, now)
	appSent(t, appPublish(t, out.PreparedDatagram, now), out.Size)
	out = next(false, now)
	a := appPublish(t, out.PreparedDatagram, now)
	expires, _ := f.NextDeadline(now)
	later := now.Add(expires.Sub(now) / 3)
	if err = c.f.Receive(1, 1, []byte{byte(zqic.FramePing)}, later); err != nil {
		t.Fatal(err)
	}
	appSent(t, a, out.Size)
	for _, long := range []bool{true, false} {
		out = next(long, later)
		appSent(t, appPublish(t, out.PreparedDatagram, later), out.Size)
	}
	if _, err = ep.Prepare(wire[:], later); err != iox.ErrWouldBlock {
		t.Fatal("excess close", err)
	}
	ep.Service(expires, true)
	if _, ok := ref.Flight(); ok || f.State() != zqic.ConnClosed {
		t.Fatal("closing route survived expiry")
	}
}

func TestClosingServerKeepsPortCredit(t *testing.T) {
	x := routedCIDRole(t, zqic.ServerRole, 2)
	newPath := portPath(4000)
	x.ingress(newPath, x.packet("aa", byte(zqic.FramePing)), x.ref)
	// Spend some of the credit on the new, still unvalidated address.
	old := x.outbound()
	if old.Path != newPath {
		t.Fatal("probe destination")
	}
	target := appPublish(t, old.PreparedDatagram, x.now)
	if err := x.flight.Close(7, bytes.Repeat([]byte("x"), 90), x.now); err != nil {
		t.Fatal(err)
	}
	appSent(t, target, old.Size)
	var wire [1200]byte
	if _, err := x.ep.Prepare(wire[:], x.now); err != iox.ErrWouldBlock {
		t.Fatal("close exceeded new-port credit", err)
	}
	padded := make([]byte, 100)
	padded[0] = byte(zqic.FramePing)
	packet := x.packet("aa", padded...)
	x.ingress(endpointPath(), packet, x.ref)
	if _, err := x.ep.Prepare(wire[:], x.now); err != iox.ErrWouldBlock {
		t.Fatal("other port credited the close", err)
	}
	// A discarded copy on the previous port must not consume the packet number.
	x.ingress(newPath, packet, x.ref)
	out, err := x.ep.Prepare(wire[:], x.now)
	if err != nil || out.Path != newPath || !out.Eligible() {
		t.Fatal("new-port credit after close", out, err)
	}
	appSent(t, appPublish(t, out.PreparedDatagram, x.now), out.Size)
}
