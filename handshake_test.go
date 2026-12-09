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

type handshakePeer struct {
	f    *zqic.HandshakeFlight
	read [2]*zqic.PacketKeys
}

func handshakePeers(t *testing.T, capacity int) (client, server handshakePeer) {
	t.Helper()
	local, _ := zqic.NewConnID([]byte("client01"))
	remote, _ := zqic.NewConnID([]byte("server01"))
	client.f, _ = zqic.NewHandshakeFlight(zqic.ClientRole, local, remote, capacity)
	server.f, _ = zqic.NewHandshakeFlight(zqic.ServerRole, remote, local, capacity)
	for i := range 2 {
		for j, side := range []*handshakePeer{&client, &server} {
			secret := bytes.Repeat([]byte{byte(10*i + j + 1)}, 32)
			key, err := zqic.NewPacketKeys(secret, 0x1301)
			if err != nil {
				t.Fatal(err)
			}
			if err := side.f.SetWriteKey(zqic.PacketNumberSpace(i), key); err != nil {
				t.Fatal(err)
			}
			peer := &server
			if side == &server {
				peer = &client
			}
			peer.read[i], err = zqic.NewPacketKeys(secret, 0x1301)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	return
}

func (peer handshakePeer) accept(t *testing.T, d []byte, at time.Time) (sizes [2]int) {
	t.Helper()
	peer.f.RecordReceived(uint64(len(d)))
	for len(d) > 0 {
		h, p, err := zqic.ParseProtectedPacket(d, 0)
		if err != nil {
			t.Fatal(err)
		}
		space := zqic.PNSpaceInitial
		if h.Type == zqic.PacketHandshake {
			space = zqic.PNSpaceHandshake
		} else if h.Type != zqic.PacketInitial {
			t.Fatal(h.Type)
		}
		var scratch [1200]byte
		body, pn, err := peer.read[space].OpenTo(scratch[:], p, h.PacketNumOff, -1)
		if err != nil {
			t.Fatal(err)
		}
		if err := peer.f.Receive(space, pn, body, at); err != nil {
			t.Fatal(err)
		}
		sizes[space] = len(p)
		d = d[len(p):]
	}
	return sizes
}

func writeHandshake(t *testing.T, f *zqic.HandshakeFlight, s zqic.PacketNumberSpace, b string) {
	t.Helper()
	if n, err := f.WriteCrypto(s, []byte(b)); n != len(b) || err != nil {
		t.Fatalf("write %q = %d, %v", b, n, err)
	}
}

func prepareHandshake(t *testing.T, f *zqic.HandshakeFlight, dst []byte, at time.Time) (zqic.PreparedHandshake, []byte) {
	t.Helper()
	p, n, err := f.Prepare(dst, at)
	if err != nil || n <= 0 || !p.Eligible() {
		t.Fatalf("prepare = %d, eligible %t, %v", n, p.Eligible(), err)
	}
	return p, dst[:n:n]
}

func publishHandshake(t *testing.T, p zqic.PreparedHandshake, at time.Time) zqic.HandshakeAttempt {
	t.Helper()
	a, err := p.Published(at)
	if err != nil || p.Eligible() {
		t.Fatalf("publish = %v; prepared still eligible %t", err, p.Eligible())
	}
	return a
}

func sentHandshake(t *testing.T, a zqic.HandshakeAttempt, n int) {
	t.Helper()
	if p, err := a.Release(zqic.DatagramSent, n); err != nil || p.Eligible() {
		t.Fatalf("release = %v, %v", p.Eligible(), err)
	}
}

func handshakeACK(first, last uint8) []byte {
	return []byte{byte(zqic.FrameACK), last, 0, 0, last - first}
}

func cryptoAt(off uint64, b string) []byte {
	buf := make([]byte, zqic.CryptoFrameSize(off, len(b)))
	zqic.EncodeCryptoFrame(buf, off, []byte(b))
	return buf
}

func TestHandshakeInitialKeyLifetime(t *testing.T) {
	now := time.Unix(10, 0)
	var wire [1200]byte
	assertInitial := func(t *testing.T, f *zqic.HandshakeFlight, want error) {
		t.Helper()
		if got := f.SpaceDiscarded(zqic.PNSpaceInitial); got != (want == zqic.ErrInvalidTransition) {
			t.Fatalf("Initial space discarded = %t, admission error wanted %v", got, want)
		}
		if f.SpaceDiscarded(zqic.PNSpaceApplication) {
			t.Fatal("opening flight claimed the application space")
		}
		if _, err := f.WriteCrypto(zqic.PNSpaceInitial, nil); err != want {
			t.Fatalf("Initial CRYPTO admission = %v, want %v", err, want)
		}
	}
	t.Run("client-send-result", func(t *testing.T) {
		client, _ := handshakePeers(t, 8)
		f := client.f
		writeHandshake(t, f, zqic.PNSpaceHandshake, "finished")
		p, b := prepareHandshake(t, f, wire[:], now)
		frozen := bytes.Clone(b)
		a := publishHandshake(t, p, now)
		assertInitial(t, f, nil)
		retry, err := a.Release(zqic.DatagramUnsent, 0)
		if err != nil || !retry.Eligible() || !bytes.Equal(frozen, b) {
			t.Fatalf("known-unsent Handshake lost its retry: %v", err)
		}
		assertInitial(t, f, nil)
		sentHandshake(t, publishHandshake(t, retry, now), len(b))
		assertInitial(t, f, zqic.ErrInvalidTransition)
	})
	for _, tc := range []struct {
		name    string
		outcome zqic.DatagramOutcome
	}{
		{"initial-close-crosses-full-send", zqic.DatagramSent},
		{"initial-close-crosses-unsent", zqic.DatagramUnsent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, _ := handshakePeers(t, 8)
			f := client.f
			writeHandshake(t, f, zqic.PNSpaceHandshake, "finished")
			p, b := prepareHandshake(t, f, wire[:], now)
			a := publishHandshake(t, p, now)
			peerClose := []byte{byte(zqic.FrameConnectionClose), 0, 0, 0}
			if err := f.Receive(zqic.PNSpaceInitial, 0, peerClose, now); err != nil {
				t.Fatalf("processed Initial close before send settled: %v", err)
			}
			clear(peerClose)
			if tc.outcome == zqic.DatagramSent {
				sentHandshake(t, a, len(b))
				assertInitial(t, f, zqic.ErrInvalidTransition)
				return
			}
			retry, err := a.Release(tc.outcome, 0)
			if err != (zqic.TransportCloseError{Remote: true}) || retry.Eligible() {
				t.Fatalf("Initial close after known-unsent = %v, retry eligible = %t", err, retry.Eligible())
			}
		})
	}
	t.Run("server-processes-first-handshake", func(t *testing.T) {
		_, server := handshakePeers(t, 8)
		f := server.f
		f.ValidateAddress()
		writeHandshake(t, f, zqic.PNSpaceInitial, "hello")
		p, b := prepareHandshake(t, f, wire[:], now)
		a := publishHandshake(t, p, now)
		if err := f.Receive(zqic.PNSpaceHandshake, 0, []byte{byte(zqic.FramePing)}, now); err != nil {
			t.Fatal(err)
		}
		assertInitial(t, f, zqic.ErrInvalidTransition)
		sentHandshake(t, a, len(b))
		if f.BytesInFlight() != 0 {
			t.Fatalf("retired Initial charged %d bytes", f.BytesInFlight())
		}
	})
	t.Run("server-waits-for-handshake-ack-evidence", func(t *testing.T) {
		_, server := handshakePeers(t, 8)
		f := server.f
		f.ValidateAddress()
		writeHandshake(t, f, zqic.PNSpaceHandshake, "finished")
		p, b := prepareHandshake(t, f, wire[:], now)
		a := publishHandshake(t, p, now)
		if err := f.Receive(zqic.PNSpaceHandshake, 0, handshakeACK(0, 0), now); err != nil {
			t.Fatal(err)
		}
		assertInitial(t, f, nil)
		sentHandshake(t, a, len(b))
		assertInitial(t, f, zqic.ErrInvalidTransition)
	})
}

func TestHandshakeCoalescedTarget(t *testing.T) {
	receiver, sender := handshakePeers(t, 8)
	sender.f.ValidateAddress()
	t0 := time.Unix(10, 0)
	writeHandshake(t, sender.f, zqic.PNSpaceInitial, "initial!")
	writeHandshake(t, sender.f, zqic.PNSpaceHandshake, "finished")
	var out [1200]byte
	p, wire := prepareHandshake(t, sender.f, out[:], t0)
	if len(wire) != 1200 || sender.f.BytesInFlight() != 0 {
		t.Fatal(len(wire), sender.f.BytesInFlight())
	}
	frozen := bytes.Clone(wire)
	if _, _, err := sender.f.Prepare(out[:], t0); err != iox.ErrWouldBlock || !bytes.Equal(frozen, wire) || !p.Eligible() {
		t.Fatal("submission refusal changed preparation", err)
	}
	pub := t0.Add(20 * time.Millisecond)
	a := publishHandshake(t, p, pub)
	sizes := receiver.accept(t, wire, pub.Add(time.Millisecond))
	if sizes[0] == 0 || sizes[1] == 0 || sizes[0]+sizes[1] != 1200 || string(receiver.f.ReadCrypto(0)) != "initial!" || string(receiver.f.ReadCrypto(1)) != "finished" {
		t.Fatal("coalesced wire", sizes)
	}
	// The first CRYPTO frame may run now. The covering ACK and its suffix
	// must survive reuse of the host's ingress buffer.
	body := append(cryptoAt(0, "a"), handshakeACK(0, 0)...)
	body = append(body, cryptoAt(1, "b")...)
	at := pub.Add(4 * time.Millisecond)
	if err := sender.f.Receive(0, 4, body, at); err != nil {
		t.Fatal(err)
	}
	clear(body)
	if b := string(sender.f.ReadCrypto(0)); b != "a" {
		t.Fatal(b)
	}
	if n, err := sender.f.WriteCrypto(0, []byte("x")); n != 0 || err != iox.ErrWouldBlock {
		t.Fatal("early ACK released source", n, err)
	}
	if err := sender.f.Receive(1, 7, cryptoAt(0, "drop"), at); err != nil {
		t.Fatal(err)
	}
	sender.f.Service(at.Add(time.Hour))
	if d, armed := sender.f.NextDeadline(); armed {
		t.Fatal("timer before replay", d)
	}
	sentHandshake(t, a, len(wire))
	if b := string(sender.f.ReadCrypto(0)); b != "b" {
		t.Fatal("residual", b)
	}
	if b := sender.f.ReadCrypto(1); len(b) != 0 {
		t.Fatal("stalled input delivered", b)
	}
	if sender.f.BytesInFlight() != sizes[1] {
		t.Fatal("per-space charge", sender.f.BytesInFlight(), sizes)
	}
	// First RTT sample is 4ms. PTO is 4 + 2*4 ms from publication.
	if d, armed := sender.f.NextDeadline(); !armed || !d.Equal(pub.Add(12*time.Millisecond)) {
		t.Fatal("publication or receive timestamp lost", d, armed)
	}
	writeHandshake(t, sender.f, 0, "next")
	if _, err := a.Release(zqic.DatagramSent, len(wire)); err != zqic.ErrInvalidTransition {
		t.Fatal("duplicate release", err)
	}
	if err := sender.f.Receive(0, 4, cryptoAt(2, "duplicate"), at); err != nil || sender.f.ReadCrypto(0) != nil {
		t.Fatal("replayed packet", err)
	}
	// Both spaces can ACK packet zero independently.
	sp, ackWire := prepareHandshake(t, receiver.f, out[:], at)
	sa := publishHandshake(t, sp, at)
	sentHandshake(t, sa, len(ackWire))
	sender.accept(t, ackWire, at.Add(time.Millisecond))
	if sender.f.BytesInFlight() != 0 {
		t.Fatal(sender.f.BytesInFlight())
	}
	writeHandshake(t, sender.f, 1, "again")
}

func TestHandshakeUnsentAndSkipped(t *testing.T) {
	for _, when := range []string{"unpublished", "released", "abandoned", "short", "unknown", "retry"} {
		t.Run(when, func(t *testing.T) {
			c, s := handshakePeers(t, 8)
			at := time.Unix(20, 0)
			writeHandshake(t, c.f, 0, "hello")
			var buf [1200]byte
			p, b := prepareHandshake(t, c.f, buf[:], at)
			if when == "unpublished" {
				if err := c.f.Receive(0, 0, handshakeACK(0, 0), at); err != (zqic.TransportCloseError{Code: zqic.ProtocolViolation}) || p.Eligible() {
					t.Fatal(err)
				}
				return
			}
			a := publishHandshake(t, p, at)
			switch when {
			case "released":
				if err := c.f.Receive(0, 0, handshakeACK(0, 0), at); err != nil {
					t.Fatal(err)
				}
				if _, err := a.Release(zqic.DatagramUnsent, 0); err != (zqic.TransportCloseError{Code: zqic.ProtocolViolation}) {
					t.Fatal(err)
				}
			case "short", "unknown":
				outcome := zqic.DatagramSent
				if when == "unknown" {
					outcome = zqic.DatagramIndeterminate
				}
				if _, err := a.Release(outcome, len(b)-1); err != (zqic.TransportCloseError{Code: zqic.InternalError}) {
					t.Fatal(err)
				}
				if _, _, err := c.f.Prepare(buf[:], at); err != (zqic.TransportCloseError{Code: zqic.InternalError}) {
					t.Fatal("terminal", err)
				}
			default:
				frozen := bytes.Clone(b)
				p2, err := a.Release(zqic.DatagramUnsent, 0)
				if err != nil || !p2.Eligible() || p.Eligible() || p.Abandon() != zqic.ErrInvalidTransition || c.f.BytesInFlight() != 0 {
					t.Fatal(err)
				}
				if _, err = a.Release(zqic.DatagramSent, len(b)); err != zqic.ErrInvalidTransition {
					t.Fatal(err)
				}
				if when == "retry" {
					a2 := publishHandshake(t, p2, at.Add(time.Second))
					sentHandshake(t, a2, len(b))
					if !bytes.Equal(b, frozen) {
						t.Fatal("resealed on retry")
					}
					s.accept(t, b, at.Add(2*time.Second))
					if string(s.f.ReadCrypto(0)) != "hello" {
						t.Fatal("retry lost bytes")
					}
				} else {
					if err = p2.Abandon(); err != nil {
						t.Fatal(err)
					}
					q, next := prepareHandshake(t, c.f, buf[:], at)
					if bytes.Equal(frozen, next) {
						t.Fatal("reused abandoned number")
					}
					sentHandshake(t, publishHandshake(t, q, at), len(next))
					if err := c.f.Receive(0, 3, handshakeACK(0, 1), at); err != (zqic.TransportCloseError{Code: zqic.ProtocolViolation}) {
						t.Fatal("ACK spans skipped packet", err)
					}
				}
			}
		})
	}
}

func TestHandshakeDiscardAndAmplification(t *testing.T) {
	c, s := handshakePeers(t, 32)
	now := time.Unix(30, 0)
	for i := range 2 {
		writeHandshake(t, s.f, zqic.PacketNumberSpace(i), "level")
	}
	var buf [1200]byte
	if _, _, err := s.f.Prepare(buf[:], now); err != iox.ErrWouldBlock {
		t.Fatal("unvalidated", err)
	}
	s.f.RecordReceived(400)
	p, b := prepareHandshake(t, s.f, buf[:], now)
	_, initial, err := zqic.ParseProtectedPacket(b, 0)
	if err != nil || len(initial) == len(b) {
		t.Fatal("missing coalesced Handshake", err)
	}
	a := publishHandshake(t, p, now)
	s.f.DiscardSpace(0)
	sentHandshake(t, a, len(b))
	if s.f.BytesInFlight() != len(b)-len(initial) {
		t.Fatal("discarded space charged", s.f.BytesInFlight())
	}
	writeHandshake(t, s.f, 1, "more")
	if _, _, err := s.f.Prepare(buf[:], now); err != iox.ErrWouldBlock {
		t.Fatal("amplification of discarded bytes", err)
	}
	if _, ok := s.f.NextDeadline(); ok {
		t.Fatal("PTO armed on exhausted path")
	}
	s.f.RecordReceived(400)
	q, second := prepareHandshake(t, s.f, buf[:], now)
	h, _, err := zqic.ParseProtectedPacket(second, 0)
	if err != nil || h.Type != zqic.PacketHandshake {
		t.Fatal(err, h.Type)
	}
	s.f.DiscardSpace(1)
	if q.Eligible() || q.Abandon() != nil || s.f.BytesInFlight() != 0 {
		t.Fatal("unpublished retired space")
	}
	writeHandshake(t, c.f, 1, "x")
	p, _ = prepareHandshake(t, c.f, buf[:], now)
	other, _ := zqic.NewConnID([]byte("new-peer"))
	c.f.SetPeerCID(other)
	if p.Eligible() || p.Abandon() != nil {
		t.Fatal("old destination")
	}
}

func TestHandshakeProbeAndCryptoReuse(t *testing.T) {
	c, s := handshakePeers(t, 8)
	now := time.Unix(40, 0)
	var buf [1200]byte
	if n, err := c.f.WriteCrypto(1, []byte("original!")); n != 8 || err != iox.ErrWouldBlock {
		t.Fatal(n, err)
	}
	p, wire := prepareHandshake(t, c.f, buf[:], now)
	firstSize := len(wire)
	sentHandshake(t, publishHandshake(t, p, now), firstSize)
	s.accept(t, wire, now)
	if string(s.f.ReadCrypto(1)) != "original" {
		t.Fatal("wrong admitted prefix")
	}
	expiry, ok := c.f.NextDeadline()
	if !ok || expiry.Sub(now) != 999*time.Millisecond {
		t.Fatal(expiry, ok)
	}
	c.f.Service(expiry)
	if c.f.BytesInFlight() != firstSize {
		t.Fatal("PTO declared loss")
	}
	q, probe := prepareHandshake(t, c.f, buf[:], expiry)
	sentHandshake(t, publishHandshake(t, q, expiry), len(probe))
	s.accept(t, probe, expiry)
	if s.f.ReadCrypto(1) != nil || c.f.BytesInFlight() != firstSize+len(probe) {
		t.Fatal("duplicate delivery or flight charge")
	}
	if err := c.f.Receive(1, 0, handshakeACK(0, 0), expiry.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	writeHandshake(t, c.f, 1, "replaced")
	q, reused := prepareHandshake(t, c.f, buf[:], expiry.Add(2*time.Millisecond))
	sentHandshake(t, publishHandshake(t, q, expiry.Add(2*time.Millisecond)), len(reused))
	s.accept(t, reused, expiry.Add(2*time.Millisecond))
	if b := s.f.ReadCrypto(1); string(b) != "replaced" {
		t.Fatal("wrapped source", string(b))
	}
	if err := c.f.Receive(1, 1, handshakeACK(1, 1), expiry.Add(3*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if n, err := c.f.WriteCrypto(1, []byte("!")); n != 0 || err != iox.ErrWouldBlock {
		t.Fatal("older probe ACK released new bytes", n, err)
	}
	if err := c.f.Receive(1, 2, handshakeACK(2, 2), expiry.Add(4*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if c.f.BytesInFlight() != 0 {
		t.Fatal("flight remained", c.f.BytesInFlight())
	}
	writeHandshake(t, c.f, 1, "!")
}

func TestHandshakeClientValidationProbe(t *testing.T) {
	c, _ := handshakePeers(t, 8)
	now := time.Unix(50, 0)
	writeHandshake(t, c.f, 0, "hello")
	var buf [1200]byte
	p, b := prepareHandshake(t, c.f, buf[:], now)
	sentHandshake(t, publishHandshake(t, p, now), len(b))
	rx := now.Add(10 * time.Millisecond)
	if err := c.f.Receive(0, 0, handshakeACK(0, 0), rx); err != nil {
		t.Fatal(err)
	}
	d, armed := c.f.NextDeadline()
	if !armed || !d.Equal(rx.Add(30*time.Millisecond)) || c.f.BytesInFlight() != 0 {
		t.Fatal("empty-flight client validation", d, armed, c.f.BytesInFlight())
	}
	if err := c.f.Receive(0, 1, handshakeACK(0, 0), rx.Add(5*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if later, _ := c.f.NextDeadline(); !later.Equal(d) {
		t.Fatal("duplicate ACK postponed probe", later)
	}
	p, b = prepareHandshake(t, c.f, buf[:], d)
	h, _, err := zqic.ParseProtectedPacket(b, 0)
	if err != nil || h.Type != zqic.PacketHandshake {
		t.Fatal("client must probe Handshake when its key exists", err, h.Type)
	}
	sentHandshake(t, publishHandshake(t, p, d), len(b))
	if err := c.f.Receive(1, 0, handshakeACK(0, 0), d.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, armed := c.f.NextDeadline(); armed {
		t.Fatal("validated idle client still probing")
	}
}

func TestHandshakeThresholdRetry(t *testing.T) {
	c, s := handshakePeers(t, 16)
	now := time.Unix(60, 0)
	var buf [1200]byte
	for i := range 4 {
		writeHandshake(t, c.f, 1, string(byte('a'+i)))
		p, b := prepareHandshake(t, c.f, buf[:], now)
		sentHandshake(t, publishHandshake(t, p, now), len(b))
		if i != 0 {
			s.accept(t, b, now)
		}
	}
	if err := c.f.Receive(1, 0, handshakeACK(1, 3), now.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if c.f.BytesInFlight() != 0 || s.f.ReadCrypto(1) != nil {
		t.Fatal("packet threshold or receive gap")
	}
	p, b := prepareHandshake(t, c.f, buf[:], now.Add(2*time.Millisecond))
	sentHandshake(t, publishHandshake(t, p, now.Add(2*time.Millisecond)), len(b))
	s.accept(t, b, now.Add(3*time.Millisecond))
	if data := string(s.f.ReadCrypto(1)); data != "abcd" {
		t.Fatal(data)
	}
	if err := c.f.Receive(1, 1, handshakeACK(0, 0), now.Add(4*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if c.f.BytesInFlight() != len(b) {
		t.Fatal("late ACK altered independent retry flight")
	}
	writeHandshake(t, c.f, 1, "0123456789abcdef")
}

func TestHandshakeProvisionedAllocations(t *testing.T) {
	c, _ := handshakePeers(t, 8)
	var wire [1200]byte
	var body [40]byte
	pn := int64(0)
	now := time.Unix(70, 0)
	a := testing.AllocsPerRun(100, func() {
		if n, err := c.f.WriteCrypto(1, []byte("x")); n != 1 || err != nil {
			panic("write")
		}
		p, n, err := c.f.Prepare(wire[:], now)
		if err != nil || !p.Eligible() {
			panic("prepare")
		}
		target, err := p.Published(now)
		if err != nil {
			panic("publish")
		}
		payload := append(body[:0], byte(zqic.FrameACK))
		payload = zqic.AppendVarint(payload, uint64(pn))
		payload = append(payload, 0, 0, 0)
		if err := c.f.Receive(1, pn, payload, now.Add(time.Millisecond)); err != nil {
			panic("receive")
		}
		if _, err := target.Release(zqic.DatagramSent, n); err != nil {
			panic("release")
		}
		pn++
		now = now.Add(2 * time.Millisecond)
	})
	if a != 0 {
		t.Fatalf("prepare, early ACK and release: %.2f allocations", a)
	}
}

func TestAmplificationCreditAcrossWordBoundary(t *testing.T) {
	const top = ^uint64(0)
	var a zqic.AmplificationLimiter
	a.RecordReceived(top/3 + 1)
	a.RecordSent(top)
	if !a.CanSend(3) || a.CanSend(4) {
		t.Fatal("three bytes remain across the carry")
	}
	a.RecordSent(4)
	if a.CanSend(0) {
		t.Fatal("one byte overdrawn")
	}
	a.RecordReceived(top)
	a.RecordSent(top)
	a.RecordSent(top)
	if !a.CanSend(top-1) || a.CanSend(top) {
		t.Fatal("cumulative counts wrapped")
	}
}

func fullHandshakeReceipts(t *testing.T, now time.Time) *zqic.HandshakeFlight {
	t.Helper()
	f, err := zqic.NewHandshakeFlight(zqic.ServerRole, zqic.ConnID{}, zqic.ConnID{}, 512)
	if err != nil {
		t.Fatal(err)
	}
	f.ValidateAddress()
	for space, secret := range []byte{1, 0} {
		key, err := zqic.NewPacketKeys(bytes.Repeat([]byte{secret}, 32), 0x1301)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.SetWriteKey(zqic.PacketNumberSpace(space), key); err != nil {
			t.Fatal(err)
		}
	}
	var wire [1200]byte
	for range 256 {
		writeHandshake(t, f, 1, "x")
		p, b := prepareHandshake(t, f, wire[:], now)
		sentHandshake(t, publishHandshake(t, p, now), len(b))
	}
	return f
}

func TestHandshakeProbeWithFullReceiptTable(t *testing.T) {
	now := time.Unix(90, 0)
	f := fullHandshakeReceipts(t, now)
	var wire [1200]byte
	writeHandshake(t, f, 1, "y")
	if _, _, err := f.Prepare(wire[:], now); err != iox.ErrWouldBlock {
		t.Fatal("ordinary receipt admission", err)
	}
	before := f.BytesInFlight()
	next, armed := f.NextDeadline()
	if !armed {
		t.Fatal("missing probe timer")
	}
	p, b := prepareHandshake(t, f, wire[:], next)
	sentHandshake(t, publishHandshake(t, p, next), len(b))
	if f.BytesInFlight() != before+len(b) {
		t.Fatal("probe forgot an outstanding packet")
	}
	ack := zqic.AppendVarint([]byte{byte(zqic.FrameACK)}, 256)
	ack = append(ack, 0, 0, 0)
	if err := f.Receive(1, 0, ack, next.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if f.BytesInFlight() != 0 {
		t.Fatal("probe ACK and elapsed thresholds left bytes in flight", f.BytesInFlight())
	}
	writeHandshake(t, f, 1, "z")
	prepareHandshake(t, f, wire[:], next.Add(2*time.Millisecond))
}

func TestHandshakeReceiptRoomAfterProbe(t *testing.T) {
	now := time.Unix(90, 0)
	f := fullHandshakeReceipts(t, now)
	var buf [1200]byte
	due, _ := f.NextDeadline()
	p, wire := prepareHandshake(t, f, buf[:], due)
	sentHandshake(t, publishHandshake(t, p, due), len(wire))

	// ACKing packet 0 leaves packets 1 through 256 in flight.
	at := due.Add(time.Millisecond)
	if err := f.Receive(1, 0, handshakeACK(0, 0), at); err != nil {
		t.Fatal(err)
	}
	writeHandshake(t, f, 1, "y")
	if _, n, err := f.Prepare(buf[:], at); n != 0 || err != iox.ErrWouldBlock {
		t.Fatalf("ordinary send with 256 live Handshake packets = %d, %v", n, err)
	}

	// Receiving a Handshake retires Initial. An unpadded Handshake ACK can
	// still go out with all 256 ordinary receipt slots occupied.
	if err := f.Receive(1, 1, []byte{byte(zqic.FramePing)}, at); err != nil {
		t.Fatal(err)
	}
	p, wire = prepareHandshake(t, f, buf[:], at)
	h, packet, err := zqic.ParseProtectedPacket(wire, 0)
	if err != nil || h.Type != zqic.PacketHandshake || len(packet) != len(wire) {
		t.Fatalf("Handshake ACK = %v, %d of %d bytes, %v", h.Type, len(packet), len(wire), err)
	}
	before := f.BytesInFlight()
	sentHandshake(t, publishHandshake(t, p, at), len(wire))
	if f.BytesInFlight() != before {
		t.Fatalf("ACK-only send changed flight charge from %d to %d", before, f.BytesInFlight())
	}

	at = at.Add(100 * time.Millisecond)
	if err := f.Receive(1, 2, handshakeACK(1, 1), at); err != nil {
		t.Fatal(err)
	}
	p, wire = prepareHandshake(t, f, buf[:], at)
	sentHandshake(t, publishHandshake(t, p, at), len(wire))
	h, packet, err = zqic.ParseProtectedPacket(wire, 0)
	if err != nil || h.Type != zqic.PacketHandshake || len(packet) != len(wire) {
		t.Fatal("expected one Handshake packet", h.Type, err)
	}
	key, err := zqic.NewPacketKeys(make([]byte, 32), 0x1301)
	if err != nil {
		t.Fatal(err)
	}
	body, pn, err := key.Open(packet, h.PacketNumOff, 257)
	if err != nil || pn != 258 || !bytes.Equal(body, cryptoAt(256, "y")) {
		t.Fatalf("reopened Handshake packet %d carried %x, %v", pn, body, err)
	}
}

func TestHandshakeACKAboveReceiptLimit(t *testing.T) {
	f := fullHandshakeReceipts(t, time.Unix(90, 0))
	var buf [1200]byte
	var due time.Time
	for range 2 {
		due, _ = f.NextDeadline()
		p, wire := prepareHandshake(t, f, buf[:], due)
		sentHandshake(t, publishHandshake(t, p, due), len(wire))
	}
	// Packets 1 through 257 stay in flight while the peer repeats its ACK.
	at := due.Add(time.Millisecond)
	ack := handshakeACK(0, 0)
	if err := f.Receive(1, 0, ack, at); err != nil {
		t.Fatal(err)
	}
	before := f.BytesInFlight()
	pn := int64(0)
	allocs := testing.AllocsPerRun(100, func() {
		pn++
		if err := f.Receive(1, pn, ack, at); err != nil {
			panic(err)
		}
	})
	if allocs != 0 || f.BytesInFlight() != before {
		t.Fatalf("repeated ACK with 257 live packets: %.2f allocations, charge %d, want %d", allocs, f.BytesInFlight(), before)
	}
}

func TestHandshakeCoalescedProbeReceiptRoom(t *testing.T) {
	for _, state := range []string{"prepared", "unsent", "sent"} {
		t.Run(state, func(t *testing.T) {
			start := time.Unix(90, 0)
			f := fullHandshakeReceipts(t, start)
			var buf [1200]byte
			first, _ := f.NextDeadline()
			p, wire := prepareHandshake(t, f, buf[:], first)
			sentHandshake(t, publishHandshake(t, p, first), len(wire))

			next, _ := f.NextDeadline()
			writeHandshake(t, f, 0, "i")
			p, wire = prepareHandshake(t, f, buf[:], next)
			h, initial, err := zqic.ParseProtectedPacket(wire, 0)
			if err != nil || h.Type != zqic.PacketInitial || len(initial) >= len(wire) {
				t.Fatal("expected Initial and Handshake probe in one datagram", h.Type, err)
			}
			var attempt zqic.HandshakeAttempt
			if state != "prepared" {
				attempt = publishHandshake(t, p, next)
			}
			at := next.Add(time.Millisecond)
			if err := f.Receive(1, 0, handshakeACK(0, 0), at); err != nil {
				t.Fatal(err)
			}
			if state == "unsent" {
				p, err = attempt.Release(zqic.DatagramUnsent, 0)
				if err != nil {
					t.Fatal(err)
				}
			}
			if state != "sent" {
				if p.EligibleAt(at) || p.Abandon() != nil {
					t.Fatal("coalesced preparation survived server Initial key discard")
				}
				if err := f.Receive(1, 1, handshakeACK(1, 1), at); err != nil {
					t.Fatal(err)
				}
				writeHandshake(t, f, 1, "y")
				p, wire = prepareHandshake(t, f, buf[:], at)
				h, packet, err := zqic.ParseProtectedPacket(wire, 0)
				if err != nil || h.Type != zqic.PacketHandshake || len(packet) != len(wire) {
					t.Fatal("replacement after key discard", h.Type, err)
				}
				sentHandshake(t, publishHandshake(t, p, at), len(wire))
			} else {
				before := f.BytesInFlight()
				sentHandshake(t, attempt, len(wire))
				if got := f.BytesInFlight() - before; got != len(wire)-len(initial) {
					t.Fatalf("charged %d bytes after Initial key discard, want %d", got, len(wire)-len(initial))
				}
			}
			ranges := []zqic.ResolvedRange{{Smallest: 0, Largest: 257}}
			if state != "sent" {
				ranges = []zqic.ResolvedRange{{Smallest: 258, Largest: 258}, {Smallest: 0, Largest: 256}}
			}
			ack := peerACKBytes(zqic.FrameACK, 0, ranges)
			if err := f.Receive(1, 2, ack, at); err != nil || f.BytesInFlight() != 0 {
				t.Fatal("settling Handshake packets", f.BytesInFlight(), err)
			}
		})
	}
}

func TestHandshakePeerClose(t *testing.T) {
	c, _ := handshakePeers(t, 8)
	want := zqic.TransportCloseError{Code: zqic.NoError, Remote: true}
	body := []byte{byte(zqic.FrameConnectionClose), 0, 0, 0}
	if err := c.f.Receive(1, 0, body, time.Time{}); err != want {
		t.Fatal(err)
	}
	if _, err := c.f.WriteCrypto(1, []byte("x")); err != want {
		t.Fatal(err)
	}
}

func TestHandshakeLateTargetPreservesNewProbe(t *testing.T) {
	c, _ := handshakePeers(t, 8)
	start := time.Unix(100, 0)
	var wire [1200]byte
	for range 2 {
		writeHandshake(t, c.f, 1, "x")
		p, b := prepareHandshake(t, c.f, wire[:], start)
		sentHandshake(t, publishHandshake(t, p, start), len(b))
	}
	first, _ := c.f.NextDeadline()
	p, b := prepareHandshake(t, c.f, wire[:], first)
	a := publishHandshake(t, p, first)
	if err := c.f.Receive(1, 0, handshakeACK(0, 0), start.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	second, armed := c.f.NextDeadline()
	if !armed || !second.After(first) {
		t.Fatal(second, armed)
	}
	c.f.Service(second)
	sentHandshake(t, a, len(b))
	// The old target carries the earlier probe. The later expiry is still due.
	_, _ = prepareHandshake(t, c.f, wire[:], second)
}
