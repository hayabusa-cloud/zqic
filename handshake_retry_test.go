// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"io"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func clientRetryFixture(t *testing.T, token []byte) (*zqic.HandshakeFlight, *zqic.RetryIntegrity, []byte) {
	t.Helper()
	client, _ := zqic.NewConnID([]byte("client01"))
	original, _ := zqic.NewConnID([]byte("server01"))
	next, _ := zqic.NewConnID([]byte("retry-cid"))
	f, err := zqic.NewHandshakeFlight(zqic.ClientRole, client, original, 4096)
	if err != nil {
		t.Fatal(err)
	}
	w, _, err := zqic.InitialPacketKeys(original.Bytes())
	if err != nil || f.SetWriteKey(zqic.PNSpaceInitial, w) != nil {
		t.Fatal("initial key", err)
	}
	r, err := zqic.NewRetryIntegrity(zqic.Version1, make([]byte, len(token)+128))
	if err != nil {
		t.Fatal(err)
	}
	retry, err := r.Write(make([]byte, len(token)+128), original, client, next, token)
	if err != nil {
		t.Fatal(err)
	}
	return f, r, retry
}

func TestHandshakeInitialReceiptRoomAfterRetry(t *testing.T) {
	f, integrity, retry := clientRetryFixture(t, []byte("token"))
	now := time.Unix(90, 0)
	var buf [1200]byte
	writeHandshake(t, f, 0, "i")
	p, wire := prepareHandshake(t, f, buf[:], now)
	sentHandshake(t, publishHandshake(t, p, now), len(wire))
	if _, read, err := f.ReceiveRetry(retry, integrity); err != nil || read == nil {
		t.Fatal("accept Retry", err)
	}
	key, err := zqic.NewPacketKeys(make([]byte, 32), 0x1301)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.SetWriteKey(1, key); err != nil {
		t.Fatal(err)
	}

	// ACK the Handshake part of each datagram so congestion room stays
	// available while Initial packets 1 through 256 remain in flight.
	data := string(bytes.Repeat([]byte{'h'}, 1024))
	for i := range int64(256) {
		writeHandshake(t, f, 0, "x")
		writeHandshake(t, f, 1, data)
		p, wire = prepareHandshake(t, f, buf[:], now)
		h, initial, err := zqic.ParseProtectedPacket(wire, 0)
		if err != nil || h.Type != zqic.PacketInitial || len(initial) >= len(wire) {
			t.Fatalf("post-Retry datagram %d missing a packet: %v, %v", i, h.Type, err)
		}
		sentHandshake(t, publishHandshake(t, p, now), len(wire))
		now = now.Add(time.Millisecond)
		if err := f.Receive(1, i, appSingleACK(nil, i), now); err != nil {
			t.Fatal(err)
		}
	}
	due, _ := f.NextDeadline()
	p, _ = prepareHandshake(t, f, buf[:], due)
	if err := p.Abandon(); err != nil {
		t.Fatal(err)
	}
	now = due.Add(time.Millisecond)
	if err := f.Receive(0, 0, handshakeACK(1, 1), now); err != nil {
		t.Fatal(err)
	}
	writeHandshake(t, f, 0, "y")
	p, wire = prepareHandshake(t, f, buf[:], now)
	sentHandshake(t, publishHandshake(t, p, now), len(wire))

	now = now.Add(10 * time.Millisecond)
	if err := f.Receive(0, 1, []byte{byte(zqic.FramePing)}, now); err != nil {
		t.Fatal(err)
	}
	if _, n, err := f.Prepare(buf[:], now); n != 0 || err != iox.ErrWouldBlock {
		t.Fatalf("padded Initial ACK with 256 live Initial packets = %d, %v", n, err)
	}
	if err := f.Receive(0, 2, handshakeACK(2, 2), now); err != nil {
		t.Fatal(err)
	}
	before := f.BytesInFlight()
	p, wire = prepareHandshake(t, f, buf[:], now)
	sentHandshake(t, publishHandshake(t, p, now), len(wire))
	if len(wire) != 1200 || f.BytesInFlight()-before != len(wire) {
		t.Fatal("padded Initial ACK charge", len(wire), f.BytesInFlight()-before)
	}
}

func TestHandshakeRetrySettlement(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		published, releaseFirst, sent bool
	}{
		{"prepared", false, false, false},
		{"sent-before", true, true, true}, {"sent-after", true, false, true},
		{"unsent-before", true, true, false}, {"unsent-after", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			token := bytes.Repeat([]byte{0xa7}, 64)
			f, r, retry := clientRetryFixture(t, token)
			message := bytes.Repeat([]byte("client hello"), 150)
			if n, err := f.WriteCrypto(0, message); n != len(message) || err != nil {
				t.Fatal(n, err)
			}
			now := time.Unix(10, 0)
			var out [1200]byte
			p, n, err := f.Prepare(out[:], now)
			if err != nil || n != len(out) {
				t.Fatal(n, err)
			}
			originalWire := out
			old := p
			var a zqic.DatagramAttempt
			if tc.published {
				a, err = p.Published(now)
				if err != nil {
					t.Fatal(err)
				}
			}
			release := func() {
				if tc.sent {
					_, err = a.Release(zqic.DatagramSent, n)
				} else {
					old, err = a.Release(zqic.DatagramUnsent, 0)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if tc.releaseFirst {
				release()
			}
			peer, read, err := f.ReceiveRetry(retry, r)
			if err != nil || read == nil || string(peer.Bytes()) != "retry-cid" || f.BytesInFlight() != 0 {
				t.Fatal("retry", peer, read != nil, f.BytesInFlight(), err)
			}
			if _, k, err := f.ReceiveRetry(retry, r); k != nil || err != nil {
				t.Fatal("second Retry", k, err)
			}
			clear(retry)
			if d, ok := f.NextDeadline(); ok {
				t.Fatal("old recovery timer", d)
			}
			if tc.published && !tc.releaseFirst {
				var blocked [1200]byte
				if _, _, err := f.Prepare(blocked[:], now); err != iox.ErrWouldBlock {
					t.Fatal("unreleased target", err)
				}
				release()
			}
			original, _ := zqic.NewConnID([]byte("server01"))
			f.SetPeerCID(original)
			if old.Eligible() || out != originalWire || f.BytesInFlight() != 0 {
				t.Fatal("superseded ciphertext or charge")
			}
			f.SetPeerCID(peer)
			if !tc.sent {
				if err := old.Abandon(); err != nil {
					t.Fatal("return superseded draft", err)
				}
			}
			write, serverWrite, err := zqic.InitialPacketKeys(peer.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			var received []byte
			for wantPN := int64(1); len(received) < len(message); wantPN++ {
				p, n, err := f.Prepare(out[:], now)
				if err != nil || n != len(out) || !p.Eligible() {
					t.Fatal("retransmit", n, err)
				}
				h, wire, err := zqic.ParseProtectedPacket(out[:n], 0)
				if err != nil || !bytes.Equal(h.Token, token) || !bytes.Equal(h.DCID, peer.Bytes()) || string(h.SCID) != "client01" {
					t.Fatal("token-bearing header", h, err)
				}
				var dst [1200]byte
				b, pn, err := write.OpenTo(dst[:], wire, h.PacketNumOff, -1)
				if err != nil || pn != wantPN {
					t.Fatal("continued packet number", pn, err)
				}
				frame, _, err := zqic.ParseFrame(b)
				if err != nil || frame.Type != zqic.FrameCrypto || frame.Offset != uint64(len(received)) || len(frame.Data) == 0 {
					t.Fatal("replayed CRYPTO", frame.Offset, err)
				}
				received = append(received, frame.Data...)
				a, err = p.Published(now)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = a.Release(zqic.DatagramSent, n); err != nil {
					t.Fatal(err)
				}
				if wantPN == 1 && tc.sent {
					if err := f.Receive(0, 0, handshakeACK(0, 0), now); err != nil || f.BytesInFlight() != n {
						t.Fatal("old packet ACK settled replacement", f.BytesInFlight(), err)
					}
				}
			}
			if !bytes.Equal(received, message) {
				t.Fatal("TLS transcript changed")
			}
			var reply [40]byte
			reply[0] = 0xc3
			wire, err := serverWrite.Seal(reply[:12], 5, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, pn, err := read.Open(wire, 5, -1); err != nil || pn != 0 {
				t.Fatal("new server read key", pn, err)
			}
		})
	}
}

func TestHandshakeRetryTokenBudget(t *testing.T) {
	// These CIDs and the two-byte token length leave 1152 bytes for the
	// token and plaintext. A one-byte CRYPTO costs four bytes at offset 0
	// and five at offset 64.
	for _, tc := range []struct {
		name             string
		token, delivered int
	}{{"no-first-byte", 1149, 0}, {"offset-width", 1148, 64}, {"complete", 1147, 65}} {
		t.Run(tc.name, func(t *testing.T) {
			f, r, retry := clientRetryFixture(t, make([]byte, tc.token))
			writeHandshake(t, f, 0, string(make([]byte, 65)))
			var out, scratch [1200]byte
			now := time.Unix(2, 0)
			old, _ := prepareHandshake(t, f, out[:], now)
			peer, read, err := f.ReceiveRetry(retry, r)
			if tc.delivered == 0 {
				if read != nil || err != zqic.ErrDatagramTooLarge || !old.Eligible() {
					t.Fatal("token admission", read, err)
				}
				return
			}
			if read == nil || err != nil || old.Abandon() != nil {
				t.Fatal("token admission", read, err)
			}
			key, _, err := zqic.InitialPacketKeys(peer.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			for got := 0; got < tc.delivered; {
				p, b := prepareHandshake(t, f, out[:], now)
				h, wire, err := zqic.ParseProtectedPacket(b, 0)
				if err != nil {
					t.Fatal(err)
				}
				body, pn, err := key.OpenTo(scratch[:], wire, h.PacketNumOff, -1)
				if err != nil {
					t.Fatal(err)
				}
				frame, _, err := zqic.ParseFrame(body)
				if err != nil || frame.Type != zqic.FrameCrypto || frame.Offset != uint64(got) || len(frame.Data) == 0 {
					t.Fatal("CRYPTO", got, frame.Offset, err)
				}
				got += len(frame.Data)
				if got > tc.delivered {
					t.Fatal("crossed byte limit", got)
				}
				sentHandshake(t, publishHandshake(t, p, now), len(b))
				ack := append(zqic.AppendVarint([]byte{byte(zqic.FrameACK)}, uint64(pn)), 0, 0, 0)
				if err := f.Receive(0, pn, ack, now); err != nil {
					t.Fatal(err)
				}
				now = now.Add(time.Microsecond)
			}
			_, _, err = f.Prepare(out[:], now)
			if tc.delivered == 64 && err != zqic.ErrDatagramTooLarge || tc.delivered == 65 && err != iox.ErrWouldBlock {
				t.Fatal("next CRYPTO offset", err)
			}
		})
	}
}

func TestHandshakeRetryIndeterminateTarget(t *testing.T) {
	f, r, retry := clientRetryFixture(t, []byte("token"))
	writeHandshake(t, f, 0, "hello")
	var out [1200]byte
	now := time.Unix(1, 0)
	p, _ := prepareHandshake(t, f, out[:], now)
	a := publishHandshake(t, p, now)
	if _, k, err := f.ReceiveRetry(retry, r); err != nil || k == nil {
		t.Fatal("Retry", k, err)
	}
	want := zqic.TransportCloseError{Code: zqic.InternalError}
	if _, err := a.Release(zqic.DatagramIndeterminate, 1); err != want {
		t.Fatal("ambiguous old target", err)
	}
	if _, _, err := f.Prepare(out[:], now); err != want {
		t.Fatal("terminal opening", err)
	}
}

func TestHandshakeRetryOldACKDoesNotArmProbe(t *testing.T) {
	f, r, retry := clientRetryFixture(t, []byte("token"))
	writeHandshake(t, f, 0, "hello")
	var out [1200]byte
	now := time.Unix(2, 0)
	p, b := prepareHandshake(t, f, out[:], now)
	sentHandshake(t, publishHandshake(t, p, now), len(b))
	if _, k, err := f.ReceiveRetry(retry, r); err != nil || k == nil {
		t.Fatal("Retry", err)
	}
	if err := f.Receive(0, 0, handshakeACK(0, 0), now); err != nil {
		t.Fatal(err)
	}
	if at, ok := f.NextDeadline(); ok {
		t.Fatal("old-only ACK armed recovery before the first replacement send", at)
	}
	p, b = prepareHandshake(t, f, out[:], now)
	sentHandshake(t, publishHandshake(t, p, now), len(b))
	if f.BytesInFlight() == 0 {
		t.Fatal("replacement was not charged")
	}
	if err := f.Receive(0, 1, handshakeACK(0, 1), now); err != nil || f.BytesInFlight() != 0 {
		t.Fatal("ACK spanning the cut", f.BytesInFlight(), err)
	}
}

func TestHandshakeRetryOldUnsentACK(t *testing.T) {
	f, r, retry := clientRetryFixture(t, []byte("token"))
	writeHandshake(t, f, 0, "hello")
	var out [1200]byte
	now := time.Unix(2, 0)
	p, _ := prepareHandshake(t, f, out[:], now)
	a := publishHandshake(t, p, now)
	if _, k, err := f.ReceiveRetry(retry, r); err != nil || k == nil {
		t.Fatal("Retry", err)
	}
	if err := f.Receive(0, 0, handshakeACK(0, 0), now); err != nil {
		t.Fatal("ACK before target result", err)
	}
	if p, err := a.Release(zqic.DatagramUnsent, 0); err != (zqic.TransportCloseError{Code: zqic.ProtocolViolation}) || p.Eligible() {
		t.Fatal("ACK of known unsent packet", p.Eligible(), err)
	}
}

func TestHandshakeRetryAdmission(t *testing.T) {
	f, r, retry := clientRetryFixture(t, []byte("token"))
	if _, k, err := f.ReceiveRetry(retry, r); k != nil || err != nil {
		t.Fatal("before first Initial", k, err)
	}
	now := time.Time{}
	if _, err := f.WriteCrypto(0, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	var out [1200]byte
	p, _, err := f.Prepare(out[:], now)
	if err != nil {
		t.Fatal(err)
	}
	short, _ := zqic.NewRetryIntegrity(zqic.Version1, nil)
	if _, k, err := f.ReceiveRetry(retry, short); k != nil || err != io.ErrShortBuffer {
		t.Fatal("scratch", k, err)
	}
	bad := bytes.Clone(retry)
	bad[len(bad)-1] ^= 1
	if _, k, err := f.ReceiveRetry(bad, r); k != nil || err != nil || !p.Eligible() {
		t.Fatal("invalid Retry changed flight", k, err)
	}
	if err := f.Receive(zqic.PNSpaceInitial, 0, []byte{byte(zqic.FramePing)}, now); err != nil {
		t.Fatal(err)
	}
	if _, k, err := f.ReceiveRetry(retry, r); k != nil || err != nil || !p.Eligible() {
		t.Fatal("after server Initial", k, err)
	}
}

func TestHandshakeRetryEmptySourceCID(t *testing.T) {
	f, r, _ := clientRetryFixture(t, []byte("token"))
	client, _ := zqic.NewConnID([]byte("client01"))
	original, _ := zqic.NewConnID([]byte("server01"))
	retry, err := r.Write(make([]byte, 128), original, client, zqic.ConnID{}, []byte("token"))
	if err != nil {
		t.Fatal(err)
	}
	writeHandshake(t, f, 0, "hello")
	var out [1200]byte
	p, _ := prepareHandshake(t, f, out[:], time.Time{})
	peer, read, err := f.ReceiveRetry(retry, r)
	if err != nil || read == nil || peer.Len() != 0 || peer.Bytes() == nil {
		t.Fatal("present empty Retry source", peer, read, err)
	}
	if err := p.Abandon(); err != nil {
		t.Fatal(err)
	}
	_, wire := prepareHandshake(t, f, out[:], time.Time{})
	h, _, err := zqic.ParseProtectedPacket(wire, 0)
	if err != nil || len(h.DCID) != 0 || string(h.Token) != "token" {
		t.Fatal("replacement header", h, err)
	}
}

func TestHandshakeRetryPacketAllocs(t *testing.T) {
	f, r, retry := clientRetryFixture(t, bytes.Repeat([]byte{7}, 80))
	writeHandshake(t, f, 0, "hello")
	var out [1200]byte
	now := time.Unix(5, 0)
	p, _ := prepareHandshake(t, f, out[:], now)
	if _, key, err := f.ReceiveRetry(retry, r); err != nil || key == nil || p.Abandon() != nil {
		t.Fatal("install Retry", err)
	}
	pn := uint64(1)
	var ack [16]byte
	ack[0] = byte(zqic.FrameACK)
	if allocs := testing.AllocsPerRun(100, func() {
		if _, err := f.WriteCrypto(0, []byte{'c'}); err != nil {
			t.Fatal(err)
		}
		p, n, err := f.Prepare(out[:], now)
		if err != nil {
			t.Fatal(err)
		}
		a, err := p.Published(now)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Release(zqic.DatagramSent, n); err != nil {
			t.Fatal(err)
		}
		payload := append(zqic.AppendVarint(ack[:1], pn), 0, 0, 0)
		if err := f.Receive(0, int64(pn), payload, now); err != nil {
			t.Fatal(err)
		}
		pn++
		now = now.Add(time.Microsecond)
	}); allocs != 0 {
		t.Fatalf("allocations per token-bearing send and ACK = %g", allocs)
	}
}
