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

// The test flights leave the initial congestion window underutilized.
func sendGap(rtt time.Duration, wire int) time.Duration {
	divisor := int64(5 * zqic.InitialWindow())
	return time.Duration((int64(rtt)*int64(4*wire) + divisor - 1) / divisor)
}

func TestPacingPricesTheSuccessfulPublication(t *testing.T) {
	for _, name := range []string{"full", "known-zero", "abandon"} {
		t.Run(name, func(t *testing.T) {
			f := appFlight(t, zqic.ServerRole, appParams(), appParams(), nil)
			var buf [1200]byte
			start := time.Unix(5000, 0)
			for _, offset := range []time.Duration{0, 60 * time.Millisecond, 99 * time.Millisecond} {
				if err := f.QueueDatagram(nil); err != nil {
					t.Fatal(err)
				}
				at := start.Add(offset)
				p, wire := appPrepare(t, f, buf[:], at)
				appSent(t, appPublish(t, p, at), len(wire))
			}
			now := start.Add(100 * time.Millisecond)
			if err := f.Receive(0, handshakeACK(0, 0), now); err != nil {
				t.Fatal(err)
			}
			if err := f.QueueDatagram(make([]byte, 977)); err != nil {
				t.Fatal(err)
			}
			p, wire := appPrepare(t, f, buf[:], now)
			n := len(wire)
			// Change the RTT once while prepared and again while published.
			if err := f.Receive(1, handshakeACK(1, 1), now.Add(time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			rtt := (7*100 + 41) * time.Millisecond / 8
			pub := now.Add(2 * time.Millisecond)
			a := appPublish(t, p, pub)
			heard := pub.Add(time.Millisecond)
			if err := f.Receive(2, handshakeACK(2, 2), heard); err != nil {
				t.Fatal(err)
			}
			if name != "full" {
				retry, err := a.Release(zqic.DatagramUnsent, 0)
				if err != nil || !retry.EligibleAt(heard) || f.BytesInFlight() != 0 {
					t.Fatal("known zero spent the send slot", err, f.BytesInFlight())
				}
				if name == "abandon" {
					sealed := bytes.Clone(wire)
					if err := retry.Abandon(); err != nil {
						t.Fatal(err)
					}
					retry, wire = appPrepare(t, f, buf[:], heard)
					if bytes.Equal(sealed, wire) || len(wire) != n {
						t.Fatal("rebuilt datagram did not get a fresh packet number")
					}
				}
				pub, rtt = heard, (7*rtt+4*time.Millisecond)/8
				a = appPublish(t, retry, pub)
			}
			appSent(t, a, n)
			want := pub.Add(sendGap(rtt, n))
			if at, ok := f.NextDeadline(heard); ok && !at.After(want) {
				t.Fatal("no queued work requires a pacing wake", at)
			}
			if err := f.QueueDatagram([]byte("next")); err != nil {
				t.Fatal(err)
			}
			for _, at := range []time.Time{heard, want.Add(-time.Nanosecond)} {
				if _, n, err := f.Prepare(buf[:], at); n != 0 || err != iox.ErrWouldBlock {
					t.Fatal("sent early", at, n, err)
				}
				if got, ok := f.NextDeadline(at); !ok || !got.Equal(want) {
					t.Fatal("publication price", got, want)
				}
			}
			next, _ := appPrepare(t, f, buf[:], want)
			if err := next.Abandon(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPacingWriterCredit(t *testing.T) {
	for _, blocked := range []string{"stream", "connection"} {
		t.Run(blocked, func(t *testing.T) {
			peer := appParams()
			if blocked == "stream" {
				peer.InitialMaxStreamDataUni = 0
			} else {
				peer.InitialMaxData = 0
			}
			f := appFlight(t, zqic.ClientRole, appParams(), peer, nil)
			var buf [1200]byte
			now := time.Unix(5001, 0)
			send := func() int {
				if err := f.QueueDatagram(nil); err != nil {
					t.Fatal(err)
				}
				p, wire := appPrepare(t, f, buf[:], now)
				appSent(t, appPublish(t, p, now), len(wire))
				return len(wire)
			}
			send()
			const rtt = 100 * time.Millisecond
			now = now.Add(rtt)
			if err := f.Receive(0, appSingleACK(buf[:], 0), now); err != nil {
				t.Fatal(err)
			}
			st, w := openWriter(t, f)
			if n, err := w.Write([]byte("x")); n != 1 || err != nil || w.CloseWrite() != nil {
				t.Fatal(n, err)
			}
			// Send the blocked indication with the DATAGRAM. Waiting for the
			// grant alone must not keep the pacing timer armed.
			due := now.Add(sendGap(rtt, send()))
			if _, _, err := f.Prepare(buf[:], now); err != iox.ErrWouldBlock {
				t.Fatal(err)
			}
			if at, ok := f.NextDeadline(now); ok && !at.After(due) {
				t.Errorf("waiting for %s credit armed pacing at %v", blocked, at)
			}
			in := zqic.NewPacketBuilder(buf[:], len(buf))
			in.WriteMaxStreamData(uint64(st.ID), 1)
			in.WriteMaxData(1)
			if err := f.Receive(1, in.Bytes(), now); err != nil {
				t.Fatal(err)
			}
			if _, _, err := f.Prepare(buf[:], now); err != iox.ErrWouldBlock {
				t.Fatal("sent before pacing allowed", err)
			}
			if at, ok := f.NextDeadline(now); !ok || !at.Equal(due) {
				t.Fatal("missing pacing wake after grant", at, ok)
			}
			keys := appConfig(t, zqic.ServerRole, peer, appParams(), nil).Keys
			if _, got := numberedWriterPacket(t, f, keys, 1200, due); len(got) != 1 ||
				got[0] != (writerFrame{uint64(st.ID), 0, "x", true}) {
				t.Fatal("after grant", got)
			}
		})
	}
}

func TestPacingEndpointACKAndWritableWake(t *testing.T) {
	f := routedFlight(t, zqic.ServerRole, "aa", "bb", 0, nil)
	ep, _ := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 2, LocalCIDLength: 2})
	if _, err := ep.Adopt(endpointPath(), f); err != nil {
		t.Fatal(err)
	}
	start := time.Unix(5010, 0)
	var buf, scratch [1200]byte
	first, err := ep.Prepare(buf[:], start) // HANDSHAKE_DONE
	if err != nil {
		t.Fatal(err)
	}
	appSent(t, appPublish(t, first.PreparedDatagram, start), first.Size)
	rtt := 100 * time.Millisecond
	now := start.Add(rtt)
	if err := f.Receive(0, handshakeACK(0, 0), now); err != nil {
		t.Fatal(err)
	}
	if err := f.QueueDatagram(make([]byte, 1000)); err != nil {
		t.Fatal(err)
	}
	data, err := ep.Prepare(buf[:], now)
	if err != nil {
		t.Fatal(err)
	}
	appSent(t, appPublish(t, data.PreparedDatagram, now), data.Size)
	want := now.Add(sendGap(rtt, data.Size))
	if err := f.QueueDatagram([]byte("waiting")); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if err := f.Receive(int64(i+1), []byte{byte(zqic.FramePing)}, now); err != nil {
			t.Fatal(err)
		}
	}
	ack, err := ep.Prepare(buf[:], now)
	if err != nil {
		t.Fatal("due ACK", err)
	}
	keys := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
	body, pn, err := keys.OpenTo(scratch[:], buf[:ack.Size], 3, now, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	fr, used, err := zqic.ParseFrame(body)
	if err != nil || pn != 2 || fr.Type != zqic.FrameACK || used != len(body) {
		t.Fatal("expected one unpaced ACK", fr.Type, used, len(body), pn, err)
	}
	appSent(t, appPublish(t, ack.PreparedDatagram, now), ack.Size)
	if _, err := ep.Prepare(buf[:], now); err != iox.ErrWouldBlock || f.BytesInFlight() != data.Size {
		t.Fatal("ACK changed the charge", err, f.BytesInFlight())
	}
	if at, ok := ep.Service(now, true); !ok || !at.Equal(want) {
		t.Fatal("wrong writable wake", at, want)
	}
	if at, ok := ep.Service(now, false); !ok || !at.After(want) {
		t.Fatal("host backpressure", at, ok)
	}
	sibling := routedFlight(t, zqic.ClientRole, "cc", "dd", 0, nil)
	ref, err := ep.Adopt(endpointPath(), sibling)
	if err != nil || sibling.QueueDatagram(nil) != nil {
		t.Fatal("sibling admission", err)
	}
	out, err := ep.Prepare(buf[:], now)
	if err != nil || out.Conn != ref {
		t.Fatal("sibling delayed by another flight", err)
	}
	appSent(t, appPublish(t, out.PreparedDatagram, now), out.Size)
	if at, ok := ep.Service(want, false); !ok || !at.After(want) {
		t.Fatal("due pacing wake with a full host", at, ok)
	}
	other, err := ep.Prepare(buf[:], want)
	if err != nil || other.Conn == ref {
		t.Fatal("independent senders", err)
	}
	appSent(t, appPublish(t, other.PreparedDatagram, want), other.Size)
}

func TestPacingHandoffAndCoalescing(t *testing.T) {
	client, peer := handshakePeers(t, 256)
	h := client.f
	var buf [1200]byte
	start := time.Unix(5020, 0)
	writeHandshake(t, h, 0, "first")
	p, wire := prepareHandshake(t, h, buf[:], start)
	appSent(t, appPublish(t, p, start), len(wire))
	rtt := 100 * time.Millisecond
	now := start.Add(rtt)
	if err := h.Receive(0, 0, handshakeACK(0, 0), now); err != nil {
		t.Fatal(err)
	}
	writeHandshake(t, h, 0, "second")
	writeHandshake(t, h, 1, "handshake")
	p, wire = prepareHandshake(t, h, buf[:], now)
	sizes := peer.accept(t, wire, now)
	if sizes[0] == 0 || sizes[1] == 0 || sizes[0]+sizes[1] != 1200 {
		t.Fatal("coalesced datagram", sizes)
	}
	appSent(t, appPublish(t, p, now), len(wire))
	cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil)
	cfg.Handshake = h
	cfg.PeerCID, _ = zqic.NewConnID([]byte("server01"))
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil || f.QueueDatagram(nil) != nil {
		t.Fatal("handoff", err)
	}
	writeHandshake(t, h, 1, "later")
	for space := range 2 {
		if err := h.Receive(zqic.PacketNumberSpace(space), 1, []byte{byte(zqic.FramePing)}, now); err != nil {
			t.Fatal(err)
		}
	}
	// The client retired Initial on its Handshake send. Its unpadded Handshake ACK can leave.
	p, wire = prepareHandshake(t, h, buf[:], now)
	header, packet, err := zqic.ParseProtectedPacket(wire, 0)
	if err != nil || header.Type != zqic.PacketHandshake || len(packet) != len(wire) {
		t.Fatal("padded Initial bypassed the clock", err)
	}
	var scratch [1200]byte
	body, _, err := peer.read[1].OpenTo(scratch[:], packet, header.PacketNumOff, -1)
	if err != nil {
		t.Fatal(err)
	}
	fr, used, err := zqic.ParseFrame(body)
	if err != nil || fr.Type != zqic.FrameACK || used != len(body) {
		t.Fatal("expected only a Handshake ACK", fr.Type, err)
	}
	appSent(t, appPublish(t, p, now), len(wire))
	want := now.Add(sendGap(rtt, 1200))
	for _, dst := range [][]byte{buf[:], nil} {
		if _, _, err := h.Prepare(dst, now); err != iox.ErrWouldBlock {
			t.Fatal("opening sent early", err)
		}
		if _, _, err := f.Prepare(dst, now); err != iox.ErrWouldBlock {
			t.Fatal("handoff minted a second send slot", err)
		}
		if got, ok := h.NextDeadline(); !ok || !got.Equal(want) {
			t.Errorf("opening with %d bytes: deadline %v, want %v", len(dst), got, want)
		}
		if got, ok := f.NextDeadline(now); !ok || !got.Equal(want) {
			t.Errorf("application with %d bytes: deadline %v, want %v", len(dst), got, want)
		}
	}
	p, wire = appPrepare(t, f, buf[:], want)
	appSent(t, appPublish(t, p, want), len(wire))
	if _, _, err := h.Prepare(buf[:], want); err != iox.ErrWouldBlock {
		t.Fatal("opening ignored application publication", err)
	}
	h.DiscardSpace(0)
	h.DiscardSpace(1)
	if got, ok := f.NextDeadline(want); ok && !got.After(want.Add(sendGap(rtt, len(wire)))) {
		t.Fatal("retired spaces kept a writable timer", got)
	}
}

func TestPacingOpeningProbe(t *testing.T) {
	for _, result := range []string{"sent", "obsolete"} {
		t.Run(result, func(t *testing.T) {
			_, server := handshakePeers(t, 256)
			h := server.f
			h.ValidateAddress()
			var buf [1200]byte
			start := time.Unix(5030, 0)
			send := func(space zqic.PacketNumberSpace, at time.Time) {
				writeHandshake(t, h, space, "crypto")
				p, wire := prepareHandshake(t, h, buf[:], at)
				appSent(t, appPublish(t, p, at), len(wire))
			}
			send(0, start)
			rtt := 10 * time.Millisecond
			now := start.Add(rtt)
			if err := h.Receive(0, 0, handshakeACK(0, 0), now); err != nil {
				t.Fatal(err)
			}
			send(1, now)
			pto, ok := h.NextDeadline()
			if !ok || !pto.Equal(now.Add(3*rtt)) {
				t.Fatal("expected the Handshake PTO", pto)
			}
			last := pto.Add(-time.Microsecond)
			send(0, last)
			cut := last.Add(sendGap(rtt, 1200))
			writeHandshake(t, h, 0, "ordinary")
			p, wire := prepareHandshake(t, h, buf[:], pto)
			header, packet, err := zqic.ParseProtectedPacket(wire, 0)
			if err != nil || header.Type != zqic.PacketHandshake || len(packet) != len(wire) {
				t.Fatal("only the PTO has early send authority", err)
			}
			if result == "obsolete" {
				if err := h.Receive(1, 0, handshakeACK(0, 0), pto); err != nil {
					t.Fatal(err)
				}
				if p.EligibleAt(pto) || !p.EligibleAt(cut) {
					t.Fatal("obsolete probe bypassed the ordinary clock")
				}
				if err := p.Abandon(); err != nil {
					t.Fatal(err)
				}
				return
			}
			appSent(t, appPublish(t, p, pto), len(wire))
			if _, _, err := h.Prepare(buf[:], cut); err != iox.ErrWouldBlock {
				t.Fatal("successful probe used no wire time", err)
			}
			if got, ok := h.NextDeadline(); !ok || !got.Equal(cut.Add(sendGap(rtt, len(wire)))) {
				t.Fatal("probe charge", got)
			}
		})
	}
}

func TestPacingWideIntervalAndZeroDeadline(t *testing.T) {
	client, _ := handshakePeers(t, 128)
	h := client.f
	rtt := 100 * 24 * time.Hour
	gap := rtt / 25 * 2 // a 1200-byte Initial at 1.25 initial windows per RTT
	want := time.Time{}
	pub := want.Add(-gap)
	start := pub.Add(-rtt)
	var buf [1200]byte
	writeHandshake(t, h, 0, "first")
	p, wire := prepareHandshake(t, h, buf[:], start)
	appSent(t, appPublish(t, p, start), len(wire))
	if err := h.Receive(0, 0, handshakeACK(0, 0), pub); err != nil {
		t.Fatal(err)
	}
	writeHandshake(t, h, 0, "second")
	p, wire = prepareHandshake(t, h, buf[:], pub)
	appSent(t, appPublish(t, p, pub), len(wire))
	writeHandshake(t, h, 0, "third")
	for _, dst := range [][]byte{buf[:1199], buf[:]} {
		if _, _, err := h.Prepare(dst, want.Add(-1)); err != iox.ErrWouldBlock {
			t.Fatal("early send before zero time", err)
		}
		if at, ok := h.NextDeadline(); !ok || !at.Equal(want) {
			t.Errorf("wide interval with %d bytes: deadline %v, want %v", len(dst), at, want)
		}
	}
	p, _ = prepareHandshake(t, h, buf[:], want)
	if err := p.Abandon(); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkProtectedDatagramSendAndACK(b *testing.B) {
	params := appParams()
	keys, err := zqic.NewApplicationKeys(make([]byte, 32), bytes.Repeat([]byte{1}, 32), 0x1301)
	if err != nil {
		b.Fatal(err)
	}
	f, err := zqic.NewApplicationFlight(zqic.ApplicationConfig{
		Role: zqic.ServerRole, Keys: keys, Local: &params, Peer: &params, StreamBufferSize: 128,
	})
	if err != nil {
		b.Fatal(err)
	}
	var data [1000]byte
	var buf [1200]byte
	var ack [16]byte
	now := time.Unix(5040, 0)
	var pn int64
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		if pn > 0 && pn%(1<<22) == 0 {
			if err := f.InitiateKeyUpdate(now); err != nil {
				b.Fatal(err)
			}
		}
		if err := f.QueueDatagram(data[:]); err != nil {
			b.Fatal(err)
		}
		p, n, err := f.Prepare(buf[:], now)
		if err != nil || !p.Eligible() {
			b.Fatal("prepare", err)
		}
		a, err := p.Published(now)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := a.Release(zqic.DatagramSent, n); err != nil {
			b.Fatal(err)
		}
		if err := f.Receive(pn, appSingleACK(ack[:], pn), now.Add(time.Millisecond)); err != nil {
			b.Fatal(err)
		}
		now = now.Add(5 * time.Millisecond)
		pn++
	}
}
