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

func appParams() zqic.TransportParams {
	p := zqic.DefaultTransportParams()
	p.MaxUDPPayloadSize = 1200
	p.InitialMaxData = 1024
	p.InitialMaxStreamDataBL, p.InitialMaxStreamDataBR, p.InitialMaxStreamDataUni = 64, 64, 64
	p.InitialMaxStreamsBidi, p.InitialMaxStreamsUni = 4, 4
	p.MaxDatagramFrameSize = 1200
	return p
}

func appFlight(t *testing.T, role zqic.Role, local, peer zqic.TransportParams, h zqic.Handler) *zqic.ApplicationFlight {
	t.Helper()
	cfg := appConfig(t, role, local, peer, h)
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func appConfig(t testing.TB, role zqic.Role, local, peer zqic.TransportParams, h zqic.Handler) zqic.ApplicationConfig {
	t.Helper()
	client, server := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)
	read, write := client, server
	if role == zqic.ClientRole {
		read, write = server, client
	}
	keys, err := zqic.NewApplicationKeys(read, write, 0x1301)
	if err != nil {
		t.Fatal(err)
	}
	return zqic.ApplicationConfig{Role: role, Keys: keys, Local: &local, Peer: &peer, StreamBufferSize: 128, Handler: h}
}

func appPrepare(t *testing.T, f *zqic.ApplicationFlight, buf []byte, at time.Time) (zqic.PreparedDatagram, []byte) {
	t.Helper()
	p, n, err := f.Prepare(buf, at)
	if err != nil || !p.Eligible() || n <= 0 {
		t.Fatal("prepare", n, err)
	}
	return p, buf[:n]
}

func appPublish(t *testing.T, p zqic.PreparedDatagram, at time.Time) zqic.DatagramAttempt {
	t.Helper()
	a, err := p.Published(at)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func appSent(t *testing.T, a zqic.DatagramAttempt, n int) {
	t.Helper()
	if _, err := a.Release(zqic.DatagramSent, n); err != nil {
		t.Fatal(err)
	}
}

func appStream(id, off uint64, s string, fin bool) []byte {
	b := make([]byte, 128)
	p := zqic.NewPacketBuilder(b, len(b))
	if !p.WriteStream(id, off, []byte(s), fin) {
		panic("stream fixture")
	}
	return p.Bytes()
}

func TestApplicationACKAcrossEviction(t *testing.T) {
	f := routedFlight(t, zqic.ClientRole, "cl", "sv", 0, nil)
	peer := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
	at := time.Unix(1, 0)
	receive := func(pn int64, frame byte, ms int) {
		t.Helper()
		if err := f.Receive(pn, []byte{frame}, at.Add(time.Duration(ms)*time.Millisecond)); err != nil {
			t.Fatal(pn, err)
		}
	}
	for pn := int64(0); pn < 64; pn += 2 {
		receive(pn, byte(zqic.FramePing), 0)
	}
	var buf [1200]byte
	first := at.Add(time.Millisecond)
	draft, wire := appPrepare(t, f, buf[:], first)
	attempt := appPublish(t, draft, first)
	// Evict 0 with a non-eliciting packet while its ACK is in flight.
	// Neither a duplicate nor a lower packet changes the new delay origin.
	receive(64, byte(zqic.FramePadding), 2)
	receive(64, byte(zqic.FramePadding), 3)
	receive(1, byte(zqic.FramePing), 4)
	receive(0, byte(zqic.FramePing), 5)
	if p := decodePortPacket(t, wire, peer, first); p.largestACK != 62 || p.smallestACK != 0 || p.ackDelay != 1000>>3 {
		t.Fatal("sealed ACK", p)
	}
	appSent(t, attempt, len(wire))

	now := at.Add(6 * time.Millisecond)
	if due, ok := f.NextDeadline(now); !ok || !due.Equal(now) {
		t.Fatal("successor ACK deadline", due, ok)
	}
	draft, wire = appPrepare(t, f, buf[:], now)
	if p := decodePortPacket(t, wire, peer, now); p.largestACK != 64 || p.smallestACK != 1 || p.ackDelay != 4000>>3 {
		t.Fatal("successor ACK", p)
	}
	appSent(t, appPublish(t, draft, now), len(wire))
	if due, ok := f.NextDeadline(now); ok {
		t.Fatal("unexpected deadline after ACK", due)
	}
}

func TestApplicationBothRoles(t *testing.T) {
	at := time.Unix(100, 0)
	for _, role := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
		other := zqic.ClientRole
		bidiID, uniID := zqic.StreamID(1), zqic.StreamID(3)
		if role == zqic.ClientRole {
			other = zqic.ServerRole
			bidiID, uniID = 0, 2
		}
		var h, peerHandler testHandler
		f := appFlight(t, role, appParams(), appParams(), &h)
		peer := appFlight(t, other, appParams(), appParams(), &peerHandler)
		st, err := f.OpenStream()
		if err != nil || st.ID != bidiID {
			t.Fatal(st, err)
		}
		un, err := f.OpenUniStream()
		if err != nil || un.ID != uniID {
			t.Fatal(un, err)
		}
		if !f.SendStream(st.ID, 0, []byte("question"), true) || f.QueueDatagram([]byte("position")) != nil {
			t.Fatal("admission")
		}
		var buf, scratch [1200]byte
		p, w := appPrepare(t, f, buf[:], at)
		if st.SendState != zqic.StreamSendSend || f.BytesInFlight() != 0 {
			t.Fatal("preparation published stream")
		}
		a := appPublish(t, p, at)
		if err := peer.OpenPacket(scratch[:], w, 1, at.Add(time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		if string(peerHandler.streamData) != "question" || !peerHandler.streamFin || string(peerHandler.datagramData) != "position" {
			t.Fatal("peer deliveries", peerHandler)
		}
		if !peer.SendStream(st.ID, 0, []byte("reply"), true) {
			t.Fatal("reply")
		}
		var reply [1200]byte
		q, r := appPrepare(t, peer, reply[:], at.Add(31*time.Millisecond))
		appSent(t, appPublish(t, q, at.Add(31*time.Millisecond)), len(r))
		if err := f.OpenPacket(scratch[:], r, 1, at.Add(32*time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		if len(h.streamData) != 0 || f.BytesInFlight() != 0 {
			t.Fatal("crossed early ACK")
		}
		appSent(t, a, len(w))
		if st.SendState != zqic.StreamSendDataRecvd || !f.HandshakeConfirmed() || string(h.streamData) != "reply" || !h.streamFin || f.BytesInFlight() != 0 {
			t.Fatal("settlement", st.SendState, h, f.BytesInFlight())
		}
	}
}

func TestApplicationEarlyCredit(t *testing.T) {
	for _, kind := range []string{"connection", "stream", "both", "reset", "stream-count"} {
		for _, sent := range []bool{false, true} {
			name := kind + "/unsent"
			if sent {
				name = kind + "/sent"
			}
			t.Run(name, func(t *testing.T) {
				local := appParams()
				if kind == "connection" || kind == "both" || kind == "reset" {
					local.InitialMaxData = 4
				}
				if kind == "stream" || kind == "both" {
					local.InitialMaxStreamDataBR = 4
				}
				local.InitialMaxStreamsBidi = 1
				var h testHandler
				f := appFlight(t, zqic.ServerRole, local, appParams(), &h)
				at := time.Unix(20, 0)
				first, next := appStream(0, 0, "abcd", false), appStream(0, 4, "e", false)
				want := "abcde"
				code := zqic.FlowControlError
				var reset uint64
				if kind == "reset" {
					reset, want = 9, "abcd"
					next = appResetCode(0, 5, reset)
				}
				if kind == "stream-count" {
					first = []byte{byte(zqic.FrameStreamsBlockedBidi), 1}
					next = appStream(4, 0, "e", false)
					want, code = "e", zqic.StreamLimitError
				}
				if err := f.Receive(0, first, at); err != nil {
					t.Fatal(err)
				}
				var buf [1200]byte
				p, w := appPrepare(t, f, buf[:], at)
				a := appPublish(t, p, at)
				before := string(h.streamData)
				b := append([]byte{byte(zqic.FrameDatagramLen), 1, 'a'}, next...)
				b = append(b, byte(zqic.FrameDatagramLen), 1, 'b')
				if err := f.Receive(1, b, at.Add(time.Millisecond)); err != nil {
					t.Fatal(err)
				}
				clear(b)
				if string(h.streamData) != before || string(h.datagramData) != "a" || h.resetCode != 0 || f.State() != zqic.ConnEstablished {
					t.Fatal("dependent input escaped", h, f.State())
				}
				if err := f.Receive(2, []byte{byte(zqic.FrameDatagramLen), 1, 'x'}, at); err != nil {
					t.Fatal(err)
				}
				if _, ok := f.NextDeadline(at); ok {
					t.Fatal("timer during saved input")
				}
				if sent {
					appSent(t, a, len(w))
					if string(h.streamData) != want || string(h.datagramData) != "ab" || h.resetCode != reset || f.BytesInFlight() != len(w) {
						t.Fatal(h, f.BytesInFlight(), len(w))
					}
				} else {
					_, err := a.Release(zqic.DatagramUnsent, 0)
					if !errors.Is(err, zqic.TransportCloseError{Code: code}) || f.State() != zqic.ConnClosing ||
						string(h.datagramData) != "a" || string(h.streamData) != before || h.resetCode != 0 {
						t.Fatal(h, err, f.State())
					}
				}
			})
		}
	}
}

func TestApplicationRetryAndAbandon(t *testing.T) {
	var h testHandler
	pms := appParams()
	f := appFlight(t, zqic.ClientRole, pms, pms, nil)
	peer := appFlight(t, zqic.ServerRole, pms, pms, &h)
	st, err := f.OpenUniStream()
	if err != nil {
		t.Fatal(err)
	}
	if !f.SendStream(st.ID, 0, []byte("owed"), true) {
		t.Fatal("send")
	}
	for i := 0; i < 8; i++ {
		if err := f.QueueDatagram([]byte{byte('a' + i)}); err != nil {
			t.Fatal(err)
		}
	}
	var buf, scratch [1200]byte
	at := time.Unix(30, 0)
	p, w := appPrepare(t, f, buf[:], at)
	original := bytes.Clone(w)
	if err := f.QueueDatagram(nil); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	if _, _, err := f.Prepare(buf[:], at); err != iox.ErrWouldBlock || !bytes.Equal(original, w) {
		t.Fatal("refusal changed seal", err)
	}
	a := appPublish(t, p, at)
	r, err := a.Release(zqic.DatagramUnsent, 0)
	if err != nil || !r.Eligible() || p.Eligible() || !bytes.Equal(w, original) {
		t.Fatal("immutable retry", err)
	}
	if err = r.Abandon(); err != nil {
		t.Fatal(err)
	}
	p, w = appPrepare(t, f, buf[:], at)
	if bytes.Equal(w, original) || st.SendState == zqic.StreamSendDataSent {
		t.Fatal("reused number or FIN")
	}
	a = appPublish(t, p, at)
	appSent(t, a, len(w))
	if _, err = a.Release(zqic.DatagramSent, len(w)); err != zqic.ErrInvalidTransition {
		t.Fatal("stale release", err)
	}
	if f.BytesInFlight() != len(w) || st.SendState != zqic.StreamSendDataSent {
		t.Fatal("charge or FIN")
	}
	if err = peer.OpenPacket(scratch[:], w, 1, at); err != nil {
		t.Fatal(err)
	}
	if string(h.streamData) != "owed" || !h.streamFin || string(h.datagramData) != "abcdefgh" {
		t.Fatal(h)
	}
	if err = f.QueueDatagram([]byte("new")); err != nil {
		t.Fatal(err)
	}
	if err = f.Receive(1, handshakeACK(0, 1), at); !errors.Is(err, zqic.TransportCloseError{Code: zqic.ProtocolViolation}) {
		t.Fatal("ACK of abandoned number", err)
	}
}

func TestApplicationConfirmedZeroAndAmbiguous(t *testing.T) {
	for _, outcome := range []zqic.DatagramOutcome{zqic.DatagramUnsent, zqic.DatagramSent, zqic.DatagramIndeterminate} {
		pms := appParams()
		f := appFlight(t, zqic.ClientRole, pms, pms, nil)
		if err := f.QueueDatagram([]byte("update")); err != nil {
			t.Fatal(err)
		}
		var b [1200]byte
		at := time.Unix(40, 0)
		p, w := appPrepare(t, f, b[:], at)
		a := appPublish(t, p, at)
		if err := f.Receive(0, handshakeACK(0, 0), at); err != nil {
			t.Fatal(err)
		}
		n := 0
		want := zqic.ProtocolViolation
		if outcome != zqic.DatagramUnsent {
			n = len(w) - 1
			want = zqic.InternalError
		}
		retry, err := a.Release(outcome, n)
		if !errors.Is(err, zqic.TransportCloseError{Code: want}) || retry.Eligible() || f.BytesInFlight() != 0 {
			t.Fatal("contradiction or ambiguous result", outcome, err)
		}
	}
}

func TestApplicationHandshakeHandoff(t *testing.T) {
	client, _ := handshakePeers(t, 128)
	h := client.f
	at := time.Unix(200, 0)
	var hbuf, abuf [1200]byte
	writeHandshake(t, h, zqic.PNSpaceInitial, "opening")
	hp, initial := prepareHandshake(t, h, hbuf[:], at)
	ha := appPublish(t, hp, at)
	cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil)
	cfg.Handshake = h
	if _, err := zqic.NewApplicationFlight(cfg); err != zqic.ErrInvalidTransition {
		t.Fatal("different destination", err)
	}
	cfg.PeerCID, _ = zqic.NewConnID([]byte("server01"))
	for _, tc := range []struct {
		local, peer string
		want        error
	}{
		{"longer than twenty bytes", "server01", zqic.ErrCIDLength},
		{"client02", "server01", zqic.ErrTransportParam},
		{"client01", "server02", zqic.ErrTransportParam},
	} {
		cfg.Local.InitialSourceCID, cfg.Peer.InitialSourceCID = []byte(tc.local), []byte(tc.peer)
		if f, err := zqic.NewApplicationFlight(cfg); err != tc.want || f != nil {
			t.Fatal("inconsistent source IDs", tc.local, tc.peer, err)
		}
	}
	cfg.Local.InitialSourceCID, cfg.Peer.InitialSourceCID = []byte("client01"), []byte("server01")
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := zqic.NewApplicationFlight(cfg); err == nil {
		t.Fatal("accepted a second owner")
	}
	if err := f.InitiateKeyUpdate(at); err != iox.ErrWouldBlock {
		t.Fatal("update before confirmation", err)
	}
	if err := f.QueueDatagram([]byte("first")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.Prepare(abuf[:], at); err != iox.ErrWouldBlock {
		t.Fatal("application reused a published handshake reservation", err)
	}
	appSent(t, ha, len(initial))
	if f.BytesInFlight() != len(initial) {
		t.Fatal("opening charge", f.BytesInFlight())
	}
	writeHandshake(t, h, zqic.PNSpaceHandshake, "finished")
	p, w := appPrepare(t, f, abuf[:], at)
	if _, _, err := h.Prepare(hbuf[:], at); err != iox.ErrWouldBlock {
		t.Fatal("handshake used a reserved application slot", err)
	}
	a := appPublish(t, p, at)
	appSent(t, a, len(w))
	if h.BytesInFlight() != len(initial)+len(w) {
		t.Fatal("shared window", h.BytesInFlight())
	}
	if err := h.Receive(zqic.PNSpaceInitial, 0, handshakeACK(0, 0), at.Add(10*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	hp, hs := prepareHandshake(t, h, hbuf[:], at.Add(11*time.Millisecond))
	ha = appPublish(t, hp, at.Add(11*time.Millisecond))
	// A confirmation overtakes the host result for the client's Finished.
	if err := f.Receive(0, []byte{byte(zqic.FrameHandshakeDone)}, at.Add(12*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := h.WriteCrypto(zqic.PNSpaceHandshake, nil); err != zqic.ErrInvalidTransition {
		t.Fatal("confirmed handshake keys still live", err)
	}
	appSent(t, ha, len(hs))
	if h.BytesInFlight() != len(w) || f.BytesInFlight() != len(w) {
		t.Fatal("late handshake result revived charge", h.BytesInFlight(), f.BytesInFlight())
	}
	// The opening's 10 ms RTT sample gives a 30 ms base PTO plus 25 ms
	// application ACK delay. Drain the immediate confirmation ACK first.
	p, ack := appPrepare(t, f, abuf[:], at.Add(40*time.Millisecond))
	appSent(t, appPublish(t, p, at.Add(40*time.Millisecond)), len(ack))
	if next, ok := f.NextDeadline(at.Add(40 * time.Millisecond)); !ok || next != at.Add(55*time.Millisecond) {
		t.Fatal("opening RTT was lost", next, ok)
	}
}

func TestApplicationTerminalStreamGrants(t *testing.T) {
	cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil)
	cfg.OnReadable = func(zqic.StreamReader) {}
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
	now := time.Unix(149, 0)
	var wire [1200]byte
	send := func(bidi, uni uint64) int64 {
		t.Helper()
		p, data := appPrepare(t, f, wire[:], now)
		pn, frames := stopFrames(t, keys, data, now)
		var gotBidi, gotUni uint64
		for _, fr := range frames {
			switch fr.Type {
			case zqic.FrameMaxStreamsBidi:
				gotBidi = fr.StreamID
			case zqic.FrameMaxStreamsUni:
				gotUni = fr.StreamID
			}
		}
		if gotBidi != bidi || gotUni != uni {
			t.Fatalf("MAX_STREAMS (%d,%d), want (%d,%d)", gotBidi, gotUni, bidi, uni)
		}
		appSent(t, appPublish(t, p, now), len(data))
		return pn
	}

	// The first two requests differ only in when their last byte is read.
	in := zqic.NewPacketBuilder(wire[:], len(wire))
	in.WriteStream(1, 0, []byte("a"), true)
	in.WriteStream(5, 0, []byte("b"), true)
	in.WriteStream(9, 0, nil, true)
	in.WriteStream(3, 0, nil, true)
	in.WriteStream(7, 0, []byte("c"), true)
	if err := f.Receive(0, in.Bytes(), now); err != nil {
		t.Fatal(err)
	}
	a, _ := f.StreamReader(1)
	b, _ := f.StreamReader(5)
	if a.Consume(1) != nil || f.StopRead(7, 0) != nil {
		t.Fatal("settling reads")
	}
	w, err := f.StreamWriter(1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("reply")); err != nil || w.CloseWrite() != nil {
		t.Fatal("writing response", err)
	}
	// Two copies of FIN in the same ACK batch still return exactly one slot.
	if !f.SendStream(5, 0, nil, true) || !f.SendStream(9, 0, nil, true) || !f.SendStream(9, 0, nil, true) {
		t.Fatal("response FIN")
	}
	pn := send(0, 6)
	now = now.Add(10 * time.Millisecond)
	if err := f.Receive(1, appSingleACK(wire[:], pn), now); err != nil {
		t.Fatal(err)
	}
	if _, err := f.StreamReader(1); err != nil {
		t.Fatal("retired before output", err)
	}
	send(6, 0)
	if _, err := f.StreamReader(1); err != zqic.ErrInvalidTransition {
		t.Fatal("terminal stream still active", err)
	}
	if err := b.Consume(1); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Millisecond) // allow the previous grant's pacing interval
	send(7, 0)
}

func TestApplicationBlockedBytesAcrossGrant(t *testing.T) {
	for _, report := range [][]byte{
		{byte(zqic.FrameDataBlocked), 0},
		{byte(zqic.FrameStreamDataBlocked), 0, 0},
	} {
		for _, sent := range []bool{false, true} {
			local := appParams()
			local.InitialMaxData, local.InitialMaxStreamDataBL = 0, 0
			h := new(testHandler)
			f := appFlight(t, zqic.ClientRole, local, appParams(), h)
			st, err := f.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			if err := f.RaiseReceiveWindow(2); err != nil {
				t.Fatal(err)
			}
			if err := f.RaiseStreamReceiveWindow(st.ID, 2); err != nil {
				t.Fatal(err)
			}
			now := time.Unix(150, 0)
			var buf [1200]byte
			p, w := appPrepare(t, f, buf[:], now)
			a := appPublish(t, p, now)
			// The report depends on the pending grant. The trailing
			// datagram makes the exact point of suspension observable.
			input := append(bytes.Clone(report), byte(zqic.FrameDatagram), 'x')
			if err := f.Receive(0, input, now); err != nil || len(h.datagramData) != 0 {
				t.Fatal("early report", report, err, h.datagramData)
			}
			clear(input)
			if sent {
				appSent(t, a, len(w))
			} else if retry, err := a.Release(zqic.DatagramUnsent, 0); err != nil || retry.Abandon() != nil {
				t.Fatal("unsent grant", err)
			}
			if string(h.datagramData) != "x" || f.State() != zqic.ConnEstablished {
				t.Fatal("resumed report", report, sent, h.datagramData, f.State())
			}
		}
	}
}

func TestApplicationBlockedReportAcrossGrant(t *testing.T) {
	for _, sent := range []bool{false, true} {
		local := appParams()
		local.InitialMaxStreamsBidi = 1
		f := appFlight(t, zqic.ServerRole, local, appParams(), nil)
		peerKeys := appConfig(t, zqic.ClientRole, appParams(), local, nil).Keys
		now := time.Unix(150, 0)
		report := []byte{byte(zqic.FrameStreamsBlockedBidi), 1}
		if err := f.Receive(0, report, now); err != nil {
			t.Fatal(err)
		}
		var b, scratch [1200]byte
		p, w := appPrepare(t, f, b[:], now)
		a := appPublish(t, p, now)
		report[1] = 17
		if err := f.Receive(1, report, now); err != nil {
			t.Fatal(err)
		}
		if sent {
			appSent(t, a, len(w))
		} else {
			retry, err := a.Release(zqic.DatagramUnsent, 0)
			if err != nil || retry.Abandon() != nil {
				t.Fatal("zero", err)
			}
		}
		p, w = appPrepare(t, f, b[:], now)
		body, _, err := peerKeys.OpenTo(scratch[:], w, 1, now, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		want := uint64(17)
		if sent {
			want = 33
		}
		found := false
		for len(body) > 0 {
			fr, n, err := zqic.ParseFrame(body)
			if err != nil {
				t.Fatal(err)
			}
			if fr.Type == zqic.FrameMaxStreamsBidi {
				found = fr.StreamID == want
			}
			body = body[n:]
		}
		if !found || p.Abandon() != nil {
			t.Fatal("subsequent limit", want)
		}
	}
}

func TestApplicationCloseRetiresOnce(t *testing.T) {
	pms := appParams()
	f := appFlight(t, zqic.ServerRole, pms, pms, nil)
	now := time.Unix(300, 0)
	var b [1200]byte
	p, w := appPrepare(t, f, b[:], now)
	appSent(t, appPublish(t, p, now), len(w))
	if err := f.QueueDatagram(nil); err != nil {
		t.Fatal(err)
	}
	p, w = appPrepare(t, f, b[:], now)
	a := appPublish(t, p, now)
	if err := f.Close(7, []byte("done"), now); err != nil || f.BytesInFlight() != 0 {
		t.Fatal("retire", err, f.BytesInFlight())
	}
	due, ok := f.NextDeadline(now)
	if !ok || !due.After(now) {
		t.Fatal(due, ok)
	}
	if err := f.Receive(0, []byte{byte(zqic.FrameApplicationClose), 9, 0}, now.Add(time.Millisecond)); err != nil || f.State() != zqic.ConnDraining {
		t.Fatal("drain", err, f.State())
	}
	if next, _ := f.NextDeadline(now); next != due {
		t.Fatal("drain extended closing", next, due)
	}
	f.Service(due.Add(-time.Nanosecond))
	if f.State() != zqic.ConnDraining {
		t.Fatal("early retirement")
	}
	f.Service(due)
	appSent(t, a, len(w))
	if _, ok := f.NextDeadline(due); ok || f.State() != zqic.ConnClosed || f.BytesInFlight() != 0 {
		t.Fatal("late host target revived connection")
	}
	// A decodable invalid ACK followed by the peer's close still enters draining.
	f = appFlight(t, zqic.ClientRole, pms, pms, nil)
	bad := append(handshakeACK(0, 0), byte(zqic.FrameApplicationClose), 0, 0)
	if err := f.Receive(0, bad, now); !errors.Is(err, zqic.TransportCloseError{Code: zqic.ProtocolViolation}) || f.State() != zqic.ConnDraining {
		t.Fatal("peer close after invalid ACK", err, f.State())
	}
}

func appSingleACK(buf []byte, pn int64) []byte {
	b := append(buf[:0], byte(zqic.FrameACK))
	b = zqic.AppendVarint(b, uint64(pn))
	return append(b, 0, 0, 0)
}

func fillApplicationReceipts(t *testing.T, f *zqic.ApplicationFlight, buf []byte, now time.Time) int {
	t.Helper()
	total := 0
	for range 256 {
		if err := f.QueueDatagram(nil); err != nil {
			t.Fatal(err)
		}
		p, w := appPrepare(t, f, buf, now)
		appSent(t, appPublish(t, p, now), len(w))
		total += len(w)
	}
	return total
}

func TestApplicationProbePayload(t *testing.T) {
	for _, mode := range []string{"fresh", "ACK", "stream order"} {
		t.Run(mode, func(t *testing.T) {
			f := appFlight(t, zqic.ServerRole, appParams(), appParams(), nil)
			keys := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
			now := time.Unix(400, 0)
			var wire, scratch [1200]byte
			original := func(data string) uint64 {
				t.Helper()
				st, err := f.OpenUniStream()
				if err != nil || !f.SendStream(st.ID, 0, []byte(data), true) {
					t.Fatal("original stream", err)
				}
				numberedWriterPacket(t, f, keys, len(wire), now)
				return uint64(st.ID)
			}
			timeout := func() {
				t.Helper()
				due, ok := f.NextDeadline(now)
				if !ok || !due.After(now) {
					t.Fatal("missing probe deadline", due)
				}
				now = due
			}
			send := func(limit int) zqic.Frame {
				t.Helper()
				p, packet := appPrepare(t, f, wire[:limit], now)
				body, _, err := keys.OpenTo(scratch[:], packet, 1, now, time.Second)
				if err != nil {
					t.Fatal(err)
				}
				frames := decodedFrames(t, body)
				if len(frames) != 1 {
					t.Fatalf("expected one frame, payload %x", body)
				}
				appSent(t, appPublish(t, p, now), len(packet))
				return frames[0]
			}
			const overhead = 21 // short header and authentication tag
			switch mode {
			case "fresh":
				original("first")
				timeout()
				if err := f.QueueDatagram([]byte("new")); err != nil {
					t.Fatal(err)
				}
				if fr := send(overhead + 1 + len("new")); fr.Type != zqic.FrameDatagram || string(fr.Data) != "new" {
					t.Fatal("probe displaced new data", fr.Type, string(fr.Data))
				}
			case "ACK":
				numberedWriterPacket(t, f, keys, len(wire), now) // HANDSHAKE_DONE
				timeout()
				for pn := range int64(2) {
					if err := f.Receive(pn, []byte{byte(zqic.FramePing)}, now); err != nil {
						t.Fatal(err)
					}
				}
				// The ACK alone would fill the probe.
				if send(overhead+5).Type != zqic.FramePing || send(overhead+5).Type != zqic.FrameACK {
					t.Fatal("expected an eliciting probe followed by the deferred ACK")
				}
			case "stream order":
				first, second := original("first"), original("")
				for _, want := range []writerFrame{{first, 0, "first", true}, {second, 0, "", true}} {
					timeout()
					_, got := numberedWriterPacket(t, f, keys, len(wire), now)
					if len(got) != 1 || got[0] != want {
						t.Fatalf("probe carried %v, want %v", got, want)
					}
				}
			}
		})
	}
}

func TestApplicationProbeWithFullHistory(t *testing.T) {
	f := appFlight(t, zqic.ServerRole, appParams(), appParams(), nil)
	now := time.Unix(400, 0)
	var b [1200]byte
	total := fillApplicationReceipts(t, f, b[:], now)
	due, ok := f.NextDeadline(now)
	if !ok {
		t.Fatal("missing PTO")
	}
	f.Service(due)
	if f.BytesInFlight() != total {
		t.Fatal("PTO declared loss")
	}
	p, w := appPrepare(t, f, b[:], due)
	appSent(t, appPublish(t, p, due), len(w))
	if f.BytesInFlight() != total+len(w) {
		t.Fatal("probe lost a charge")
	}
	var ack [16]byte
	if err := f.Receive(0, appSingleACK(ack[:], 256), due.Add(time.Millisecond)); err != nil || f.BytesInFlight() != 0 {
		t.Fatal("probe feedback", err, f.BytesInFlight())
	}
}

func TestApplicationOldACKReopensFullHistory(t *testing.T) {
	f := appFlight(t, zqic.ServerRole, appParams(), appParams(), nil)
	keys := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
	now := time.Unix(400, 0)
	var b, scratch [1200]byte
	fillApplicationReceipts(t, f, b[:], now)
	due, ok := f.NextDeadline(now)
	if !ok {
		t.Fatal("missing probe deadline")
	}
	f.Service(due)
	p, w := appPrepare(t, f, b[:], due)
	probeBytes := len(w)
	appSent(t, appPublish(t, p, due), probeBytes)
	if err := f.QueueDatagram([]byte("resume")); err != nil {
		t.Fatal(err)
	}

	at := due.Add(time.Millisecond)
	var ack [16]byte
	if err := f.Receive(0, appSingleACK(ack[:], 0), at); err != nil {
		t.Fatal(err)
	}
	if p, n, err := f.Prepare(b[:], at); err != iox.ErrWouldBlock || p.Eligible() || n != 0 {
		t.Fatalf("256 receipts still live: eligible=%t bytes=%d error=%v", p.Eligible(), n, err)
	}
	if err := f.Receive(1, appSingleACK(ack[:], 1), at); err != nil {
		t.Fatal(err)
	}
	p, w = appPrepare(t, f, b[:], at)
	body, pn, err := keys.OpenTo(scratch[:], w, 1, at, time.Second)
	if err != nil || pn != 257 {
		t.Fatal("opening resumed packet", pn, err)
	}
	frame, _, err := zqic.ParseFrame(body)
	if err != nil || frame.Type != zqic.FrameDatagramLen || string(frame.Data) != "resume" {
		t.Fatal("resumed DATAGRAM", frame.Type, frame.Data, err)
	}
	a := appPublish(t, p, at)
	old := peerACKBytes(zqic.FrameACK, 0, []zqic.ResolvedRange{{Smallest: 0, Largest: 255}})
	if err := f.Receive(2, old, at); err != nil || f.BytesInFlight() != probeBytes {
		t.Fatal("older packet settlement", f.BytesInFlight(), probeBytes, err)
	}
	if err := f.Receive(3, appSingleACK(ack[:], 257), at); err != nil {
		t.Fatal(err)
	}
	appSent(t, a, len(w))
	if f.BytesInFlight() != probeBytes {
		t.Fatal("early ACK of resumed packet changed probe charge", f.BytesInFlight(), probeBytes)
	}
	if err := f.Receive(4, appSingleACK(ack[:], 256), at); err != nil || f.BytesInFlight() != 0 {
		t.Fatal("last probe settlement", f.BytesInFlight(), err)
	}
}

func TestApplicationProbeEligibilityAfterFeedback(t *testing.T) {
	for _, host := range []string{"prepared", "confirmed unsent", "full send"} {
		t.Run(host, func(t *testing.T) {
			f := appFlight(t, zqic.ServerRole, appParams(), appParams(), nil)
			now := time.Unix(400, 0)
			var wire [1200]byte
			fillApplicationReceipts(t, f, wire[:], now)
			nextProbe := func() (zqic.PreparedDatagram, int) {
				t.Helper()
				at, ok := f.NextDeadline(now)
				if !ok || !at.After(now) {
					t.Fatal("missing next probe deadline", at)
				}
				now = at
				p, w := appPrepare(t, f, wire[:], now)
				return p, len(w)
			}
			p, n := nextProbe()
			appSent(t, appPublish(t, p, now), n)
			p, n = nextProbe()
			var a zqic.DatagramAttempt
			if host != "prepared" {
				a = appPublish(t, p, now)
			}
			var ack [16]byte
			if err := f.Receive(0, appSingleACK(ack[:], 0), now); err != nil {
				t.Fatal(err)
			}
			if host != "full send" {
				if host == "confirmed unsent" {
					var err error
					p, err = a.Release(zqic.DatagramUnsent, 0)
					if err != nil {
						t.Fatal(err)
					}
				}
				if p.EligibleAt(now) {
					t.Fatal("obsolete probe admitted with 256 live receipts")
				}
				next, ok := f.NextDeadline(now)
				if !ok || !next.After(now) {
					t.Fatal("missing later probe deadline", next)
				}
				now = next
				if p.EligibleAt(now) {
					t.Fatal("a later timeout authorized the earlier probe")
				}
				if err := f.Receive(1, appSingleACK(ack[:], 1), now); err != nil {
					t.Fatal(err)
				}
				if !p.EligibleAt(now) {
					t.Fatal("same packet refused with 255 live receipts")
				}
				a = appPublish(t, p, now)
			}
			before := f.BytesInFlight()
			appSent(t, a, n)
			if got := f.BytesInFlight(); got != before+n {
				t.Fatalf("released probe charged %d bytes, want %d", got-before, n)
			}
			all := peerACKBytes(zqic.FrameACK, 0, []zqic.ResolvedRange{{Smallest: 0, Largest: 257}})
			if err := f.Receive(2, all, now); err != nil || f.BytesInFlight() != 0 {
				t.Fatal("settling every sent packet", f.BytesInFlight(), err)
			}
		})
	}
}

func TestApplicationProvisionedAllocations(t *testing.T) {
	peer := appParams()
	peer.InitialMaxStreamDataUni = 1024
	f := appFlight(t, zqic.ClientRole, appParams(), peer, nil)
	st, err := f.OpenUniStream()
	if err != nil {
		t.Fatal(err)
	}
	var b [1200]byte
	var ack [16]byte
	now := time.Unix(500, 0)
	var pn int64
	allocs := testing.AllocsPerRun(100, func() {
		if !f.SendStream(st.ID, uint64(pn), []byte("s"), false) {
			t.Fatal("stream admission")
		}
		if err := f.QueueDatagram([]byte("x")); err != nil {
			t.Fatal(err)
		}
		p, n, err := f.Prepare(b[:], now)
		if err != nil || !p.Eligible() {
			t.Fatal(err)
		}
		a, err := p.Published(now)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Receive(pn, appSingleACK(ack[:], pn), now); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Release(zqic.DatagramSent, n); err != nil {
			t.Fatal(err)
		}
		pn++
		now = now.Add(time.Microsecond)
	})
	if allocs != 0 {
		t.Fatalf("STREAM, DATAGRAM, early ACK and full host result: %g allocs", allocs)
	}
}

func TestApplicationLossReopensOnlyReliableInformation(t *testing.T) {
	cfg := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil)
	// Verify the actual packet payloads using the opposite direction's keys.
	keys := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	st, err := f.OpenUniStream()
	if err != nil || !f.SendStream(st.ID, 0, []byte("last"), true) {
		t.Fatal(err)
	}
	now := time.Unix(700, 0)
	var b, scratch [1200]byte
	for pn := range 4 {
		if err := f.QueueDatagram([]byte{byte(pn)}); err != nil {
			t.Fatal(err)
		}
		p, w := appPrepare(t, f, b[:], now)
		appSent(t, appPublish(t, p, now), len(w))
	}
	if err := f.Receive(0, handshakeACK(3, 3), now.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	p, w := appPrepare(t, f, b[:], now.Add(time.Millisecond))
	body, pn, err := keys.OpenTo(scratch[:], w, 1, now, time.Second)
	if err != nil || pn != 4 {
		t.Fatal("retry", pn, err)
	}
	var stream, confirmed bool
	for len(body) != 0 {
		fr, n, err := zqic.ParseFrame(body)
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case fr.Type.IsStream():
			stream = fr.Fin && string(fr.Data) == "last"
		case fr.Type == zqic.FrameHandshakeDone:
			confirmed = true
		case fr.Type == zqic.FrameDatagram || fr.Type == zqic.FrameDatagramLen:
			t.Fatal("DATAGRAM retried after network loss")
		}
		body = body[n:]
	}
	if !stream || !confirmed {
		t.Fatal("missing reliable output", stream, confirmed)
	}
	a := appPublish(t, p, now)
	if err := f.Receive(1, handshakeACK(0, 0), now); err != nil || st.SendState != zqic.StreamSendDataRecvd {
		t.Fatal("original carrier failed to settle FIN", err, st.SendState)
	}
	before := f.BytesInFlight()
	appSent(t, a, len(w))
	if f.BytesInFlight() != before+len(w) || st.SendState != zqic.StreamSendDataRecvd {
		t.Fatal("replacement charge or FIN", before, f.BytesInFlight(), st.SendState)
	}
}

func TestApplicationRepeatedStreamBeforeSubmission(t *testing.T) {
	for _, phase := range []string{"queued", "prepared", "unrelated"} {
		t.Run(phase, func(t *testing.T) {
			f := appFlight(t, zqic.ClientRole, appParams(), appParams(), nil)
			st, err := f.OpenStream()
			if err != nil || !f.SendStream(st.ID, 0, []byte("last"), true) {
				t.Fatal("first FIN", err)
			}
			now := time.Unix(701, 0)
			keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
			original, _ := numberedWriterPacket(t, f, keys, 1200, now)
			if phase != "unrelated" && !f.SendStream(st.ID, 0, []byte("last"), true) {
				t.Fatal("repeat FIN while awaiting its ACK")
			}
			other, err := f.OpenUniStream()
			if err != nil || !f.SendStream(other.ID, 0, []byte("keep"), true) {
				t.Fatal("sibling", err)
			}
			var wire [1200]byte
			var p zqic.PreparedDatagram
			var data []byte
			if phase != "queued" {
				p, data = appPrepare(t, f, wire[:], now)
			}
			var ack [16]byte
			if err := f.Receive(0, appSingleACK(ack[:], original), now); err != nil ||
				st.SendState != zqic.StreamSendDataRecvd || st.IsTerminal() {
				t.Fatal("send half completion", err, st.SendState)
			}
			if phase == "prepared" && (p.Eligible() || p.Abandon() != nil) {
				t.Fatal("repeated FIN remained eligible")
			}
			if phase == "unrelated" {
				if !p.Eligible() {
					t.Fatal("unrelated ACK revoked sibling")
				}
			} else {
				p, data = appPrepare(t, f, wire[:], now)
			}
			_, frames := stopFrames(t, keys, data, now)
			if len(frames) != 1 || !frames[0].Type.IsStream() || frames[0].StreamID != uint64(other.ID) ||
				string(frames[0].Data) != "keep" || !frames[0].Fin {
				t.Fatal("expected only the sibling", frames)
			}
			appSent(t, appPublish(t, p, now), len(data))
		})
	}
}

func TestApplicationKeyChangeAndExactRetry(t *testing.T) {
	f := appFlight(t, zqic.ServerRole, appParams(), appParams(), nil)
	keys := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
	now := time.Unix(800, 0)
	var b, scratch [1200]byte
	p, _ := appPrepare(t, f, b[:], now)
	if err := f.InitiateKeyUpdate(now); err != nil || p.Eligible() || p.Abandon() != nil {
		t.Fatal("obsolete prepared keys", err)
	}
	p, w := appPrepare(t, f, b[:], now)
	a := appPublish(t, p, now)
	retry, err := a.Release(zqic.DatagramUnsent, 0)
	if err != nil || !retry.Eligible() || p.Eligible() {
		t.Fatal("original ciphertext", err)
	}
	a = appPublish(t, retry, now.Add(time.Second))
	body, pn, err := keys.OpenTo(scratch[:], w, 1, now.Add(time.Second), time.Second)
	if err != nil || pn != 1 || !bytes.Equal(body, []byte{byte(zqic.FrameHandshakeDone)}) {
		t.Fatal(pn, err, body)
	}
	appSent(t, a, len(w))
	if err := f.Receive(0, handshakeACK(1, 1), now.Add(time.Second+time.Millisecond)); err != nil || f.BytesInFlight() != 0 {
		t.Fatal("retry release", err, f.BytesInFlight())
	}
}

func TestApplicationPathResponsePadding(t *testing.T) {
	pms := appParams()
	pms.MaxDatagramFrameSize = 2 // "x" fits only without the Length field
	f := appFlight(t, zqic.ClientRole, appParams(), pms, nil)
	keys := appConfig(t, zqic.ServerRole, pms, appParams(), nil).Keys
	now := time.Unix(900, 0)
	token := []byte("12345678")
	if err := f.Receive(0, append([]byte{byte(zqic.FramePathChallenge)}, token...), now); err != nil {
		t.Fatal(err)
	}
	var b, scratch [1200]byte
	p, w := appPrepare(t, f, b[:200], now)
	body, _, err := keys.OpenTo(scratch[:], w, 1, now, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ack, n, err := zqic.ParseFrame(body)
	if err != nil || n != len(body) || ack.Type != zqic.FrameACK || ack.LargestAcked != 0 {
		t.Fatal("short buffer should carry only the challenge ACK", ack.Type, n, err)
	}
	appSent(t, appPublish(t, p, now), len(w))
	if err := f.QueueDatagram([]byte("x")); err != nil {
		t.Fatal(err)
	}
	p, w = appPrepare(t, f, b[:], now)
	body, _, err = keys.OpenTo(scratch[:], w, 1, now, time.Second)
	if err != nil || len(w) != 1200 {
		t.Fatal(err, len(w))
	}
	var response, message bool
	for len(body) != 0 {
		fr, n, err := zqic.ParseFrame(body)
		if err != nil {
			t.Fatal(err)
		}
		switch fr.Type {
		case zqic.FramePathResponse:
			response = bytes.Equal(fr.Data, token)
		case zqic.FrameDatagram:
			message = string(fr.Data) == "x"
		}
		body = body[n:]
	}
	appSent(t, appPublish(t, p, now), len(w))
	if !response || !message || f.BytesInFlight() != 1200 {
		t.Fatal("padded datagram", response, message, f.BytesInFlight())
	}
}

func TestApplicationPeerCIDRetiresReservedDestination(t *testing.T) {
	cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil)
	cfg.PeerCID, _ = zqic.NewConnID([]byte{1})
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1000, 0)
	maxData, _ := f.MaxDatagramPayload()
	if err := f.QueueDatagram(make([]byte, maxData)); err != nil {
		t.Fatal(err)
	}
	var b [1200]byte
	p, _ := appPrepare(t, f, b[:], now)
	newID, _ := zqic.NewConnID([]byte("longer-id"))
	newFrame := func(seq, retire byte, id zqic.ConnID) []byte {
		out := append([]byte{byte(zqic.FrameNewConnectionID), seq, retire, byte(id.Len())}, id.Bytes()...)
		return append(out, make([]byte, 16)...)
	}
	if err := f.SetPeerCID(newID); err != zqic.ErrInvalidTransition {
		t.Fatal("unissued CID", err)
	}
	if err := f.Receive(0, newFrame(1, 1, newID), now); err != nil || p.Eligible() {
		t.Fatal("retired destination still eligible", err)
	}
	if err := p.Abandon(); err != nil || f.SetPeerCID(cfg.PeerCID) != zqic.ErrInvalidTransition {
		t.Fatal("retired CID", err)
	}
	n, _ := f.MaxDatagramPayload()
	if n != maxData-newID.Len()+1 {
		t.Fatal("new payload budget", n)
	}
	for range 8 {
		if err := f.QueueDatagram([]byte("a")); err != nil {
			t.Fatal("obsolete large message occupied a slot", err)
		}
	}
	p, w := appPrepare(t, f, b[:], now)
	header, _, err := zqic.ParseProtectedPacket(w, newID.Len())
	if err != nil || !bytes.Equal(header.DCID, newID.Bytes()) || p.Abandon() != nil {
		t.Fatal("wire destination", header.DCID, err)
	}
	// The handshake ID counts toward a local active_connection_id_limit of 2.
	cfg = appConfig(t, zqic.ClientRole, appParams(), appParams(), nil)
	cfg.PeerCID, _ = zqic.NewConnID([]byte{1})
	f, err = zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Receive(0, newFrame(1, 0, newID), now); err != nil {
		t.Fatal(err)
	}
	third, _ := zqic.NewConnID([]byte("third"))
	if err := f.Receive(1, newFrame(2, 0, third), now); !errors.Is(err, zqic.TransportCloseError{Code: zqic.ConnectionIDLimitError}) {
		t.Fatal("missing initial CID in limit", err)
	}
}

func TestApplicationPostHandshakeCrypto(t *testing.T) {
	server := appFlight(t, zqic.ServerRole, appParams(), appParams(), nil)
	client := appFlight(t, zqic.ClientRole, appParams(), appParams(), nil)
	data := bytes.Repeat([]byte("ticket"), 700)
	original := bytes.Clone(data)
	n, err := server.WriteCrypto(data)
	if err != iox.ErrWouldBlock || n == 0 || n >= len(data) {
		t.Fatal("expected bounded prefix", n, err)
	}
	if tail, err := server.WriteCrypto(data[n:]); err != nil || tail != len(data)-n {
		t.Fatal("TLS suffix", tail, err)
	}
	clear(data)
	now := time.Unix(1100, 0)
	var b, scratch [1200]byte
	var got []byte
	for len(got) < len(original) {
		p, w := appPrepare(t, server, b[:], now)
		appSent(t, appPublish(t, p, now), len(w))
		if err := client.OpenPacket(scratch[:], w, 1, now); err != nil {
			t.Fatal(err)
		}
		got = append(got, client.ReadCrypto()...)
	}
	if !bytes.Equal(got, original) || len(client.ReadCrypto()) != 0 {
		t.Fatal("post-handshake CRYPTO offset or lifetime")
	}
}

func TestApplicationPreviousKeyDeadlineWhileInputHeld(t *testing.T) {
	server := appFlight(t, zqic.ServerRole, appParams(), appParams(), nil)
	client := appFlight(t, zqic.ClientRole, appParams(), appParams(), nil)
	now := time.Unix(1200, 0)
	if err := server.InitiateKeyUpdate(now); err != nil {
		t.Fatal(err)
	}
	var b, scratch [1200]byte
	p, w := appPrepare(t, server, b[:], now)
	appSent(t, appPublish(t, p, now), len(w))
	if err := client.OpenPacket(scratch[:], w, 1, now); err != nil {
		t.Fatal(err)
	}
	at := now.Add(30 * time.Millisecond)
	p, w = appPrepare(t, client, b[:], at)
	appSent(t, appPublish(t, p, at), len(w))
	due, ok := client.NextDeadline(at)
	if !ok || !due.After(at) {
		t.Fatal("missing previous-key deadline", due)
	}
	if err := client.QueueDatagram(nil); err != nil {
		t.Fatal(err)
	}
	p, w = appPrepare(t, client, b[:], at)
	a := appPublish(t, p, at)
	if err := client.Receive(1, handshakeACK(1, 1), at); err != nil {
		t.Fatal(err)
	}
	if next, ok := client.NextDeadline(at); !ok || next != due {
		t.Fatal("saved input masked key retirement", next)
	}
	client.Service(due)
	if _, ok := client.NextDeadline(due); ok {
		t.Fatal("retired key still armed a timer")
	}
	appSent(t, a, len(w))
	if client.BytesInFlight() != 0 {
		t.Fatal("saved ACK did not settle")
	}
}

func TestApplicationLocalCloseWire(t *testing.T) {
	f := appFlight(t, zqic.ServerRole, appParams(), appParams(), nil)
	var h testHandler
	peer := appFlight(t, zqic.ClientRole, appParams(), appParams(), &h)
	now := time.Unix(1300, 0)
	if err := f.Close(42, []byte("finished"), now); err != nil {
		t.Fatal(err)
	}
	var b, scratch [1200]byte
	p, w := appPrepare(t, f, b[:], now)
	a := appPublish(t, p, now)
	p, err := a.Release(zqic.DatagramUnsent, 0)
	if err != nil || !p.Eligible() {
		t.Fatal("unsent close", err)
	}
	appSent(t, appPublish(t, p, now), len(w))
	if err = peer.OpenPacket(scratch[:], w, 1, now); err != nil || peer.State() != zqic.ConnDraining || h.closeCode != 42 {
		t.Fatal("peer close", err, peer.State(), h.closeCode)
	}
	if _, _, err := f.Prepare(b[:], now); err != iox.ErrWouldBlock {
		t.Fatal("close sent twice without new input", err)
	}
	expires, _ := f.NextDeadline(now)
	if _, _, err := f.Prepare(b[:], expires); err != zqic.ErrInvalidTransition || f.State() != zqic.ConnClosed {
		t.Fatal("expired close", err, f.State())
	}
}
