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

func sendCreditPacket(t *testing.T, f *zqic.ApplicationFlight, keys *zqic.ApplicationKeys, at time.Time, want []byte) int64 {
	t.Helper()
	var wire, scratch [1200]byte
	p, data := appPrepare(t, f, wire[:], at)
	body, pn, err := keys.OpenTo(scratch[:], data, 1, at, time.Second)
	if err != nil || !bytes.Equal(body, want) {
		t.Fatalf("packet %d carried %x, %v, want %x", pn, body, err, want)
	}
	appSent(t, appPublish(t, p, at), len(data))
	return pn
}

func TestBlockedWriterFeedback(t *testing.T) {
	peer := appParams()
	peer.InitialMaxData, peer.InitialMaxStreamDataUni = 0, 0
	f := appFlight(t, zqic.ClientRole, appParams(), peer, nil)
	keys := appConfig(t, zqic.ServerRole, peer, appParams(), nil).Keys
	now := time.Unix(5002, 0)
	_, w := openWriter(t, f)
	if n, err := w.Write([]byte("abc")); n != 3 || err != nil {
		t.Fatal(n, err)
	}
	sendCreditPacket(t, f, keys, now, []byte{0x14, 0, 0x15, 2, 0})
	if err := f.Receive(0, []byte{0x10, 1, 0x11, 2, 1}, now); err != nil {
		t.Fatal(err)
	}
	want := []byte{0x0e, 2, 0, 1, 'a', 0x14, 1, 0x15, 2, 1}
	sendCreditPacket(t, f, keys, now, append(want, appSingleACK(nil, 0)...))
	if err := f.Receive(1, []byte{0x11, 2, 3, 0x10, 1}, now); err != nil {
		t.Fatal(err)
	}
	var buf [1200]byte
	if _, _, err := f.Prepare(buf[:], now); !iox.IsWouldBlock(err) {
		t.Fatal("stream grant bypassed connection credit or repeated a report", err)
	}
}

func TestByteCreditSharedDemand(t *testing.T) {
	for _, tc := range []struct {
		name    string
		overlap bool
		sent    bool
	}{
		{"overlap/sent", true, true}, {"gap/sent", false, true},
		{"overlap/unsent", true, false}, {"gap/unsent", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := appParams()
			peer.InitialMaxData = 0
			f := appFlight(t, zqic.ClientRole, appParams(), peer, nil)
			keys := appConfig(t, zqic.ServerRole, peer, appParams(), nil).Keys
			now := time.Unix(5003, 0)
			_, a := openWriter(t, f)
			_, b := openWriter(t, f)
			write := func(w zqic.StreamWriter) {
				if n, err := w.Write([]byte("ab")); n != 2 || err != nil {
					t.Fatal(n, err)
				}
			}
			write(a)
			write(a) // one writer, two admissions
			var buf [1200]byte
			p, wire := appPrepare(t, f, buf[:], now)
			if _, fs := stopFrames(t, keys, wire, now); len(fs) != 1 || fs[0].Type != zqic.FrameDataBlocked {
				t.Fatal("expected one connection report", fs)
			}
			target := appPublish(t, p, now)
			if tc.overlap {
				write(b)
			}
			if err := a.ResetWrite(7); err != nil {
				t.Fatal(err)
			}
			if !tc.overlap {
				write(b)
			}
			if tc.sent {
				appSent(t, target, len(wire))
			} else {
				retry, err := target.Release(zqic.DatagramUnsent, 0)
				if err != nil || retry.Eligible() != tc.overlap || retry.Abandon() != nil {
					t.Fatal("retry after replacement", err)
				}
			}
			// Both orders leave B blocked at zero and A reset at zero.
			// Only uninterrupted demand can still use the first report.
			want := []byte{0x04, 2, 7, 0}
			if !tc.sent || !tc.overlap {
				want = append([]byte{0x14, 0}, want...)
			}
			sendCreditPacket(t, f, keys, now, want)
		})
	}
}

func TestByteCreditCrossedReports(t *testing.T) {
	for _, outcome := range []string{"prepared", "unsent", "sent"} {
		t.Run(outcome, func(t *testing.T) {
			peer := appParams()
			peer.InitialMaxData, peer.InitialMaxStreamDataUni = 0, 0
			f := appFlight(t, zqic.ClientRole, appParams(), peer, nil)
			keys := appConfig(t, zqic.ServerRole, peer, appParams(), nil).Keys
			now := time.Unix(5004, 0)
			admit := func() {
				_, w := openWriter(t, f)
				if n, err := w.Write([]byte("x")); n != 1 || err != nil {
					t.Fatal(n, err)
				}
			}
			admit()
			admit()
			admit()
			var buf, plain [1200]byte
			// Two reports fit after DATA_BLOCKED. The third writer waits.
			p, wire := appPrepare(t, f, buf[:21+8], now)
			if body, _, err := keys.OpenTo(plain[:], wire, 1, now, time.Second); err != nil ||
				!bytes.Equal(body, []byte{0x14, 0, 0x15, 2, 0, 0x15, 6, 0}) {
				t.Fatalf("short packet %x, %v", body, err)
			}
			var target zqic.DatagramAttempt
			if outcome != "prepared" {
				target = appPublish(t, p, now)
			}
			admit()
			if err := f.Receive(0, []byte{0x11, 2, 1, 0x11, 6, 0}, now); err != nil {
				t.Fatal(err)
			}
			want := []byte{0x15, 10, 0, 0x15, 14, 0}
			if outcome == "sent" {
				appSent(t, target, len(wire))
			} else {
				if outcome == "unsent" {
					var err error
					p, err = target.Release(zqic.DatagramUnsent, 0)
					if err != nil {
						t.Fatal(err)
					}
				}
				if p.Eligible() || p.Abandon() != nil {
					t.Fatal("grant did not withdraw the selected packet")
				}
				want = append([]byte{0x14, 0, 0x15, 6, 0}, want...)
			}
			sendCreditPacket(t, f, keys, now, append(want, appSingleACK(nil, 0)...))
		})
	}
}

func TestByteCreditLoss(t *testing.T) {
	local, peer := appParams(), appParams()
	local.InitialMaxStreamDataBL = 0
	peer.InitialMaxData, peer.InitialMaxStreamDataBR, peer.InitialMaxStreamDataUni = 0, 0, 0
	f := appFlight(t, zqic.ClientRole, local, peer, nil)
	keys := appConfig(t, zqic.ServerRole, peer, local, nil).Keys
	now := time.Unix(5005, 0)
	st, err := f.OpenStream()
	if err != nil || f.RaiseStreamReceiveWindow(st.ID, 8) != nil {
		t.Fatal("bidirectional grant", err)
	}
	w, err := f.StreamWriter(st.ID)
	if err != nil {
		t.Fatal(err)
	}
	_, other := openWriter(t, f)
	for _, writer := range []zqic.StreamWriter{w, other} {
		if _, err := writer.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	// Receive grant and send limit on stream 0 have independent carriers.
	sendCreditPacket(t, f, keys, now, []byte{0x11, 0, 8, 0x14, 0, 0x15, 0, 0, 0x15, 2, 0})
	if err := f.Receive(0, []byte{0x11, 2, 1}, now); err != nil {
		t.Fatal(err)
	}
	var buf [1200]byte
	for range 3 {
		if err := f.QueueDatagram(nil); err != nil {
			t.Fatal(err)
		}
		p, wire := appPrepare(t, f, buf[:], now)
		_, fs := stopFrames(t, keys, wire, now)
		for _, fr := range fs {
			if fr.Type != zqic.FrameDatagram && fr.Type != zqic.FrameDatagramLen && fr.Type != zqic.FrameACK {
				t.Fatal("repeated before loss", fr.Type)
			}
		}
		appSent(t, appPublish(t, p, now), len(wire))
	}
	if err := f.Receive(1, appSingleACK(nil, 3), now); err != nil {
		t.Fatal(err)
	}
	pn := sendCreditPacket(t, f, keys, now, []byte{0x11, 0, 8, 0x14, 0, 0x15, 0, 0})
	if err := f.Receive(2, appSingleACK(nil, pn), now); err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.Prepare(buf[:], now); !iox.IsWouldBlock(err) {
		t.Fatal("ACK granted credit or renewed a report", err)
	}
}

func TestReceiveWindowPublication(t *testing.T) {
	local := appParams()
	local.InitialMaxData, local.InitialMaxStreamDataBL = 0, 0
	h := new(testHandler)
	f := appFlight(t, zqic.ClientRole, local, appParams(), h)
	keys := appConfig(t, zqic.ServerRole, appParams(), local, nil).Keys
	now := time.Unix(5007, 0)
	if err := f.RaiseReceiveWindow(zqic.MaxVarint + 1); err != zqic.ErrVarintTooLarge {
		t.Fatal("oversize connection window", err)
	}
	if err := f.RaiseStreamReceiveWindow(0, 1); err != zqic.ErrInvalidTransition {
		t.Fatal("unopened stream", err)
	}
	st, err := f.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := f.RaiseStreamReceiveWindow(st.ID, 129); err != zqic.ErrOutOfWindow {
		t.Fatal("unbacked stream window", err)
	}
	uni, err := f.OpenUniStream()
	if err != nil || f.RaiseStreamReceiveWindow(uni.ID, 1) != zqic.ErrInvalidTransition {
		t.Fatal("send-only stream", err)
	}
	raise := func(n uint64) {
		t.Helper()
		if err := f.RaiseReceiveWindow(n); err != nil {
			t.Fatal(err)
		}
		if err := f.RaiseStreamReceiveWindow(st.ID, n); err != nil {
			t.Fatal(err)
		}
	}
	raise(2)
	var buf, plain [1200]byte
	p, wire := appPrepare(t, f, buf[:], now)
	body, _, err := keys.OpenTo(plain[:], wire, 1, now, time.Second)
	if err != nil || !bytes.Equal(body, []byte{0x10, 2, 0x11, 0, 2}) {
		t.Fatalf("initial grant %x, %v", body, err)
	}
	a := appPublish(t, p, now)
	raise(4)
	if err := f.Receive(0, appStream(0, 0, "ab", false), now); err != nil || len(h.streamData) != 0 {
		t.Fatal("input before host result", h.streamData, err)
	}
	appSent(t, a, len(wire))
	if string(h.streamData) != "ab" {
		t.Fatal("input after host result", h.streamData)
	}
	// Both windows advance from the two released bytes.
	sendCreditPacket(t, f, keys, now, append([]byte{0x10, 6, 0x11, 0, 6}, appSingleACK(nil, 0)...))
	raise(2)
	raise(4)
	if _, _, err := f.Prepare(buf[:], now); !iox.IsWouldBlock(err) {
		t.Fatal("repeated grant", err)
	}
	if err := f.Receive(1, appStream(0, 2, "", true), now); err != nil {
		t.Fatal(err)
	}
	if err := f.RaiseStreamReceiveWindow(st.ID, 8); err != zqic.ErrInvalidTransition {
		t.Fatal("finished receive direction", err)
	}
	if err := f.Close(0, nil, now); err != nil || f.RaiseReceiveWindow(8) != zqic.ErrInvalidTransition {
		t.Fatal("closing connection", err)
	}
}

func TestByteCreditWideIdle(t *testing.T) {
	peer := appParams()
	peer.MaxIdleTimeout, peer.InitialMaxStreamDataUni = zqic.MaxVarint, 0
	f := appFlight(t, zqic.ClientRole, appParams(), peer, nil)
	keys := appConfig(t, zqic.ServerRole, peer, appParams(), nil).Keys
	now := time.Unix(5008, 977000000)
	_, w := openWriter(t, f)
	if _, err := w.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	report := []byte{0x15, 2, 0}
	pn := sendCreditPacket(t, f, keys, now, report)
	if err := f.Receive(0, appSingleACK(nil, pn), now); err != nil {
		t.Fatal(err)
	}
	want := time.Unix(now.Unix()+int64(peer.MaxIdleTimeout/2000),
		int64(now.Nanosecond())+int64(peer.MaxIdleTimeout%2000)*int64(time.Millisecond)/2)
	if at, ok := f.NextDeadline(now); !ok || !at.Equal(want) {
		t.Fatalf("renewal %v, %v, want %v", at, ok, want)
	}
	f.Service(want)
	sendCreditPacket(t, f, keys, want, report)
}

func TestByteCreditReportAllocs(t *testing.T) {
	peer := appParams()
	peer.InitialMaxData, peer.InitialMaxStreamDataUni = 0, 0
	f := appFlight(t, zqic.ClientRole, appParams(), peer, nil)
	for range peer.InitialMaxStreamsUni {
		_, w := openWriter(t, f)
		if _, err := w.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Unix(5009, 0)
	var buf [1200]byte
	if n := testing.AllocsPerRun(100, func() {
		p, _, err := f.Prepare(buf[:], now)
		if err != nil || p.Abandon() != nil {
			t.Fatal("report selection", err)
		}
	}); n != 0 {
		t.Fatalf("report selection and abandonment allocated %g times", n)
	}
}

func TestByteCreditIdle(t *testing.T) {
	for _, scope := range []string{"stream", "connection"} {
		t.Run(scope, func(t *testing.T) {
			peer := appParams()
			peer.MaxIdleTimeout = 10000
			want := []byte{0x15, 2, 0}
			if scope == "stream" {
				peer.InitialMaxStreamDataUni = 0
			} else {
				peer.InitialMaxData = 0
				want = []byte{0x14, 0}
			}
			f := appFlight(t, zqic.ClientRole, appParams(), peer, nil)
			keys := appConfig(t, zqic.ServerRole, peer, appParams(), nil).Keys
			now := time.Unix(5006, 0)
			_, w := openWriter(t, f)
			if _, err := w.Write([]byte("x")); err != nil {
				t.Fatal(err)
			}
			pn := sendCreditPacket(t, f, keys, now, want)
			if at, ok := f.NextDeadline(now); !ok || !at.Equal(now.Add(10*time.Second)) {
				t.Fatal("renewal with packet outstanding", at, ok)
			}
			if err := f.Receive(0, appSingleACK(nil, pn), now); err != nil {
				t.Fatal(err)
			}
			due := now.Add(5 * time.Second)
			if at, ok := f.NextDeadline(now); !ok || !at.Equal(due) {
				t.Fatal("missing renewal", at, ok)
			}
			var buf [1200]byte
			if _, _, err := f.Prepare(buf[:], due.Add(-time.Nanosecond)); !iox.IsWouldBlock(err) {
				t.Fatal("early renewal", err)
			}
			f.Service(due)
			if at, ok := f.NextDeadline(due); !ok || !at.After(due) {
				t.Fatal("timer still armed", at, ok)
			}
			pn = sendCreditPacket(t, f, keys, due, want)
			if err := f.Receive(1, appSingleACK(nil, pn), due); err != nil {
				t.Fatal(err)
			}
			// Input at the next renewal time restarts the clock.
			arrival := due.Add(5 * time.Second)
			if err := f.Receive(2, appSingleACK(nil, pn), arrival); err != nil {
				t.Fatal(err)
			}
			if _, _, err := f.Prepare(buf[:], arrival); !iox.IsWouldBlock(err) {
				t.Fatal("renewal after fresh input", err)
			}
			f.Service(arrival.Add(10 * time.Second))
			if f.Err() != zqic.ErrIdleTimeout {
				t.Fatal("expiry must win over late renewal", f.Err())
			}
		})
	}
}
