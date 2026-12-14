// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func limitedFlight(t *testing.T, bidi, uni uint64) (*zqic.ApplicationFlight, *zqic.ApplicationKeys) {
	t.Helper()
	p := appParams()
	p.InitialMaxStreamsBidi, p.InitialMaxStreamsUni = bidi, uni
	return appFlight(t, zqic.ClientRole, appParams(), p, nil), appConfig(t, zqic.ServerRole, p, appParams(), nil).Keys
}

func waitStream(t *testing.T, f *zqic.ApplicationFlight, kind zqic.StreamType, wake func()) {
	t.Helper()
	if err := f.StreamAvailable(kind, wake); !iox.IsWouldBlock(err) {
		t.Fatal("expected a stream limit", kind, err)
	}
}

func TestStreamAvailable(t *testing.T) {
	f, _ := limitedFlight(t, 0, 0)
	at := time.Unix(1, 0)
	unexpected := func() { t.Fatal("unexpected wake") }
	if err := f.StreamAvailable(2, unexpected); err != zqic.ErrInvalidTransition {
		t.Fatal("invalid type", err)
	}
	waitStream(t, f, zqic.StreamBidi, unexpected)
	waitStream(t, f, zqic.StreamBidi, nil)
	waitStream(t, f, zqic.StreamUni, unexpected)
	var calls int
	var next func()
	next = func() {
		st, err := f.OpenUniStream()
		if err != nil || st.ID != zqic.StreamID(2+4*calls) {
			t.Fatal(st, err)
		}
		calls++
		waitStream(t, f, zqic.StreamUni, next)
	}
	waitStream(t, f, zqic.StreamUni, next)
	// Bidi credit arrives before registration. Each new uni grant in this
	// same packet can satisfy the wait left by the preceding callback.
	if err := f.Receive(0, []byte{0x12, 1, 0x13, 1, 0x13, 1, 0x13, 0, 0x13, 2}, at); err != nil || calls != 2 {
		t.Fatal("grant", calls, err)
	}
	if err := f.StreamAvailable(zqic.StreamBidi, unexpected); err != nil {
		t.Fatal("early grant", err)
	}
	if st, err := f.OpenStream(); err != nil || st.ID != 0 {
		t.Fatal(st, err)
	}
	if err := f.Close(0, nil, at); err != nil {
		t.Fatal(err)
	}
	if err := f.StreamAvailable(zqic.StreamUni, next); err != zqic.ErrInvalidTransition || calls != 2 {
		t.Fatal("close", err, calls)
	}
}

func TestStreamAvailableLastNumber(t *testing.T) {
	f, _ := limitedFlight(t, 0, zqic.MaxStreamsLimit)
	if !f.SendStream(zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamUni, zqic.MaxStreamsLimit-1), 0, nil, true) {
		t.Fatal("implicit opening at the last number")
	}
	wake := func() { t.Fatal("impossible grant") }
	if err := f.StreamAvailable(zqic.StreamUni, wake); err != zqic.ErrStreamLimit {
		t.Fatal(err)
	}
	waitStream(t, f, zqic.StreamBidi, wake)
	if err := f.Receive(0, zqic.AppendVarint([]byte{0x12}, zqic.MaxStreamsLimit+1), time.Unix(1, 0)); err == nil || f.State() != zqic.ConnClosing {
		t.Fatal("invalid MAX_STREAMS", f.State(), err)
	}
}

func TestStreamAvailableSettlement(t *testing.T) {
	for _, outcome := range []string{"prepared", "unsent", "sent"} {
		for raised := range 4 {
			t.Run(fmt.Sprintf("%s/grants=%02b", outcome, raised), func(t *testing.T) {
				// Every history ends with both limits and cursors at one.
				// Only the placement of the grants around sealing differs.
				f, keys := limitedFlight(t, uint64(1-(raised&1)), uint64(1-(raised>>1)))
				at := time.Unix(1, 0)
				var grants, first []byte
				var wakes int
				for i, open := range []func() (*zqic.Stream, error){f.OpenStream, f.OpenUniStream} {
					kind := zqic.StreamType(i)
					consume := func() {
						if _, err := open(); err != nil {
							t.Fatal(kind, err)
						}
						waitStream(t, f, kind, func() { t.Fatal("duplicate grant", kind) })
					}
					if raised&(1<<i) == 0 {
						consume()
						first = append(first, 0x16+byte(i), 1)
					} else {
						waitStream(t, f, kind, func() {
							wakes |= 1 << i
							consume()
						})
						grants = append(grants, 0x12+byte(i), 1)
						first = append(first, 0x16+byte(i), 0)
					}
				}
				var buf, plain [1200]byte
				p, wire := appPrepare(t, f, buf[:], at)
				body, _, err := keys.OpenTo(plain[:], wire, 1, at, time.Second)
				if err != nil || !bytes.Equal(body, first) {
					t.Fatalf("first packet %x, %v, want %x", body, err, first)
				}
				var a zqic.DatagramAttempt
				if outcome != "prepared" {
					a = appPublish(t, p, at)
				}
				if len(grants) != 0 {
					if err := f.Receive(0, grants, at); err != nil || wakes != raised {
						t.Fatal("crossing grants", wakes, err)
					}
				}
				want := raised
				if outcome == "sent" {
					appSent(t, a, len(wire))
				} else {
					if outcome == "unsent" {
						p, err = a.Release(zqic.DatagramUnsent, 0)
					}
					if err != nil || p.Eligible() != (raised == 0) || p.Abandon() != nil {
						t.Fatal("exact retry", err)
					}
					want = 3
				}
				if err := f.QueueDatagram(nil); err != nil {
					t.Fatal(err)
				}
				p, wire = appPrepare(t, f, buf[:], at)
				body, _, err = keys.OpenTo(plain[:], wire, 1, at, time.Second)
				var reports []byte
				for i := range 2 {
					if want&(1<<i) != 0 {
						reports = append(reports, 0x16+byte(i), 1)
					}
				}
				expected := append(reports, 0x31, 0) // empty DATAGRAM
				if raised != 0 {
					expected = append(expected, appSingleACK(nil, 0)...)
				}
				if err != nil || !bytes.Equal(body, expected) {
					t.Fatalf("next packet %x, %v, want %x", body, err, expected)
				}
				appSent(t, appPublish(t, p, at), len(wire))
			})
		}
	}
}

func TestStreamAvailableShortPacket(t *testing.T) {
	f, keys := limitedFlight(t, 64, 0)
	at := time.Unix(1, 0)
	for range 64 {
		if _, err := f.OpenStream(); err != nil {
			t.Fatal(err)
		}
	}
	unexpected := func() { t.Fatal("unexpected wake") }
	waitStream(t, f, zqic.StreamBidi, unexpected)
	waitStream(t, f, zqic.StreamUni, unexpected)
	var buf, plain [1200]byte
	const overhead = 21 // short header with empty CID and tag
	if _, n, err := f.Prepare(buf[:overhead+1], at); n != 0 || !iox.IsWouldBlock(err) {
		t.Fatal("one byte", n, err)
	}
	// The earlier three-byte report hides the second one at three and
	// four bytes. Two bytes expose it. Rebuild the same work each time.
	for _, tc := range []struct {
		room int
		want []byte
	}{
		{2, []byte{0x17, 0}},
		{3, []byte{0x16, 0x40, 0x40}},
		{4, []byte{0x16, 0x40, 0x40}},
		{5, []byte{0x16, 0x40, 0x40, 0x17, 0}},
	} {
		p, wire := appPrepare(t, f, buf[:overhead+tc.room], at)
		b, _, err := keys.OpenTo(plain[:], wire, 1, at, time.Second)
		if err != nil || !bytes.Equal(b, tc.want) {
			t.Fatalf("room %d produced %x, %v, want %x", tc.room, b, err, tc.want)
		}
		if err := p.Abandon(); err != nil {
			t.Fatal(err)
		}
	}
	p, _ := appPrepare(t, f, buf[:], at)
	waitStream(t, f, zqic.StreamBidi, nil)
	if p.Eligible() || p.Abandon() != nil {
		t.Fatal("canceled report retained in an eligible packet")
	}
	p, wire := appPrepare(t, f, buf[:], at)
	if b, _, err := keys.OpenTo(plain[:], wire, 1, at, time.Second); err != nil || !bytes.Equal(b, []byte{0x17, 0}) {
		t.Fatalf("surviving report %x, %v", b, err)
	}
	appSent(t, appPublish(t, p, at), len(wire))
}

func TestStreamAvailableLoss(t *testing.T) {
	f, keys := limitedFlight(t, 0, 0)
	at := time.Unix(1, 0)
	var buf, plain [1200]byte
	wakes := 0
	waitStream(t, f, zqic.StreamBidi, func() { wakes++ })
	waitStream(t, f, zqic.StreamUni, func() { t.Fatal("replaced callback") })
	p, wire := appPrepare(t, f, buf[:], at)
	appSent(t, appPublish(t, p, at), len(wire))
	if f.BytesInFlight() != len(wire) {
		t.Fatal("missing flight charge")
	}
	waitStream(t, f, zqic.StreamUni, func() { wakes++ })
	if err := f.Receive(0, []byte{0x12, 1}, at); err != nil || wakes != 1 {
		t.Fatal("bidi grant", wakes, err)
	}
	for range 3 {
		if err := f.QueueDatagram(nil); err != nil {
			t.Fatal(err)
		}
		p, wire = appPrepare(t, f, buf[:], at)
		body, _, err := keys.OpenTo(plain[:], wire, 1, at, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		for _, fr := range decodedFrames(t, body) {
			if fr.Type == zqic.FrameStreamsBlockedBidi || fr.Type == zqic.FrameStreamsBlockedUni {
				t.Fatal("repeated before loss", fr)
			}
		}
		appSent(t, appPublish(t, p, at), len(wire))
	}
	if err := f.Receive(1, appSingleACK(nil, 3), at); err != nil {
		t.Fatal(err)
	}
	p, wire = appPrepare(t, f, buf[:], at)
	body, pn, err := keys.OpenTo(plain[:], wire, 1, at, time.Second)
	if err != nil || !bytes.Equal(body, []byte{0x17, 0}) {
		t.Fatalf("loss repair %x, %v", body, err)
	}
	a := appPublish(t, p, at)
	// This ACK needs the host result. The later grant waits behind it.
	if err := f.Receive(2, append(appSingleACK(nil, pn), 0x13, 1), at); err != nil || wakes != 1 {
		t.Fatal("held grant", wakes, err)
	}
	appSent(t, a, len(wire))
	if wakes != 2 {
		t.Fatal("released grant", wakes)
	}
}

func TestStreamAvailableAfterACK(t *testing.T) {
	f, _ := limitedFlight(t, 0, 0)
	at := time.Unix(1, 0)
	var buf [1200]byte
	calls := 0
	waitStream(t, f, zqic.StreamBidi, func() { calls++ })
	p, wire := appPrepare(t, f, buf[:], at)
	retry, err := appPublish(t, p, at).Release(zqic.DatagramUnsent, 0)
	if err != nil || !retry.Eligible() {
		t.Fatal("unchanged demand", err)
	}
	appSent(t, appPublish(t, retry, at), len(wire))
	if err := f.Receive(0, appSingleACK(nil, 0), at); err != nil || calls != 0 || f.BytesInFlight() != 0 {
		t.Fatal("ACK", calls, err)
	}
	if _, n, err := f.Prepare(buf[:], at.Add(time.Second)); n != 0 || !iox.IsWouldBlock(err) {
		t.Fatal("repeated an acknowledged report", n, err)
	}
	if err := f.Receive(1, []byte{0x12, 1}, at.Add(time.Second)); err != nil || calls != 1 {
		t.Fatal("credit after ACK", calls, err)
	}
}

func TestStreamAvailableAllocs(t *testing.T) {
	f, _ := limitedFlight(t, 0, 0)
	at := time.Unix(1, 0)
	var buf [1200]byte
	wake := func() { t.Fatal("withdrawn callback") }
	if n := testing.AllocsPerRun(100, func() {
		if err := f.StreamAvailable(zqic.StreamUni, wake); !iox.IsWouldBlock(err) {
			t.Fatal(err)
		}
		p, _, err := f.Prepare(buf[:], at)
		if err != nil || p.Abandon() != nil || !iox.IsWouldBlock(f.StreamAvailable(zqic.StreamUni, nil)) {
			t.Fatal("prepare and withdraw", err)
		}
	}); n != 0 {
		t.Fatalf("wait, report and withdrawal allocated %g times", n)
	}
}
