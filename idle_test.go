// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"errors"
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func TestApplicationIdleNegotiation(t *testing.T) {
	epoch := time.Unix(100, 0)
	for _, tc := range []struct{ local, peer, wantMS uint64 }{
		{0, 0, 0}, {0, 6000, 6000}, {7000, 0, 7000},
		{7000, 6000, 6000}, {6000, 7000, 6000}, {1, 2, 2997},
		{zqic.MaxVarint, 0, zqic.MaxVarint},
	} {
		local, peer := appParams(), appParams()
		local.MaxIdleTimeout, peer.MaxIdleTimeout = tc.local, tc.peer
		cfg := appConfig(t, zqic.ClientRole, local, peer, nil)
		cfg.EstablishedAt = epoch
		f, err := zqic.NewApplicationFlight(cfg)
		if err != nil {
			t.Fatal(err)
		}
		d, ok := f.NextDeadline(epoch.Add(time.Millisecond))
		want := time.Unix(epoch.Unix()+int64(tc.wantMS/1000), int64(tc.wantMS%1000)*int64(time.Millisecond))
		if ok != (tc.wantMS != 0) || ok && !d.Equal(want) {
			t.Fatalf("timeouts %d and %d gave %v %v, want %v", tc.local, tc.peer, d, ok, want)
		}
		if ok {
			f.Service(d.Add(-time.Nanosecond))
			if f.Err() != nil {
				t.Fatal("early idle expiry", f.Err())
			}
			f.Service(d)
			if f.Err() != zqic.ErrIdleTimeout {
				t.Fatal("missing idle cause", f.Err())
			}
		}
	}
	for i := range 2 {
		local, peer := appParams(), appParams()
		[]*zqic.TransportParams{&local, &peer}[i].MaxIdleTimeout = zqic.MaxVarint + 1
		if _, err := zqic.NewApplicationFlight(appConfig(t, zqic.ClientRole, local, peer, nil)); err != zqic.ErrTransportParam {
			t.Fatal("out-of-range idle duration", i, err)
		}
	}
}

func TestApplicationIdleEqualTimeAndRetry(t *testing.T) {
	start := time.Time{}
	for _, receivedAfter := range []bool{false, true} {
		local := appParams()
		local.MaxIdleTimeout = 5000
		f := appFlight(t, zqic.ClientRole, local, appParams(), nil)
		f.Service(start)
		var b [1200]byte
		send := func(at time.Time) (zqic.DatagramAttempt, int) {
			t.Helper()
			if err := f.QueueDatagram(nil); err != nil {
				t.Fatal(err)
			}
			p, wire := appPrepare(t, f, b[:], at)
			return appPublish(t, p, at), len(wire)
		}
		receive := func(pn int64, at time.Time) {
			t.Helper()
			if err := f.Receive(pn, []byte{byte(zqic.FramePadding)}, at); err != nil {
				t.Fatal(err)
			}
		}
		at := start.Add(time.Second)
		if !receivedAfter {
			receive(0, at)
		}
		first, n := send(at)
		if receivedAfter {
			receive(0, at)
		}
		appSent(t, first, n)
		second, size := send(start.Add(2 * time.Second))
		retry, err := second.Release(zqic.DatagramUnsent, 0)
		if err != nil || !retry.Eligible() {
			t.Fatal("retry", err)
		}
		retryAt := start.Add(3 * time.Second)
		appSent(t, appPublish(t, retry, retryAt), size)
		receive(0, start.Add(4*time.Second)) // duplicate gives no new opportunity
		want := at.Add(5 * time.Second)
		if receivedAfter {
			want = retryAt.Add(5 * time.Second)
		}
		if d, ok := f.NextDeadline(start.Add(4 * time.Second)); !ok || !d.Equal(want) {
			t.Fatalf("receive after publication %v: deadline %v, want %v", receivedAfter, d, want)
		}
	}
}

func TestApplicationIdleSilentExpiryWithHostCustody(t *testing.T) {
	start := time.Unix(100, 0)
	for _, published := range []bool{false, true} {
		local := appParams()
		local.MaxIdleTimeout = 5000
		closed := 0
		h := &closeObserver{notify: func(state zqic.ConnState, code uint64, reason []byte) {
			closed++
			if state != zqic.ConnClosed || code != uint64(zqic.NoError) || len(reason) != 0 {
				t.Fatal("timeout notification", state, code, reason)
			}
		}}
		f := appFlight(t, zqic.ClientRole, local, appParams(), h)
		f.Service(start)
		if err := f.QueueDatagram(nil); err != nil {
			t.Fatal(err)
		}
		var b [1200]byte
		at := start.Add(time.Second)
		p, wire := appPrepare(t, f, b[:], at)
		if published {
			a := appPublish(t, p, at)
			f.Service(start.Add(5 * time.Second))
			if closed != 0 {
				t.Fatal("a full target can still extend the deadline")
			}
			f.Service(at.Add(5 * time.Second))
			if _, err := a.Release(zqic.DatagramSent, len(wire)); err != zqic.ErrIdleTimeout {
				t.Fatal("late full target", err)
			}
			if _, err := a.Release(zqic.DatagramSent, len(wire)); err != zqic.ErrInvalidTransition {
				t.Fatal("second release", err)
			}
		} else {
			if p.EligibleAt(start.Add(5*time.Second)) || p.Abandon() != nil || p.EligibleAt(at) {
				t.Fatal("stale preparation")
			}
		}
		if _, n, err := f.Prepare(b[:], at); n != 0 || err != zqic.ErrIdleTimeout || closed != 1 || f.BytesInFlight() != 0 {
			t.Fatal("idle produced output or duplicate close", n, err, closed)
		}
		if _, on := f.NextDeadline(at); on {
			t.Fatal("idle connection still requests owner time")
		}
	}
}

func TestApplicationIdleDoesNotFollowProbesOrPureACK(t *testing.T) {
	start := time.Unix(100, 0)
	local := appParams()
	local.MaxIdleTimeout = 1
	f := appFlight(t, zqic.ServerRole, local, appParams(), nil)
	var b [1200]byte
	p, packet := appPrepare(t, f, b[:], start)
	appSent(t, appPublish(t, p, start), len(packet)) // HANDSHAKE_DONE
	due, _ := f.NextDeadline(start)
	p, packet = appPrepare(t, f, b[:], due)
	appSent(t, appPublish(t, p, due), len(packet)) // lost PTO probe
	until := start.Add(3072 * time.Millisecond)
	f.Service(until.Add(-time.Nanosecond))
	if f.Err() != nil {
		t.Fatal("floor excludes the confirmed peer's ACK delay")
	}
	f.Service(until)
	if f.Err() != zqic.ErrIdleTimeout {
		t.Fatal("consecutive PTO extended idle indefinitely", f.Err())
	}

	local.MaxIdleTimeout = 5000
	f = appFlight(t, zqic.ClientRole, local, appParams(), nil)
	if err := f.Receive(0, []byte{byte(zqic.FramePing)}, start); err != nil {
		t.Fatal(err)
	}
	p, packet = appPrepare(t, f, b[:], start.Add(time.Second))
	appSent(t, appPublish(t, p, start.Add(time.Second)), len(packet))
	if d, ok := f.NextDeadline(start); !ok || !d.Equal(start.Add(5*time.Second)) {
		t.Fatal("ACK-only publication restarted idle", d, ok)
	}
}

func TestApplicationIdleTargetDecidesPacket(t *testing.T) {
	start := time.Unix(100, 0)
	for _, sent := range []bool{false, true} {
		local, peer := appParams(), appParams()
		local.MaxIdleTimeout = 5000
		h := new(testHandler)
		f := appFlight(t, zqic.ClientRole, local, peer, h)
		want := start.Add(5 * time.Second)
		if d, ok := f.NextDeadline(start); !ok || !d.Equal(want) {
			t.Fatalf("first deadline %v %v, want %v", d, ok, want)
		}
		if err := f.QueueDatagram([]byte("one")); err != nil {
			t.Fatal(err)
		}
		var buf [1200]byte
		at := start.Add(4 * time.Second)
		p, wire := appPrepare(t, f, buf[:], at)
		a := appPublish(t, p, at)
		arrival := start.Add(6 * time.Second)
		b := []byte{byte(zqic.FrameDatagram), 'a'}
		if err := f.Receive(0, b, arrival); err != nil || h.datagramData != nil || h.connClosed {
			t.Fatal("application effect before send disposition", err, h)
		}
		b[1] = 'z'
		f.Service(start.Add(time.Hour))
		if h.connClosed {
			t.Fatal("valid saved packet can keep connection live")
		}
		if sent {
			appSent(t, a, len(wire))
			if string(h.datagramData) != "a" || h.connClosed {
				t.Fatal("saved input", h)
			}
			f.Service(arrival.Add(5 * time.Second))
		} else {
			retry, err := a.Release(zqic.DatagramUnsent, 0)
			if !errors.Is(err, zqic.ErrIdleTimeout) || retry.Eligible() || h.datagramData != nil {
				t.Fatal("unsent target authorized expired input", err, h)
			}
		}
		if !h.connClosed || h.closeCode != uint64(zqic.NoError) || f.State() != zqic.ConnClosed {
			t.Fatal("silent retirement", h, f.State())
		}
	}
}

func TestApplicationIdleAcrossHandshakeSpaces(t *testing.T) {
	start := time.Unix(100, 0)
	for _, openingSend := range []bool{false, true} {
		for _, sent := range []bool{false, true} {
			client, _ := handshakePeers(t, 128)
			h := client.f
			if err := h.Receive(zqic.PNSpaceInitial, 0, []byte{byte(zqic.FramePadding)}, start); err != nil {
				t.Fatal(err)
			}
			at := start.Add(4 * time.Second)
			var buf [1200]byte
			var a zqic.DatagramAttempt
			var n int
			if openingSend {
				writeHandshake(t, h, zqic.PNSpaceInitial, "hello")
				p, b := prepareHandshake(t, h, buf[:], at)
				a, n = appPublish(t, p, at), len(b)
			}
			local := appParams()
			local.MaxIdleTimeout = 5000
			handlers := new(testHandler)
			cfg := appConfig(t, zqic.ClientRole, local, appParams(), handlers)
			cfg.EstablishedAt, cfg.Handshake = at, h
			cfg.PeerCID, _ = zqic.NewConnID([]byte("server01"))
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			arrival := start.Add(6 * time.Second)
			if openingSend {
				err = f.Receive(0, []byte{byte(zqic.FrameDatagram), 'x'}, arrival)
			} else {
				if err := f.QueueDatagram(nil); err != nil {
					t.Fatal(err)
				}
				p, b := appPrepare(t, f, buf[:], at)
				a, n = appPublish(t, p, at), len(b)
				err = h.Receive(zqic.PNSpaceHandshake, 0, []byte{byte(zqic.FrameCrypto), 0, 1, 'x'}, arrival)
			}
			if err != nil || handlers.datagramData != nil || len(h.ReadCrypto(zqic.PNSpaceHandshake)) != 0 {
				t.Fatal("cross-space early delivery", err)
			}
			if sent {
				appSent(t, a, n)
				if openingSend && string(handlers.datagramData) != "x" ||
					!openingSend && string(h.ReadCrypto(zqic.PNSpaceHandshake)) != "x" {
					t.Fatal("missing cross-space wake", openingSend)
				}
			} else if retry, err := a.Release(zqic.DatagramUnsent, 0); err != zqic.ErrIdleTimeout || retry.Eligible() {
				t.Fatal("cross-space unsent result", openingSend, err)
			}
		}
	}
}
