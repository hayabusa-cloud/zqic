// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"crypto/tls"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func trafficPair(t *testing.T, suite uint16, size int) (*zqic.ApplicationKeys, *zqic.ApplicationKeys) {
	t.Helper()
	client, server := make([]byte, size), make([]byte, size)
	for i := range size {
		client[i], server[i] = byte(i), byte(64+i)
	}
	a, err := zqic.NewApplicationKeys(server, client, suite)
	if err != nil {
		t.Fatal(err)
	}
	b, err := zqic.NewApplicationKeys(client, server, suite)
	if err != nil {
		t.Fatal(err)
	}
	clear(client)
	clear(server)
	return a, b
}

func sealPing(t *testing.T, k *zqic.ApplicationKeys, pn int64) []byte {
	t.Helper()
	p := [25]byte{0x41, 0xac, 0xed, 0, 0, 1, 0, 0, 0}
	wire, err := k.Seal(p[:9], 3, uint64(pn))
	if err != nil {
		t.Fatal(pn, err)
	}
	return wire
}

func openPing(t *testing.T, k *zqic.ApplicationKeys, wire []byte, wantPN int64, now time.Time, pto time.Duration) {
	t.Helper()
	h, packet, err := zqic.ParseProtectedPacket(wire, 2)
	if err != nil || len(packet) != len(wire) {
		t.Fatal("packet boundary", h, err)
	}
	var dst [64]byte
	payload, pn, err := k.OpenTo(dst[:], packet, h.PacketNumOff, now, pto)
	if err != nil || pn != wantPN || !bytes.Equal(payload, []byte{1, 0, 0, 0}) || cap(payload) != len(payload) {
		t.Fatalf("open %d: pn=%d payload=%x cap=%d err=%v", wantPN, pn, payload, cap(payload), err)
	}
}

func TestApplicationKeysIndependentVectors(t *testing.T) {
	// Independent HKDF-Expand-Label (HMAC) and OpenSSL AES-ECB/GCM.
	// DCID aced, two-byte PN, PING plus three PADDING bytes.
	for _, tc := range []struct {
		name   string
		suite  uint16
		size   int
		client [3]string
		server [3]string
	}{
		{"AES128", tls.TLS_AES_128_GCM_SHA256, 32,
			[3]string{"4eaced27709e2548749e01e13d75b6bbc904d9f6f40ffcc46d", "4dacede3faffd045ec20b8bac77e0ff126477bc9374a16ffe3", "4dacede0e355d92af54e957684ad632790e91b002e3313bf1b"},
			[3]string{"4bacedec54f7e27d46be3437037d726bf6e4be60f55c193703", "56acedd23def9a86a94b5e5c6512b0b362b70e8fef6c341914", "5faced0ea0a06dad19e42378031651f27f2c32e65d80773a6d"}},
		{"AES256", tls.TLS_AES_256_GCM_SHA384, 48,
			[3]string{"5caced86cccef6a249163caec7324889d2bc21f1ba2896c57b", "47aced16a6ca14363c61492c10530a457297ee7d35d3df048f", "47aced12ebf93f339124737d7877ebb2dab986a72404200632"},
			[3]string{"56aceda0f7f331c77a8df6656bd9771bf45b0a4e41a308f4d7", "4daced66fa1ac8bfb75f3dd06833d5fbd3db422eb87fa15e3e", "4facedf6643cd5b24dec91b6bcbd875a8ee912a7570e650b09"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, server := trafficPair(t, tc.suite, tc.size)
			var now time.Time
			const pto = time.Millisecond
			for gen, pn := range []int64{7, 263, 519} {
				if gen > 0 {
					if err := client.InitiateUpdate(true, now); err != nil {
						t.Fatal("initiate", gen, err)
					}
				}
				c, s := protectionHex(t, tc.client[gen]), protectionHex(t, tc.server[gen])
				if wire := sealPing(t, client, pn); !bytes.Equal(wire, c) {
					t.Fatalf("generation %d client: %x", gen, wire)
				}
				openPing(t, server, c, pn, now, pto)
				if wire := sealPing(t, server, pn); !bytes.Equal(wire, s) {
					t.Fatalf("generation %d server: %x", gen, wire)
				}
				openPing(t, client, s, pn, now, pto)
				if gen == 1 {
					if at, ok := client.Acknowledge(pn, now, pto); !ok || !at.Equal(now.Add(3*pto)) {
						t.Fatal("ACK deadline", at, ok)
					}
				}
				now = now.Add(3 * pto)
			}
		})
	}
}

func TestApplicationKeysConfirmationAndRetirement(t *testing.T) {
	client, server := trafficPair(t, tls.TLS_AES_128_GCM_SHA256, 32)
	var now time.Time
	const pto = 5 * time.Millisecond
	old7, old8 := sealPing(t, server, 7), sealPing(t, server, 8)
	_ = sealPing(t, client, 11)
	if err := client.InitiateUpdate(false, now); err != iox.ErrWouldBlock {
		t.Fatal("unconfirmed handshake", err)
	}
	if _, ok := client.Acknowledge(11, now, pto); ok {
		t.Fatal("initial generation armed a timer")
	}
	if err := client.InitiateUpdate(true, now); err != nil {
		t.Fatal(err)
	}
	if _, ok := client.RetirePrevious(now.Add(time.Hour)); ok {
		t.Fatal("retirement started before a peer packet")
	}
	now = now.Add(time.Hour)
	openPing(t, client, old7, 7, now, pto)
	p := [25]byte{0x41}
	orig := p
	if _, err := client.Seal(p[:9], 3, 11); err != zqic.ErrKeyLimit || p != orig {
		t.Fatal("reused previous generation number", err, p)
	}
	if _, err := client.Seal(p[:9:9], 3, 19); err != zqic.ErrPacketTruncated || p != orig {
		t.Fatal("failed seal changed the phase bit or bytes", err, p)
	}
	first := sealPing(t, client, 19)
	bad := bytes.Clone(first)
	bad[len(bad)-1] ^= 1
	var dst [64]byte
	if b, _, err := server.OpenTo(dst[:], bad, 3, now, pto); err != zqic.ErrPacketProtection || b != nil {
		t.Fatal("failed authentication", b, err)
	}
	openPing(t, client, sealPing(t, server, 9), 9, now, pto)
	openPing(t, server, first, 19, now, pto)
	if err := client.InitiateUpdate(true, now); err != iox.ErrWouldBlock {
		t.Fatal("missing peer update and ACK", err)
	}
	openPing(t, client, sealPing(t, server, 10), 10, now, pto)
	for _, n := range []int64{11, 20} {
		if _, ok := client.Acknowledge(n, now, pto); ok {
			t.Fatal("ineligible ACK", n)
		}
	}
	if err := client.InitiateUpdate(true, now); err != iox.ErrWouldBlock {
		t.Fatal("missing ACK", err)
	}
	at, ok := client.RetirePrevious(now)
	if !ok || !at.Equal(now.Add(3*pto)) {
		t.Fatal("read retirement deadline", at, ok)
	}
	due, ok := client.Acknowledge(19, now, pto)
	if !ok || !due.Equal(at) {
		t.Fatal("update deadline", due, ok)
	}
	before := at.Add(-time.Nanosecond)
	openPing(t, client, old8, 8, before, pto)
	if retryAt, ok := client.Acknowledge(19, before, 2*pto); !ok || !retryAt.Equal(at) {
		t.Fatal("duplicate ACK postponed update", retryAt)
	}
	if err := client.InitiateUpdate(true, before); err != iox.ErrWouldBlock {
		t.Fatal("early second update", err)
	}
	if _, ok := client.RetirePrevious(at); ok {
		t.Fatal("retired key still armed")
	}
	if b, _, err := client.OpenTo(dst[:], old8, 3, at, pto); err != zqic.ErrPacketProtection || b != nil {
		t.Fatal("old packet after expiry", b, err)
	}
	if err := client.InitiateUpdate(true, at); err != nil {
		t.Fatal("confirmed second update", err)
	}
	openPing(t, server, sealPing(t, client, 20), 20, at, pto)
}

func TestApplicationKeysSimultaneousUpdatesAndBounds(t *testing.T) {
	client, server := trafficPair(t, tls.TLS_AES_256_GCM_SHA384, 48)
	var now time.Time
	const pto = time.Second
	for _, k := range []*zqic.ApplicationKeys{client, server} {
		if err := k.InitiateUpdate(true, now); err != nil {
			t.Fatal(err)
		}
	}
	wire := sealPing(t, client, 0)
	before := bytes.Clone(wire)
	if b, _, err := server.OpenTo(make([]byte, len(wire)-17), wire, 3, now, pto); err != zqic.ErrPacketTruncated || b != nil || !bytes.Equal(wire, before) {
		t.Fatal("short output", b, err)
	}
	openPing(t, server, wire, 0, now, pto)
	reply := sealPing(t, server, 0)
	b, pn, err := client.OpenTo(reply, reply, 3, now, pto)
	if err != nil || pn != 0 || reply[0] != 0x45 || !bytes.Equal(b, []byte{1, 0, 0, 0}) {
		t.Fatal("in-place simultaneous response", b, pn, err)
	}
	for _, v := range [][]byte{nil, {0xc3, 0, 0, 0, 1}} {
		if _, _, err := client.OpenTo(v, v, 1, now, pto); err != zqic.ErrPacketHeader {
			t.Fatal("non-short header input", err)
		}
		if _, err := client.Seal(v, 1, 1); err != zqic.ErrPacketHeader {
			t.Fatal("non-short header output", err)
		}
	}
	for _, tc := range []struct {
		read, write int
		suite       uint16
	}{
		{32, 32, 0}, {31, 32, tls.TLS_AES_128_GCM_SHA256}, {48, 47, tls.TLS_AES_256_GCM_SHA384},
	} {
		if k, err := zqic.NewApplicationKeys(make([]byte, tc.read), make([]byte, tc.write), tc.suite); k != nil || err != zqic.ErrCipherSuite {
			t.Fatal("invalid setup", k, err)
		}
	}
}

func TestApplicationKeysDatagramAndRecovery(t *testing.T) {
	const pto = 10 * time.Millisecond
	now := time.Unix(100, 0)
	client, server := trafficPair(t, tls.TLS_AES_128_GCM_SHA256, 32)
	handler := new(datagramObserver)
	sender := datagramConn(t, nil, 0, 32)
	receiver := datagramConn(t, handler, 32, 0)
	output := func(c *zqic.Conn, keys *zqic.ApplicationKeys) ([]byte, int64) {
		body, pn := c.Tick(now)
		if len(body) == 0 {
			t.Fatal("missing numbered output")
		}
		wire := make([]byte, 5+len(body), 5+len(body)+16)
		wire[0] = 0x43
		copy(wire[5:], body)
		wire, err := keys.Seal(wire, 1, uint64(pn))
		if err != nil {
			t.Fatal(err)
		}
		return wire, pn
	}
	deliver := func(c *zqic.Conn, keys *zqic.ApplicationKeys, wire []byte) {
		var dst [128]byte
		body, pn, err := keys.OpenTo(dst[:], wire, 1, now, pto)
		if err != nil {
			t.Fatal(err)
		}
		var frames []zqic.ParsedFrame
		for _, f := range decodedFrames(t, body) {
			p, err := f.ParsedFrameChecked()
			if err != nil {
				t.Fatal(err)
			}
			frames = append(frames, p)
		}
		c.OnPacketReceived(pn, frames, now)
	}
	if err := sender.QueueDatagram([]byte("first")); err != nil {
		t.Fatal(err)
	}
	old, pn0 := output(sender, client)
	if !client.InWritePhase(pn0) || client.InWritePhase(pn0+1) {
		t.Fatal("initial publication interval")
	}
	if err := client.InitiateUpdate(true, now); err != nil {
		t.Fatal(err)
	}
	if err := sender.QueueDatagram([]byte("second")); err != nil {
		t.Fatal(err)
	}
	newer, pn1 := output(sender, client)
	if pn1 != pn0+1 || client.InWritePhase(pn0) || !client.InWritePhase(pn1) {
		t.Fatal("stale ciphertext after an update")
	}
	// The first packet was already sent and delayed on the path.
	deliver(receiver, server, newer)
	deliver(receiver, server, newer)
	if handler.calls != 1 || string(handler.datagramData) != "second" {
		t.Fatal("new generation duplicate", handler.calls, handler.datagramData)
	}
	deliver(receiver, server, old)
	if handler.calls != 2 || string(handler.datagramData) != "secondfirst" {
		t.Fatal("delayed datagram", handler.calls, handler.datagramData)
	}
	now = now.Add(30 * time.Millisecond)
	ack, _ := output(receiver, server)
	deliver(sender, client, ack)
	if sender.PNState.LargestAcked != pn1 || sender.Congestion.BytesInFlight() != 0 {
		t.Fatal("authenticated recovery feedback", sender.PNState.LargestAcked, sender.Congestion.BytesInFlight())
	}
	at, ok := client.Acknowledge(sender.PNState.LargestAcked, now, pto)
	if !ok || client.InitiateUpdate(true, at) != nil {
		t.Fatal("ACK in the updated generation", at, ok)
	}
	if client.InWritePhase(pn0) || client.InWritePhase(pn1) {
		t.Fatal("wrapped phase bit authorized old ciphertext")
	}
}

func TestApplicationKeysAuthenticatedOrder(t *testing.T) {
	// Each wire packet has a valid tag. These two-generation observations
	// distinguish authenticated number-order errors from an unknown key.
	const (
		g0n7  = "4eaced27709e2548749e01e13d75b6bbc904d9f6f40ffcc46d"
		g0n11 = "44acedad2e1dcd02a6660c4d886cb2fbecd526989373518468"
		g1n5  = "4caceda1320437cee9bc7745aee07535cf2f8ea2b2ec47418d"
		g1n10 = "5cacedf6fa1811db5afe373b85e05d525bd33e60cbf434d21b"
		g1n12 = "57acedbe4144318858c440cdfcc21ec57cd78c8aa5151a818a"
		g2n20 = "4aaced816b16fa17123dcfe0905c6ef0637f5d6427ed76e7b4"
	)
	for _, tc := range []struct {
		name string
		good []string
		bad  string
	}{
		{"next below current", []string{g0n7}, g1n5},
		{"current below previous", []string{g0n7, g1n12}, g1n5},
		{"previous inside current", []string{g0n7, g1n12, g1n10}, g0n11},
		{"previous below retired", []string{g0n7, g1n12, g2n20}, g1n5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, peer := trafficPair(t, tls.TLS_AES_128_GCM_SHA256, 32)
			var dst [64]byte
			for _, s := range tc.good {
				if _, _, err := peer.OpenTo(dst[:], protectionHex(t, s), 3, time.Time{}, time.Second); err != nil {
					t.Fatal(s, err)
				}
			}
			if b, _, err := peer.OpenTo(dst[:], protectionHex(t, tc.bad), 3, time.Time{}, time.Second); err != zqic.ErrKeyUpdate || b != nil {
				t.Fatal(b, err)
			}
		})
	}
}

func TestApplicationKeysReorderedGenerations(t *testing.T) {
	// The independent wire fixtures carry two packet numbers per generation.
	// Compare the protected phase selector with a receiver given the full
	// generation label on every one of the 720 arrival orders.
	fixtures := []struct {
		pn   int64
		wire string
	}{
		{5, "4caced91ffabb1269b71528a77cdb3ba9d8600c424004a5448"},
		{7, "4eaced27709e2548749e01e13d75b6bbc904d9f6f40ffcc46d"},
		{10, "5cacedf6fa1811db5afe373b85e05d525bd33e60cbf434d21b"},
		{12, "57acedbe4144318858c440cdfcc21ec57cd78c8aa5151a818a"},
		{20, "4aaced816b16fa17123dcfe0905c6ef0637f5d6427ed76e7b4"},
		{22, "52aced162daea122283a1fcdcfcabce887c53df6ca64c4f8cb"},
	}
	packets := make([][]byte, len(fixtures))
	for i, f := range fixtures {
		packets[i] = protectionHex(t, f.wire)
	}
	order := [...]int{0, 1, 2, 3, 4, 5}
	var visit func(int)
	visit = func(i int) {
		if i < len(order) {
			for j := i; j < len(order); j++ {
				order[i], order[j] = order[j], order[i]
				visit(i + 1)
				order[i], order[j] = order[j], order[i]
			}
			return
		}
		_, receiver := trafficPair(t, tls.TLS_AES_128_GCM_SHA256, 32)
		var dst [64]byte
		current := 0
		for _, j := range order {
			g := j / 2
			b, n, err := receiver.OpenTo(dst[:], packets[j], 3, time.Time{}, time.Second)
			if g < current-1 || g > current+1 {
				if b != nil || err != zqic.ErrPacketProtection {
					t.Fatalf("order %v, packet %d outside generation %d: %x %v", order, j, current, b, err)
				}
				continue
			}
			if err != nil || n != fixtures[j].pn || !bytes.Equal(b, []byte{1, 0, 0, 0}) {
				t.Fatalf("order %v, packet %d, generation %d: pn=%d data=%x err=%v", order, j, current, n, b, err)
			}
			current = max(current, g)
		}
	}
	visit(0)
}

func TestApplicationKeysPacketAllocs(t *testing.T) {
	client, server := trafficPair(t, tls.TLS_AES_128_GCM_SHA256, 32)
	old := sealPing(t, client, 0)
	if err := client.InitiateUpdate(true, time.Time{}); err != nil {
		t.Fatal(err)
	}
	openPing(t, server, sealPing(t, client, 1), 1, time.Time{}, time.Second)
	var buf, dst [64]byte
	pn := uint64(2)
	allocs := testing.AllocsPerRun(1000, func() {
		buf[0] = 0x43
		wire, err := client.Seal(buf[:12], 1, pn)
		if err != nil {
			t.Fatal(err)
		}
		if _, n, err := server.OpenTo(dst[:], wire, 1, time.Time{}, time.Second); err != nil || n != int64(pn) {
			t.Fatal(n, err)
		}
		if _, n, err := server.OpenTo(dst[:], old, 3, time.Time{}, time.Second); err != nil || n != 0 {
			t.Fatal(n, err)
		}
		pn++
	})
	if allocs != 0 {
		t.Fatalf("seal, current open and previous open allocated %v", allocs)
	}
}
