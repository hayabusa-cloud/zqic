// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"encoding/binary"
	"io"
	"net/netip"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func retryCID(s string) zqic.ConnID {
	cid, err := zqic.NewConnID([]byte(s))
	if err != nil {
		panic(err)
	}
	return cid
}

func newRetryListener(t *testing.T, slots int) *zqic.RetryListener {
	t.Helper()
	l, err := zqic.NewRetryListener(zqic.RetryListenerConfig{Capacity: slots, CryptoCapacity: 256, Lifetime: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func retryPath() zqic.DatagramPath {
	return zqic.DatagramPath{Local: netip.MustParseAddrPort("192.0.2.1:443"), Peer: netip.MustParseAddrPort("192.0.2.2:9020"), Interface: 3}
}

// Build the peer's complete protected Initial, with independently selected
// packet and datagram sizes to exercise coalescing and padding.
func serverTestInitial(t *testing.T, dest, src zqic.ConnID, token, frames []byte, pn uint64, size int) []byte {
	t.Helper()
	wire := make([]byte, size)
	b := append(wire[:0], 0xc3, 0, 0, 0, 1, byte(dest.Len()))
	b = append(b, dest.Bytes()...)
	b = append(b, byte(src.Len()))
	b = append(b, src.Bytes()...)
	b = zqic.AppendVarint(b, uint64(len(token)))
	b = append(b, token...)
	off := len(b) + 2
	if size < off+4+len(frames)+16 || size-off >= 1<<14 {
		t.Fatal("test packet size", size, off)
	}
	binary.BigEndian.PutUint16(wire[len(b):], 0x4000|uint16(size-off))
	copy(wire[off+4:], frames)
	key, _, err := zqic.InitialPacketKeys(dest.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	result, err := key.Seal(wire[:size-16], off, pn)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func serverTestToken(t *testing.T, l *zqic.RetryListener, at time.Time, path zqic.DatagramPath, original, client, retry zqic.ConnID) []byte {
	t.Helper()
	initial := serverTestInitial(t, original, client, nil, []byte{1}, 0, 160)
	tail := serverTestInitial(t, original, client, nil, []byte{1}, 1, 1040)
	wire, err := l.Issue(make([]byte, 256), append(initial, tail...), path, retry, at)
	if err != nil || len(wire) == 0 {
		t.Fatal("Retry for coalesced Initial", err)
	}
	verifier, err := zqic.NewRetryIntegrity(zqic.Version1, make([]byte, 256))
	if err != nil {
		t.Fatal(err)
	}
	h, err := verifier.Verify(wire, original, client)
	if err != nil || !bytes.Equal(h.SCID, retry.Bytes()) {
		t.Fatal("client verification", err)
	}
	return h.Token
}

func TestServerRetryOpening(t *testing.T) {
	path, at := retryPath(), time.Unix(20, 0)
	original, client, local := retryCID("original"), retryCID("client"), retryCID("server02")
	for _, retry := range []zqic.ConnID{retryCID("new"), {}} {
		l := newRetryListener(t, 1)
		token := serverTestToken(t, l, at, path, original, client, retry)
		frames := []byte{6, 0, 3, 't', 'l', 's'}
		packet := serverTestInitial(t, retry, client, token, frames, 17, 1340)
		tail := serverTestInitial(t, retry, client, token, []byte{1}, 18, 200)
		datagram := append(bytes.Clone(packet), tail...)
		unchanged := bytes.Clone(datagram)
		scratch := make([]byte, len(packet)-16)
		if o, err := l.Accept(scratch[:len(scratch)-1], datagram, path, local, at); err != io.ErrShortBuffer || o.Flight != nil {
			t.Fatal("short scratch", err)
		}
		mapped := path
		mapped.Peer = netip.MustParseAddrPort("[::ffff:192.0.2.2]:9020")
		o, err := l.Accept(scratch, datagram, mapped, local, at)
		if err != nil || o.Flight == nil || o.InitialReadKey == nil || o.PacketNumber != 17 || o.PacketLen != len(packet) ||
			o.OriginalDCID != original || o.ClientSCID != client || o.RetrySCID != retry || !bytes.Equal(datagram, unchanged) {
			t.Fatal("server opening", o, err)
		}
		clear(scratch)
		if data := o.Flight.ReadCrypto(zqic.PNSpaceInitial); string(data) != "tls" {
			t.Fatalf("first CRYPTO %q", data)
		}
		h, _, err := zqic.ParseProtectedPacket(datagram[o.PacketLen:], 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, pn, err := o.InitialReadKey.OpenTo(scratch, tail, h.PacketNumOff, o.PacketNumber); err != nil || pn != 18 {
			t.Fatal("coalesced successor", pn, err)
		}
		_, server, _ := zqic.InitialPacketKeys(retry.Bytes())
		if _, err := o.Flight.WriteCrypto(0, []byte("server")); err != nil {
			t.Fatal(err)
		}
		var out [1200]byte
		_, n, err := o.Flight.Prepare(out[:], at)
		if err != nil || n != len(out) {
			t.Fatal("server Initial", n, err)
		}
		h, wire, err := zqic.ParseProtectedPacket(out[:n], 0)
		if err != nil || !bytes.Equal(h.SCID, local.Bytes()) || !bytes.Equal(h.DCID, client.Bytes()) {
			t.Fatal("server Initial CIDs", err)
		}
		if _, _, err := server.OpenTo(scratch, wire, h.PacketNumOff, -1); err != nil {
			t.Fatal("server Initial keys", err)
		}
		if dup, err := l.Accept(scratch, datagram, path, local, at); err != nil || dup.Flight != nil {
			t.Fatal("duplicate return", err)
		}
	}
}

func TestServerRetryCoalescedInitial(t *testing.T) {
	path, at := retryPath(), time.Unix(20, 0)
	original, client, other := retryCID("original"), retryCID("client"), retryCID("other-id")
	ping := []byte{byte(zqic.FramePing)}
	t.Run("issue", func(t *testing.T) {
		l := newRetryListener(t, 1)
		wire := serverTestInitial(t, original, other, []byte("token"), ping, 0, 400)
		wire = append(wire, serverTestInitial(t, other, other, nil, ping, 0, 400)...)
		wire = append(wire, serverTestInitial(t, original, client, nil, ping, 1, 400)...)
		retry := retryCID("retry")
		reply, err := l.Issue(make([]byte, 256), wire, path, retry, at)
		if err != nil || reply == nil {
			t.Fatal("Retry for later tokenless Initial", err)
		}
		check, err := zqic.NewRetryIntegrity(zqic.Version1, make([]byte, 256))
		if err != nil {
			t.Fatal(err)
		}
		h, err := check.Verify(reply, original, client)
		if err != nil || !bytes.Equal(h.SCID, retry.Bytes()) {
			t.Fatal("Retry destination and client identity", err)
		}
	})
	t.Run("accept", func(t *testing.T) {
		l := newRetryListener(t, 1)
		var retry zqic.ConnID // A zero-length first destination still selects one route.
		token := serverTestToken(t, l, at, path, original, client, retry)
		otherToken := serverTestToken(t, l, at, path, original, client, other)
		wire := serverTestInitial(t, retry, client, token, ping, 6, 200)
		wire[len(wire)-1] ^= 1
		wire = append(wire, serverTestInitial(t, other, client, otherToken, ping, 0, 200)...)
		wire = append(wire, serverTestInitial(t, retry, client, token, cryptoAt(0, "tls"), 7, 650)...)
		end := len(wire)
		wire = append(wire, serverTestInitial(t, retry, client, token, ping, 8, 150)...)
		local := retryCID("server")
		scratch := make([]byte, 650-16)
		if o, err := l.Accept(scratch[:len(scratch)-1], wire, path, local, at); err != io.ErrShortBuffer || o.Flight != nil {
			t.Fatal("short scratch at later Initial", err)
		}
		o, err := l.Accept(scratch, wire, path, local, at)
		if err != nil || o.Flight == nil || o.PacketLen != end || o.PacketNumber != 7 || o.RetrySCID != retry {
			t.Fatal("admitted Initial and continuation offset", o, err)
		}
		if got := o.Flight.ReadCrypto(zqic.PNSpaceInitial); string(got) != "tls" {
			t.Fatalf("admitted CRYPTO = %q", got)
		}
		h, next, err := zqic.ParseProtectedPacket(wire[o.PacketLen:], 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, pn, err := o.InitialReadKey.OpenTo(scratch, next, h.PacketNumOff, o.PacketNumber); err != nil || pn != 8 {
			t.Fatal("packet after the admitted Initial", pn, err)
		}
		if o, err := l.Accept(scratch, wire, path, local, at); o.Flight != nil || err != nil {
			t.Fatal("duplicate return", err)
		}
	})
}

func TestServerRetryScopeAndNonConsumingFailures(t *testing.T) {
	l := newRetryListener(t, 1)
	path, at := retryPath(), time.Unix(20, 0)
	original, client, retry, local := retryCID("original"), retryCID("client"), retryCID("retry"), retryCID("final")
	token := serverTestToken(t, l, at, path, original, client, retry)
	packet := serverTestInitial(t, retry, client, token, []byte{1}, 2, 1200)
	var scratch [1200]byte
	drop := func(l *zqic.RetryListener, b []byte, p zqic.DatagramPath) {
		t.Helper()
		o, err := l.Accept(scratch[:], b, p, local, at)
		if err != nil || o.Flight != nil || !o.RetryAt.IsZero() {
			t.Fatal("unexpected admission", o, err)
		}
	}
	base := path
	for _, p := range []zqic.DatagramPath{
		{Local: base.Local, Peer: netip.MustParseAddrPort("192.0.2.2:9021"), Interface: 3},
		{Local: base.Local, Peer: netip.MustParseAddrPort("192.0.2.3:9020"), Interface: 3},
		{Local: netip.MustParseAddrPort("192.0.2.1:444"), Peer: base.Peer, Interface: 3},
		{Local: netip.MustParseAddrPort("192.0.2.4:443"), Peer: base.Peer, Interface: 3},
		{Local: base.Local, Peer: base.Peer, Interface: 4},
	} {
		drop(l, packet, p)
	}
	drop(newRetryListener(t, 1), packet, path)
	drop(l, serverTestInitial(t, retryCID("other"), client, token, []byte{1}, 1, 1200), path)
	drop(l, serverTestInitial(t, retry, retryCID("other"), token, []byte{1}, 1, 1200), path)
	different := bytes.Clone(token)
	different[len(different)-1] ^= 1
	drop(l, serverTestInitial(t, retry, client, different, []byte{1}, 1, 1200), path)
	damaged := bytes.Clone(packet)
	damaged[len(damaged)-1] ^= 1
	drop(l, damaged, path)
	drop(l, packet[:1199], path)
	if wire, err := l.Issue(scratch[:], packet, path, retryCID("other"), at); wire != nil || err != nil {
		t.Fatal("second Retry", err)
	}
	badFrame := serverTestInitial(t, retry, client, token, []byte{byte(zqic.FrameHandshakeDone)}, 3, 1200)
	if o, err := l.Accept(scratch[:], badFrame, path, local, at); o.Flight != nil || err != (zqic.TransportCloseError{Code: zqic.ProtocolViolation}) {
		t.Fatal("prohibited frame", err)
	}
	if o, err := l.Accept(scratch[:], packet, path, local, at); o.Flight == nil || err != nil {
		t.Fatal("valid return after rejected packets", err)
	}
}

func TestServerRetryLargeFollowingInitial(t *testing.T) {
	l, path, at := newRetryListener(t, 1), retryPath(), time.Unix(1, 0)
	client, original, retry := retryCID("client"), retryCID("original"), retryCID("retry")
	token := serverTestToken(t, l, at, path, original, client, retry)
	first := serverTestInitial(t, retry, client, token, []byte{1}, 2, 1200)
	var work [2048]byte
	o, err := l.Accept(work[:], first, path, retryCID("server"), at)
	if err != nil || o.Flight == nil {
		t.Fatal("opening", err)
	}
	_, err = o.Flight.WriteCrypto(zqic.PNSpaceInitial, []byte("server"))
	if err != nil {
		t.Fatal(err)
	}
	var send [1200]byte
	p, n, err := o.Flight.Prepare(send[:], at)
	if err != nil {
		t.Fatal(err)
	}
	a, err := p.Published(at)
	if err != nil {
		t.Fatal(err)
	}
	// ACK the pending server Initial, then place CRYPTO beyond the first
	// 1200 bytes. The peer has not yet received the server's size preference.
	frames := make([]byte, 1300)
	frames[0] = byte(zqic.FrameACK)
	frames = append(frames, byte(zqic.FrameCrypto), 0, 3, 't', 'l', 's')
	next := serverTestInitial(t, retry, client, token, frames, 3, 1440)
	h, wire, err := zqic.ParseProtectedPacket(next, 0)
	if err != nil {
		t.Fatal(err)
	}
	plain, pn, err := o.InitialReadKey.OpenTo(work[:], wire, h.PacketNumOff, o.PacketNumber)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Flight.Receive(0, pn, plain, at); err != nil {
		t.Fatal("following Initial", err)
	}
	clear(work[:])
	if b := o.Flight.ReadCrypto(0); len(b) != 0 {
		t.Fatal("early CRYPTO", b)
	}
	if _, err := a.Release(zqic.DatagramSent, n); err != nil {
		t.Fatal(err)
	}
	if b := o.Flight.ReadCrypto(0); string(b) != "tls" {
		t.Fatalf("retained CRYPTO suffix %q", b)
	}
}

func TestServerRetryCapacityAndExpiry(t *testing.T) {
	l := newRetryListener(t, 2)
	path, base := retryPath(), time.Unix(40, 0)
	sec := func(n int) time.Time { return base.Add(time.Duration(n) * time.Second) }
	client, local := retryCID("client"), retryCID("final")
	var packets [][]byte
	for i, tick := range []int{0, 0, 2, 3, 4} {
		retry, _ := zqic.NewConnID([]byte{byte(i)})
		token := serverTestToken(t, l, sec(tick), path, retryCID("original"), client, retry)
		packets = append(packets, serverTestInitial(t, retry, client, token, []byte{1}, 1, 1200))
	}
	var scratch [1200]byte
	accept := func(i, tick int) (zqic.RetryOpening, error) {
		return l.Accept(scratch[:], packets[i], path, local, sec(tick))
	}
	for _, i := range []int{2, 0} {
		if o, err := accept(i, 5); err != nil || o.Flight == nil {
			t.Fatal("out-of-order admission", i, err)
		}
	}
	if o, err := accept(1, 5); err != (zqic.TransportCloseError{Code: zqic.ConnectionRefused}) || !o.RetryAt.IsZero() {
		t.Fatal("wait would outlive ticket", err, o.RetryAt)
	}
	if o, err := accept(3, 5); err != iox.ErrWouldBlock || !o.RetryAt.Equal(sec(10)) || o.Flight != nil {
		t.Fatal("first usable slot", err, o.RetryAt)
	}
	if o, err := accept(3, 10); err != nil || o.Flight == nil {
		t.Fatal("admit at deadline", err)
	}
	if _, err := accept(0, 10); err != (zqic.TransportCloseError{Code: zqic.InvalidToken}) {
		t.Fatal("expired token", err)
	}
	if _, err := accept(0, 9); err != zqic.ErrInvalidTransition {
		t.Fatal("clock reversal", err)
	}
	if o, err := accept(4, 10); err != iox.ErrWouldBlock || !o.RetryAt.Equal(sec(12)) {
		t.Fatal("second earliest slot", err, o.RetryAt)
	}
	if o, err := accept(4, 12); err != nil || o.Flight == nil {
		t.Fatal("second slot reused", err)
	}
}

func TestServerRetryIssueAllocs(t *testing.T) {
	l := newRetryListener(t, 1)
	path, at := retryPath(), time.Unix(1, 0)
	client, original, retry := retryCID("client"), retryCID("original"), retryCID("retry")
	first := serverTestInitial(t, original, client, nil, []byte{1}, 0, 1200)
	var out [256]byte
	if n := testing.AllocsPerRun(100, func() {
		if wire, err := l.Issue(out[:], first, path, retry, at); len(wire) == 0 || err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("issuing a Retry allocated %g times", n)
	}
}

func TestServerRetryChallengeBoundary(t *testing.T) {
	path, at := retryPath(), time.Unix(1, 0)
	for _, cfg := range []zqic.RetryListenerConfig{
		{Capacity: 0, CryptoCapacity: 64, Lifetime: time.Second},
		{Capacity: 1, CryptoCapacity: 48, Lifetime: time.Second},
		{Capacity: 1, CryptoCapacity: 64, Lifetime: 0},
	} {
		if l, err := zqic.NewRetryListener(cfg); l != nil || err != zqic.ErrTransportParam {
			t.Fatal("listener config", cfg, err)
		}
	}
	l := newRetryListener(t, 1)
	client, original, retry := retryCID("client"), retryCID("original"), retryCID("retry")
	first := serverTestInitial(t, original, client, nil, []byte{1}, 0, 1200)
	short := serverTestInitial(t, original, client, nil, []byte{1}, 0, 1199)
	shortCID := serverTestInitial(t, retryCID("small"), client, nil, []byte{1}, 0, 1200)
	var out [256]byte
	for _, datagram := range [][]byte{nil, short, shortCID} {
		if wire, err := l.Issue(out[:], datagram, path, retry, at); wire != nil || err != nil {
			t.Fatal("ineligible Initial", err)
		}
	}
	if wire, err := l.Issue(out[:4], first, path, retry, at); wire != nil || err != io.ErrShortBuffer || out != [256]byte{} {
		t.Fatal("short destination", err)
	}
	if wire, err := l.Issue(out[:], first, path, original, at); wire != nil || err != zqic.ErrPacketHeader {
		t.Fatal("unchanged Retry CID", err)
	}
	if _, err := l.Issue(out[:], first, zqic.DatagramPath{}, retry, at); err != zqic.ErrDatagramPath {
		t.Fatal("absent UDP path", err)
	}
	// An elapsed time outside time.Duration's range cannot freeze the clock
	// at its largest representable tick and extend a token's useful life.
	late := at.AddDate(300, 0, 0)
	if _, err := l.Issue(out[:], first, path, retry, late); err != zqic.ErrInvalidTransition {
		t.Fatal("unrepresentable owner time", err)
	}
}

func TestServerRetryBoundedHistory(t *testing.T) {
	const count = 9
	path, base := retryPath(), time.Unix(1, 0)
	client, local := retryCID("client"), retryCID("server")
	for _, capacity := range []int{1, 2, 3, 5} {
		l := newRetryListener(t, capacity)
		var packets [count][]byte
		var ends [count]int
		used := make(map[int]bool)
		for i := range packets {
			retry, _ := zqic.NewConnID([]byte{byte(i)})
			issue := i / 2
			ends[i] = issue + 10
			token := serverTestToken(t, l, base.Add(time.Duration(issue)*time.Second), path, retryCID("original"), client, retry)
			packets[i] = serverTestInitial(t, retry, client, token, []byte{1}, 1, 1200)
		}
		var work [1200]byte
		for tick := 4; tick <= 15; tick++ {
			for j := range count {
				i := (4*j + tick) % count
				live, first := 0, 100
				for k := range used {
					if tick < ends[k] {
						live++
						first = min(first, ends[k])
					}
				}
				o, err := l.Accept(work[:], packets[i], path, local, base.Add(time.Duration(tick)*time.Second))
				var wantErr error
				var wantTime time.Time
				var wantFlight bool
				switch {
				case tick >= ends[i]:
					wantErr = zqic.TransportCloseError{Code: zqic.InvalidToken}
				case used[i]:
					// The flight already owns this return.
				case live < capacity:
					wantFlight, used[i] = true, true
				case first < ends[i]:
					wantErr = iox.ErrWouldBlock
					wantTime = base.Add(time.Duration(first) * time.Second)
				default:
					wantErr = zqic.TransportCloseError{Code: zqic.ConnectionRefused}
				}
				if err != wantErr || (o.Flight != nil) != wantFlight || !o.RetryAt.Equal(wantTime) {
					t.Fatalf("capacity %d tick %d token %d: flight %v, retry %v, error %v", capacity, tick, i, o.Flight != nil, o.RetryAt, err)
				}
			}
		}
	}
}
