// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"io"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

type refusalTicket struct {
	client, retry zqic.ConnID
	token         []byte
}

func issueRefusalTicket(t *testing.T, l *zqic.RetryListener, retry string, at time.Time) refusalTicket {
	t.Helper()
	r := refusalTicket{client: retryCID("client01"), retry: retryCID(retry)}
	r.token = serverTestToken(t, l, at, retryPath(), retryCID("original"), r.client, r.retry)
	return r
}

func (r refusalTicket) present(t *testing.T, l *zqic.RetryListener, frames []byte, at time.Time) (zqic.RetryOpening, error) {
	t.Helper()
	d := serverTestInitial(t, r.retry, r.client, r.token, frames, 1, 1200)
	var scratch [1200]byte
	return l.Accept(scratch[:], d, retryPath(), retryCID("server01"), at)
}

func readRefusal(t *testing.T, r refusalTicket, wire []byte, code zqic.TransportError, trigger uint64) {
	t.Helper()
	h, packet, err := zqic.ParseProtectedPacket(wire, 0)
	if err != nil || h.Type != zqic.PacketInitial || h.Version != zqic.Version1 || len(packet) != len(wire) ||
		len(h.Token) != 0 || !bytes.Equal(h.DCID, r.client.Bytes()) || !bytes.Equal(h.SCID, r.retry.Bytes()) {
		t.Fatal("server Initial header", h, err)
	}
	_, serverKey, err := zqic.InitialPacketKeys(r.retry.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	var scratch [1200]byte
	body, pn, err := serverKey.OpenTo(scratch[:], wire, h.PacketNumOff, -1)
	if err != nil || pn != 0 {
		t.Fatal("first server packet", pn, err)
	}
	fr, n, err := zqic.ParseFrame(body)
	if err != nil || n != len(body) || fr.Type != zqic.FrameConnectionClose || fr.ErrorCode != uint64(code) ||
		fr.FrameTypeVal != trigger || len(fr.ReasonPhrase) != 0 {
		t.Fatalf("close frame %x, want code %#x and trigger %#x, error %v", body, code, trigger, err)
	}
}

func TestRetryRefusalWire(t *testing.T) {
	const unknown = zqic.MaxVarint - 1
	for _, tc := range []struct {
		name    string
		frames  []byte
		elapsed time.Duration
		code    zqic.TransportError
		trigger uint64
	}{
		{"expired", []byte{1}, 10 * time.Second, zqic.InvalidToken, 0},
		{"forbidden frame", []byte{byte(zqic.FrameHandshakeDone)}, 0, zqic.ProtocolViolation, uint64(zqic.FrameHandshakeDone)},
		{"long frame type", zqic.AppendVarint(nil, unknown), 0, zqic.FrameEncodingError, unknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := time.Unix(40, 0)
			l := newRetryListener(t, 1)
			ticket := issueRefusalTicket(t, l, "server-retry-1234567", at)
			d := serverTestInitial(t, ticket.retry, ticket.client, ticket.token, tc.frames, 7, 1200)
			var scratch [1200]byte
			now := at.Add(tc.elapsed)
			open, err := l.Accept(scratch[:], d, retryPath(), retryCID("server01"), now)
			if err != (zqic.TransportCloseError{Code: tc.code}) || open.Flight != nil {
				t.Fatal("local report", err)
			}
			copyOfOpening := open
			other, _ := l.Accept(scratch[:], d, retryPath(), retryCID("server02"), now)
			clear(scratch[:])
			before := bytes.Clone(d)
			if b, err := open.WriteRefusal(d[:5], now); b != nil || err != io.ErrShortBuffer || !bytes.Equal(before, d) {
				t.Fatal("short destination consumed the refusal", err)
			}
			if b, err := open.WriteRefusal(d, now.Add(-1)); b != nil || err != zqic.ErrInvalidTransition {
				t.Fatal("clock reversal", err)
			}
			wire, err := open.WriteRefusal(d, now)
			if err != nil || len(wire) == 0 || cap(wire) != len(wire) || &wire[0] != &d[0] {
				t.Fatal("borrowed refusal", err)
			}
			readRefusal(t, ticket, wire, tc.code, tc.trigger)
			for _, stale := range []*zqic.RetryOpening{&copyOfOpening, &other, &open} {
				if b, err := stale.WriteRefusal(nil, now); b != nil || err != nil {
					t.Fatal("duplicate first response", err)
				}
			}
		})
	}
}

func TestRetryRefusalAndAdmission(t *testing.T) {
	at := time.Unix(20, 0)
	for _, seals := range []bool{false, true} {
		l := newRetryListener(t, 2)
		r := issueRefusalTicket(t, l, "retry", at)
		bad, err := r.present(t, l, []byte{byte(zqic.FrameHandshakeDone)}, at)
		if err != (zqic.TransportCloseError{Code: zqic.ProtocolViolation}) {
			t.Fatal(err)
		}
		var out [128]byte
		if seals {
			b, err := bad.WriteRefusal(out[:], at)
			if err != nil || len(b) == 0 {
				t.Fatal(err)
			}
		}
		good, err := r.present(t, l, []byte{1}, at)
		if err != nil || (good.Flight != nil) == seals {
			t.Fatalf("sealed %v, admitted %v, error %v", seals, good.Flight != nil, err)
		}
		if b, err := bad.WriteRefusal(nil, at); b != nil || err != nil {
			t.Fatal("late refusal", err)
		}
	}
}

func TestRetryRefusalAtCapacity(t *testing.T) {
	tick := func(n int) time.Time { return time.Unix(int64(n), 0) }
	l := newRetryListener(t, 1)
	short := issueRefusalTicket(t, l, "short", tick(1))
	resident := issueRefusalTicket(t, l, "resident", tick(2))
	later := issueRefusalTicket(t, l, "later", tick(3))
	newest := issueRefusalTicket(t, l, "newest", tick(4))
	bad, err := later.present(t, l, []byte{byte(zqic.FrameHandshakeDone)}, tick(5))
	if err != (zqic.TransportCloseError{Code: zqic.ProtocolViolation}) {
		t.Fatal(err)
	}
	if o, err := resident.present(t, l, []byte{1}, tick(5)); err != nil || o.Flight == nil {
		t.Fatal("resident", err)
	}
	var dst [128]byte
	if b, err := bad.WriteRefusal(dst[:], tick(5)); b != nil || err != iox.ErrWouldBlock || !bad.RetryAt.Equal(tick(12)) {
		t.Fatal("must retain the terminal claim", err, bad.RetryAt)
	}
	capacity, err := short.present(t, l, []byte{1}, tick(5))
	if err != (zqic.TransportCloseError{Code: zqic.ConnectionRefused}) {
		t.Fatal(err)
	}
	b, err := capacity.WriteRefusal(dst[:], tick(5))
	if err != nil {
		t.Fatal(err)
	}
	readRefusal(t, short, b, zqic.ConnectionRefused, 0)
	if o, err := resident.present(t, l, []byte{1}, tick(6)); err != nil || o.Flight != nil {
		t.Fatal("displaced a live admission", err)
	}
	b, err = bad.WriteRefusal(dst[:], tick(12))
	if err != nil || !bad.RetryAt.IsZero() {
		t.Fatal("seal at the earliest slot", err, bad.RetryAt)
	}
	readRefusal(t, later, b, zqic.ProtocolViolation, uint64(zqic.FrameHandshakeDone))
	if o, err := later.present(t, l, []byte{1}, tick(12)); err != nil || o.Flight != nil {
		t.Fatal("admitted after a terminal response", err)
	}
	if o, err := newest.present(t, l, []byte{1}, tick(13)); err != nil || o.Flight == nil {
		t.Fatal("admission after expiry", err)
	}
	for _, forgotten := range []refusalTicket{short, resident, later} {
		o, err := forgotten.present(t, l, []byte{1}, tick(14))
		if err != (zqic.TransportCloseError{Code: zqic.InvalidToken}) {
			t.Fatal(err)
		}
		if b, err := o.WriteRefusal(dst[:], tick(14)); b != nil || err != nil {
			t.Fatal("recreated forgotten first response", err)
		}
	}
}

func TestRetryRefusalEqualDeadlines(t *testing.T) {
	l, at := newRetryListener(t, 1), time.Unix(20, 0)
	var tickets []refusalTicket
	for _, id := range []string{"one", "two", "three", "four"} {
		tickets = append(tickets, issueRefusalTicket(t, l, id, at))
	}
	// The four token bodies have the same issue time and original CID.
	slices.SortFunc(tickets, func(a, b refusalTicket) int { return bytes.Compare(a.token, b.token) })
	if o, err := tickets[3].present(t, l, []byte{1}, at); err != nil || o.Flight == nil {
		t.Fatal(err)
	}
	var dst [128]byte
	for _, i := range []int{1, 0, 2} {
		o, err := tickets[i].present(t, l, []byte{1}, at)
		if err != (zqic.TransportCloseError{Code: zqic.ConnectionRefused}) {
			t.Fatal(err)
		}
		b, err := o.WriteRefusal(dst[:], at)
		if err != nil || (len(b) > 0) != (i != 0) {
			t.Fatal("forgotten prefix at tied deadline", i, len(b), err)
		}
	}
}

func TestRetryRefusalDiscards(t *testing.T) {
	at := time.Unix(20, 0)
	l := newRetryListener(t, 1)
	ticket := issueRefusalTicket(t, l, "retry", at)
	later := at.Add(10 * time.Second)
	var b [128]byte
	p := zqic.NewPacketBuilder(b[:], len(b))
	p.WriteConnectionClose(uint64(zqic.NoError), nil)
	for _, now := range []time.Time{at, later} {
		o, err := ticket.present(t, l, p.Bytes(), now)
		if err != (zqic.TransportCloseError{Code: zqic.NoError, Remote: true}) {
			t.Fatal("peer close", err)
		}
		if wire, err := o.WriteRefusal(nil, now); wire != nil || err != nil {
			t.Fatal("answered a peer close", err)
		}
	}
	ticket.token[len(ticket.token)-1] ^= 1
	o, err := ticket.present(t, l, []byte{1}, later)
	if err != nil || o.Flight != nil {
		t.Fatal("unrecognized token", err)
	}
	if wire, err := o.WriteRefusal(nil, later); wire != nil || err != nil {
		t.Fatal("refusal without token provenance", err)
	}
}

func TestRetryRefusalRetainsHigherExpiry(t *testing.T) {
	at := time.Unix(20, 0)
	for _, order := range [][]int{{0, 2, 1}, {2, 0, 1}} {
		l := newRetryListener(t, 1)
		var tickets []refusalTicket
		for i := range 3 {
			tickets = append(tickets, issueRefusalTicket(t, l, strconv.Itoa(i), at.Add(time.Duration(i)*time.Second)))
		}
		now := at.Add(12 * time.Second)
		for _, i := range order {
			o, err := tickets[i].present(t, l, []byte{1}, now)
			if err != (zqic.TransportCloseError{Code: zqic.InvalidToken}) {
				t.Fatal(err)
			}
			var dst [128]byte
			wire, err := o.WriteRefusal(dst[:], now)
			if err != nil || len(wire) == 0 {
				t.Fatal("lost the reply for an unused intermediate ticket", order, i, err)
			}
			readRefusal(t, tickets[i], wire, zqic.InvalidToken, 0)
		}
	}
}

func TestRetryRefusalHistory(t *testing.T) {
	const capacity = 3
	l := newRetryListener(t, capacity)
	random := rand.New(rand.NewPCG(37, 3))
	var tickets []refusalTicket
	type report struct {
		open zqic.RetryOpening
		id   int
		code zqic.TransportError
	}
	var reports []report
	used := make(map[int]bool)
	var pins []int // Actual positive admissions and refusals retained while live.
	var dst [128]byte
	for tick := range 40 {
		now := time.Unix(int64(tick), 0)
		tickets = append(tickets, issueRefusalTicket(t, l, strconv.Itoa(tick), now))
		pins = slices.DeleteFunc(pins, func(id int) bool { return id+10 <= tick })
		for turn := range 12 {
			id := tick
			if turn > 0 {
				id = random.IntN(len(tickets))
			}
			good := random.IntN(2) == 0
			frame := byte(zqic.FrameHandshakeDone)
			if good {
				frame = 1 // PING
			}
			o, err := tickets[id].present(t, l, []byte{frame}, now)
			wantFlight := good && !used[id] && tick < id+10 && len(pins) < capacity
			if (o.Flight != nil) != wantFlight {
				t.Fatalf("tick %d, ticket %d, pins %v, admitted %v, want %v", tick, id, pins, o.Flight != nil, wantFlight)
			}
			if o.Flight != nil {
				used[id] = true
				pins = append(pins, id)
			}
			if e, ok := err.(zqic.TransportCloseError); ok {
				reports = append(reports, report{o, id, e.Code})
			} else if err != nil && err != iox.ErrWouldBlock {
				t.Fatal(err)
			}
			if len(reports) == 0 {
				continue
			}
			// Reach an old copy even after its listener slot has been reused.
			for _, n := range []int{len(reports) - 1, random.IntN(len(reports))} {
				r := reports[n]
				wire, err := r.open.WriteRefusal(dst[:], now)
				if err != nil && err != iox.ErrWouldBlock {
					t.Fatal(err)
				}
				if len(wire) == 0 {
					continue
				}
				if used[r.id] {
					t.Fatalf("ticket %d received a second first response at tick %d", r.id, tick)
				}
				trigger := uint64(0)
				if r.code == zqic.ProtocolViolation {
					trigger = uint64(zqic.FrameHandshakeDone)
				}
				readRefusal(t, tickets[r.id], wire, r.code, trigger)
				used[r.id] = true
				if tick < r.id+10 && len(pins) < capacity {
					pins = append(pins, r.id)
				}
			}
		}
	}
}
