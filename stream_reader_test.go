// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"errors"
	"io"
	"math/bits"
	"strings"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

type streamReadHandler struct {
	testHandler
	introduced []zqic.StreamID
}

func (h *streamReadHandler) OnStream(_ *zqic.ConnState, id zqic.StreamID) {
	h.introduced = append(h.introduced, id)
}

func transferReadPacket(t *testing.T, from, to *zqic.ApplicationFlight, at time.Time) {
	t.Helper()
	var wire, scratch [1200]byte
	p, data := appPrepare(t, from, wire[:], at)
	appSent(t, appPublish(t, p, at), len(data))
	if err := to.OpenPacket(scratch[:], data, 1, at); err != nil {
		t.Fatal(err)
	}
}

func TestStreamReaderHoldsCredit(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reader zqic.Role
		writer zqic.Role
	}{
		{"client", zqic.ClientRole, zqic.ServerRole},
		{"server", zqic.ServerRole, zqic.ClientRole},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local, peer := appParams(), appParams()
			local.InitialMaxData = 8
			local.InitialMaxStreamDataBL, local.InitialMaxStreamDataBR, local.InitialMaxStreamDataUni = 8, 8, 8
			h := new(streamReadHandler)
			cfg := appConfig(t, tc.reader, local, peer, h)
			cfg.StreamBufferSize = 8
			var reader zqic.StreamReader
			wakes := 0
			cfg.OnReadable = func(r zqic.StreamReader) {
				if len(h.introduced) != 1 || h.introduced[0] != r.ID() {
					t.Fatal("stream became readable before introduction")
				}
				reader = r
				wakes++
			}
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			sender := appFlight(t, tc.writer, peer, local, nil)
			s, err := sender.OpenUniStream()
			if err != nil || !sender.SendStream(s.ID, 0, []byte("abcdefgh"), false) {
				t.Fatal("initial write", err)
			}
			now := time.Unix(1, 0)
			transferReadPacket(t, sender, f, now)
			a, b, err := reader.Peek()
			if err != nil || string(a) != "abcdefgh" || len(b) != 0 || wakes != 1 || len(h.streamData) != 0 {
				t.Fatal("held prefix", string(a), string(b), wakes, err)
			}
			alias, err := f.StreamReader(s.ID)
			if err != nil || alias != reader || reader.Consume(-1) != zqic.ErrOutOfWindow || reader.Consume(9) != zqic.ErrOutOfWindow {
				t.Fatal("reader lookup or refused consumption", err)
			}
			transferReadPacket(t, f, sender, now.Add(30*time.Millisecond))
			last := []byte("ijklmn")
			if sender.SendStream(s.ID, 8, last, true) {
				t.Fatal("packet acknowledgment released unread bytes")
			}
			if err := alias.Consume(6); err != nil || sender.SendStream(s.ID, 8, last, true) {
				t.Fatal("grant visible before publication", err)
			}
			transferReadPacket(t, f, sender, now.Add(31*time.Millisecond))
			if !sender.SendStream(s.ID, 8, last, true) {
				t.Fatal("published credit did not admit suffix")
			}
			transferReadPacket(t, sender, f, now.Add(32*time.Millisecond))
			a, b, err = reader.Peek()
			if err != nil || string(a) != "gh" || string(b) != "ijklmn" || len(a) != cap(a) || len(b) != cap(b) || wakes != 1 {
				t.Fatal("wrapped final bytes", string(a), string(b), wakes, err)
			}
			if err := reader.Consume(2); err != nil {
				t.Fatal(err)
			}
			if a, _, err := alias.Peek(); err != nil || string(a) != "ijklmn" {
				t.Fatal("FIN overtook the unread suffix", string(a), err)
			}
			if err := alias.Consume(len(last)); err != nil {
				t.Fatal(err)
			}
			transferReadPacket(t, f, sender, now.Add(65*time.Millisecond))
			if _, _, err := reader.Peek(); err != io.EOF || wakes != 1 {
				t.Fatal("terminal result", err, wakes)
			}
		})
	}
}

func TestStreamReaderGapAndReset(t *testing.T) {
	now := time.Unix(2, 0)
	p := appParams()
	p.ReliableResetEnabled = true
	h := new(testHandler)
	cfg := appConfig(t, zqic.ClientRole, p, p, h)
	wakes := 0
	cfg.OnReadable = func(zqic.StreamReader) { wakes++ }
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	uni, err := f.OpenUniStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.StreamReader(uni.ID); err != zqic.ErrInvalidTransition {
		t.Fatal("send-only reader", err)
	}
	if _, err := f.StreamReader(11); err != zqic.ErrInvalidTransition {
		t.Fatal("lookup opened an unseen stream", err)
	}
	s, err := f.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	r, err := f.StreamReader(s.ID)
	if err != nil {
		t.Fatal(err)
	}
	id := uint64(s.ID)
	pn := int64(0)
	receive := func(data []byte) {
		t.Helper()
		if err := f.Receive(pn, data, now); err != nil {
			t.Fatal(err)
		}
		pn++
	}
	receive(appStream(id, 1, "b", false))
	if _, _, err := r.Peek(); err != iox.ErrWouldBlock || wakes != 0 || r.Consume(1) != zqic.ErrOutOfWindow {
		t.Fatal("gap", err, wakes)
	}
	receive(appStream(id, 0, "a", false))
	receive(appStream(id, 1, "b", false))
	if err := r.Consume(2); err != nil || wakes != 1 {
		t.Fatal("consume after gap filled", err, wakes)
	}
	receive(appStream(id, 2, "cdefgh", true))
	if wakes != 2 || s.RecvState != zqic.StreamRecvDataRecvd || s.IsTerminal() {
		t.Fatal("fully received, paused reader", wakes, s.RecvState)
	}
	var buf [64]byte
	reset := zqic.NewPacketBuilder(buf[:], len(buf))
	if !reset.WriteResetStreamAt(zqic.ResetStreamAtFrame{StreamID: id, ErrorCode: 37, FinalSize: 8, ReliableSize: 4}) {
		t.Fatal("reset fixture")
	}
	receive(reset.Bytes())
	a, b, err := r.Peek()
	if err != nil || string(a) != "cd" || len(b) != 0 || cap(a) != len(a) || r.Consume(3) != zqic.ErrOutOfWindow {
		t.Fatal("reliable prefix", string(a), err)
	}
	if err := r.Consume(2); err != nil {
		t.Fatal(err)
	}
	_, _, err = r.Peek()
	var resetErr zqic.StreamResetError
	if !errors.As(err, &resetErr) || resetErr.Code != 37 || wakes != 2 || len(h.streamData) != 0 || h.resetCode != 0 {
		t.Fatal("reset after reliable prefix", err, wakes)
	}
	if err := f.Close(0, nil, now); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.Peek(); err != zqic.ErrInvalidTransition || r.Consume(0) != zqic.ErrInvalidTransition {
		t.Fatal("retired reader", err)
	}
}

func TestStreamReaderReadableAcrossGapAndConsumption(t *testing.T) {
	p := appParams()
	cfg := appConfig(t, zqic.ServerRole, p, p, nil)
	var seen []string
	cfg.OnReadable = func(r zqic.StreamReader) {
		a, b, err := r.Peek()
		if err != nil {
			t.Fatal(err)
		}
		seen = append(seen, string(a)+string(b))
		if len(seen) == 1 && r.Readable(5) != iox.ErrWouldBlock {
			t.Fatal("second wait should include two more bytes")
		}
	}
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s, err := f.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	r, err := f.StreamReader(s.ID)
	if err != nil {
		t.Fatal(err)
	}
	var pn int64
	put := func(off uint64, data string) {
		t.Helper()
		if err := f.Receive(pn, appStream(uint64(s.ID), off, data, false), time.Unix(1, 0)); err != nil {
			t.Fatal(err)
		}
		pn++
	}
	if err := r.Readable(4); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	put(0, "ab")
	alias := r
	if alias.Readable(5) != iox.ErrWouldBlock || r.Consume(2) != nil {
		t.Fatal("replace wait and drain via the shared cursor")
	}
	for _, n := range []int{-1, 0, cfg.StreamBufferSize + 1} {
		if err := r.Readable(n); err != zqic.ErrOutOfWindow {
			t.Fatal(n, err)
		}
	}
	put(4, "e")
	put(2, "c")
	put(2, "c")
	if len(seen) != 0 {
		t.Fatal("woke before the gap closed", seen)
	}
	put(3, "d")
	put(5, "f")
	if len(seen) != 1 || seen[0] != "cde" {
		t.Fatal("wait moved when the cursor advanced", seen)
	}
	put(6, "g")
	put(6, "g")
	if len(seen) != 2 || seen[1] != "cdefg" {
		t.Fatal("wait registered from the callback", seen)
	}
	if r.Readable(7) != iox.ErrWouldBlock || alias.Readable(5) != nil {
		t.Fatal("replace a pending wait with an already readable prefix")
	}
	put(7, "hi")
	if len(seen) != 2 || r.Consume(7) != nil {
		t.Fatal("settled wait fired again", seen)
	}
	put(9, "j")
	if len(seen) != 3 || seen[2] != "j" {
		t.Fatal("draining failed to rearm ordinary readability", seen)
	}
	if err := r.StopRead(3); err != nil || r.Readable(1) != io.ErrClosedPipe {
		t.Fatal("stopped reader", err)
	}
	if err := f.Close(0, nil, time.Unix(2, 0)); err != nil || r.Readable(1) != zqic.ErrInvalidTransition {
		t.Fatal("closed connection", err)
	}
	if err := (zqic.StreamReader{}).Readable(1); err != zqic.ErrInvalidTransition {
		t.Fatal("zero reader", err)
	}
}

func TestStreamReaderReadableAtIntroduction(t *testing.T) {
	for _, tc := range []struct {
		name string
		off  uint64
		data string
		want error
	}{
		{"data and FIN", 0, "x", nil},
		{"empty FIN", 0, "", io.EOF},
		{"FIN beyond gap", 1, "", iox.ErrWouldBlock},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := appParams()
			h := new(closingStreamHandler)
			cfg := appConfig(t, zqic.ServerRole, p, p, h)
			var opens, wakes int
			cfg.OnReadable = func(zqic.StreamReader) { wakes++ }
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			h.onOpen = func() {
				opens++
				r, err := f.StreamReader(2)
				if err != nil {
					t.Fatal(err)
				}
				if err := r.Readable(1); err != tc.want {
					t.Fatalf("Readable(1) = %v, want %v", err, tc.want)
				}
				a, b, err := r.Peek()
				if err != tc.want || string(a) != tc.data || len(b) != 0 {
					t.Fatalf("Peek() = %q %q %v, want %q and %v", a, b, err, tc.data, tc.want)
				}
				if tc.off == 0 && r.Readable(2) != io.EOF {
					t.Fatal("first frame already contains the entire stream")
				}
			}
			now := time.Unix(1, 0)
			if err := f.Receive(0, appStream(2, tc.off, tc.data, true), now); err != nil {
				t.Fatal(err)
			}
			if tc.off != 0 {
				if wakes != 0 {
					t.Fatal("woke before the gap closed")
				}
				if err := f.Receive(1, appStream(2, 0, "x", false), now); err != nil {
					t.Fatal(err)
				}
			}
			if opens != 1 || wakes != 1 {
				t.Fatal("stream introductions and readable notifications", opens, wakes)
			}
		})
	}
}

func TestStreamReaderReadableDrainedAtIntroduction(t *testing.T) {
	for _, next := range []string{"ordinary", "replacement"} {
		t.Run(next, func(t *testing.T) {
			h := new(testHandler)
			cfg := appConfig(t, zqic.ServerRole, appParams(), appParams(), h)
			wakes := 0
			cfg.OnReadable = func(r zqic.StreamReader) {
				wakes++
				if wakes == 1 {
					if _, _, err := r.Peek(); err != iox.ErrWouldBlock {
						t.Fatal("drained reader", err)
					}
					if next == "replacement" && r.Readable(2) != iox.ErrWouldBlock {
						t.Fatal("could not replace the wait")
					}
				}
			}
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Unix(1, 0)
			// Stream 6 opens stream 2 before the peer names it.
			if err := f.Receive(0, appStream(6, 0, "", false), now); err != nil {
				t.Fatal(err)
			}
			r, err := f.StreamReader(2)
			if err != nil {
				t.Fatal(err)
			}
			if err := r.Readable(4); err != iox.ErrWouldBlock {
				t.Fatal("wait on implicit stream", err)
			}
			h.onStream = func(id zqic.StreamID) {
				other, err := f.StreamReader(id)
				if err != nil {
					t.Fatal(err)
				}
				if err := other.Consume(4); err != nil {
					t.Fatal("drain during introduction", id, err)
				}
			}
			put := func(pn int64, off uint64, data string, want int) {
				t.Helper()
				if err := f.Receive(pn, appStream(2, off, data, false), now); err != nil {
					t.Fatal(err)
				}
				if wakes != want {
					t.Fatalf("after %q at %d got %d wakes, want %d", data, off, wakes, want)
				}
			}
			put(1, 0, "abcd", 1)
			put(2, 0, "abcd", 1)
			put(3, 4, "", 1)
			if next == "replacement" {
				put(4, 4, "e", 1)
				put(5, 5, "f", 2)
			} else {
				put(4, 4, "e", 2)
			}
		})
	}
}

func TestStreamReaderReadableShortEnd(t *testing.T) {
	for _, end := range []string{"FIN", "reset", "reliable reset"} {
		t.Run(end, func(t *testing.T) {
			p := appParams()
			p.ReliableResetEnabled = true
			cfg := appConfig(t, zqic.ClientRole, p, p, nil)
			wakes := 0
			cfg.OnReadable = func(zqic.StreamReader) { wakes++ }
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			s, err := f.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			r, err := f.StreamReader(s.ID)
			if err != nil {
				t.Fatal(err)
			}
			var pn int64
			put := func(frame []byte) {
				t.Helper()
				if err := f.Receive(pn, frame, time.Unix(1, 0)); err != nil {
					t.Fatal(err)
				}
				pn++
			}
			if err := r.Readable(6); err != iox.ErrWouldBlock {
				t.Fatal(err)
			}
			id := uint64(s.ID)
			put(appStream(id, 0, "ab", false))
			put(appStream(id, 3, "d", end == "FIN"))
			switch end {
			case "reset":
				put([]byte{byte(zqic.FrameResetStream), byte(id), 37, 5})
			case "reliable reset":
				var buf [32]byte
				reset := zqic.NewPacketBuilder(buf[:], len(buf))
				if !reset.WriteResetStreamAt(zqic.ResetStreamAtFrame{StreamID: id, ErrorCode: 37, FinalSize: 5, ReliableSize: 4}) {
					t.Fatal("reliable reset fixture")
				}
				put(reset.Bytes())
			}
			if end != "reset" {
				if wakes != 0 || r.Readable(6) != iox.ErrWouldBlock {
					t.Fatal("terminal offset still has a gap", wakes)
				}
				put(appStream(id, 2, "c", false))
				put(appStream(id, 2, "c", false))
			}
			want := error(zqic.StreamResetError{Code: 37})
			if end == "FIN" {
				want = io.EOF
			}
			if got := r.Readable(6); wakes != 1 || got != want {
				t.Fatalf("short end: %v, want %v, callbacks %d", got, want, wakes)
			}
			if end != "reset" {
				a, b, err := r.Peek()
				if err != nil || string(a)+string(b) != "abcd" || r.Readable(4) != nil || r.Consume(4) != nil {
					t.Fatal("terminal prefix", string(a), string(b), err)
				}
			}
			if a, b, err := r.Peek(); len(a)+len(b) != 0 || err != want || r.Readable(1) != want {
				t.Fatal("end after consumption", a, b, err)
			}
		})
	}
}

func TestStreamReaderResetObservations(t *testing.T) {
	for _, mode := range []string{"ordinary", "shorter promise", "local stop"} {
		t.Run(mode, func(t *testing.T) {
			p := appParams()
			p.ReliableResetEnabled = true
			f, s, r := stopFlight(t, zqic.ClientRole, p, func(zqic.StreamReader) {})
			now := time.Unix(1, 0)
			id := uint64(s.ID)
			// Exercise a code outside the runtime's small integer table.
			want := zqic.StreamResetError{Code: zqic.MaxVarint}
			alias := r
			receive := func(pn int64, frame []byte) {
				t.Helper()
				if err := f.Receive(pn, frame, now); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "ordinary" {
				receive(0, appResetCode(id, 2, want.Code))
			} else {
				receive(0, appResetAtCode(id, 4, 2, want.Code))
				receive(1, appStream(id, 0, "ab", false))
				if n := testing.AllocsPerRun(100, func() {
					if err := r.Readable(3); err != want {
						t.Fatal("short read", err)
					}
				}); n != 0 {
					t.Errorf("repeated short read allocated %g times", n)
				}
				if mode == "local stop" {
					if err := alias.StopRead(7); err != nil || r.Readable(1) != io.ErrClosedPipe {
						t.Fatal("stop with unread bytes", err)
					}
					return
				}
				receive(2, appResetAtCode(id, 4, 1, want.Code))
				a, b, err := alias.Peek()
				if err != nil || string(a)+string(b) != "a" || alias.Consume(1) != nil {
					t.Fatal("shortened prefix", a, b, err)
				}
			}
			if n := testing.AllocsPerRun(100, func() {
				if _, _, err := r.Peek(); err != want || alias.Readable(1) != want || r.StopRead(7) != want {
					t.Fatal("terminal reset", err)
				}
			}); n != 0 {
				t.Errorf("repeated reset observations allocated %g times", n)
			}
		})
	}
}

func TestStreamReaderTerminalWakeAndSibling(t *testing.T) {
	now := time.Unix(3, 0)
	p := appParams()
	h := new(streamReadHandler)
	cfg := appConfig(t, zqic.ServerRole, p, p, h)
	var held zqic.StreamReader
	var events []zqic.StreamID
	cfg.OnReadable = func(r zqic.StreamReader) {
		events = append(events, r.ID())
		switch r.ID() {
		case 2:
			held = r
		case 6:
			a, b, err := r.Peek()
			if string(a)+string(b) != "other" || err != nil || r.Consume(len(a)+len(b)) != nil {
				t.Fatal("could not drain sibling in its callback", err)
			}
			if _, _, err := r.Peek(); err != io.EOF {
				t.Fatal("sibling EOF", err)
			}
		case 10:
			if _, _, err := r.Peek(); err != io.EOF {
				t.Fatal("empty stream EOF", err)
			}
		case 14:
			var reset zqic.StreamResetError
			if _, _, err := r.Peek(); !errors.As(err, &reset) || reset.Code != 23 {
				t.Fatal("reset was the first readable event", err)
			}
		default:
			t.Fatal("unexpected stream", r.ID())
		}
	}
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	frames := [][]byte{
		appStream(2, 0, "hold", true), appStream(6, 0, "other", true), appStream(10, 0, "", true),
		{byte(zqic.FrameResetStream), 2, 17, 4}, {byte(zqic.FrameResetStream), 2, 17, 4},
		{byte(zqic.FrameResetStream), 14, 23, 7},
	}
	for i, frame := range frames {
		if err := f.Receive(int64(i), frame, now); err != nil {
			t.Fatal(err)
		}
	}
	var reset zqic.StreamResetError
	if _, _, err := held.Peek(); !errors.As(err, &reset) || reset.Code != 17 || held.Consume(1) != zqic.ErrOutOfWindow {
		t.Fatal("ordinary reset must abandon unread bytes", err)
	}
	if len(events) != 4 || events[0] != 2 || events[1] != 6 || events[2] != 10 || events[3] != 14 || len(h.introduced) != 4 || h.resetCode != 0 {
		t.Fatal("receive callbacks", events, h.introduced, h.resetCode)
	}
	var zero zqic.StreamReader
	if _, _, err := zero.Peek(); err != zqic.ErrInvalidTransition || zero.Consume(0) != zqic.ErrInvalidTransition {
		t.Fatal("zero reader", err)
	}
	legacy := appFlight(t, zqic.ClientRole, p, p, nil)
	s, err := legacy.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.StreamReader(s.ID); err != zqic.ErrInvalidTransition {
		t.Fatal("reader acquired on a push flight", err)
	}
}

func TestStreamReaderSparseFrontierAcrossConsumption(t *testing.T) {
	p := appParams()
	cfg := appConfig(t, zqic.ClientRole, p, p, nil)
	cfg.StreamBufferSize = 64
	cfg.OnReadable = func(zqic.StreamReader) {}
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s, err := f.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	r, err := f.StreamReader(s.ID)
	if err != nil {
		t.Fatal(err)
	}
	pn := int64(0)
	put := func(i int, payload string) {
		t.Helper()
		if err := f.Receive(pn, appStream(uint64(s.ID), uint64(i), payload, false), time.Unix(4, 0)); err != nil {
			t.Fatal(err)
		}
		pn++
	}
	put(0, "0123")
	for i := 5; i < 32; i += 2 {
		put(i, "x")
	}
	if a, _, err := r.Peek(); err != nil || string(a) != "0123" || r.Consume(3) != nil {
		t.Fatal("migration to bitmap lost the readable prefix", string(a), err)
	}
	for i := 30; i >= 6; i -= 2 {
		put(i, "o")
	}
	if a, _, err := r.Peek(); err != nil || string(a) != "3" {
		t.Fatal("data across the gap was exposed", string(a), err)
	}
	put(4, "o")
	if a, _, err := r.Peek(); err != nil || string(a) != "3"+strings.Repeat("ox", 14) || r.Consume(29) != nil {
		t.Fatal("failed to advance across sparse history", string(a), err)
	}
	if _, _, err := r.Peek(); err != iox.ErrWouldBlock {
		t.Fatal("sparse ring did not drain", err)
	}
	put(32, "z")
	if a, _, err := r.Peek(); err != nil || string(a) != "z" {
		t.Fatal("ring reuse after full drain", string(a), err)
	}
}

func TestStreamReaderRetransmissionAcrossWrap(t *testing.T) {
	for _, tc := range []struct {
		name  string
		start uint64
		off   uint64
	}{
		{"inline previous", 129, 0},
		{"inline current", 129, 129},
		{"sparse previous", 97, 0},
		{"sparse current", 97, 129},
		{"beyond written end", 97, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local := appParams()
			local.InitialMaxStreamDataBL = 128
			f, st, r := stopFlight(t, zqic.ClientRole, local, func(zqic.StreamReader) {})
			now := time.Unix(5, 0)
			var pn int64
			put := func(offset uint64, data string) error {
				pn++
				return f.Receive(pn, appStream(uint64(st.ID), offset, data, false), now)
			}
			if err := put(0, strings.Repeat("a", 96)); err != nil {
				t.Fatal(err)
			}
			if err := r.Consume(96); err != nil {
				t.Fatal(err)
			}
			var wire [1200]byte
			p, data := appPrepare(t, f, wire[:], now)
			appSent(t, appPublish(t, p, now), len(data))
			for i := tc.start; i < 136; i += 2 {
				if err := put(i, "b"); err != nil {
					t.Fatal(i, err)
				}
			}
			// Offset 128 is missing, so 0 survives. Offset 129 replaced 1.
			// Offset 136 is past the last write, so 8 also survives.
			if err := put(0, "a!a!a!a!a"); err != nil {
				t.Fatal("overwritten byte compared", err)
			}
			if err := put(129, "b"); err != nil {
				t.Fatal("matching retransmission", err)
			}
			if err := put(tc.off, "!"); !errors.Is(err, zqic.TransportCloseError{Code: zqic.ProtocolViolation}) {
				t.Fatal("conflicting resident byte", err)
			}
		})
	}
}

func TestStreamReaderLeastDistinguishingInput(t *testing.T) {
	const source = "abcd"
	const width = len(source)
	const masks = 1 << width
	var lengths [masks][masks]int
	for original := range masks {
		for extra := range masks {
			p := appParams()
			cfg := appConfig(t, zqic.ClientRole, p, p, nil)
			cfg.OnReadable = func(zqic.StreamReader) {}
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			s, err := f.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			r, err := f.StreamReader(s.ID)
			if err != nil {
				t.Fatal(err)
			}
			pn := int64(0)
			for _, supply := range [...]int{original, extra} {
				for i := width - 1; i >= 0; i-- {
					if supply&(1<<i) != 0 {
						if err := f.Receive(pn, appStream(uint64(s.ID), uint64(i), source[i:i+1], false), time.Unix(1, 0)); err != nil {
							t.Fatal(err)
						}
						pn++
					}
				}
			}
			a, b, err := r.Peek()
			n := len(a) + len(b)
			if n == 0 && err != iox.ErrWouldBlock || n != 0 && err != nil || string(a)+string(b) != source[:n] {
				t.Fatal("observed prefix", original, extra, n, err)
			}
			lengths[original][extra] = n
		}
	}
	for p := range masks {
		for q := p + 1; q < masks; q++ {
			first := bits.TrailingZeros(uint(p ^ q))
			holes := ((1 << first) - 1) &^ p
			if lengths[p][holes] == lengths[q][holes] {
				t.Fatalf("filling %03b failed to distinguish %03b and %03b", holes, p, q)
			}
			for x := range masks {
				if lengths[p][x] != lengths[q][x] && x&holes != holes {
					t.Fatalf("input %03b distinguished %03b and %03b without %03b", x, p, q, holes)
				}
			}
		}
	}
	for budget, want := range [...]int{5, 11, 15, 16, 16} {
		var code [masks]int
		classes := make(map[int]bool)
		for p := range masks {
			var missing int
			for i := 0; i < width && missing <= budget; i++ {
				if p&(1<<i) == 0 {
					code[p] |= 1 << i
					missing++
				}
			}
			classes[code[p]] = true
			for q := 0; q < p; q++ {
				equal := true
				for x := range masks {
					if bits.OnesCount(uint(x)) <= budget && lengths[p][x] != lengths[q][x] {
						equal = false
						break
					}
				}
				if equal != (code[p] == code[q]) {
					t.Fatalf("histories %04b, %04b, byte budget %d: observed equality %v", p, q, budget, equal)
				}
			}
		}
		if len(classes) != want {
			t.Fatalf("byte budget %d: got %d observable classes, want %d", budget, len(classes), want)
		}
	}
}

func TestStreamReaderPeekAndConsumeAllocs(t *testing.T) {
	p := appParams()
	cfg := appConfig(t, zqic.ClientRole, p, p, nil)
	cfg.OnReadable = func(zqic.StreamReader) {}
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s, err := f.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	r, err := f.StreamReader(s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Receive(0, appStream(uint64(s.ID), 0, strings.Repeat("x", 64), false), time.Unix(1, 0)); err != nil {
		t.Fatal(err)
	}
	if got := testing.AllocsPerRun(32, func() {
		a, _, err := r.Peek()
		if err != nil || len(a) == 0 || r.Consume(1) != nil {
			t.Fatal("read operation failed")
		}
	}); got != 0 {
		t.Fatalf("Peek and Consume allocated %g times per call", got)
	}
}
