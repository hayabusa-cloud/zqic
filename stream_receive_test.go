// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

type firstFINHandler struct {
	testHandler
	data func([]byte, bool)
}

func (h *firstFINHandler) OnStreamData(_ *zqic.ConnState, _ zqic.StreamID, p []byte, fin bool) {
	h.data(p, fin)
}

func TestStreamReceiveFirstFIN(t *testing.T) {
	for _, stop := range []string{"none", "introduction", "data"} {
		t.Run(stop, func(t *testing.T) {
			local := appParams()
			local.InitialMaxData = 3
			h := new(firstFINHandler)
			f := appFlight(t, zqic.ClientRole, local, appParams(), h)
			now := time.Unix(1, 0)
			payload := append(appStream(1, 0, "abc", true), byte(zqic.FramePing))
			var introductions, deliveries int
			h.onStream = func(id zqic.StreamID) {
				introductions++
				if stop == "introduction" {
					if err := f.StopRead(id, 7); err != nil {
						t.Fatal(err)
					}
				}
			}
			h.data = func(p []byte, fin bool) {
				deliveries++
				if introductions != 1 || stop == "introduction" || !fin || string(p) != "abc" {
					t.Fatal("delivery", introductions, string(p), fin)
				}
				if cap(p) != len(p) || &p[0] != &payload[len(payload)-4] {
					t.Error("expected a borrow bounded by the STREAM frame")
				}
				if stop == "data" {
					if err := f.StopRead(1, 7); err != nil {
						t.Fatal(err)
					}
				}
			}
			for pn := range int64(2) {
				if err := f.Receive(pn, payload, now); err != nil {
					t.Fatal(err)
				}
			}
			if introductions != 1 || stop != "introduction" && deliveries != 1 {
				t.Fatal("callback counts", introductions, deliveries)
			}
			if !f.SendStream(1, 0, []byte("reply"), true) {
				t.Fatal("reply refused")
			}
			var buf [1200]byte
			_, wire := appPrepare(t, f, buf[:], now)
			keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
			_, frames := stopFrames(t, keys, wire, now)
			var grants int
			for _, fr := range frames {
				switch fr.Type {
				case zqic.FrameStopSending:
					t.Fatal("stop after complete FIN")
				case zqic.FrameMaxData:
					grants++
					if fr.Length != 6 {
						t.Fatal("connection limit", fr.Length)
					}
				}
			}
			if grants != 1 {
				t.Fatal("connection grants", grants)
			}
		})
	}
}

func TestStreamReceiveFirstFINReader(t *testing.T) {
	body := strings.Repeat("abcd", 24)
	for _, mode := range []string{"complete", "gap", "empty-tail", "conflict", "short-gap", "suffix-conflict", "stop"} {
		t.Run(mode, func(t *testing.T) {
			local := appParams()
			local.InitialMaxData, local.InitialMaxStreamDataBR = uint64(len(body)), uint64(len(body))
			cfg := appConfig(t, zqic.ServerRole, local, appParams(), nil)
			var r zqic.StreamReader
			cfg.OnReadable = func(rd zqic.StreamReader) { r = rd }
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			var pn int64
			receive := func(off int, data string, fin bool) {
				t.Helper()
				packet := appStream(0, uint64(off), data, fin)
				if err := f.Receive(pn, packet, time.Unix(1, 0)); err != nil {
					t.Fatal(err)
				}
				clear(packet)
				pn++
			}
			consume := func(want string) {
				t.Helper()
				a, b, err := r.Peek()
				if err != nil || string(a) != want || len(b) != 0 {
					t.Fatalf("peek %q %q %v, want %q", a, b, err, want)
				}
				if err := r.Consume(len(want)); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "complete" {
				receive(0, body, true)
				consume(body)
			} else {
				end := len(body) - 1
				switch mode {
				case "empty-tail":
					end++
				case "short-gap", "suffix-conflict", "stop":
					end = 17 // Nine gaps in the first word, followed by a known suffix.
				}
				receive(end, body[end:], true)
				// More gaps than the inline table can hold, all below FIN.
				for i := 1; i < end; i += 2 {
					receive(i, body[i:i+1], false)
				}
				switch mode {
				case "suffix-conflict":
					// A word omitted from the bitmap still holds resident data.
					bad := body[:len(body)-1] + "X"
					err := f.Receive(pn, appStream(0, 0, bad, false), time.Unix(1, 0))
					if err != (zqic.TransportCloseError{Code: zqic.ProtocolViolation}) {
						t.Fatal("suffix conflict", err)
					}
					return
				case "stop":
					if err := f.StopRead(0, 3); err != nil {
						t.Fatal(err)
					}
					receive(0, body, false)
					now := time.Unix(1, 0)
					var buf [1200]byte
					_, wire := appPrepare(t, f, buf[:], now)
					keys := appConfig(t, zqic.ClientRole, appParams(), local, nil).Keys
					_, frames := stopFrames(t, keys, wire, now)
					for _, fr := range frames {
						if fr.Type == zqic.FrameStopSending {
							t.Fatal("stop still pending after gap fill")
						}
					}
					return
				}
				receive(0, body[:1], false)
				consume(body[:2])
				if mode == "conflict" {
					err := f.Receive(pn, appStream(0, 1, "X", false), time.Unix(1, 0))
					if err != (zqic.TransportCloseError{Code: zqic.ProtocolViolation}) {
						t.Fatal("consumed overlap", err)
					}
					return
				}
				receive(0, body, false)
				consume(body[2:])
			}
			if _, _, err := r.Peek(); err != io.EOF {
				t.Fatal("after FIN", err)
			}
		})
	}
}

func appReset(id, final uint64) []byte {
	return appResetCode(id, final, 7)
}

func appResetCode(id, final, code uint64) []byte {
	frame := zqic.AppendVarint([]byte{byte(zqic.FrameResetStream)}, id)
	return zqic.AppendVarint(zqic.AppendVarint(frame, code), final)
}

func appResetAt(id, final, keep uint64) []byte {
	return appResetAtCode(id, final, keep, 7)
}

func appResetAtCode(id, final, keep, code uint64) []byte {
	var buf [40]byte
	b := zqic.NewPacketBuilder(buf[:], len(buf))
	if !b.WriteResetStreamAt(zqic.ResetStreamAtFrame{StreamID: id, ErrorCode: code, FinalSize: final, ReliableSize: keep}) {
		panic("reliable reset fixture")
	}
	return b.Bytes()
}

func TestStreamReceiveFirstReset(t *testing.T) {
	for _, tc := range []struct {
		name  string
		frame []byte
		stop  bool
	}{
		{"read", appReset(0, 4), false},
		{"stop", appReset(0, 4), true},
		{"read-at-zero", appResetAt(0, 4, 0), false},
		{"stop-at-zero", appResetAt(0, 4, 0), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local := appParams()
			local.InitialMaxData = 4
			local.ReliableResetEnabled = true
			h := new(testHandler)
			cfg := appConfig(t, zqic.ServerRole, local, appParams(), h)
			var opens, wakes int
			cfg.OnReadable = func(r zqic.StreamReader) {
				wakes++
				if _, _, err := r.Peek(); err != (zqic.StreamResetError{Code: 7}) || opens != 1 {
					t.Fatal("reset notification", opens, err)
				}
			}
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			h.onStream = func(id zqic.StreamID) {
				opens++
				r, err := f.StreamReader(id)
				if err != nil {
					t.Fatal(err)
				}
				if err := r.Readable(1); err != iox.ErrWouldBlock {
					t.Fatal("reader during introduction", err)
				}
				if tc.stop {
					if err := r.StopRead(3); err != nil {
						t.Fatal(err)
					}
				}
			}
			now := time.Unix(1, 0)
			for pn := range int64(2) {
				if err := f.Receive(pn, tc.frame, now); err != nil {
					t.Fatal(err)
				}
			}
			if opens != 1 || !tc.stop && wakes != 1 || tc.stop && wakes != 0 {
				t.Fatal("callback counts", opens, wakes)
			}
			if !f.SendStream(0, 0, []byte("reply"), true) {
				t.Fatal("reply refused")
			}
			var buf [1200]byte
			_, wire := appPrepare(t, f, buf[:], now)
			keys := appConfig(t, zqic.ClientRole, appParams(), local, nil).Keys
			checkResetGrant(t, keys, wire, now, 8)
		})
	}
}

func TestStreamReceiveFirstReliableReset(t *testing.T) {
	const body = "abcdefghijklmnopqrstu"
	for _, mode := range []string{"deliver", "conflict"} {
		t.Run(mode, func(t *testing.T) {
			local := appParams()
			local.ReliableResetEnabled = true
			h := new(testHandler)
			f := appFlight(t, zqic.ClientRole, local, appParams(), h)
			now := time.Unix(1, 0)
			if err := f.Receive(0, appResetAt(1, uint64(len(body)), 2), now); err != nil {
				t.Fatal(err)
			}
			// While byte zero is missing, even bytes beyond the promised
			// prefix participate in reassembly and overlap checks.
			pn := int64(1)
			for i := 2; i < len(body); i += 2 {
				if err := f.Receive(pn, appStream(1, uint64(i), body[i:i+1], false), now); err != nil {
					t.Fatal(err)
				}
				pn++
			}
			if len(h.streamData) != 0 || h.resetCode != 0 {
				t.Fatal("delivery before gap fill")
			}
			if mode == "conflict" {
				err := f.Receive(pn, appStream(1, 20, "X", false), now)
				if err != (zqic.TransportCloseError{Code: zqic.ProtocolViolation}) {
					t.Fatal("conflicting suffix", err)
				}
				return
			}
			if err := f.Receive(pn, appStream(1, 0, body, true), now); err != nil {
				t.Fatal(err)
			}
			if string(h.streamData) != body[:2] || h.streamFin || h.resetStreamID != 1 || h.resetCode != 7 {
				t.Fatal("reliable prefix", string(h.streamData), h.streamFin, h.resetStreamID, h.resetCode)
			}
		})
	}
}

func TestStreamReceiveResetBeforePayload(t *testing.T) {
	for _, mode := range []string{"eager", "stop", "reader"} {
		t.Run(mode, func(t *testing.T) {
			local := appParams()
			local.ReliableResetEnabled = true
			h := new(firstFINHandler)
			cfg := appConfig(t, zqic.ClientRole, local, appParams(), h)
			var reader zqic.StreamReader
			if mode == "reader" {
				cfg.OnReadable = func(r zqic.StreamReader) { reader = r }
			}
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			payload := appStream(1, 0, "abcdef", true)
			var calls int
			h.data = func(p []byte, fin bool) {
				calls++
				if fin || string(p) != "ab" || cap(p) != 2 || &p[0] != &payload[len(payload)-6] || h.resetCode != 0 {
					t.Fatal("expected a bounded borrow before reset", string(p), cap(p), fin, h.resetCode)
				}
				if mode == "stop" {
					if err := f.StopRead(1, 9); err != nil {
						t.Fatal(err)
					}
				}
			}
			// An empty FIN and a reordered larger promise add no bytes.
			for i, p := range [][]byte{appResetAt(1, 6, 4), appStream(1, 6, "", true),
				appResetAt(1, 6, 2), appResetAt(1, 6, 4), payload} {
				if err := f.Receive(int64(i), p, time.Unix(1, 0)); err != nil {
					t.Fatal(i, err)
				}
			}
			clear(payload)
			if mode == "reader" {
				if final, ok := reader.FinalSize(); !ok || final != 6 || calls != 0 || h.resetCode != 0 {
					t.Fatal("retained delivery", final, ok, calls, h.resetCode)
				}
				a, b, err := reader.Peek()
				if err != nil || string(a) != "ab" || len(b) != 0 {
					t.Fatal("prefix after packet reuse", string(a), len(b), err)
				}
				if err := reader.Consume(2); err != nil {
					t.Fatal(err)
				}
				if _, _, err := reader.Peek(); err != (zqic.StreamResetError{Code: 7}) {
					t.Fatal("terminal result", err)
				}
			} else if calls != 1 || mode == "eager" && h.resetCode != 7 || mode == "stop" && h.resetCode != 0 {
				t.Fatal("eager delivery", calls, h.resetCode)
			}
		})
	}
}

func TestStreamReceiveResetOrder(t *testing.T) {
	local := appParams()
	local.InitialMaxData = 8
	local.ReliableResetEnabled = true
	for _, first := range []uint64{8, 7} {
		h := new(testHandler)
		f := appFlight(t, zqic.ClientRole, local, appParams(), h)
		now := time.Unix(1, 0)
		if err := f.Receive(0, appResetAt(1, first, 1), now); err != nil {
			t.Fatal(err)
		}
		// Each reset holds one byte until its missing prefix arrives.
		// Settle the grant for the first suffix before charging the next end.
		var buf [1200]byte
		p, wire := appPrepare(t, f, buf[:], now)
		keys := appConfig(t, zqic.ServerRole, appParams(), local, nil).Keys
		checkResetGrant(t, keys, wire, now, 8+first-1)
		appSent(t, appPublish(t, p, now), len(wire))
		err := f.Receive(1, appResetAt(5, 15-first, 1), now)
		if first == 7 {
			if err != (zqic.TransportCloseError{Code: zqic.FlowControlError}) {
				t.Fatal("eight bytes with only seven available", err)
			}
			continue
		}
		if err != nil {
			t.Fatal("seven bytes with seven available", err)
		}
		// Both suffixes still participate in overlap checks after reuse.
		for i, frame := range [][]byte{appStream(1, 1, "abcdefg", false), appStream(5, 1, "ABCDEF", false)} {
			if err := f.Receive(int64(i+2), frame, now); err != nil {
				t.Fatal(err)
			}
		}
		if len(h.streamData) != 0 || h.resetCode != 0 {
			t.Fatal("delivery before either promised byte arrived")
		}
		if err := f.Receive(4, appStream(1, 7, "X", false), now); err != (zqic.TransportCloseError{Code: zqic.ProtocolViolation}) {
			t.Fatal("conflicting byte after credit reuse", err)
		}
	}
}

func TestStreamReceiveFirstFrameAdmission(t *testing.T) {
	for _, tc := range []struct {
		name               string
		id, final, maxData uint64
		want               zqic.TransportError
	}{
		{"connection credit", 1, 4, 3, zqic.FlowControlError},
		{"stream credit", 1, 65, 128, zqic.FlowControlError},
		{"unopened local stream", 0, 4, 4, zqic.StreamStateError},
		{"peer stream limit", 5, 4, 4, zqic.StreamLimitError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local := appParams()
			local.InitialMaxData = tc.maxData
			local.InitialMaxStreamsBidi = 1
			local.ReliableResetEnabled = true
			for _, frame := range [][]byte{
				appStream(tc.id, tc.final-1, "x", false),
				appStream(tc.id, tc.final-1, "x", true),
				appReset(tc.id, tc.final),
				appResetAt(tc.id, tc.final, 1),
			} {
				h := new(streamReadHandler)
				f := appFlight(t, zqic.ClientRole, local, appParams(), h)
				err := f.Receive(0, frame, time.Unix(1, 0))
				if err != (zqic.TransportCloseError{Code: tc.want}) || len(h.introduced) != 0 {
					t.Fatal("rejected frame", frame, err, h.introduced)
				}
			}
		})
	}
}

func TestStreamReceiveFirstFrameCredit(t *testing.T) {
	local := appParams()
	local.InitialMaxData = 5
	local.ReliableResetEnabled = true
	for _, first := range [][]byte{
		appStream(1, 4, "", false),
		appStream(1, 3, "x", false),
		appStream(1, 3, "x", true),
		appReset(1, 4),
		appResetAt(1, 4, 2),
	} {
		f := appFlight(t, zqic.ClientRole, local, appParams(), new(testHandler2))
		now := time.Unix(1, 0)
		// The first end costs four bytes, including the gap. A duplicate
		// leaves exactly one byte for another stream until a grant is sent.
		for i, frame := range [][]byte{first, first, appStream(5, 0, "y", false)} {
			if err := f.Receive(int64(i), frame, now); err != nil {
				t.Fatalf("first frame %x, packet %d: %v", first, i, err)
			}
		}
		err := f.Receive(3, appStream(5, 1, "z", false), now)
		if err != (zqic.TransportCloseError{Code: zqic.FlowControlError}) {
			t.Fatalf("first frame %x, exceeded connection credit: %v", first, err)
		}
	}
}

func TestStreamReceiveEmptyOffsets(t *testing.T) {
	local := appParams()
	local.InitialMaxData, local.InitialMaxStreamDataBR = 6, 6
	local.ReliableResetEnabled = true
	now := time.Unix(1, 0)
	// The charged end reaches six. No byte has arrived, and neither
	// the repeated offset nor the lower one can change that charge.
	var wakes int
	open := func() (*zqic.ApplicationFlight, zqic.StreamReader) {
		t.Helper()
		h := new(streamReadHandler)
		cfg := appConfig(t, zqic.ClientRole, local, appParams(), h)
		cfg.OnReadable = func(zqic.StreamReader) { wakes++ }
		f, err := zqic.NewApplicationFlight(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Receive(0, appStream(1, 4, "", false), now); err != nil {
			t.Fatal(err)
		}
		r, err := f.StreamReader(1)
		if err != nil || r.Readable(6) != iox.ErrWouldBlock {
			t.Fatal("wait", err)
		}
		for i, off := range []uint64{6, 6, 2} {
			if err := f.Receive(int64(i+1), appStream(1, off, "", false), now); err != nil {
				t.Fatal(off, err)
			}
		}
		if _, _, err := r.Peek(); err != iox.ErrWouldBlock || len(h.introduced) != 1 || wakes != 0 {
			t.Fatal("empty prefix", h.introduced, wakes, err)
		}
		return f, r
	}
	for _, frame := range [][]byte{appStream(1, 5, "", true), appReset(1, 5), appResetAt(1, 5, 2)} {
		f, _ := open()
		if err := f.Receive(4, frame, now); err != (zqic.TransportCloseError{Code: zqic.FinalSizeError}) {
			t.Fatal("final size below charged end", frame, err)
		}
	}
	f, _ := open()
	if err := f.Receive(4, appStream(5, 0, "x", false), now); err != (zqic.TransportCloseError{Code: zqic.FlowControlError}) {
		t.Fatal("spent connection credit twice", err)
	}
	f, r := open()
	for i, frame := range [][]byte{appStream(1, 2, "cd", false), appStream(1, 4, "ef", true), appStream(1, 0, "ab", false)} {
		if wakes != 0 {
			t.Fatal("wake before the first byte arrived")
		}
		if err := f.Receive(int64(i+4), frame, now); err != nil {
			t.Fatal("repair", i, err)
		}
	}
	a, b, err := r.Peek()
	if err != nil || wakes != 1 || string(a)+string(b) != "abcdef" {
		t.Fatal("reassembled prefix", wakes, err)
	}
	if err := r.Consume(6); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.Peek(); err != io.EOF {
		t.Fatal("after FIN", err)
	}
}

func TestStreamReceiveFirstFrameAllocations(t *testing.T) {
	// Use fresh peer IDs in the same small map for warmup and measurement.
	allocs := func(frame func(uint64) []byte, retained bool) float64 {
		var frames [4][]byte
		for i := range frames {
			frames[i] = frame(uint64(1 + 4*i))
		}
		local := appParams()
		local.ReliableResetEnabled = true
		local.InitialMaxData, local.InitialMaxStreamDataBR = uint64(len(frames))*2048, 2048
		cfg := appConfig(t, zqic.ClientRole, local, appParams(), new(testHandler2))
		cfg.StreamBufferSize = 2048
		if retained {
			cfg.OnReadable = func(zqic.StreamReader) {}
		}
		f, err := zqic.NewApplicationFlight(cfg)
		if err != nil {
			t.Fatal(err)
		}
		var pn int64
		return testing.AllocsPerRun(len(frames)-1, func() {
			if err := f.Receive(pn, frames[pn], time.Unix(1, 0)); err != nil {
				t.Fatal(err)
			}
			pn++
		})
	}
	fin := func(off uint64, data string) func(uint64) []byte {
		return func(id uint64) []byte { return appStream(id, off, data, true) }
	}
	eager, reader := allocs(fin(0, "x"), false), allocs(fin(0, "x"), true)
	if eager != 1 {
		t.Errorf("eager FIN allocated %g times, want one stream with its private ring", eager)
	}
	if reader != eager+1 {
		t.Fatalf("reader allocated %g times, want one more than eager for payload", reader)
	}
	// The same 16 words can hold eight intervals or 1,024 bits. An
	// empty FIN leaves the last position outside the possible gaps.
	for _, tc := range []struct {
		off  uint64
		data string
		want float64
	}{
		{16, "xy", reader}, {17, "x", reader},
		{1024, "x", reader}, {1025, "x", reader + 1},
		{1025, "", reader}, {1026, "", reader + 1},
	} {
		if got := allocs(fin(tc.off, tc.data), true); got != tc.want {
			t.Errorf("FIN at %d with %q allocated %g, want %g", tc.off, tc.data, got, tc.want)
		}
	}
	// Receiving a reset need not construct the reader's error value.
	reset := func(id uint64) []byte { return appResetCode(id, 4, zqic.MaxVarint) }
	for _, retained := range []bool{false, true} {
		for _, off := range []uint64{0, 2048} {
			empty := func(id uint64) []byte { return appStream(id, off, "", false) }
			if got := allocs(empty, retained); got != eager {
				t.Errorf("empty offset %d with retained=%t allocated %g, want only the record", off, retained, got)
			}
		}
		if got := allocs(reset, retained); got != eager {
			t.Errorf("reset with retained=%t allocated %g, want %g as for eager FIN", retained, got, eager)
		}
		complete := eager
		if retained {
			complete = reader
		}
		for _, tc := range []struct {
			final, keep uint64
			next        func(uint64) []byte
			want        float64
		}{
			{4, 0, nil, eager},
			{4, 2, nil, eager},
			{2048, 2, nil, eager},
			{2048, 2, fin(2048, ""), eager},
			{2048, 2, func(id uint64) []byte { return appStream(id, 0, "abc", false) }, complete},
			{1025, 2, fin(1024, "x"), reader},
			{1026, 2, fin(1024, "xy"), reader},
			{1026, 2, fin(1025, "x"), reader + 1},
		} {
			resetAt := func(id uint64) []byte {
				p := appResetAtCode(id, tc.final, tc.keep, zqic.MaxVarint)
				if tc.next != nil {
					p = append(p, tc.next(id)...)
				}
				return p
			}
			if got := allocs(resetAt, retained); got != tc.want {
				t.Errorf("reset %x with retained=%t allocated %g, want %g", resetAt(1), retained, got, tc.want)
			}
		}
	}
}

func TestStreamReceiveDirection(t *testing.T) {
	for _, role := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
		local, peer := appParams(), appParams()
		peer.InitialMaxStreamDataUni = 1
		cfg := appConfig(t, role, local, peer, nil)
		var inbound zqic.StreamReader
		cfg.OnReadable = func(r zqic.StreamReader) { inbound = r }
		f, err := zqic.NewApplicationFlight(cfg)
		if err != nil {
			t.Fatal(err)
		}
		s, err := f.OpenUniStream()
		if err != nil {
			t.Fatal(err)
		}
		if s.RecvMaxData != 0 || s.RecvRing == nil || s.RecvRing.Available() != 0 || s.RecvRing.Peek() != nil {
			t.Fatalf("send-only stream %d has receive limit %d or invalid ring", s.ID, s.RecvMaxData)
		}
		if _, err := s.RecvRing.NextMessage(); err != iox.ErrWouldBlock {
			t.Fatal("send-only ring", err)
		}
		if _, err := f.StreamReader(s.ID); err != zqic.ErrInvalidTransition || f.StopRead(s.ID, 0) != zqic.ErrInvalidTransition {
			t.Fatal("send-only reader", err)
		}
		if !s.SendMaxDataKnown || s.SendMaxData != 1 {
			t.Fatal("initial send limit", s.SendMaxData)
		}
		var buf [32]byte
		b := zqic.NewPacketBuilder(buf[:], len(buf))
		if !b.WriteMaxStreamData(uint64(s.ID), 2) || !b.WriteStream(uint64(s.ID^1), 0, []byte("in"), true) {
			t.Fatal("frame fixture")
		}
		if err := f.Receive(0, b.Bytes(), time.Unix(42, 0)); err != nil {
			t.Fatal(err)
		}
		a, tail, err := inbound.Peek()
		if err != nil || inbound.ID() != s.ID^1 || string(a) != "in" || len(tail) != 0 || inbound.Consume(2) != nil {
			t.Fatal("peer direction", inbound.ID(), err)
		}
		if s.SendMaxData != 2 || !f.SendStream(s.ID, 0, []byte("ok"), true) {
			t.Fatal("local direction", s.SendMaxData)
		}
	}
}

func TestStreamReceiveZeroWindow(t *testing.T) {
	const data = "abcdefghijklmnopqr"
	for _, role := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
		local := appParams()
		local.InitialMaxStreamDataBL = 0
		wakes := 0
		f, s, r := stopFlight(t, role, local, func(zqic.StreamReader) { wakes++ })
		ring := s.RecvRing
		if ring == nil || ring.Peek() != nil || r.Readable(len(data)) != iox.ErrWouldBlock {
			t.Fatal("cannot wait before the first grant", role)
		}
		if r.Readable(129) != zqic.ErrOutOfWindow || f.RaiseStreamReceiveWindow(s.ID, 0) != nil {
			t.Fatal("invalid wait or unchanged grant", role)
		}
		if err := f.RaiseStreamReceiveWindow(s.ID, uint64(len(data))); err != nil {
			t.Fatal(err)
		}
		now := time.Unix(42, 0)
		var buf [1200]byte
		p, wire := appPrepare(t, f, buf[:], now)
		a := appPublish(t, p, now)
		receive := func(pn int64, off int, part string) {
			t.Helper()
			if err := f.Receive(pn, appStream(uint64(s.ID), uint64(off), part, false), now); err != nil {
				t.Fatal(role, pn, err)
			}
		}
		receive(0, 1, data[1:2])
		if s.RecvMaxData != 0 || ring.WriteOffset() != 0 {
			t.Fatal("input advanced before the send result")
		}
		appSent(t, a, len(wire))
		// Nine holes exceed the inline gap table. Increasing the window
		// must preserve these bytes and the original reader's wait.
		for i := 3; i < len(data); i += 2 {
			receive(int64(i/2), i, data[i:i+1])
		}
		if err := f.RaiseStreamReceiveWindow(s.ID, 128); err != nil {
			t.Fatal(err)
		}
		receive(9, 0, data[:16])
		if wakes != 0 || string(ring.Peek()) != data[:16] {
			t.Fatal("short prefix", wakes, string(ring.Peek()))
		}
		receive(10, 16, data[16:17])
		first, second, err := r.Peek()
		if err != nil || wakes != 1 || ring != s.RecvRing || string(first) != data || len(second) != 0 {
			t.Fatal("completed prefix", role, wakes, string(first), err)
		}
	}
}

func TestStreamReceiveZeroWindowAllocations(t *testing.T) {
	// Both directions need a stream record and an empty ring. Compare
	// the second open on fresh flights so map growth is the same.
	local := appParams()
	local.InitialMaxStreamDataBL = 0
	allocs := func(open func() (*zqic.Stream, error)) float64 {
		return testing.AllocsPerRun(1, func() {
			if _, err := open(); err != nil {
				t.Fatal(err)
			}
		})
	}
	a := appFlight(t, zqic.ClientRole, local, appParams(), nil)
	b := appFlight(t, zqic.ClientRole, local, appParams(), nil)
	if got, want := allocs(a.OpenStream), allocs(b.OpenUniStream); got != want {
		t.Fatalf("zero window allocated %g times, send-only allocated %g", got, want)
	}
}

func TestStreamReceiveViewAllocations(t *testing.T) {
	for _, role := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
		for _, initial := range []uint64{0, 32, 64} {
			local := appParams()
			local.InitialMaxStreamDataBL, local.InitialMaxStreamDataBR = initial, initial
			f, s, _ := stopFlight(t, role, local, func(zqic.StreamReader) {})
			// Open two peer streams implicitly. Both measurements now
			// create one bidi stream per call in the same small map.
			id := s.ID ^ 1
			if err := f.Receive(0, appStream(uint64(id+8), 0, "", false), time.Unix(1, 0)); err != nil {
				t.Fatal(err)
			}
			grant := func(id zqic.StreamID) {
				if err := f.RaiseStreamReceiveWindow(id, 64); err != nil {
					t.Fatal(err)
				}
			}
			opened := testing.AllocsPerRun(1, func() {
				st, err := f.OpenStream()
				if err != nil {
					t.Fatal(err)
				}
				grant(st.ID)
			})
			received := testing.AllocsPerRun(1, func() {
				r, err := f.StreamReader(id)
				if err != nil || r.Readable(1) != iox.ErrWouldBlock {
					t.Fatal("waiting", id, err)
				}
				grant(id)
				id += 4
			})
			// The private ring shares the stream record and needs no
			// scratch. An unchanged window also needs no payload yet.
			want := opened - 2
			if initial == 64 {
				want--
			}
			if received != want {
				t.Fatalf("role %v, initial %d: peer %g allocations, want %g (local %g)", role, initial, received, want, opened)
			}
		}
	}
}

func TestImplicitReaderFirstInput(t *testing.T) {
	// MAX_STREAM_DATA introduces the stream but grants only reply credit.
	// The earlier read wait and the reply writer must both survive input.
	now := time.Unix(1, 0)
	h := new(streamReadHandler)
	cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), h)
	cfg.StreamBufferSize = 2048
	var wakes int
	cfg.OnReadable = func(zqic.StreamReader) { wakes++ }
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Receive(0, appStream(9, 0, "", false), now); err != nil {
		t.Fatal(err)
	}
	var readers [2]zqic.StreamReader
	var writers [2]zqic.StreamWriter
	var first [2][]byte
	for i := range readers {
		id := zqic.StreamID(1 + 4*i)
		r, err := f.StreamReader(id)
		if err != nil || r.Readable(3) != iox.ErrWouldBlock {
			t.Fatal("waiting", id, err)
		}
		readers[i] = r
		writers[i], err = f.StreamWriter(id)
		if err != nil {
			t.Fatal(err)
		}
		var buf [32]byte
		pb := zqic.NewPacketBuilder(buf[:], len(buf))
		if !pb.WriteMaxStreamData(uint64(id), 128) {
			t.Fatal("building MAX_STREAM_DATA")
		}
		if err := f.Receive(int64(i+1), pb.Bytes(), now); err != nil {
			t.Fatal(err)
		}
		first[i] = appStream(uint64(id), 1, "bc", true)
	}
	i := 0
	if n := testing.AllocsPerRun(1, func() {
		if err := f.Receive(int64(i+3), first[i], now); err != nil {
			t.Fatal(err)
		}
		i++
	}); n != 1 {
		t.Errorf("first FIN allocated %g times, want just its payload", n)
	}
	for i, r := range readers {
		if wakes != i {
			t.Fatal("unexpected wake", wakes)
		}
		if err := f.Receive(int64(i+5), appStream(uint64(r.ID()), 0, "a", false), now); err != nil {
			t.Fatal(err)
		}
		a, b, err := r.Peek()
		if err != nil || string(a) != "abc" || len(b) != 0 || wakes != i+1 {
			t.Fatal("read after repair", a, b, wakes, err)
		}
		if err := r.Consume(3); err != nil {
			t.Fatal(err)
		}
		if n, err := writers[i].Write([]byte("ok")); n != 2 || err != nil {
			t.Fatal("reply", n, err)
		}
	}
	if len(h.introduced) != 3 {
		t.Fatal("introductions", h.introduced)
	}
}

func TestStreamReceiveViews(t *testing.T) {
	const body = "abcdefgh"
	now := time.Unix(1, 0)
	for _, initial := range []uint64{0, 4, 8} {
		local := appParams()
		local.InitialMaxStreamDataBL, local.InitialMaxStreamDataBR, local.InitialMaxStreamDataUni = initial, initial, initial
		cfg := appConfig(t, zqic.ClientRole, local, appParams(), nil)
		cfg.StreamBufferSize = len(body)
		cfg.OnReadable = func(zqic.StreamReader) {}
		f, err := zqic.NewApplicationFlight(cfg)
		if err != nil {
			t.Fatal(err)
		}
		s, err := f.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		var pn int64
		receive := func(id zqic.StreamID, offset uint64, data string) {
			t.Helper()
			if err := f.Receive(pn, appStream(uint64(id), offset, data, false), now); err != nil {
				t.Fatal(id, offset, err)
			}
			pn++
		}
		publish := func() {
			var buf [1200]byte
			p, wire := appPrepare(t, f, buf[:], now)
			appSent(t, appPublish(t, p, now), len(wire))
		}
		for _, id := range []zqic.StreamID{s.ID, s.ID ^ 1, s.ID ^ 3} {
			if id != s.ID {
				// With four bytes of credit, raise the window while the
				// peer stream is still implicit. Its first end exceeds four.
				if initial == 4 {
					receive(id+4, 0, "")
				} else {
					receive(id, 0, "")
				}
			}
			r, err := f.StreamReader(id)
			if err != nil {
				t.Fatal(err)
			}
			if initial < 8 {
				if err := f.RaiseStreamReceiveWindow(id, 8); err != nil {
					t.Fatal(err)
				}
				publish()
			}
			receive(id, 0, "123456")
			if err := r.Consume(6); err != nil {
				t.Fatal(err)
			}
			publish()
			receive(id, 6, body)
			a, b, err := r.Peek()
			if err != nil || string(a) != body[:2] || string(b) != body[2:] {
				t.Fatalf("stream %d: wrapped read %q %q, %v", id, a, b, err)
			}
			if id == s.ID && string(s.RecvRing.Peek()) != body {
				t.Fatal("local ring lost the single-slice view")
			}
		}
	}
}

func TestStreamReceiveStandalonePeek(t *testing.T) {
	local := appParams()
	local.InitialMaxStreamDataBL, local.InitialMaxStreamDataBR, local.InitialMaxStreamDataUni = 8, 8, 8
	h := &closingStreamHandler{}
	c, err := zqic.NewConnWithParams(h, &local, &local, 8)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1, 0)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream, Data: []byte("123456")}}, now)
	c.Tick(now)
	// The stream map exposes the peer ring during eager delivery.
	var got string
	h.onData = func() { got = string(c.Streams.Get(0).RecvRing.Peek()) }
	c.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FrameStream, Offset: 6, Data: []byte("abcdefgh")}}, now)
	if got != "abcdefgh" {
		t.Fatalf("standalone ring returned %q", got)
	}
}

func TestStreamReceiveEndWithOpenWriter(t *testing.T) {
	for _, end := range []string{"FIN", "reset", "reliable reset"} {
		t.Run(end, func(t *testing.T) {
			local := appParams()
			local.ReliableResetEnabled = true
			f, s, r := stopFlight(t, zqic.ClientRole, local, func(zqic.StreamReader) {})
			ring := s.RecvRing
			id := uint64(s.ID)
			now := time.Unix(42, 0)
			if err := f.Receive(0, appStream(id, 0, "abcd", true), now); err != nil {
				t.Fatal(err)
			}
			if string(ring.Peek()) != "abcd" || r.Consume(1) != nil {
				t.Fatal("unread FIN")
			}
			want, terminal := uint64(4), io.EOF
			switch end {
			case "reset":
				want, terminal = 1, zqic.StreamResetError{Code: 7}
				if err := f.Receive(1, []byte{4, byte(id), 7, 4}, now); err != nil {
					t.Fatal(err)
				}
			case "reliable reset":
				want, terminal = 2, zqic.StreamResetError{Code: 7}
				var buf [32]byte
				b := zqic.NewPacketBuilder(buf[:], len(buf))
				if !b.WriteResetStreamAt(zqic.ResetStreamAtFrame{StreamID: id, ErrorCode: 7, FinalSize: 4, ReliableSize: want}) {
					t.Fatal("reset fixture")
				}
				if err := f.Receive(1, b.Bytes(), now); err != nil {
					t.Fatal(err)
				}
			}
			if want > 1 {
				first, second, err := r.Peek()
				if err != nil || string(first) != "abcd"[1:want] || len(second) != 0 || r.Consume(int(want-1)) != nil {
					t.Fatal("remaining prefix", err)
				}
			}
			if _, _, err := r.Peek(); err != terminal || r.StopRead(1) != terminal {
				t.Fatal("terminal result", err)
			}
			if err := f.Receive(2, appStream(id, 0, "abcd", true), now); err != nil {
				t.Fatal("duplicate FIN", err)
			}
			if ring != s.RecvRing || ring.ReadOffset() != want || ring.WriteOffset() != 4 || s.FinalSize != 4 || s.RecvCredit != 4 {
				t.Fatal("lost receive offsets", ring.ReadOffset(), ring.WriteOffset(), s.FinalSize, s.RecvCredit)
			}
			if ring.Peek() != nil || ring.Available() != 0 {
				t.Fatal("receive ring still exposes abandoned bytes")
			}
			if s.IsTerminal() || !f.SendStream(s.ID, 0, []byte("reply"), true) {
				t.Fatal("receive end closed the writer")
			}
			_ = f.Receive(3, appStream(id, 4, "e", false), now)
			if f.CloseCause() != (zqic.TransportCloseError{Code: zqic.FinalSizeError}) {
				t.Fatal("data beyond final size", f.CloseCause())
			}
		})
	}
}

// Open streams with no reply credit. Include the first byte grant in
// the second case to account for provisioning the full receive window.
func BenchmarkZeroWindowOpen(b *testing.B) {
	const count = 64
	for _, capacity := range []int{128, 65536} {
		for _, grant := range []bool{false, true} {
			state := "waiting"
			if grant {
				state = "granted"
			}
			b.Run(strconv.Itoa(capacity)+"/"+state, func(b *testing.B) {
				local, peer := appParams(), appParams()
				local.InitialMaxStreamDataBL = 0
				peer.InitialMaxStreamsBidi = count
				var f *zqic.ApplicationFlight
				var left int
				b.ReportAllocs()
				for b.Loop() {
					if left == 0 {
						b.StopTimer()
						cfg := appConfig(b, zqic.ClientRole, local, peer, nil)
						cfg.StreamBufferSize = capacity
						var err error
						f, err = zqic.NewApplicationFlight(cfg)
						if err != nil {
							b.Fatal(err)
						}
						left = count
						b.StartTimer()
					}
					s, err := f.OpenStream()
					if err != nil {
						b.Fatal(err)
					}
					if grant {
						if err := f.RaiseStreamReceiveWindow(s.ID, 1); err != nil {
							b.Fatal(err)
						}
					}
					left--
				}
			})
		}
	}
}

// Receive the first frame on each peer stream. With zero initial credit,
// include the owner's first grant. Exclude setup of the flight and frames.
func BenchmarkPeerStreamReceive(b *testing.B) {
	const count = 64
	for _, capacity := range []int{128, 65536} {
		for _, mode := range []string{"initial", "empty", "empty-offset", "first-grant", "fin", "retained-fin", "short-gap-fin", "gap-fin", "reset", "reset-at-zero", "reset-at-prefix", "reset-at-gap"} {
			b.Run(strconv.Itoa(capacity)+"/"+mode, func(b *testing.B) {
				local := appParams()
				local.InitialMaxStreamsUni = count
				local.InitialMaxData = count * 64
				local.ReliableResetEnabled = strings.HasPrefix(mode, "reset-at-")
				payload := "x"
				var offset uint64
				fin := strings.HasSuffix(mode, "fin")
				switch mode {
				case "empty":
					payload = ""
				case "empty-offset":
					offset, payload = 64, ""
				case "short-gap-fin":
					offset, payload = 16, strings.Repeat("x", 48)
				case "gap-fin":
					offset = 20
				case "first-grant":
					local.InitialMaxStreamDataUni = 0
					payload = ""
				}
				var frames [count][]byte
				for i := range frames {
					id := uint64(3 + 4*i)
					switch mode {
					case "reset":
						frames[i] = appReset(id, 0)
					case "reset-at-zero":
						frames[i] = appResetAt(id, 4, 0)
					case "reset-at-prefix":
						frames[i] = appResetAt(id, 4, 2)
					case "reset-at-gap":
						frames[i] = appResetAt(id, 21, 2)
					default:
						frames[i] = appStream(id, offset, payload, fin)
					}
				}
				var f *zqic.ApplicationFlight
				now := time.Unix(1, 0)
				i := count
				b.ReportAllocs()
				for b.Loop() {
					if i == count {
						b.StopTimer()
						cfg := appConfig(b, zqic.ClientRole, local, appParams(), nil)
						cfg.StreamBufferSize = capacity
						if mode == "retained-fin" {
							cfg.OnReadable = func(zqic.StreamReader) {}
						} else if mode == "fin" || mode == "reset" || local.ReliableResetEnabled {
							cfg.Handler = new(testHandler2)
						}
						var err error
						f, err = zqic.NewApplicationFlight(cfg)
						if err != nil {
							b.Fatal(err)
						}
						i = 0
						b.StartTimer()
					}
					if err := f.Receive(int64(i), frames[i], now); err != nil {
						b.Fatal(err)
					}
					if mode == "first-grant" {
						if err := f.RaiseStreamReceiveWindow(zqic.StreamID(3+4*i), 64); err != nil {
							b.Fatal(err)
						}
					}
					i++
				}
			})
		}
	}
}

// Each batch starts with 64 implicitly opened streams and a 64-byte
// grant on each. Measure the first StopRead, including stream setup.
func BenchmarkImplicitStopRead(b *testing.B) {
	benchmarkImplicit(b, "stop")
}

func BenchmarkImplicitReader(b *testing.B) {
	for _, mode := range []string{"wait", "grant", "data", "fin", "reset"} {
		b.Run(mode, func(b *testing.B) { benchmarkImplicit(b, mode) })
	}
}

func benchmarkImplicit(b *testing.B, mode string) {
	const count = 64
	for _, capacity := range []int{128, 65536} {
		b.Run(strconv.Itoa(capacity), func(b *testing.B) {
			local := appParams()
			local.InitialMaxStreamsUni = count + 1
			open := appStream(3+4*count, 0, "", false)
			var frames [count][]byte
			for i := range frames {
				id := uint64(3 + 4*i)
				switch mode {
				case "data", "fin":
					frames[i] = appStream(id, 0, "x", mode == "fin")
				case "reset":
					frames[i] = appReset(id, 1)
				}
			}
			now := time.Unix(1, 0)
			var f *zqic.ApplicationFlight
			i := count
			b.ReportAllocs()
			for b.Loop() {
				if i == count {
					b.StopTimer()
					cfg := appConfig(b, zqic.ClientRole, local, appParams(), nil)
					cfg.StreamBufferSize = capacity
					if mode != "stop" {
						cfg.OnReadable = func(zqic.StreamReader) {}
					}
					var err error
					f, err = zqic.NewApplicationFlight(cfg)
					if err != nil {
						b.Fatal(err)
					}
					if err := f.Receive(0, open, now); err != nil {
						b.Fatal(err)
					}
					i = 0
					b.StartTimer()
				}
				id := zqic.StreamID(3 + 4*i)
				if mode == "stop" {
					if err := f.StopRead(id, 7); err != nil {
						b.Fatal(err)
					}
				} else {
					r, err := f.StreamReader(id)
					if err != nil || r.Readable(1) != iox.ErrWouldBlock {
						b.Fatal("waiting", id, err)
					}
					if mode == "grant" {
						err = f.RaiseStreamReceiveWindow(id, 128)
					} else if frames[i] != nil {
						err = f.Receive(int64(i+1), frames[i], now)
					}
					if err != nil {
						b.Fatal(err)
					}
				}
				i++
			}
		})
	}
}

func BenchmarkOpenUniStream(b *testing.B) {
	for _, capacity := range []int{128, 65536} {
		b.Run(strconv.Itoa(capacity), func(b *testing.B) {
			p := appParams()
			p.InitialMaxStreamsUni = zqic.MaxStreamsLimit
			p.InitialMaxStreamDataUni = uint64(capacity)
			c, err := zqic.NewConnWithParams(nil, &p, &p, capacity)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				s, err := c.OpenUniStream()
				if err != nil {
					b.Fatal(err)
				}
				s.SendState = zqic.StreamSendDataRecvd
				c.Streams.Remove(s.ID)
			}
		})
	}
}
