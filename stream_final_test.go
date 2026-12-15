// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"io"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

type finalSizeHandler struct {
	*testHandler
	observe func(zqic.StreamID, uint64)
}

func newFinalSizeHandler() *finalSizeHandler {
	return &finalSizeHandler{testHandler: new(testHandler)}
}

func (h *finalSizeHandler) OnReceiveFinalSize(_ *zqic.ConnState, id zqic.StreamID, size uint64) {
	h.observe(id, size)
}

func TestStreamFinalSize(t *testing.T) {
	const header = "\x40\x54\x41\x00"
	for _, order := range []string{"reset first", "data first", "paused", "stopped"} {
		t.Run(order, func(t *testing.T) {
			for _, size := range []uint64{4, 10} {
				local := appParams()
				local.ReliableResetEnabled = true
				h := newFinalSizeHandler()
				cfg := appConfig(t, zqic.ServerRole, local, appParams(), h)
				var r zqic.StreamReader
				var events, reads int
				cfg.OnReadable = func(zqic.StreamReader) { reads++ }
				f, err := zqic.NewApplicationFlight(cfg)
				if err != nil {
					t.Fatal(err)
				}
				h.onStream = func(id zqic.StreamID) {
					r, err = f.StreamReader(id)
					if err != nil {
						t.Fatal(err)
					}
					switch order {
					case "stopped":
						if err := r.StopRead(17); err != nil {
							t.Fatal(err)
						}
					case "paused":
						if err := r.Readable(8); err != iox.ErrWouldBlock {
							t.Fatal("wait", err)
						}
					}
				}
				h.observe = func(id zqic.StreamID, n uint64) {
					events++
					if got, ok := r.FinalSize(); id != 2 || n != size || !ok || got != size {
						t.Fatal(id, n, got, ok)
					}
				}
				data, reset := appStream(2, 0, header, false), appResetAt(2, size, 4)
				first, second := data, reset
				if order == "reset first" {
					first, second = second, first
				}
				now := time.Unix(1, 0)
				if err := f.Receive(0, first, now); err != nil {
					t.Fatal(err)
				}
				if order == "reset first" {
					if events != 1 || reads != 0 {
						t.Fatal("missing prefix", events, reads)
					}
				} else if n, ok := r.FinalSize(); n != 0 || ok || events != 0 {
					t.Fatal("bytes without end", n, ok, events)
				}
				copyOfReader := r
				for pn, frame := range [][]byte{second, reset, appStream(2, size, "", true)} {
					if err := f.Receive(int64(pn+1), frame, now); err != nil {
						t.Fatal(err)
					}
				}
				if events != 1 {
					t.Fatal("notifications", events)
				}
				a, b, err := r.Peek()
				if order == "stopped" {
					if reads != 0 || err != io.ErrClosedPipe {
						t.Fatal("stopped", reads, err)
					}
				} else {
					if err != nil || string(a)+string(b) != header || reads == 0 {
						t.Fatal("prefix", reads, a, b, err)
					}
					if err = r.Consume(len(header)); err != nil {
						t.Fatal(err)
					}
					if _, _, err = r.Peek(); err != (zqic.StreamResetError{Code: 7}) {
						t.Fatal(err)
					}
				}
				if n, ok := copyOfReader.FinalSize(); !ok || n != size {
					t.Fatal(n, ok)
				}
			}
		})
	}
}

func TestStreamFinalSizeTransitions(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first []byte
		later []byte
		size  uint64
	}{
		{"empty FIN", appStream(1, 0, "", true), appReset(1, 0), 0},
		{"gap", appStream(1, 3, "d", true), appStream(1, 0, "abc", false), 4},
		{"reset", appReset(1, 5), appReset(1, 5), 5},
		{"shorter", appResetAt(1, 7, 6), appResetAt(1, 7, 2), 7},
		{"ordinary after reliable", appResetAt(1, 8, 5), appReset(1, 8), 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newFinalSizeHandler()
			local := appParams()
			local.ReliableResetEnabled = true
			f := appFlight(t, zqic.ClientRole, local, appParams(), h)
			var introduced, events int
			h.onStream = func(zqic.StreamID) { introduced++ }
			h.observe = func(id zqic.StreamID, size uint64) {
				events++
				if id != 1 || size != tc.size || introduced != 1 {
					t.Fatal(id, size, introduced)
				}
			}
			for pn, frame := range [][]byte{tc.first, tc.later} {
				if err := f.Receive(int64(pn), frame, time.Unix(1, 0)); err != nil || events != 1 {
					t.Fatal(err, events)
				}
			}
		})
	}
}

func TestStreamFinalSizeConflict(t *testing.T) {
	now := time.Unix(1, 0)
	for _, tc := range []struct {
		name          string
		first, second []byte
	}{
		{"smaller reset", appStream(0, 3, "d", true), appReset(0, 3)},
		{"larger reset", appStream(0, 3, "d", true), appResetAt(0, 5, 2)},
		{"smaller FIN", appResetAt(0, 4, 2), appStream(0, 3, "", true)},
		{"larger FIN", appResetAt(0, 4, 2), appStream(0, 5, "", true)},
		{"past end", appResetAt(0, 4, 2), appStream(0, 4, "e", false)},
		{"empty past end", appResetAt(0, 4, 2), appStream(0, 5, "", false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newFinalSizeHandler()
			var events int
			h.observe = func(id zqic.StreamID, size uint64) {
				events++
				if id != 0 || size != 4 || events != 1 {
					t.Fatal(id, size, events)
				}
			}
			local := appParams()
			local.ReliableResetEnabled = true
			cfg := appConfig(t, zqic.ServerRole, local, appParams(), h)
			cfg.OnReadable = func(zqic.StreamReader) { t.Fatal("missing prefix") }
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := f.Receive(0, tc.first, now); err != nil || events != 1 {
				t.Fatal("first end", err, events)
			}
			r, err := f.StreamReader(0)
			if err != nil {
				t.Fatal(err)
			}
			if err := f.Receive(1, tc.second, now); err != (zqic.TransportCloseError{Code: zqic.FinalSizeError}) {
				t.Fatal("conflicting end", err)
			}
			if n, ok := r.FinalSize(); !ok || n != 4 {
				t.Fatal("lost the first end", n, ok)
			}
		})
	}
}

func TestStreamFinalSizeInterruptedIntroduction(t *testing.T) {
	// A panic in OnStream must propagate without another application call.
	// The first reset has charged credit but has not committed its end yet.
	h := newFinalSizeHandler()
	h.onStream = func(zqic.StreamID) { panic("interrupted") }
	h.observe = func(id zqic.StreamID, size uint64) {
		t.Errorf("reported stream %d size %d during panic", id, size)
	}
	f := appFlight(t, zqic.ServerRole, appParams(), appParams(), h)
	defer func() {
		if v := recover(); v != "interrupted" {
			t.Fatalf("unexpected panic value %v", v)
		}
	}()
	f.Receive(0, appReset(0, 5), time.Unix(1, 0))
}

func TestStreamFinalSizeRefusal(t *testing.T) {
	now := time.Unix(1, 0)
	fin := appStream(0, 0, "abc", true)
	for _, tc := range []struct {
		name         string
		prior, frame []byte
		wantErr      error
		size         uint64
		known        bool
	}{
		// FIN commits before OnStream. A first reset commits after it returns.
		{"close on FIN", nil, fin, nil, 3, true},
		{"close on reset", nil, appReset(0, 3), nil, 0, false},
		{"overlap", appStream(0, 1, "d", false), fin, zqic.TransportCloseError{Code: zqic.ProtocolViolation}, 0, false},
		// Stream 4 implicitly opens stream 0 without charging it any bytes.
		{"excess credit", appStream(4, 0, "", false), appReset(0, 65), zqic.TransportCloseError{Code: zqic.FlowControlError}, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newFinalSizeHandler()
			h.observe = func(zqic.StreamID, uint64) { t.Fatal("unexpected final size notification") }
			cfg := appConfig(t, zqic.ServerRole, appParams(), appParams(), h)
			cfg.OnReadable = func(zqic.StreamReader) { t.Fatal("unexpected readable notification") }
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			reader := func(id zqic.StreamID) zqic.StreamReader {
				t.Helper()
				r, err := f.StreamReader(id)
				if err != nil {
					t.Fatal(err)
				}
				return r
			}
			var r zqic.StreamReader
			if tc.prior == nil {
				h.onStream = func(id zqic.StreamID) {
					r = reader(id)
					if err := f.Close(0, nil, now); err != nil {
						t.Fatal(err)
					}
				}
			} else {
				if err := f.Receive(0, tc.prior, now); err != nil {
					t.Fatal(err)
				}
				r = reader(0)
			}
			if err := f.Receive(1, tc.frame, now); err != tc.wantErr || !h.connClosed {
				t.Fatalf("receive %v, want %v, closed %t", err, tc.wantErr, h.connClosed)
			}
			if n, ok := r.FinalSize(); n != tc.size || ok != tc.known {
				t.Fatalf("final size (%d, %t), want (%d, %t)", n, ok, tc.size, tc.known)
			}
		})
	}
}

func TestStreamWriterReliablePrefix(t *testing.T) {
	var zero zqic.StreamWriter
	if size, ok := zero.FinalSize(); ok || size != 0 || zero.RequireReliablePrefix(0) != zqic.ErrInvalidTransition {
		t.Fatal("zero writer")
	}
	if size, ok := (zqic.StreamReader{}).FinalSize(); ok || size != 0 {
		t.Fatal("zero reader")
	}
	for _, role := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
		for _, enabled := range []bool{false, true} {
			local, peer := appParams(), appParams()
			local.ReliableResetEnabled, peer.ReliableResetEnabled = !enabled, enabled
			f := appFlight(t, role, local, peer, nil)
			if f.PeerSupportsReliableReset() != enabled {
				t.Fatal("permission", role, enabled)
			}
			_, w := openWriter(t, f)
			if !enabled {
				if w.RequireReliablePrefix(0) != zqic.ErrReliableResetUnsupported || w.Writable() != nil {
					t.Fatal("unsupported")
				}
				continue
			}
			if w.RequireReliablePrefix(1) != zqic.ErrInvalidTransition ||
				w.RequireReliablePrefix(zqic.MaxVarint+1) != zqic.ErrVarintTooLarge {
				t.Fatal("invalid prefix")
			}
			if n, err := w.Write([]byte("headbody")); n != 8 || err != nil {
				t.Fatal(n, err)
			}
			alias := w
			if w.RequireReliablePrefix(2) != nil || alias.RequireReliablePrefix(4) != nil ||
				w.RequireReliablePrefix(3) != zqic.ErrInvalidTransition ||
				w.ResetWriteAt(9, 3) != zqic.ErrInvalidTransition || alias.ResetWrite(9) != nil ||
				w.ResetWriteAt(9, 4) != nil || w.RequireReliablePrefix(4) != io.ErrClosedPipe {
				t.Fatal("protected end")
			}
		}
	}
}

func TestPeerStreamReplyReset(t *testing.T) {
	at := time.Unix(1, 0)
	for _, ep := range []struct {
		name       string
		role, peer zqic.Role
		id         zqic.StreamID
	}{
		{"client", zqic.ClientRole, zqic.ServerRole, 1},
		{"server", zqic.ServerRole, zqic.ClientRole, 4},
	} {
		for _, tc := range []struct {
			name      string
			dataFirst bool
			want      zqic.FrameType
		}{
			{"stop first", false, zqic.FrameResetStreamAt},
			{"data first", true, zqic.FrameResetStreamAt},
			{"local offer only", false, zqic.FrameResetStream},
		} {
			t.Run(ep.name+"/"+tc.name, func(t *testing.T) {
				local, peer := appParams(), appParams()
				local.ReliableResetEnabled = tc.want == zqic.FrameResetStream
				peer.ReliableResetEnabled = tc.want == zqic.FrameResetStreamAt
				peer.InitialMaxData = 0
				h := new(testHandler)
				f := appFlight(t, ep.role, local, peer, h)
				id := uint64(ep.id)
				data := appStream(id, 0, "request", true)
				if tc.dataFirst {
					if err := f.Receive(0, data, at); err != nil {
						t.Fatal(err)
					}
				}
				stop := []byte{byte(zqic.FrameStopSending), byte(id), 9}
				if err := f.Receive(1, stop, at); err != nil {
					t.Fatal(err)
				}
				if _, err := f.StreamWriter(ep.id); err != zqic.ErrInvalidTransition {
					t.Fatal("writer after stop", err)
				}
				if f.SendStream(ep.id, 0, nil, false) {
					t.Fatal("stopped reply admitted an empty STREAM")
				}
				keys := appConfig(t, ep.peer, peer, local, nil).Keys
				want := zqic.Frame{Type: tc.want, StreamID: id, ErrorCode: 9}
				pn := sendWriterResetPacket(t, f, keys, at, want, "")
				var buf [64]byte
				if err := f.Receive(2, appSingleACK(buf[:], pn), at); err != nil {
					t.Fatal(err)
				}
				if !tc.dataFirst {
					if err := f.Receive(3, data, at); err != nil {
						t.Fatal(err)
					}
				}
				if h.stopSendingSeen != 1 || string(h.streamData) != "request" || !h.streamFin {
					t.Fatal("receive direction", h.stopSendingSeen, string(h.streamData), h.streamFin)
				}
			})
		}
	}
}

func TestStreamWriterProtectedStop(t *testing.T) {
	const body = "headbody"
	for _, tc := range []struct {
		name                         string
		assigned, minimum, end, code uint64
	}{
		{"explicit zero", 0, 0, 0, 9},
		{"peer stop", 0, 4, 4, 9},
		{"local reset", 0, 4, 6, 7},
		{"partial prefix", 2, 4, 4, 9},
		{"exact prefix", 4, 4, 4, 9},
		{"assigned beyond prefix", 6, 4, 4, 9},
		{"local extension", 5, 4, 6, 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := appParams()
			peer.ReliableResetEnabled = true
			peer.InitialMaxData = tc.assigned
			h := new(testHandler)
			f := appFlight(t, zqic.ClientRole, appParams(), peer, h)
			s, w := openWriter(t, f)
			if n, err := w.Write([]byte(body)); err != nil || n != len(body) {
				t.Fatal(n, err)
			}
			if err := w.RequireReliablePrefix(tc.minimum); err != nil {
				t.Fatal(err)
			}
			at := time.Unix(1, 0)
			keys := appConfig(t, zqic.ServerRole, peer, appParams(), nil).Keys
			var buf [128]byte
			if tc.assigned != 0 {
				pn, frames := numberedWriterPacket(t, f, keys, 1200, at)
				if len(frames) != 1 || frames[0].data != body[:tc.assigned] {
					t.Fatal("initial assignment", frames)
				}
				if err := f.Receive(0, appSingleACK(buf[:], pn), at); err != nil {
					t.Fatal(err)
				}
			}
			if tc.code == 7 && w.ResetWriteAt(tc.code, tc.end) != nil {
				t.Fatal("local decision")
			}
			if err := f.Receive(1, []byte{byte(zqic.FrameStopSending), byte(s.ID), 9}, at); err != nil {
				t.Fatal(err)
			}
			known := tc.assigned >= tc.end
			var before uint64
			if known {
				before = tc.assigned
			}
			if n, ok := w.FinalSize(); n != before || ok != known || h.stopSendingSeen != 1 {
				t.Fatal("before credit", n, ok, h.stopSendingSeen)
			}
			if err := f.Receive(2, []byte{byte(zqic.FrameMaxData), byte(len(body))}, at); err != nil {
				t.Fatal(err)
			}
			final := max(tc.assigned, tc.end)
			want := zqic.Frame{Type: zqic.FrameResetStreamAt, StreamID: uint64(s.ID), ErrorCode: tc.code, Offset: tc.end, FinalSize: final}
			pn := sendWriterResetPacket(t, f, keys, at, want, body[tc.assigned:final])
			if n, ok := w.FinalSize(); !ok || n != final {
				t.Fatal("committed", n, ok)
			}
			if err := f.Receive(3, appSingleACK(buf[:], pn), at); err != nil || !s.IsTerminal() {
				t.Fatal("recovery", s.SendState, err)
			}
			if n, ok := w.FinalSize(); !ok || n != final {
				t.Fatal("after acknowledgment", n, ok)
			}
		})
	}
}
