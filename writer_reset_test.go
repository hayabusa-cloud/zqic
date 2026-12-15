// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"io"
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func TestStreamWriterResetAtAdmission(t *testing.T) {
	local := appParams()
	local.ReliableResetEnabled = true
	f := appFlight(t, zqic.ClientRole, local, appParams(), nil)
	_, w := openWriter(t, f)
	if n, err := w.Write([]byte("abc")); n != 3 || err != nil {
		t.Fatal(n, err)
	}
	if w.ResetWriteAt(7, 2) != zqic.ErrReliableResetUnsupported || w.Writable() != nil {
		t.Fatal("local permission cannot authorize outgoing RESET_STREAM_AT")
	}
	if w.ResetWriteAt(7, 0) != nil || w.ResetWrite(7) != nil {
		t.Fatal("zero promise requires only base QUIC")
	}
	f = appFlight(t, zqic.ClientRole, appParams(), local, nil)
	st, w := openWriter(t, f)
	if w.ResetWriteAt(7, 1) != zqic.ErrInvalidTransition ||
		w.ResetWriteAt(7, zqic.MaxVarint+1) != zqic.ErrVarintTooLarge {
		t.Fatal("accepted an invalid prefix")
	}
	if n, err := w.Write([]byte("ab")); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	alias, err := f.StreamWriter(st.ID)
	if err != nil || w.ResetWriteAt(7, 2) != nil || alias.ResetWriteAt(7, 2) != nil {
		t.Fatal("repeated decision", err)
	}
	if alias.ResetWriteAt(8, 2) != io.ErrClosedPipe || alias.ResetWriteAt(7, 1) != io.ErrClosedPipe ||
		w.ResetWrite(7) != io.ErrClosedPipe || w.CloseWrite() != io.ErrClosedPipe || w.Writable() != io.ErrClosedPipe {
		t.Fatal("changed a promised prefix")
	}
}

func sendWriterResetPacket(t *testing.T, f *zqic.ApplicationFlight, keys *zqic.ApplicationKeys, at time.Time, want zqic.Frame, prefix string) int64 {
	t.Helper()
	var wire [1200]byte
	p, data := appPrepare(t, f, wire[:], at)
	pn, frames := stopFrames(t, keys, data, at)
	resets := 0
	var got []byte
	for _, fr := range frames {
		switch {
		case fr.Type == zqic.FrameResetStream || fr.Type == zqic.FrameResetStreamAt:
			if fr.Type != want.Type || fr.StreamID != want.StreamID || fr.Offset != want.Offset ||
				fr.FinalSize != want.FinalSize || fr.ErrorCode != want.ErrorCode {
				t.Fatalf("unexpected reset %+v, want %+v", fr, want)
			}
			resets++
		case fr.Type.IsStream():
			if fr.StreamID != want.StreamID || fr.Fin || fr.Offset != want.Offset-uint64(len(prefix))+uint64(len(got)) {
				t.Fatal("unexpected stream", fr)
			}
			got = append(got, fr.Data...)
		}
	}
	if resets != 1 || string(got) != prefix {
		t.Fatalf("got %d resets and %q, want one reset and %q", resets, got, prefix)
	}
	appSent(t, appPublish(t, p, at), len(data))
	return pn
}

func TestStreamWriterResetAtCredit(t *testing.T) {
	for _, order := range []string{"reset first", "data first", "peer stop"} {
		t.Run(order, func(t *testing.T) {
			peer := appParams()
			peer.ReliableResetEnabled = true
			peer.InitialMaxData, peer.InitialMaxStreamDataUni = 0, 0
			cfg := appConfig(t, zqic.ClientRole, appParams(), peer, nil)
			cfg.StreamSendBufferSize = 8
			cfg.OnWritable = func(zqic.StreamWriter) { t.Fatal("canceled wait") }
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			st, w := openWriter(t, f)
			id := uint64(st.ID)
			if n, err := w.Write([]byte("abcdefghi")); n != 8 || err != iox.ErrWouldBlock {
				t.Fatal(n, err)
			}
			if err := w.ResetWriteAt(7, 5); err != nil || st.SendCredit != 0 {
				t.Fatal("credit on admission", err, st.SendCredit)
			}
			at := time.Unix(2020, 0)
			keys := appConfig(t, zqic.ServerRole, peer, appParams(), nil).Keys
			var buf [1200]byte
			sendCreditPacket(t, f, keys, at, []byte{0x14, 0, 0x15, byte(id), 0})
			if _, _, err := f.Prepare(buf[:], at); err != iox.ErrWouldBlock {
				t.Fatal("reset with zero credit", err)
			}
			var sent []int64
			for i, grant := range []struct {
				conn, stream uint64
				data         string
			}{{2, 4, "ab"}, {5, 4, "cd"}, {5, 7, "e"}} {
				in := zqic.NewPacketBuilder(buf[:], len(buf))
				in.WriteMaxData(grant.conn)
				in.WriteMaxStreamData(id, grant.stream)
				if err := f.Receive(int64(i), in.Bytes(), at); err != nil {
					t.Fatal(err)
				}
				start := st.SendCredit
				limit := 1200
				if i == 2 {
					limit = 26 // one final STREAM byte, no room for the reset
				}
				pn, frames := numberedWriterPacket(t, f, keys, limit, at)
				if !slices.Equal(frames, []writerFrame{{id, start, grant.data, false}}) ||
					st.SendCredit != min(grant.conn, grant.stream) {
					t.Fatal("partial grant", frames, st.SendCredit)
				}
				sent = append(sent, pn)
				if order == "peer stop" {
					if err := f.Receive(1, []byte{byte(zqic.FrameStopSending), byte(id), 9}, at); err != nil {
						t.Fatal(err)
					}
					want := zqic.Frame{Type: zqic.FrameResetStream, StreamID: id, ErrorCode: 9, FinalSize: 2}
					if n, ok := w.FinalSize(); !ok || n != 2 {
						t.Fatal("canceled promise", n, ok)
					}
					if w.ResetWriteAt(7, 5) != io.ErrClosedPipe || w.ResetWrite(9) != nil {
						t.Fatal("peer stop did not replace the pending decision")
					}
					reset := sendWriterResetPacket(t, f, keys, at, want, "")
					if err := f.Receive(2, appSingleACK(buf[:], reset), at); err != nil || !st.IsTerminal() {
						t.Fatal("stop waiting for grant", err, st.SendState)
					}
					return
				}
			}
			want := zqic.Frame{Type: zqic.FrameResetStreamAt, StreamID: id, ErrorCode: 7, FinalSize: 5, Offset: 5}
			reset := sendWriterResetPacket(t, f, keys, at, want, "")
			if order == "reset first" {
				sent = append([]int64{reset}, sent...)
			} else {
				sent = append(sent, reset)
			}
			for i, pn := range sent {
				if err := f.Receive(int64(3+i), appSingleACK(buf[:], pn), at); err != nil || st.IsTerminal() != (i == len(sent)-1) {
					t.Fatal("acknowledgment", pn, err, st.SendState)
				}
			}
		})
	}
}

func TestStreamWriterResetAtAfterFINACK(t *testing.T) {
	peer := appParams()
	peer.ReliableResetEnabled = true
	f := appFlight(t, zqic.ClientRole, appParams(), peer, nil)
	st, w := openWriter(t, f)
	keys := appConfig(t, zqic.ServerRole, peer, appParams(), nil).Keys
	at := time.Unix(2024, 0)
	if n, err := w.Write([]byte("abcd")); n != 4 || err != nil {
		t.Fatal(n, err)
	}
	data, _ := numberedWriterPacket(t, f, keys, 1200, at)
	if err := w.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if n, ok := w.FinalSize(); ok || n != 0 {
		t.Fatal("FIN still pending", n, ok)
	}
	fin, frames := numberedWriterPacket(t, f, keys, 1200, at)
	if len(frames) != 1 || !frames[0].fin || frames[0].offset != 4 {
		t.Fatal("expected separate FIN", frames)
	}
	var ack [16]byte
	if err := f.Receive(0, appSingleACK(ack[:], fin), at); err != nil || st.IsTerminal() {
		t.Fatal("missing data before FIN", err, st.SendState)
	}
	if err := w.ResetWriteAt(7, 2); err != nil {
		t.Fatal(err)
	}
	if n, ok := w.FinalSize(); !ok || n != 4 {
		t.Fatal("numbered bytes beyond promise", n, ok)
	}
	if err := f.Receive(1, appSingleACK(ack[:], data), at); err != nil || st.IsTerminal() {
		t.Fatal("FIN ACK settled the queued reset", err, st.SendState)
	}
	want := zqic.Frame{Type: zqic.FrameResetStreamAt, StreamID: uint64(st.ID), ErrorCode: 7, FinalSize: 4, Offset: 2}
	reset := sendWriterResetPacket(t, f, keys, at, want, "")
	if err := f.Receive(2, appSingleACK(ack[:], reset), at); err != nil || !st.IsTerminal() {
		t.Fatal("reset ACK", err, st.SendState)
	}
}

func TestStreamWriterResetAtWrappedLoss(t *testing.T) {
	peer := appParams()
	peer.ReliableResetEnabled = true
	cfg := appConfig(t, zqic.ClientRole, appParams(), peer, nil)
	cfg.StreamSendBufferSize = 4
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	st, w := openWriter(t, f)
	keys := appConfig(t, zqic.ServerRole, peer, appParams(), nil).Keys
	at := time.Unix(2022, 0)
	if n, err := w.Write([]byte("abc")); n != 3 || err != nil {
		t.Fatal(n, err)
	}
	var ack [16]byte
	head, _ := numberedWriterPacket(t, f, keys, 1200, at)
	if err := f.Receive(0, appSingleACK(ack[:], head), at); err != nil {
		t.Fatal(err)
	}
	if n, err := w.Write([]byte("defg")); n != 4 || err != nil {
		t.Fatal(n, err)
	}
	if err := w.ResetWriteAt(7, 6); err != nil {
		t.Fatal(err)
	}
	// Both sides of the wrap and the reset travel together. Lose that
	// packet and give the retry room for just the byte before the wrap.
	want := zqic.Frame{Type: zqic.FrameResetStreamAt, StreamID: uint64(st.ID), ErrorCode: 7, FinalSize: 6, Offset: 6}
	sendWriterResetPacket(t, f, keys, at, want, "def")
	var last int64
	for range 3 {
		at = at.Add(time.Microsecond) // the head ACK enabled pacing
		if err := f.QueueDatagram([]byte("x")); err != nil {
			t.Fatal(err)
		}
		last, _ = numberedWriterPacket(t, f, keys, 1200, at)
	}
	at = at.Add(time.Millisecond)
	if err := f.Receive(1, appSingleACK(ack[:], last), at); err != nil {
		t.Fatal(err)
	}
	first, frames := numberedWriterPacket(t, f, keys, 26, at)
	if !slices.Equal(frames, []writerFrame{{uint64(st.ID), 3, "d", false}}) {
		t.Fatal("first retry", frames)
	}
	at = at.Add(time.Millisecond)
	rest := sendWriterResetPacket(t, f, keys, at, want, "ef")
	if err := f.Receive(2, appSingleACK(ack[:], rest), at); err != nil || st.IsTerminal() {
		t.Fatal("missing prefix", err, st.SendState)
	}
	if err := f.Receive(3, appSingleACK(ack[:], first), at); err != nil || !st.IsTerminal() {
		t.Fatal("settled prefix", err, st.SendState)
	}
}

func TestStreamWriterResetAtAllocations(t *testing.T) {
	var writers [101]zqic.StreamWriter
	peer := appParams()
	peer.ReliableResetEnabled = true
	peer.InitialMaxStreamsUni = uint64(len(writers))
	f := appFlight(t, zqic.ClientRole, appParams(), peer, nil)
	for i := range writers {
		_, writers[i] = openWriter(t, f)
	}
	var wire [1200]byte
	var ack [16]byte
	at := time.Unix(2023, 0)
	i := 0
	allocs := testing.AllocsPerRun(len(writers)-1, func() {
		w := writers[i]
		if n, err := w.Write([]byte("abcd")); n != 4 || err != nil {
			t.Fatal(n, err)
		}
		if !f.PeerSupportsReliableReset() || w.RequireReliablePrefix(2) != nil {
			t.Fatal("prefix")
		}
		if err := w.ResetWriteAt(7, 2); err != nil {
			t.Fatal(err)
		}
		p, n, err := f.Prepare(wire[:], at)
		if err != nil {
			t.Fatal(err)
		}
		if size, ok := w.FinalSize(); !ok || size != 2 {
			t.Fatal(size, ok)
		}
		a, err := p.Published(at)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Release(zqic.DatagramSent, n); err != nil {
			t.Fatal(err)
		}
		if err := f.Receive(int64(i), appSingleACK(ack[:], int64(i)), at); err != nil {
			t.Fatal(err)
		}
		i++
		at = at.Add(time.Microsecond)
	})
	if allocs != 0 {
		t.Fatalf("prefix, reset, protected send and ACK allocated %g times", allocs)
	}
}

func TestStreamWriterResetAtSeal(t *testing.T) {
	for _, phase := range []string{"unpublished", "FIN", "sent", "unsent", "split retry"} {
		t.Run(phase, func(t *testing.T) {
			peer := appParams()
			peer.ReliableResetEnabled = true
			f := appFlight(t, zqic.ClientRole, appParams(), peer, nil)
			st, w := openWriter(t, f)
			keys := appConfig(t, zqic.ServerRole, peer, appParams(), nil).Keys
			at := time.Unix(2021, 0)
			if n, err := w.Write([]byte("abcd")); n != 4 || err != nil {
				t.Fatal(n, err)
			}
			want := zqic.Frame{Type: zqic.FrameResetStreamAt, StreamID: uint64(st.ID), ErrorCode: 7, FinalSize: 4, Offset: 2}
			if phase == "FIN" || phase == "split retry" {
				if err := w.CloseWrite(); err != nil {
					t.Fatal(err)
				}
			}
			var wire [1200]byte
			var ack [16]byte
			var input int64
			limit := len(wire)
			if phase == "split retry" {
				numberedWriterPacket(t, f, keys, 1200, at)
				var last int64
				for range 3 {
					if err := f.QueueDatagram([]byte("x")); err != nil {
						t.Fatal(err)
					}
					last, _ = numberedWriterPacket(t, f, keys, 1200, at)
				}
				at = at.Add(time.Millisecond)
				if err := f.Receive(input, appSingleACK(ack[:], last), at); err != nil {
					t.Fatal(err)
				}
				input++
				limit = 26 // only the first byte of the original fits
			}
			p, data := appPrepare(t, f, wire[:limit], at)
			original, frames := stopFrames(t, keys, data, at)
			sealed := bytes.Clone(data)
			var target zqic.DatagramAttempt
			if phase == "sent" || phase == "unsent" {
				target = appPublish(t, p, at)
			}
			if phase == "FIN" {
				want.Offset = 4 // withdraw just FIN
			}
			if err := w.ResetWriteAt(7, want.Offset); err != nil || !bytes.Equal(sealed, data) {
				t.Fatal("changed host bytes", err)
			}
			prefix := "abcd"[:want.Offset]
			switch phase {
			case "split retry":
				if !p.Eligible() || len(frames) != 1 || string(frames[0].Data) != "a" || frames[0].Fin {
					t.Fatal("valid one-byte retry", frames)
				}
				if err := p.Abandon(); err != nil {
					t.Fatal(err)
				}
			case "sent":
				appSent(t, target, len(data))
				if err := f.Receive(input, appSingleACK(ack[:], original), at); err != nil || st.IsTerminal() {
					t.Fatal("host result", err, st.SendState)
				}
				input++
				prefix = ""
			default:
				if phase == "unsent" {
					var err error
					p, err = target.Release(zqic.DatagramUnsent, 0)
					if err != nil {
						t.Fatal(err)
					}
				}
				if p.Eligible() || p.Abandon() != nil {
					t.Fatal("stale preparation retained authority")
				}
			}
			reset := sendWriterResetPacket(t, f, keys, at, want, prefix)
			if err := f.Receive(input, appSingleACK(ack[:], reset), at); err != nil || !st.IsTerminal() {
				t.Fatal("reset ACK", err, st.SendState)
			}
		})
	}
}
