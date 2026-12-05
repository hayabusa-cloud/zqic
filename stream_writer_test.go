// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"fmt"
	"io"
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

type writerFrame struct {
	id, offset uint64
	data       string
	fin        bool
}

func numberedWriterPacket(t *testing.T, f *zqic.ApplicationFlight, keys *zqic.ApplicationKeys, limit int, at time.Time) (int64, []writerFrame) {
	t.Helper()
	var wire, scratch [1200]byte
	p, data := appPrepare(t, f, wire[:limit], at)
	b, pn, err := keys.OpenTo(scratch[:], data, 1, at, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var got []writerFrame
	for len(b) > 0 {
		fr, n, err := zqic.ParseFrame(b)
		if err != nil {
			t.Fatal(err)
		}
		if fr.Type.IsStream() {
			got = append(got, writerFrame{fr.StreamID, fr.Offset, string(fr.Data), fr.Fin})
		}
		b = b[n:]
	}
	appSent(t, appPublish(t, p, at), len(data))
	return pn, got
}

func openWriter(t *testing.T, f *zqic.ApplicationFlight) (*zqic.Stream, zqic.StreamWriter) {
	t.Helper()
	s, err := f.OpenUniStream()
	if err != nil {
		t.Fatal(err)
	}
	w, err := f.StreamWriter(s.ID)
	if err != nil || w.ID() != s.ID {
		t.Fatal("writer lookup", w.ID(), err)
	}
	return s, w
}

func TestStreamWriterAdmissionAndFeedback(t *testing.T) {
	for _, pair := range []struct {
		name       string
		role, peer zqic.Role
	}{{"client", zqic.ClientRole, zqic.ServerRole}, {"server", zqic.ServerRole, zqic.ClientRole}} {
		t.Run(pair.name, func(t *testing.T) {
			p := appParams()
			p.InitialMaxStreamDataUni, p.InitialMaxData = 0, 0
			cfg := appConfig(t, pair.role, appParams(), p, nil)
			cfg.StreamSendBufferSize = 8
			var writer zqic.StreamWriter
			wakes := 0
			cfg.OnWritable = func(w zqic.StreamWriter) {
				wakes++
				if w != writer {
					t.Fatal("woke a different writer")
				}
				if n, err := w.Write([]byte("ijk")); n != 3 || err != nil {
					t.Fatal("resume", n, err)
				}
				if err := w.CloseWrite(); err != nil {
					t.Fatal(err)
				}
			}
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			st, w := openWriter(t, f)
			writer = w
			alias, err := f.StreamWriter(st.ID)
			if alias != w || err != nil {
				t.Fatal("alias", err)
			}
			id := uint64(st.ID)
			original := []byte("abcdefghijk")
			if n, err := w.Write(original); n != 8 || err != iox.ErrWouldBlock || st.SendCredit != 0 {
				t.Fatal("local admission", n, err, st.SendCredit)
			}
			clear(original)
			if n, err := alias.Write(nil); n != 0 || err != nil || f.SendStream(st.ID, 0, nil, true) {
				t.Fatal("empty write or mixed offsets", n, err)
			}
			at := time.Unix(2012, 0)
			keys := appConfig(t, pair.peer, appParams(), appParams(), nil).Keys
			if pair.role == zqic.ServerRole {
				if _, fs := numberedWriterPacket(t, f, keys, 1200, at); len(fs) != 0 {
					t.Fatal("data without credit", fs)
				}
			}
			var data [1200]byte
			if _, _, err := f.Prepare(data[:], at); err != iox.ErrWouldBlock {
				t.Fatal("zero peer credit", err)
			}
			in := zqic.NewPacketBuilder(data[:], 1200)
			in.WriteMaxStreamData(id, 3)
			in.WriteMaxData(32)
			if err := f.Receive(0, in.Bytes(), at); err != nil {
				t.Fatal(err)
			}
			first, frames := numberedWriterPacket(t, f, keys, 1200, at)
			if !slices.Equal(frames, []writerFrame{{id, 0, "abc", false}}) || st.SendCredit != 3 {
				t.Fatal("first grant", frames, st.SendCredit)
			}
			in.Reset()
			in.WriteMaxStreamData(id, 32)
			if err := f.Receive(1, in.Bytes(), at); err != nil {
				t.Fatal(err)
			}
			tail, frames := numberedWriterPacket(t, f, keys, 1200, at)
			if !slices.Equal(frames, []writerFrame{{id, 3, "defgh", false}}) {
				t.Fatal("second grant", frames)
			}
			if err := f.Receive(2, appSingleACK(data[:], tail), at); err != nil || wakes != 0 {
				t.Fatal("out-of-order ACK", err, wakes)
			}
			if n, err := w.Write([]byte("x")); n != 0 || err != iox.ErrWouldBlock {
				t.Fatal("overwriting the retained head", n, err)
			}
			if err := f.Receive(3, appSingleACK(data[:], first), at); err != nil || wakes != 1 {
				t.Fatal("head ACK", err, wakes)
			}
			last, frames := numberedWriterPacket(t, f, keys, 1200, at)
			if !slices.Equal(frames, []writerFrame{{id, 8, "ijk", true}}) || st.SendState != zqic.StreamSendDataSent {
				t.Fatal("resumed FIN", frames, st.SendState)
			}
			if err := f.Receive(4, appSingleACK(data[:], last), at); err != nil || st.SendState != zqic.StreamSendDataRecvd {
				t.Fatal("FIN ACK", err, st.SendState)
			}
			if w.CloseWrite() != nil || wakes != 1 {
				t.Fatal("repeat finish", wakes)
			}
			if err := w.Writable(); err != io.ErrClosedPipe {
				t.Fatal("readiness after FIN", err)
			}
			if n, err := w.Write(nil); n != 0 || err != io.ErrClosedPipe {
				t.Fatal("finished writer", n, err)
			}
		})
	}
}

func TestStreamWriterAckedOffsets(t *testing.T) {
	for acked := range 16 {
		t.Run(fmt.Sprintf("%04b", acked), func(t *testing.T) {
			cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil)
			cfg.StreamSendBufferSize = 4
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			s, w := openWriter(t, f)
			if n, err := w.Write([]byte("abcd")); n != 4 || err != nil {
				t.Fatal(n, err)
			}
			keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
			at := time.Unix(2013, 0)
			for i, b := range []byte("abcd") {
				pn, frames := numberedWriterPacket(t, f, keys, 26, at)
				if pn != int64(i) || !slices.Equal(frames, []writerFrame{{uint64(s.ID), uint64(i), string(b), false}}) {
					t.Fatal("single byte carrier", pn, frames)
				}
			}
			var ack [16]byte
			for i := 3; i >= 0; i-- {
				if acked&(1<<i) != 0 {
					if err := f.Receive(int64(3-i), appSingleACK(ack[:], int64(i)), at); err != nil {
						t.Fatal(err)
					}
				}
			}
			want := 0
			for want < 4 && acked&(1<<want) != 0 {
				want++
			}
			n, err := w.Write([]byte("1234"))
			if n != want || n < 4 && err != iox.ErrWouldBlock || n == 4 && err != nil {
				t.Fatalf("admitted %d, %v; want %d", n, err, want)
			}
		})
	}
}

func TestStreamWriterSplitRetransmission(t *testing.T) {
	for _, order := range []string{"retry first", "original during retry"} {
		t.Run(order, func(t *testing.T) {
			cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil)
			cfg.StreamSendBufferSize = 4
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			s, w := openWriter(t, f)
			id := uint64(s.ID)
			keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
			at := time.Unix(2014, 0)
			if n, err := w.Write([]byte("abcd")); n != 4 || err != nil {
				t.Fatal(n, err)
			}
			original, fs := numberedWriterPacket(t, f, keys, 1200, at)
			if !slices.Equal(fs, []writerFrame{{id, 0, "abcd", false}}) {
				t.Fatal("original", fs)
			}
			// Later datagrams carry no reliable bytes. ACK only the third one.
			var last int64
			for range 3 {
				if err := f.QueueDatagram([]byte("x")); err != nil {
					t.Fatal(err)
				}
				last, _ = numberedWriterPacket(t, f, keys, 1200, at)
			}
			at = at.Add(time.Millisecond)
			var ack [16]byte
			if err := f.Receive(0, appSingleACK(ack[:], last), at); err != nil {
				t.Fatal(err)
			}
			var wire [26]byte
			var scratch [64]byte
			p, data := appPrepare(t, f, wire[:], at)
			body, retry, err := keys.OpenTo(scratch[:], data, 1, at, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			fr, _, err := zqic.ParseFrame(body)
			if err != nil || !fr.Type.IsStream() || fr.StreamID != id || fr.Offset != 0 || string(fr.Data) != "a" || fr.Fin {
				t.Fatal("single-byte retry", fr, err)
			}
			sealed := bytes.Clone(data)
			attempt := appPublish(t, p, at)
			switch order {
			case "retry first":
				appSent(t, attempt, len(data))
				if err := f.Receive(1, appSingleACK(ack[:], retry), at); err != nil {
					t.Fatal(err)
				}
				if n, err := w.Write([]byte("efgh")); n != 1 || err != iox.ErrWouldBlock {
					t.Fatal("one slot from the partial retry", n, err)
				}
				if err := f.Receive(2, appSingleACK(ack[:], original), at); err != nil {
					t.Fatal(err)
				}
				if n, err := w.Write([]byte("fgh")); n != 3 || err != nil {
					t.Fatal("late original settled the remainder", n, err)
				}
			case "original during retry":
				if err := f.Receive(1, appSingleACK(ack[:], original), at); err != nil {
					t.Fatal(err)
				}
				if n, err := w.Write([]byte("efgh")); n != 4 || err != nil {
					t.Fatal("original settled both children during publication", n, err)
				}
				if err := f.Receive(2, appSingleACK(ack[:], retry), at); err != nil {
					t.Fatal(err)
				}
				appSent(t, attempt, len(data))
			}
			if !bytes.Equal(sealed, data) {
				t.Fatal("reusing the byte window altered the protected retry")
			}
			if err := w.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			at = at.Add(time.Millisecond)
			last, fs = numberedWriterPacket(t, f, keys, 1200, at)
			if !slices.Equal(fs, []writerFrame{{id, 4, "efgh", true}}) {
				t.Fatal("after split repair", fs)
			}
			if err := f.Receive(3, appSingleACK(ack[:], last), at); err != nil || s.SendState != zqic.StreamSendDataRecvd {
				t.Fatal("final state", err, s.SendState)
			}
		})
	}
}

func TestStreamWriterWrapAndFinish(t *testing.T) {
	peer := appParams()
	peer.InitialMaxStreamDataUni = 3
	cfg := appConfig(t, zqic.ClientRole, appParams(), peer, nil)
	cfg.StreamSendBufferSize = 8
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s, w := openWriter(t, f)
	id := uint64(s.ID)
	keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
	at := time.Unix(2015, 0)
	if n, err := w.Write([]byte("abcdef")); n != 6 || err != nil {
		t.Fatal(n, err)
	}
	first, fs := numberedWriterPacket(t, f, keys, 1200, at)
	if !slices.Equal(fs, []writerFrame{{id, 0, "abc", false}}) {
		t.Fatal(fs)
	}
	var in [64]byte
	if err := f.Receive(0, appSingleACK(in[:], first), at); err != nil {
		t.Fatal(err)
	}
	if n, err := w.Write([]byte("ghijk")); n != 5 || err != nil {
		t.Fatal("wrap", n, err)
	}
	if err := w.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	pb := zqic.NewPacketBuilder(in[:], len(in))
	pb.WriteMaxStreamData(id, 11)
	if err := f.Receive(1, pb.Bytes(), at); err != nil {
		t.Fatal(err)
	}
	final, fs := numberedWriterPacket(t, f, keys, 1200, at)
	if !slices.Equal(fs, []writerFrame{{id, 3, "defgh", false}, {id, 8, "ijk", true}}) {
		t.Fatal("wrapped bytes and FIN in one packet", fs)
	}
	if err := f.Receive(2, appSingleACK(in[:], final), at); err != nil || s.SendState != zqic.StreamSendDataRecvd {
		t.Fatal("settling both spans", err, s.SendState)
	}
}

func TestStreamWriterStopAndSiblingFIN(t *testing.T) {
	peer := appParams()
	peer.InitialMaxData, peer.InitialMaxStreamDataUni = 2, 2
	handler := &testHandler{}
	cfg := appConfig(t, zqic.ClientRole, appParams(), peer, handler)
	cfg.StreamSendBufferSize = 4
	wakes := 0
	cfg.OnWritable = func(zqic.StreamWriter) { wakes++ }
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	a, w := openWriter(t, f)
	if n, err := w.Write([]byte("abcde")); n != 4 || err != iox.ErrWouldBlock {
		t.Fatal(n, err)
	}
	keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
	at := time.Unix(2016, 0)
	first, fs := numberedWriterPacket(t, f, keys, 1200, at)
	if !slices.Equal(fs, []writerFrame{{uint64(a.ID), 0, "ab", false}}) {
		t.Fatal("numbered prefix", fs)
	}
	b, sibling := openWriter(t, f)
	if err := sibling.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	_, fs = numberedWriterPacket(t, f, keys, 1200, at)
	if !slices.Equal(fs, []writerFrame{{uint64(b.ID), 0, "", true}}) {
		t.Fatal("empty sibling FIN at zero connection credit", fs)
	}
	stop := zqic.AppendVarint([]byte{byte(zqic.FrameStopSending)}, uint64(a.ID))
	stop = zqic.AppendVarint(stop, 22)
	if err := f.Receive(0, stop, at); err != nil || handler.stopSendingSeen != 1 {
		t.Fatal("peer stop", err, handler.stopSendingSeen)
	}
	if n, err := w.Write([]byte("e")); n != 0 || err != io.ErrClosedPipe || w.CloseWrite() != io.ErrClosedPipe {
		t.Fatal("stopped writer", n, err)
	}
	var ack [16]byte
	if err := f.Receive(1, appSingleACK(ack[:], first), at); err != nil || wakes != 0 {
		t.Fatal("late feedback on a stopped writer", err, wakes)
	}
	var wire, scratch [1200]byte
	p, data := appPrepare(t, f, wire[:], at)
	body, pn, err := keys.OpenTo(scratch[:], data, 1, at, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	reset := false
	for len(body) > 0 {
		fr, n, err := zqic.ParseFrame(body)
		if err != nil || fr.Type.IsStream() {
			t.Fatal(fr, err)
		}
		if fr.Type == zqic.FrameResetStream {
			reset = fr.StreamID == uint64(a.ID) && fr.ErrorCode == 22 && fr.FinalSize == 2
		}
		body = body[n:]
	}
	appSent(t, appPublish(t, p, at), len(data))
	if !reset {
		t.Fatal("RESET_STREAM did not report the two numbered bytes")
	}
	if err := f.Receive(2, appSingleACK(ack[:], pn), at); err != nil || a.SendState != zqic.StreamSendResetRecvd {
		t.Fatal("reset settlement", err, a.SendState)
	}
}

func TestStreamWriterOwnership(t *testing.T) {
	var zero zqic.StreamWriter
	if err := zero.Writable(); err != zqic.ErrInvalidTransition {
		t.Fatal("zero writer readiness", err)
	}
	if n, err := zero.Write(nil); n != 0 || err != zqic.ErrInvalidTransition || zero.CloseWrite() != zqic.ErrInvalidTransition {
		t.Fatal("zero handle", n, err)
	}
	cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil)
	for _, size := range []int{-8, 3} {
		cfg.StreamSendBufferSize = size
		if _, err := zqic.NewApplicationFlight(cfg); err != zqic.ErrTransportParam {
			t.Fatal("invalid window", size, err)
		}
	}
	cfg.StreamSendBufferSize = 0
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.StreamWriter(2); err != zqic.ErrInvalidTransition {
		t.Fatal("lookup opened a stream", err)
	}
	s, w := openWriter(t, f)
	if s.ID != 2 {
		t.Fatal("lookup advanced the next ID", s.ID)
	}
	if n, err := w.Write(make([]byte, cfg.StreamBufferSize+1)); n != cfg.StreamBufferSize || err != iox.ErrWouldBlock {
		t.Fatal("default send capacity", n, err)
	}
	legacy, err := f.OpenUniStream()
	if err != nil || !f.SendStream(legacy.ID, 0, []byte("old"), false) {
		t.Fatal("separate explicit send", err)
	}
	if _, err := f.StreamWriter(legacy.ID); err != zqic.ErrInvalidTransition {
		t.Fatal("explicit sender already owns offsets", err)
	}
	at := time.Unix(2017, 0)
	if err := f.Receive(0, appStream(3, 0, "uni", false), at); err != nil {
		t.Fatal(err)
	}
	if _, err := f.StreamWriter(3); err != zqic.ErrInvalidTransition {
		t.Fatal("receive-only stream", err)
	}
	if err := f.Receive(1, appStream(1, 0, "request", true), at); err != nil {
		t.Fatal(err)
	}
	reply, err := f.StreamWriter(1)
	if err != nil {
		t.Fatal("peer-initiated bidirectional stream", err)
	}
	if n, err := reply.Write([]byte("yes")); n != 3 || err != nil {
		t.Fatal(n, err)
	}
	if err := f.Close(0, nil, at); err != nil {
		t.Fatal(err)
	}
	if n, err := reply.Write(nil); n != 0 || err != zqic.ErrInvalidTransition || w.CloseWrite() != zqic.ErrInvalidTransition {
		t.Fatal("connection close", n, err)
	}
}

func TestStreamWriterLocalResetDuringPublication(t *testing.T) {
	peer := appParams()
	peer.InitialMaxStreamDataBR = 4
	cfg := appConfig(t, zqic.ClientRole, appParams(), peer, nil)
	cfg.StreamSendBufferSize = 8
	var reader zqic.StreamReader
	cfg.OnReadable = func(r zqic.StreamReader) { reader = r }
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s, err := f.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	w, err := f.StreamWriter(s.ID)
	if err != nil || w.ResetWrite(zqic.MaxVarint+1) != zqic.ErrVarintTooLarge {
		t.Fatal("invalid code", err)
	}
	if n, err := w.Write([]byte("abcdef")); n != 6 || err != nil || w.CloseWrite() != nil {
		t.Fatal(n, err)
	}
	at := time.Unix(2017, 0)
	keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
	var wire, scratch [1200]byte
	p, data := appPrepare(t, f, wire[:], at)
	body, original, err := keys.OpenTo(scratch[:], data, 1, at, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	fr, _, err := zqic.ParseFrame(body)
	if err != nil || !fr.Type.IsStream() || string(fr.Data) != "abcd" || fr.Fin {
		t.Fatal("numbered prefix", fr, err)
	}
	outstanding := appPublish(t, p, at)
	sealed := bytes.Clone(data)
	if w.ResetWrite(55) != nil || w.ResetWrite(55) != nil || w.ResetWrite(56) != io.ErrClosedPipe {
		t.Fatal("reset code ownership")
	}
	var ack [16]byte
	if err := f.Receive(0, appSingleACK(ack[:], original), at); err != nil || !bytes.Equal(sealed, data) {
		t.Fatal("reset altered outstanding ciphertext", err)
	}
	appSent(t, outstanding, len(data))
	p, data = appPrepare(t, f, wire[:], at)
	body, reset, err := keys.OpenTo(scratch[:], data, 1, at, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	fr, _, err = zqic.ParseFrame(body)
	if err != nil || fr.Type != zqic.FrameResetStream || fr.StreamID != uint64(s.ID) || fr.ErrorCode != 55 || fr.FinalSize != 4 {
		t.Fatal("reset after publication", fr, err)
	}
	appSent(t, appPublish(t, p, at), len(data))
	if err := f.Receive(1, appSingleACK(ack[:], reset), at); err != nil || s.SendState != zqic.StreamSendResetRecvd {
		t.Fatal("reset acknowledgment", err, s.SendState)
	}
	if err := f.Receive(2, appStream(uint64(s.ID), 0, "reply", true), at); err != nil {
		t.Fatal(err)
	}
	a, b, err := reader.Peek()
	if err != nil || string(a)+string(b) != "reply" || reader.Consume(5) != nil {
		t.Fatal("receive half after local reset", err)
	}
	if _, _, err := reader.Peek(); err != io.EOF || w.ResetWrite(55) != nil {
		t.Fatal("terminal halves", err)
	}
}

func TestStreamWriterScheduling(t *testing.T) {
	cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil)
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	a, wa := openWriter(t, f)
	b, wb := openWriter(t, f)
	for _, w := range []zqic.StreamWriter{wa, wb} {
		if n, err := w.Write([]byte("xy")); n != 2 || err != nil || w.CloseWrite() != nil {
			t.Fatal(n, err)
		}
	}
	keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
	at := time.Unix(2018, 0)
	for i, want := range []writerFrame{{uint64(a.ID), 0, "x", false}, {uint64(b.ID), 0, "x", false},
		{uint64(a.ID), 1, "y", true}, {uint64(b.ID), 1, "y", true}} {
		_, got := numberedWriterPacket(t, f, keys, 26, at)
		if !slices.Equal(got, []writerFrame{want}) {
			t.Fatal("packet", i, got)
		}
	}
}

func TestStreamWriterProvisionedAllocations(t *testing.T) {
	peer := appParams()
	peer.InitialMaxStreamDataUni = 1024
	cfg := appConfig(t, zqic.ClientRole, appParams(), peer, nil)
	cfg.StreamSendBufferSize = 2
	wakes := 0
	cfg.OnWritable = func(zqic.StreamWriter) { wakes++ }
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, w := openWriter(t, f)
	var wire [1200]byte
	var ack [16]byte
	at := time.Unix(2019, 0)
	var pn int64
	allocs := testing.AllocsPerRun(100, func() {
		for range 2 {
			at = at.Add(time.Microsecond)
			if err := w.Writable(); err != nil {
				t.Fatal("ready before append", err)
			}
			if n, err := w.Write([]byte("x")); n != 1 || err != nil {
				t.Fatal(n, err)
			}
			p, n, err := f.Prepare(wire[:], at)
			if err != nil {
				t.Fatal(err)
			}
			a, err := p.Published(at)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := a.Release(zqic.DatagramSent, n); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Writable(); err != iox.ErrWouldBlock {
			t.Fatal("full window", err)
		}
		before := wakes
		if err := f.Receive(pn, appSingleACK(ack[:], pn+1), at); err != nil || wakes != before {
			t.Fatal(err, wakes)
		}
		if err := f.Receive(pn+1, appSingleACK(ack[:], pn), at); err != nil || wakes != before+1 {
			t.Fatal(err, wakes)
		}
		pn += 2
	})
	if allocs != 0 {
		t.Fatalf("write, two protected sends, selective ACK and callback: %g allocations", allocs)
	}
}
