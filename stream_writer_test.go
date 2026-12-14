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
			want := []byte{0x14, 0, 0x15, byte(id), 0}
			if pair.role == zqic.ServerRole {
				want = append(want, byte(zqic.FrameHandshakeDone))
			}
			sendCreditPacket(t, f, keys, at, want)
			if wakes != 0 || st.SendCredit != 0 {
				t.Fatal("report consumed credit or woke the writer")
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

func TestStreamWriterProbeWrappedPacket(t *testing.T) {
	t.Run("one packet", func(t *testing.T) { probeWrappedPacket(t, false) })
	t.Run("split after wrap", func(t *testing.T) { probeWrappedPacket(t, true) })
}

func probeWrappedPacket(t *testing.T, split bool) {
	cfg := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil)
	cfg.StreamSendBufferSize = 4
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	keys := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
	at := time.Unix(2025, 0)
	var ack [16]byte
	s, w := openWriter(t, f)
	if n, err := w.Write([]byte("xx")); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	pn, _ := numberedWriterPacket(t, f, keys, 1200, at)
	if err := f.Receive(0, appSingleACK(ack[:], pn), at.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}

	// The four bytes fit under one header even when they wrap.
	at = at.Add(time.Second)
	other, v := openWriter(t, f)
	if n, err := w.Write([]byte("abcd")); n != 4 || err != nil || w.CloseWrite() != nil {
		t.Fatal("wrapped writer", n, err)
	}
	if n, err := v.Write([]byte("ef")); n != 2 || err != nil || v.CloseWrite() != nil {
		t.Fatal("second writer", n, err)
	}
	id := uint64(s.ID)
	want := []writerFrame{{id, 2, "abcd", true}}
	room := 21 + 4 + 4 // protection, STREAM header and payload
	if split {
		// Only c fits after the wrap. The next packet carries ef and d.
		_, first := numberedWriterPacket(t, f, keys, room-1, at)
		if !slices.Equal(first, []writerFrame{{id, 2, "abc", false}}) {
			t.Fatal("first packet", first)
		}
		at = at.Add(5 * time.Millisecond)
		_, second := numberedWriterPacket(t, f, keys, 1200, at)
		if !slices.Equal(second, []writerFrame{{uint64(other.ID), 0, "ef", true}, {id, 5, "d", true}}) {
			t.Fatal("second packet", second)
		}
	} else {
		want = append(want, writerFrame{uint64(other.ID), 0, "ef", true})
		room += 4 + 2
		_, original := numberedWriterPacket(t, f, keys, room, at)
		if !slices.Equal(original, want) {
			t.Fatal("original packet", original)
		}
	}
	due, ok := f.NextDeadline(at)
	if !ok {
		t.Fatal("missing probe")
	}
	probe, got := numberedWriterPacket(t, f, keys, room, due)
	if !slices.Equal(got, want) {
		t.Fatalf("probe carried %v, want %v", got, want)
	}
	if err := f.Receive(1, appSingleACK(ack[:], probe), due.Add(time.Millisecond)); err != nil ||
		s.SendState != zqic.StreamSendDataRecvd {
		t.Fatal("probe ACK", err, s.SendState)
	}
	if settled := other.SendState == zqic.StreamSendDataRecvd; settled != !split {
		t.Fatal("second writer", other.SendState)
	}
}

func TestStreamWriterProbeAfterSplit(t *testing.T) {
	// Each probe should pay for one STREAM header. Its ACK still covers
	// only the bytes sent on that particular packet.
	const data = "abcdefgh"
	for _, paid := range []int{2, 5, 8} {
		t.Run(fmt.Sprintf("ack=%d", paid), func(t *testing.T) {
			at := time.Unix(2025, 0)
			f := appFlight(t, zqic.ServerRole, appParams(), appParams(), nil)
			keys := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
			var ack [16]byte
			numberedWriterPacket(t, f, keys, 1200, at)
			if err := f.Receive(0, appSingleACK(ack[:], 0), at.Add(time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			st, w := openWriter(t, f)
			if n, err := w.Write([]byte(data)); n != len(data) || err != nil || w.CloseWrite() != nil {
				t.Fatal(n, err)
			}
			at = at.Add(time.Second)
			id := uint64(st.ID)
			original, _ := numberedWriterPacket(t, f, keys, 1200, at)
			var chosen int64
			for _, size := range []int{2, 5, 8, 6, 7, 8} {
				due, ok := f.NextDeadline(at)
				if !ok || !due.After(at) {
					t.Fatal("probe deadline", due)
				}
				at = due
				pn, got := numberedWriterPacket(t, f, keys, 21+4+size, at)
				want := writerFrame{id, 0, data[:size], size == len(data)}
				if len(got) != 1 || got[0] != want {
					t.Fatalf("probe %d carried %v, want %v", pn, got, want)
				}
				if size == paid {
					chosen = pn
				}
			}
			if err := f.Receive(1, appSingleACK(ack[:], chosen), at.Add(time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			if paid < len(data) {
				if st.SendState == zqic.StreamSendDataRecvd {
					t.Fatal("a prefix ACK settled FIN")
				}
				// Older packets can have separate loss deadlines before
				// the probe for the first unpaid byte.
				next := at.Add(time.Millisecond)
				for range chosen + 1 {
					due, armed := f.NextDeadline(next)
					if !armed {
						break
					}
					next = due
					f.Service(next)
				}
				_, got := numberedWriterPacket(t, f, keys, 1200, next)
				want := writerFrame{id, uint64(paid), data[paid:], true}
				if len(got) != 1 || got[0] != want {
					t.Fatalf("after short ACK got %v, want %v", got, want)
				}
				if err := f.Receive(2, appSingleACK(ack[:], original), next.Add(time.Millisecond)); err != nil {
					t.Fatal(err)
				}
			}
			if st.SendState != zqic.StreamSendDataRecvd {
				t.Fatal("did not settle final bytes", st.SendState)
			}
		})
	}
}

func TestStreamWriterProbeSharedBudget(t *testing.T) {
	at := time.Unix(2025, 0)
	f := appFlight(t, zqic.ServerRole, appParams(), appParams(), nil)
	keys := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
	var ack [16]byte
	numberedWriterPacket(t, f, keys, 1200, at)
	if err := f.Receive(0, appSingleACK(ack[:], 0), at.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	at = at.Add(time.Second)
	a, x := openWriter(t, f)
	b, y := openWriter(t, f)
	if n, err := x.Write([]byte("xy")); n != 2 || err != nil || x.CloseWrite() != nil {
		t.Fatal(n, err)
	}
	if n, err := y.Write([]byte("abcdefgh")); n != 8 || err != nil || y.CloseWrite() != nil {
		t.Fatal(n, err)
	}
	const overhead = 21 + 4 + 4 + 2
	original, sent := numberedWriterPacket(t, f, keys, overhead+8, at)
	if len(sent) != 2 || sent[0].data != "xy" || sent[1].data != "abcdefgh" {
		t.Fatal("original", sent)
	}
	for _, n := range []int{2, 8, 8, 5, 8} {
		due, ok := f.NextDeadline(at)
		if !ok || !due.After(at) {
			t.Fatal("probe", due)
		}
		at = due
		pn, got := numberedWriterPacket(t, f, keys, overhead+n, at)
		want := []writerFrame{{uint64(a.ID), 0, "xy", true}, {uint64(b.ID), 0, "abcdefgh"[:n], n == 8}}
		if !slices.Equal(got, want) {
			t.Errorf("packet %d carried %v, want %v", pn, got, want)
		}
	}
	if err := f.Receive(1, appSingleACK(ack[:], original+1), at.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if a.SendState != zqic.StreamSendDataRecvd || b.SendState == zqic.StreamSendDataRecvd {
		t.Fatal("short copy", a.SendState, b.SendState)
	}
	if err := f.Receive(2, appSingleACK(ack[:], original+2), at.Add(2*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if b.SendState != zqic.StreamSendDataRecvd {
		t.Fatal("full probe left bytes outstanding")
	}
}

func TestStreamWriterProbeAcrossPackets(t *testing.T) {
	for _, start := range []int{0, 3, 6, 7} {
		t.Run(fmt.Sprintf("start=%d", start), func(t *testing.T) {
			probeAcrossPackets(t, start)
		})
	}
}

func probeAcrossPackets(t *testing.T, start int) {
	// Withhold both original packets. The first carries xy and ab.
	// The second carries the rest of the bytes from the same writer.
	cfg := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil)
	cfg.StreamSendBufferSize = 8
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	keys := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
	at := time.Unix(2025, 0)
	var ack [16]byte
	a, x := openWriter(t, f)
	b, y := openWriter(t, f)
	// Put the wrap at the probe cut, at the original cut or inside ab.
	if start != 0 {
		if n, err := y.Write([]byte("12345678")[:start]); n != start || err != nil {
			t.Fatal("advance", n, err)
		}
	}
	numberedWriterPacket(t, f, keys, 1200, at)
	if err := f.Receive(0, appSingleACK(ack[:], 0), at.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	at = at.Add(time.Second)
	if n, err := x.Write([]byte("xy")); n != 2 || err != nil || x.CloseWrite() != nil {
		t.Fatal(n, err)
	}
	if n, err := y.Write([]byte("abcdefgh")); n != 8 || err != nil {
		t.Fatal(n, err)
	}
	const overhead = 21 + 4 + 4 + 2 // protection, two STREAM headers and xy
	first := writerFrame{uint64(a.ID), 0, "xy", true}
	original, got := numberedWriterPacket(t, f, keys, overhead+2, at)
	if !slices.Equal(got, []writerFrame{first, {uint64(b.ID), uint64(start), "ab", false}}) {
		t.Fatal("first packet", got)
	}
	at = at.Add(5 * time.Millisecond)
	_, got = numberedWriterPacket(t, f, keys, 1200, at)
	if !slices.Equal(got, []writerFrame{{uint64(b.ID), uint64(start + 2), "cdefgh", false}}) {
		t.Fatal("second packet", got)
	}

	// Cut inside the second packet, then repeat the whole span. A late
	// ACK of each copy must release exactly its own prefix.
	var probes [3]int64
	for i, n := range []int{5, 8, 8} {
		due, ok := f.NextDeadline(at)
		if !ok || !due.After(at) {
			t.Fatal("missing probe", due)
		}
		at = due
		pn, frames := numberedWriterPacket(t, f, keys, overhead+n, at)
		if !slices.Equal(frames, []writerFrame{first, {uint64(b.ID), uint64(start), "abcdefgh"[:n], false}}) {
			t.Fatalf("packet %d carried %v, want xy and %d bytes", pn, frames, n)
		}
		probes[i] = pn
	}
	due, ok := f.NextDeadline(at)
	if !ok {
		t.Fatal("missing probe")
	}
	var wire [overhead + 6]byte
	p, _ := appPrepare(t, f, wire[:], due)
	retry, err := appPublish(t, p, due).Release(zqic.DatagramUnsent, 0)
	if err != nil || retry.Abandon() != nil {
		t.Fatal("abandon", err)
	}
	at = due
	for i, pn := range []int64{original, probes[0], probes[1]} {
		at = at.Add(time.Millisecond)
		if err := f.Receive(int64(i+1), appSingleACK(ack[:], pn), at); err != nil {
			t.Fatal(err)
		}
		want := []int{2, 3, 3}[i]
		if n, err := y.Write([]byte("12345678")); n != want || err != iox.ErrWouldBlock {
			t.Fatalf("ACK %d released %d bytes, %v, want %d", pn, n, err, want)
		}
	}
}

func TestStreamWriterProbeFeedback(t *testing.T) {
	// Feedback for a later packet can cancel a probe with or without
	// establishing loss. Space the two sends on either side of that boundary.
	for _, tc := range []struct {
		name  string
		extra int
		gap   time.Duration
	}{
		{name: "short"},
		{name: "withdraw"},
		{name: "published"},
		{"loss during probe", 1, 20 * time.Millisecond},
		{"loss during publication", 1, 20 * time.Millisecond},
		{"abandon while live", 1, time.Millisecond},
		{"full tracker", 255, time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := time.Unix(2023, 0)
			f := appFlight(t, zqic.ServerRole, appParams(), appParams(), nil)
			keys := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
			var buf, scratch [1200]byte
			var ack [16]byte
			// Establish an RTT sample and settle HANDSHAKE_DONE.
			numberedWriterPacket(t, f, keys, 1200, at)
			if err := f.Receive(0, appSingleACK(ack[:], 0), at.Add(time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			at = at.Add(time.Second)
			st, w := openWriter(t, f)
			if n, err := w.Write([]byte("abcd")); n != 4 || err != nil || w.CloseWrite() != nil {
				t.Fatal("writing final bytes", n, err)
			}
			original, _ := numberedWriterPacket(t, f, keys, 1200, at)
			for range tc.extra {
				if err := f.QueueDatagram(nil); err != nil {
					t.Fatal(err)
				}
				at = at.Add(tc.gap)
				numberedWriterPacket(t, f, keys, 1200, at)
			}
			due, ok := f.NextDeadline(at)
			if !ok || !due.After(at) {
				t.Fatal("missing probe", due)
			}
			// The short probe has a 21-byte header and tag, a four-byte
			// STREAM header and room for just the first two bytes.
			limit, want := 27, "ab"
			if tc.name == "full tracker" {
				limit, want = 1200, "abcd"
			}
			p, packet := appPrepare(t, f, buf[:limit], due)
			body, probe, err := keys.OpenTo(scratch[:], packet, 1, due, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			frames := decodedFrames(t, body)
			if len(frames) != 1 || !frames[0].Type.IsStream() || frames[0].Offset != 0 ||
				string(frames[0].Data) != want || frames[0].Fin != (want == "abcd") {
				t.Fatalf("probe payload %x, want STREAM %q", body, want)
			}
			now := due.Add(time.Millisecond)
			switch tc.name {
			case "short", "full tracker":
				appSent(t, appPublish(t, p, due), len(packet))
				if _, _, err := f.Prepare(buf[:], now); err != iox.ErrWouldBlock {
					t.Fatal("unprobed suffix treated as lost", err)
				}
				if err := f.Receive(1, appSingleACK(ack[:], probe), now); err != nil {
					t.Fatal(err)
				}
				if tc.name == "full tracker" {
					if st.SendState != zqic.StreamSendDataRecvd || f.BytesInFlight() != 0 {
						t.Fatal("probe did not settle the writer and outstanding charges")
					}
					return
				}
				_, next := numberedWriterPacket(t, f, keys, 1200, now.Add(time.Second))
				if len(next) != 1 || next[0].offset != 2 || next[0].data != "cd" || !next[0].fin {
					t.Fatal("unacknowledged suffix", next)
				}
			case "withdraw", "published":
				a := appPublish(t, p, due)
				if err := f.Receive(1, appSingleACK(ack[:], original), now); err != nil || st.SendState != zqic.StreamSendDataRecvd {
					t.Fatal("original ACK", err, st.SendState)
				}
				if tc.name == "withdraw" {
					retry, err := a.Release(zqic.DatagramUnsent, 0)
					if err != nil || retry.EligibleAt(now) || retry.Abandon() != nil {
						t.Fatal("obsolete copy remained eligible", err)
					}
				} else {
					appSent(t, a, len(packet))
					if f.BytesInFlight() != len(packet) || f.Receive(2, appSingleACK(ack[:], probe), now) != nil {
						t.Fatal("published probe lost its own charge")
					}
				}
				if _, _, err := f.Prepare(buf[:], now.Add(time.Second)); err != iox.ErrWouldBlock || f.BytesInFlight() != 0 {
					t.Fatal("settled stream reappeared", err)
				}
			case "loss during publication":
				a := appPublish(t, p, due)
				if err := f.Receive(1, appSingleACK(ack[:], original+1), now); err != nil {
					t.Fatal(err)
				}
				appSent(t, a, len(packet))
				_, next := numberedWriterPacket(t, f, keys, 1200, now.Add(5*time.Millisecond))
				if len(next) != 1 || next[0].offset != 2 || next[0].data != "cd" || !next[0].fin {
					t.Fatal("published prefix should leave just the lost suffix due", next)
				}
			case "loss during probe", "abandon while live":
				if err := f.Receive(1, appSingleACK(ack[:], original+1), now); err != nil || p.Abandon() != nil {
					t.Fatal("crossed feedback", err)
				}
				if tc.name == "abandon while live" {
					if _, _, err := f.Prepare(buf[:], now); err != iox.ErrWouldBlock || f.BytesInFlight() == 0 {
						t.Fatal("abandonment declared the original lost", err)
					}
					return
				}
				_, next := numberedWriterPacket(t, f, keys, 1200, now)
				if len(next) != 1 || next[0].data != "abcd" || !next[0].fin {
					t.Fatal("lost original did not become due intact", next)
				}
			}
		})
	}
}

func TestStreamWriterSplitRetransmission(t *testing.T) {
	for _, order := range []string{"retry first", "original during retry", "abandon short retry"} {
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
			case "abandon short retry":
				p, err := attempt.Release(zqic.DatagramUnsent, 0)
				if err != nil || p.Abandon() != nil {
					t.Fatal("abandon", err)
				}
				last, fs = numberedWriterPacket(t, f, keys, 1200, at)
				if !slices.Equal(fs, []writerFrame{{id, 0, "abcd", false}}) {
					t.Fatal("unsent retry split the original", fs)
				}
				if err := f.Receive(1, appSingleACK(ack[:], last), at); err != nil {
					t.Fatal(err)
				}
				if n, err := w.Write([]byte("efgh")); n != 4 || err != nil {
					t.Fatal("reuse", n, err)
				}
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
	if !slices.Equal(fs, []writerFrame{{id, 3, "defghijk", true}}) {
		t.Fatal("wrapped bytes and FIN in one packet", fs)
	}
	if err := f.Receive(2, appSingleACK(in[:], final), at); err != nil || s.SendState != zqic.StreamSendDataRecvd {
		t.Fatal("settling both spans", err, s.SendState)
	}
}

func TestStreamWriterWrapAtCapacity(t *testing.T) {
	peer := appParams()
	peer.InitialMaxStreamsUni = 256
	cfg := appConfig(t, zqic.ServerRole, appParams(), peer, nil)
	cfg.StreamSendBufferSize = 4
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	keys := appConfig(t, zqic.ClientRole, peer, appParams(), nil).Keys
	at := time.Unix(2015, 0)
	st, w := openWriter(t, f)
	if n, err := w.Write([]byte("abc")); n != 3 || err != nil {
		t.Fatal(n, err)
	}
	numberedWriterPacket(t, f, keys, 1200, at)
	if err := f.Receive(0, handshakeACK(0, 0), at.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}

	// Leave one of the 256 recovery records free. A wrap must not
	// require another slot for the last three bytes or the FIN.
	for _, count := range []int{128, 127} {
		for range count {
			_, other := openWriter(t, f)
			if err := other.CloseWrite(); err != nil {
				t.Fatal(err)
			}
		}
		at = at.Add(5 * time.Millisecond)
		if _, frames := numberedWriterPacket(t, f, keys, 1200, at); len(frames) != count {
			t.Fatal("filling recovery records", len(frames))
		}
	}
	if n, err := w.Write([]byte("defg")); n != 4 || err != nil || w.CloseWrite() != nil {
		t.Fatal(n, err)
	}
	at = at.Add(5 * time.Millisecond)
	_, frames := numberedWriterPacket(t, f, keys, 1200, at)
	if !slices.Equal(frames, []writerFrame{{uint64(st.ID), 3, "defg", true}}) {
		t.Fatal("last recovery record", frames)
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

func TestStreamWriterACKAfterAbandonment(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sends int
		ack   uint8
	}{
		{"only copy", 1, 1},
		{"latest", 2, 5},
		{"oldest intervening", 258, 5}, // first, 256 intervening, latest
		{"first after wrap", 259, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil)
			cfg.StreamSendBufferSize = 4
			wakes := 0
			cfg.OnWritable = func(zqic.StreamWriter) { wakes++ }
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			st, w := openWriter(t, f)
			if n, err := w.Write([]byte("abcde")); n != 4 || err != iox.ErrWouldBlock {
				t.Fatal("fill writer", n, err)
			}
			now := time.Unix(2018, 0)
			var wire [1200]byte
			p, _ := appPrepare(t, f, wire[:], now)
			if err := p.Abandon(); err != nil { // packet zero never left the host
				t.Fatal(err)
			}
			// Each real copy is declared lost by acknowledging the next three packets.
			keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
			for i := range tc.sends {
				pn, frames := numberedWriterPacket(t, f, keys, len(wire), now)
				if pn != int64(1+4*i) || !slices.Equal(frames, []writerFrame{{uint64(st.ID), 0, "abcd", false}}) {
					t.Fatal("sent copy", pn, frames)
				}
				for range 3 {
					now = now.Add(100 * time.Microsecond) // allow pacing after the first RTT sample
					if err := f.QueueDatagram([]byte("x")); err != nil {
						t.Fatal(err)
					}
					p, data := appPrepare(t, f, wire[:], now)
					appSent(t, appPublish(t, p, now), len(data))
				}
				now = now.Add(time.Millisecond)
				n := zqic.EncodeAckFrame(wire[:], zqic.AckFrame{
					LargestAcked: pn + 3,
					Ranges:       []zqic.ResolvedRange{{Smallest: pn + 1, Largest: pn + 3}},
				})
				if err := f.Receive(int64(i), wire[:n], now); err != nil || f.BytesInFlight() != 0 {
					t.Fatal("loss", err, f.BytesInFlight())
				}
				now = now.Add(time.Millisecond)
			}
			// More skipped numbers than the entire history of intervening carriers.
			for range 257 {
				p, _ := appPrepare(t, f, wire[:], now)
				if err := p.Abandon(); err != nil {
					t.Fatal(err)
				}
			}
			p, _ = appPrepare(t, f, wire[:], now)
			for i := range 2 {
				if err := f.Receive(int64(tc.sends+i), handshakeACK(tc.ack, tc.ack), now); err != nil || wakes != 1 || p.Eligible() {
					t.Fatal("late ACK", tc.ack, err, wakes, p.Eligible())
				}
			}
			if err := p.Abandon(); err != nil {
				t.Fatal(err)
			}
			if n, err := w.Write([]byte("efgh")); n != 4 || err != nil {
				t.Fatal("reuse", n, err)
			}
			if _, got := numberedWriterPacket(t, f, keys, len(wire), now); !slices.Equal(got, []writerFrame{{uint64(st.ID), 4, "efgh", false}}) {
				t.Fatal("next packet", got)
			}
		})
	}
}

func TestStreamWriterLateACKBeforeSubmission(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reset bool
		zero  bool
	}{
		{"FIN prepared", false, false},
		{"FIN unsent", false, true},
		{"reset prepared", true, false},
		{"reset unsent", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := appFlight(t, zqic.ClientRole, appParams(), appParams(), nil)
			st, w := openWriter(t, f)
			want := zqic.StreamSendDataRecvd
			if tc.reset {
				want = zqic.StreamSendResetRecvd
				if err := w.ResetWrite(7); err != nil {
					t.Fatal(err)
				}
			} else if err := w.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			now := time.Unix(2018, 0)
			var wire [1200]byte
			// Declare packet zero lost, leaving only its FIN or reset due.
			for range 4 {
				if err := f.QueueDatagram([]byte("x")); err != nil {
					t.Fatal(err)
				}
				p, data := appPrepare(t, f, wire[:], now)
				appSent(t, appPublish(t, p, now), len(data))
			}
			now = now.Add(time.Millisecond)
			if err := f.Receive(0, handshakeACK(1, 3), now); err != nil || f.BytesInFlight() != 0 {
				t.Fatal("loss", err, f.BytesInFlight())
			}
			other, err := f.OpenUniStream()
			if err != nil || !f.SendStream(other.ID, 0, []byte("keep"), true) {
				t.Fatal("sibling", err)
			}
			keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
			p, data := appPrepare(t, f, wire[:], now)
			first, frames := stopFrames(t, keys, data, now)
			if len(frames) != 2 || frames[0].StreamID != uint64(st.ID) ||
				(tc.reset && frames[0].Type != zqic.FrameResetStream) ||
				(!tc.reset && (!frames[0].Type.IsStream() || !frames[0].Fin)) {
				t.Fatal("mixed retry", frames)
			}
			sealed := bytes.Clone(data)
			var a zqic.DatagramAttempt
			if tc.zero {
				a = appPublish(t, p, now)
			}
			if err := f.Receive(1, handshakeACK(0, 0), now); err != nil || st.SendState != want {
				t.Fatal("late ACK", err, st.SendState)
			}
			if tc.zero {
				p, err = a.Release(zqic.DatagramUnsent, 0)
				if err != nil {
					t.Fatal(err)
				}
			}
			if p.EligibleAt(now) || !bytes.Equal(data, sealed) || p.Abandon() != nil || f.BytesInFlight() != 0 {
				t.Fatal("obsolete stream transmission", f.BytesInFlight())
			}
			pn, got := numberedWriterPacket(t, f, keys, len(wire), now)
			if pn <= first || !slices.Equal(got, []writerFrame{{uint64(other.ID), 0, "keep", true}}) {
				t.Fatal("rebuilt sibling", first, pn, got)
			}
			if err := f.Receive(2, appSingleACK(wire[:], pn), now); err != nil || !other.IsTerminal() || f.BytesInFlight() != 0 {
				t.Fatal("sibling settlement", err, other.SendState, f.BytesInFlight())
			}
		})
	}
}

func TestStreamWriterResetBeforeSubmission(t *testing.T) {
	for _, who := range []string{"local", "peer"} {
		t.Run(who, func(t *testing.T) {
			f := appFlight(t, zqic.ClientRole, appParams(), appParams(), nil)
			now := time.Unix(2019, 0)
			keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
			if who == "peer" {
				other, err := f.OpenUniStream()
				if err != nil || !f.SendStream(other.ID, 0, []byte("earlier"), true) {
					t.Fatal("earlier stream", err)
				}
				if pn, _ := numberedWriterPacket(t, f, keys, 1200, now); pn != 0 {
					t.Fatal("first packet", pn)
				}
			}
			st, w := openWriter(t, f)
			if n, err := w.Write([]byte("abc")); n != 3 || err != nil {
				t.Fatal(n, err)
			}
			var wire [1200]byte
			p, data := appPrepare(t, f, wire[:], now)
			first, frames := stopFrames(t, keys, data, now)
			if len(frames) != 1 || !frames[0].Type.IsStream() || string(frames[0].Data) != "abc" {
				t.Fatal("prepared stream", frames)
			}
			if who == "peer" {
				// Retiring packet zero after the stop must not revive packet one.
				stop := []byte{byte(zqic.FrameStopSending), byte(st.ID), 7}
				if err := f.Receive(0, append(stop, handshakeACK(0, 0)...), now); err != nil || f.BytesInFlight() != 0 {
					t.Fatal(err, f.BytesInFlight())
				}
			} else if err := w.ResetWrite(7); err != nil {
				t.Fatal(err)
			}
			if p.Eligible() || p.Abandon() != nil {
				t.Fatal("reset left unsent STREAM eligible")
			}
			p, data = appPrepare(t, f, wire[:], now)
			pn, frames := stopFrames(t, keys, data, now)
			reset := false
			for _, fr := range frames {
				if fr.Type.IsStream() {
					t.Fatal("canceled bytes", fr)
				}
				if fr.Type == zqic.FrameResetStream {
					reset = fr.StreamID == uint64(st.ID) && fr.FinalSize == 3 && fr.ErrorCode == 7
				}
			}
			if pn <= first || !reset {
				t.Fatal("replacement reset", first, pn, frames)
			}
			appSent(t, appPublish(t, p, now), len(data))
		})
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

// Compare the protected packet with a full pass in admission order. Each
// writer has either one byte and FIN or just FIN. A four-byte remainder
// can admit a later FIN even if an earlier byte did not fit.
func TestStreamWriterCreditPass(t *testing.T) {
	now := time.Unix(2025, 0)
	for mask := range 16 {
		for credit := range 4 {
			for _, budget := range []int{4, 9, 14, 20} {
				peer := appParams()
				peer.InitialMaxData = uint64(credit)
				f := appFlight(t, zqic.ClientRole, appParams(), peer, nil)
				left, room := credit, budget
				report := credit == 0 && mask != 0
				if report {
					room -= 2 // DATA_BLOCKED at zero precedes independent FINs
				}
				var want []writerFrame
				for i := range 4 {
					st, w := openWriter(t, f)
					var data string
					if mask&(1<<i) != 0 {
						data = "x"
						if _, err := w.Write([]byte(data)); err != nil {
							t.Fatal(err)
						}
					}
					if err := w.CloseWrite(); err != nil {
						t.Fatal(err)
					}
					if size := 4 + len(data); size <= room && len(data) <= left {
						want = append(want, writerFrame{uint64(st.ID), 0, data, true})
						room -= size
						left -= len(data)
					}
				}
				const headerAndTag = 1 + 4 + 16
				limit := headerAndTag + budget
				if len(want) == 0 && !report {
					var wire [1200]byte
					if _, _, err := f.Prepare(wire[:limit], now); err != iox.ErrWouldBlock {
						t.Fatalf("mask=%04b credit=%d budget=%d: %v", mask, credit, budget, err)
					}
					continue
				}
				keys := appConfig(t, zqic.ServerRole, peer, appParams(), nil).Keys
				if _, got := numberedWriterPacket(t, f, keys, limit, now); !slices.Equal(got, want) {
					t.Fatalf("mask=%04b credit=%d budget=%d: got %v, want %v", mask, credit, budget, got, want)
				}
			}
		}
	}
}

func TestStreamWriterCreditRefresh(t *testing.T) {
	peer := appParams()
	peer.InitialMaxData, peer.InitialMaxStreamDataUni = 0, 0
	f := appFlight(t, zqic.ClientRole, appParams(), peer, nil)
	keys := appConfig(t, zqic.ServerRole, peer, appParams(), nil).Keys
	now := time.Unix(2026, 0)
	a, wa := openWriter(t, f)
	b, wb := openWriter(t, f)
	_, canceled := openWriter(t, f)
	d, wd := openWriter(t, f)
	if _, err := wa.Write([]byte("ab")); err != nil || wa.CloseWrite() != nil {
		t.Fatal(err)
	}
	if _, err := wb.Write([]byte("c")); err != nil {
		t.Fatal(err)
	}
	if canceled.CloseWrite() != nil || wd.CloseWrite() != nil || canceled.ResetWrite(2) != nil {
		t.Fatal("cancel queued FIN")
	}
	check := func(want ...writerFrame) {
		t.Helper()
		if _, got := numberedWriterPacket(t, f, keys, 1200, now); !slices.Equal(got, want) {
			t.Fatal("stream frames", got, "want", want)
		}
	}
	check(writerFrame{uint64(d.ID), 0, "", true})

	var buf [128]byte
	in := zqic.NewPacketBuilder(buf[:], len(buf))
	in.WriteMaxStreamData(uint64(b.ID), 1)
	in.WriteMaxStreamData(uint64(a.ID), 1)
	in.WriteMaxStreamData(uint64(b.ID), 2) // keep its place
	in.WriteMaxStreamData(uint64(canceled.ID()), 1)
	in.WriteMaxData(2)
	if err := f.Receive(0, in.Bytes(), now); err != nil {
		t.Fatal(err)
	}
	check(writerFrame{uint64(b.ID), 0, "c", false}, writerFrame{uint64(a.ID), 0, "a", false})
	if err := wb.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	check(writerFrame{uint64(b.ID), 1, "", true}) // no connection credit
	in.Reset()
	in.WriteMaxData(3)
	in.WriteMaxStreamData(uint64(a.ID), 1) // stale
	in.WriteMaxStreamData(uint64(a.ID), 2)
	if err := f.Receive(1, in.Bytes(), now); err != nil {
		t.Fatal(err)
	}
	check(writerFrame{uint64(a.ID), 1, "b", true})
}

func TestStreamWriterProbeAllocations(t *testing.T) {
	peer := appParams()
	peer.InitialMaxStreamDataUni = 1024
	cfg := appConfig(t, zqic.ServerRole, appParams(), peer, nil)
	cfg.StreamSendBufferSize = 4
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, w := openWriter(t, f)
	var wire [1200]byte
	var ack [16]byte
	at := time.Unix(2024, 0)
	send := func(limit int) int {
		p, packet := appPrepare(t, f, wire[:limit], at)
		appSent(t, appPublish(t, p, at), len(packet))
		return len(packet)
	}
	send(len(wire)) // HANDSHAKE_DONE
	if err := f.Receive(0, appSingleACK(ack[:], 0), at.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	var seq int64
	allocs := testing.AllocsPerRun(100, func() {
		at = at.Add(time.Second)
		if n, err := w.Write([]byte("abcd")); n != 4 || err != nil {
			t.Fatal(n, err)
		}
		size := send(len(wire))
		due, ok := f.NextDeadline(at)
		if !ok {
			t.Fatal("missing probe deadline")
		}
		at = due
		if send(size-2) != size-2 {
			t.Fatal("expected a short copy")
		}
		at, ok = f.NextDeadline(at)
		if !ok || send(size) != size {
			t.Fatal("expected a full copy")
		}
		seq++
		if err := f.Receive(seq, appSingleACK(ack[:], 3*seq), at.Add(time.Millisecond)); err != nil || w.Writable() != nil {
			t.Fatal("probe ACK", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("write, probe and ACK: %g allocations", allocs)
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

func TestStreamWriterSharedProbeACK(t *testing.T) {
	// Four packets carry the same heads. Only the first probe is acknowledged.
	// Recording each intervening packet once per writer would need 320 slots.
	const writers = 160
	peer := appParams()
	peer.InitialMaxStreamsUni = writers
	cfg := appConfig(t, zqic.ServerRole, appParams(), peer, nil)
	cfg.StreamSendBufferSize = 1
	wakes := 0
	cfg.OnWritable = func(zqic.StreamWriter) { wakes++ }
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	keys := appConfig(t, zqic.ClientRole, peer, appParams(), nil).Keys
	now := time.Unix(2026, 0)
	numberedWriterPacket(t, f, keys, 1200, now) // HANDSHAKE_DONE
	if err := f.Receive(0, handshakeACK(0, 0), now.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	var waiting [writers]zqic.StreamWriter
	for i := range waiting {
		_, w := openWriter(t, f)
		waiting[i] = w
		if n, err := w.Write([]byte("xy")); n != 1 || err != iox.ErrWouldBlock {
			t.Fatal(i, n, err)
		}
	}
	now = now.Add(time.Second)
	var later int
	for want := int64(1); want <= 4; want++ {
		if want > 1 {
			due, ok := f.NextDeadline(now)
			if !ok || !due.After(now) {
				t.Fatal("probe deadline", due, ok)
			}
			now = due
		}
		before := f.BytesInFlight()
		pn, frames := numberedWriterPacket(t, f, keys, 1200, now)
		if want > 2 {
			later += f.BytesInFlight() - before
		}
		if pn != want || len(frames) != writers {
			t.Fatal("packet", pn, len(frames))
		}
		for i, frame := range frames {
			if frame != (writerFrame{id: uint64(waiting[i].ID()), data: "x"}) {
				t.Fatal(pn, i, frame)
			}
		}
	}
	if wakes != 0 {
		t.Fatal("probe returned storage", wakes)
	}
	for pn := range int64(2) {
		if err := f.Receive(pn+1, handshakeACK(2, 2), now); err != nil {
			t.Fatal(err)
		}
		if wakes != writers {
			t.Fatalf("ACK of packet 2 woke %d of %d writers", wakes, writers)
		}
	}
	if later == 0 || f.BytesInFlight() < later {
		t.Fatal("lost the charges for later probes", f.BytesInFlight(), later)
	}
	if err := f.Receive(3, handshakeACK(1, 4), now); err != nil || f.BytesInFlight() != 0 || wakes != writers {
		t.Fatal("remaining packets", err, f.BytesInFlight(), wakes)
	}
	for i, w := range waiting {
		if n, err := w.Write([]byte("y")); n != 1 || err != nil {
			t.Fatal(i, n, err)
		}
	}
}
