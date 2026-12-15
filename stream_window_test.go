// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func setWindow(t *testing.T, f *zqic.ApplicationFlight, kind zqic.StreamType, width uint64) {
	t.Helper()
	if err := f.SetPeerStreamWindow(kind, width); err != nil {
		t.Fatal(kind, width, err)
	}
}

// A zero expectation means the frame must be absent.
func checkStreamCounts(t *testing.T, keys *zqic.ApplicationKeys, wire []byte, now time.Time, bidi, uni uint64) {
	t.Helper()
	_, frames := stopFrames(t, keys, wire, now)
	want := [2]uint64{bidi, uni}
	for _, fr := range frames {
		switch fr.Type {
		case zqic.FrameMaxStreamsBidi, zqic.FrameMaxStreamsUni:
			i := fr.Type - zqic.FrameMaxStreamsBidi
			if want[i] == 0 || fr.StreamID != want[i] {
				t.Fatalf("MAX_STREAMS type %x count %d, want %d", fr.Type, fr.StreamID, want[i])
			}
			want[i] = 0
		}
	}
	if want != [2]uint64{} {
		t.Fatal("missing MAX_STREAMS", want)
	}
}

func TestPeerStreamWindow(t *testing.T) {
	local := appParams()
	local.InitialMaxStreamsBidi, local.InitialMaxStreamsUni = 0, 0
	f := appFlight(t, zqic.ClientRole, local, appParams(), nil)
	keys := appConfig(t, zqic.ServerRole, appParams(), local, nil).Keys
	now := time.Unix(50, 0)
	var buf [1200]byte
	setWindow(t, f, zqic.StreamUni, 0)
	if err := f.SetPeerStreamWindow(zqic.StreamBidi, zqic.MaxStreamsLimit+1); err != zqic.ErrStreamLimit {
		t.Fatal(err)
	}
	if err := f.SetPeerStreamWindow(2, 0); err != zqic.ErrInvalidTransition {
		t.Fatal(err)
	}
	// Only the other direction still accepts a request for a batch.
	if err := f.Receive(0, []byte{0x16, 0, 0x17, 0}, now); err != nil {
		t.Fatal(err)
	}
	p, wire := appPrepare(t, f, buf[:], now)
	checkStreamCounts(t, keys, wire, now, 16, 0)
	setWindow(t, f, zqic.StreamBidi, 1)
	if p.Eligible() || p.Abandon() != nil {
		t.Fatal("unpublished batch remained eligible")
	}
	setWindow(t, f, zqic.StreamUni, 2)
	p, wire = appPrepare(t, f, buf[:], now)
	checkStreamCounts(t, keys, wire, now, 1, 2)
	a := appPublish(t, p, now)
	setWindow(t, f, zqic.StreamBidi, 3)
	setWindow(t, f, zqic.StreamUni, 0)
	retry, err := a.Release(zqic.DatagramUnsent, 0)
	if err != nil || retry.Eligible() || retry.Abandon() != nil {
		t.Fatal("reused a withdrawn grant", err)
	}
	p, wire = appPrepare(t, f, buf[:], now)
	checkStreamCounts(t, keys, wire, now, 3, 0)
	setWindow(t, f, zqic.StreamBidi, 4)
	if !p.Eligible() {
		t.Fatal("larger window invalidated a smaller grant")
	}
	appSent(t, appPublish(t, p, now), len(wire))
	p, wire = appPrepare(t, f, buf[:], now)
	checkStreamCounts(t, keys, wire, now, 4, 0)
	appSent(t, appPublish(t, p, now), len(wire))
	if err := f.Close(0, nil, now); err != nil {
		t.Fatal(err)
	}
	if err := f.SetPeerStreamWindow(zqic.StreamBidi, 1); err != zqic.ErrInvalidTransition {
		t.Fatal(err)
	}
}

func TestPeerStreamWindowCrossedSend(t *testing.T) {
	for _, sent := range []bool{false, true} {
		local := appParams()
		local.InitialMaxStreamsUni = 0
		var h testHandler
		f := appFlight(t, zqic.ClientRole, local, appParams(), &h)
		keys := appConfig(t, zqic.ServerRole, appParams(), local, nil).Keys
		now := time.Unix(51, 0)
		var buf [1200]byte
		setWindow(t, f, zqic.StreamUni, 2)
		p, wire := appPrepare(t, f, buf[:], now)
		checkStreamCounts(t, keys, wire, now, 0, 2)
		a := appPublish(t, p, now)
		setWindow(t, f, zqic.StreamUni, 1)
		// A report cannot increase this window. Only the STREAM needs the host result.
		body := append([]byte{0x17, 0, byte(zqic.FrameDatagramLen), 1, 'a'}, appStream(7, 0, "x", true)...)
		if err := f.Receive(0, body, now); err != nil || len(h.streamData) != 0 || string(h.datagramData) != "a" {
			t.Fatal("delivery before settlement", h.streamData, h.datagramData, err)
		}
		if !sent {
			_, err := a.Release(zqic.DatagramUnsent, 0)
			if !errors.Is(err, zqic.TransportCloseError{Code: zqic.StreamLimitError}) || len(h.streamData) != 0 {
				t.Fatal("unissued credit", err)
			}
			continue
		}
		appSent(t, a, len(wire))
		if string(h.streamData) != "x" {
			t.Fatal("missing input", h.streamData)
		}
		// The implicit first stream still holds the one remaining slot.
		if err := f.Receive(1, []byte{0x17, 2}, now); err != nil {
			t.Fatal(err)
		}
		p, wire = appPrepare(t, f, buf[:], now)
		checkStreamCounts(t, keys, wire, now, 0, 0)
		appSent(t, appPublish(t, p, now), len(wire))
		for i, id := range []uint64{7, 3} {
			if err := f.Receive(int64(i+2), appStream(id, 0, "x", true), now); err != nil {
				t.Fatal(err)
			}
		}
		p, wire = appPrepare(t, f, buf[:], now)
		checkStreamCounts(t, keys, wire, now, 0, 3)
		appSent(t, appPublish(t, p, now), len(wire))
	}
}

func TestPeerStreamWindowAfterRetirement(t *testing.T) {
	local := appParams()
	local.InitialMaxStreamsUni = 1
	f := appFlight(t, zqic.ServerRole, local, appParams(), nil)
	keys := appConfig(t, zqic.ClientRole, appParams(), local, nil).Keys
	now := time.Unix(52, 0)
	var buf [1200]byte
	if err := f.Receive(0, appStream(2, 0, "", true), now); err != nil {
		t.Fatal(err)
	}
	p, wire := appPrepare(t, f, buf[:], now)
	checkStreamCounts(t, keys, wire, now, 0, 2)
	appSent(t, appPublish(t, p, now), len(wire))
	setWindow(t, f, zqic.StreamUni, 2)
	p, wire = appPrepare(t, f, buf[:], now)
	checkStreamCounts(t, keys, wire, now, 0, 3)
	a := appPublish(t, p, now)
	setWindow(t, f, zqic.StreamUni, zqic.MaxStreamsLimit)
	appSent(t, a, len(wire))
	p, wire = appPrepare(t, f, buf[:], now)
	checkStreamCounts(t, keys, wire, now, 0, zqic.MaxStreamsLimit)
	appSent(t, appPublish(t, p, now), len(wire))
}

func TestPeerStreamWindowLoss(t *testing.T) {
	local := appParams()
	local.InitialMaxStreamsBidi = 0
	f := appFlight(t, zqic.ClientRole, local, appParams(), nil)
	keys := appConfig(t, zqic.ServerRole, appParams(), local, nil).Keys
	now := time.Unix(53, 0)
	var buf [1200]byte
	setWindow(t, f, zqic.StreamBidi, 1)
	p, wire := appPrepare(t, f, buf[:], now)
	checkStreamCounts(t, keys, wire, now, 1, 0)
	appSent(t, appPublish(t, p, now), len(wire))
	for range 3 {
		if err := f.QueueDatagram(nil); err != nil {
			t.Fatal(err)
		}
		p, wire = appPrepare(t, f, buf[:], now)
		appSent(t, appPublish(t, p, now), len(wire))
	}
	setWindow(t, f, zqic.StreamBidi, 2)
	p, wire = appPrepare(t, f, buf[:], now)
	checkStreamCounts(t, keys, wire, now, 2, 0)
	if err := f.Receive(0, appSingleACK(nil, 3), now); err != nil {
		t.Fatal(err)
	}
	setWindow(t, f, zqic.StreamBidi, 0)
	if p.Eligible() || p.Abandon() != nil {
		t.Fatal("superseded increase")
	}
	p, wire = appPrepare(t, f, buf[:], now)
	checkStreamCounts(t, keys, wire, now, 1, 0)
	appSent(t, appPublish(t, p, now), len(wire))
	setWindow(t, f, zqic.StreamBidi, 1)
	if _, _, err := f.Prepare(buf[:], now); !iox.IsWouldBlock(err) {
		t.Fatal("repeated the repaired grant", err)
	}
}

func TestPeerStreamWindowAllocs(t *testing.T) {
	f := appFlight(t, zqic.ClientRole, appParams(), appParams(), nil)
	if n := testing.AllocsPerRun(100, func() {
		if f.SetPeerStreamWindow(zqic.StreamUni, 5) != nil || f.SetPeerStreamWindow(zqic.StreamUni, 0) != nil {
			t.Fatal("resize")
		}
	}); n != 0 {
		t.Fatal(n)
	}
}

func TestImplicitReceiveWindow(t *testing.T) {
	local := appParams()
	local.InitialMaxStreamDataUni = 0
	now := time.Unix(54, 0)
	h := new(streamReadHandler)
	cfg := appConfig(t, zqic.ClientRole, local, appParams(), h)
	var ready zqic.StreamReader
	cfg.OnReadable = func(r zqic.StreamReader) { ready = r }
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// The server names its third unidirectional stream first.
	if err := f.Receive(0, appStream(11, 0, "", false), now); err != nil {
		t.Fatal(err)
	}
	if err := f.RaiseStreamReceiveWindow(15, 1); err != zqic.ErrInvalidTransition {
		t.Fatal("granted an unopened stream", err)
	}
	if err := f.RaiseStreamReceiveWindow(3, 129); err != zqic.ErrOutOfWindow {
		t.Fatal("oversize implicit grant", err)
	}
	if err := f.RaiseStreamReceiveWindow(3, 0); err != nil {
		t.Fatal("unchanged implicit window", err)
	}
	if err := f.RaiseStreamReceiveWindow(3, 1); err != nil {
		t.Fatal("implicit grant", err)
	}
	r, err := f.StreamReader(7)
	if err != nil || r.ID() != 7 {
		t.Fatal("implicit reader", err)
	}
	if err := f.StopRead(7, 9); err != nil || !slices.Equal(h.introduced, []zqic.StreamID{11}) {
		t.Fatal("early introduction", h.introduced, err)
	}
	var buf [1200]byte
	p, wire := appPrepare(t, f, buf[:], now)
	keys := appConfig(t, zqic.ServerRole, appParams(), local, nil).Keys
	_, frames := stopFrames(t, keys, wire, now)
	var grant, stop bool
	for _, fr := range frames {
		switch fr.Type {
		case zqic.FrameMaxStreamData:
			grant = fr.StreamID == 3 && fr.Length == 1
		case zqic.FrameStopSending:
			stop = fr.StreamID == 7 && fr.ErrorCode == 9
		}
	}
	if !grant || !stop {
		t.Fatal("missing stream control", frames)
	}
	a := appPublish(t, p, now)
	if err := f.Receive(1, appStream(3, 0, "x", true), now); err != nil || ready != (zqic.StreamReader{}) {
		t.Fatal("early input", err)
	}
	appSent(t, a, len(wire))
	if !slices.Equal(h.introduced, []zqic.StreamID{11, 3}) || ready.ID() != 3 || ready.Consume(1) != nil {
		t.Fatal("delayed introduction", h.introduced, ready.ID())
	}
	p, wire = appPrepare(t, f, buf[:], now)
	checkStreamCounts(t, keys, wire, now, 0, 5)
	appSent(t, appPublish(t, p, now), len(wire))
	if _, err := f.StreamReader(3); err != zqic.ErrInvalidTransition {
		t.Fatal("revived retired reader", err)
	}
	if err := f.RaiseStreamReceiveWindow(3, 2); err != zqic.ErrInvalidTransition {
		t.Fatal("revived retired credit", err)
	}
	if err := f.Receive(2, appStream(7, 0, "", true), now); err != nil || !slices.Equal(h.introduced, []zqic.StreamID{11, 3, 7}) || ready.ID() != 3 {
		t.Fatal("empty FIN on stopped stream", h.introduced, ready.ID(), err)
	}
	p, wire = appPrepare(t, f, buf[:], now)
	checkStreamCounts(t, keys, wire, now, 0, 6)
	appSent(t, appPublish(t, p, now), len(wire))
}

func TestImplicitStreamWriter(t *testing.T) {
	h := new(streamReadHandler)
	f := appFlight(t, zqic.ServerRole, appParams(), appParams(), h)
	now := time.Unix(55, 0)
	if err := f.Receive(0, appStream(4, 0, "b", false), now); err != nil {
		t.Fatal(err)
	}
	if !f.SendStream(5, 0, []byte("y"), true) {
		t.Fatal("opening a higher local stream")
	}
	for _, id := range []zqic.StreamID{0, 1} {
		w, err := f.StreamWriter(id)
		if err != nil || w.ID() != id {
			t.Fatal("implicit writer", id, err)
		}
		if n, err := w.Write([]byte("a")); n != 1 || err != nil {
			t.Fatal(n, err)
		}
	}
	if next, err := f.OpenStream(); err != nil || next.ID != 9 {
		t.Fatal("incorrect next stream", next, err)
	}
	if !slices.Equal(h.introduced, []zqic.StreamID{4}) {
		t.Fatal("premature introduction", h.introduced)
	}
	if err := f.Receive(1, appStream(0, 0, "a", true), now); err != nil || !slices.Equal(h.introduced, []zqic.StreamID{4, 0}) {
		t.Fatal("first peer frame", h.introduced, err)
	}
	var buf [1200]byte
	p, wire := appPrepare(t, f, buf[:], now)
	keys := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil).Keys
	_, frames := stopFrames(t, keys, wire, now)
	var payload [2]string
	for _, fr := range frames {
		if fr.Type.IsStream() && fr.StreamID < 2 {
			payload[fr.StreamID] += string(fr.Data)
		}
	}
	if payload != [2]string{"a", "a"} {
		t.Fatal("implicit stream payloads", payload)
	}
	appSent(t, appPublish(t, p, now), len(wire))
}

func TestImplicitStopRead(t *testing.T) {
	local := appParams()
	local.InitialMaxStreamsUni = zqic.MaxStreamsLimit
	f := appFlight(t, zqic.ClientRole, local, appParams(), nil)
	now := time.Unix(56, 0)
	// Opening the last ID must leave all intervening streams sparse.
	if err := f.Receive(0, appStream(zqic.MaxVarint, 0, "", false), now); err != nil {
		t.Fatal(err)
	}
	if err := f.StopRead(3, zqic.MaxVarint+1); err != zqic.ErrVarintTooLarge {
		t.Fatal(err)
	}
	if err := f.StopRead(3, 7); err != nil {
		t.Fatal(err)
	}
	var buf [1200]byte
	p, wire := appPrepare(t, f, buf[:], now)
	keys := appConfig(t, zqic.ServerRole, appParams(), local, nil).Keys
	_, frames := stopFrames(t, keys, wire, now)
	if !slices.ContainsFunc(frames, func(fr zqic.Frame) bool {
		return fr.Type == zqic.FrameStopSending && fr.StreamID == 3 && fr.ErrorCode == 7
	}) {
		t.Fatal("missing STOP_SENDING", frames)
	}
	appSent(t, appPublish(t, p, now), len(wire))
}

func TestImplicitStopReadIntroduction(t *testing.T) {
	now := time.Unix(57, 0)
	h := new(streamReadHandler)
	f := appFlight(t, zqic.ServerRole, appParams(), appParams(), h)
	if err := f.Receive(0, appStream(4, 0, "", false), now); err != nil {
		t.Fatal(err)
	}
	if err := f.StopRead(0, 7); err != nil || !slices.Equal(h.introduced, []zqic.StreamID{4}) {
		t.Fatal("local stop introduced the stream", h.introduced, err)
	}
	for i, data := range [][]byte{appStream(0, 1, "b", true), appStream(0, 0, "a", false), appStream(0, 0, "ab", true)} {
		if err := f.Receive(int64(i+1), data, now); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(h.introduced, []zqic.StreamID{4, 0}) || len(h.streamData) != 0 || h.streamFin {
			t.Fatalf("frame %d: introductions %v, data %q, FIN %t", i, h.introduced, h.streamData, h.streamFin)
		}
	}
	if !f.SendStream(0, 0, []byte("reply"), true) {
		t.Fatal("stopping the read closed the reply direction")
	}
}

func TestImplicitStopReadCoverage(t *testing.T) {
	t.Run("direct", func(t *testing.T) { checkImplicitStopReadCoverage(t, false) })
	t.Run("reader", func(t *testing.T) { checkImplicitStopReadCoverage(t, true) })
}

func checkImplicitStopReadCoverage(t *testing.T, throughReader bool) {
	t.Helper()
	local := appParams()
	local.InitialMaxData, local.InitialMaxStreamDataUni, local.InitialMaxStreamsUni = 67, 67, 2
	h := new(streamReadHandler)
	cfg := appConfig(t, zqic.ClientRole, local, appParams(), h)
	if throughReader {
		cfg.OnReadable = func(zqic.StreamReader) { t.Fatal("stopped reader woke") }
	}
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(58, 0)
	if err := f.Receive(0, appStream(7, 0, "", false), now); err != nil {
		t.Fatal(err)
	}
	if throughReader {
		r, err := f.StreamReader(3)
		if err != nil || r.StopRead(7) != nil {
			t.Fatal("stopping reader", err)
		}
	} else if err := f.StopRead(3, 7); err != nil {
		t.Fatal(err)
	}
	var pn int64
	one := func(off int, fin bool) {
		t.Helper()
		pn++
		if err := f.Receive(pn, appStream(3, uint64(off), "x", fin), now); err != nil {
			t.Fatal(off, err)
		}
	}
	// Cross a bitmap word, then repair every gap except the first byte.
	for i := 1; i < 67; i += 2 {
		one(i, false)
	}
	one(66, true)
	for i := 64; i > 0; i -= 2 {
		one(i, false)
		one(i, false)
	}
	var buf [1200]byte
	p, wire := appPrepare(t, f, buf[:], now)
	keys := appConfig(t, zqic.ServerRole, appParams(), local, nil).Keys
	_, frames := stopFrames(t, keys, wire, now)
	var stop, credit bool
	for _, fr := range frames {
		switch fr.Type {
		case zqic.FrameStopSending:
			stop = fr.StreamID == 3 && fr.ErrorCode == 7
		case zqic.FrameMaxData:
			credit = fr.Length == 134
		case zqic.FrameMaxStreamsUni:
			t.Fatal("returned a stream slot with a gap at zero")
		}
	}
	if !stop || !credit {
		t.Fatal("missing stop or connection credit", frames)
	}
	appSent(t, appPublish(t, p, now), len(wire))
	one(0, false)
	one(0, false)
	p, wire = appPrepare(t, f, buf[:], now)
	checkStreamCounts(t, keys, wire, now, 0, 3)
	appSent(t, appPublish(t, p, now), len(wire))
	if !slices.Equal(h.introduced, []zqic.StreamID{7, 3}) || len(h.streamData) != 0 || h.streamFin {
		t.Fatal("stopped delivery", h.introduced, h.streamData, h.streamFin)
	}
}

func TestImplicitStopReadClose(t *testing.T) {
	h := new(closingStreamHandler)
	f := appFlight(t, zqic.ClientRole, appParams(), appParams(), h)
	now := time.Unix(59, 0)
	if err := f.Receive(0, appStream(5, 0, "", false), now); err != nil {
		t.Fatal(err)
	}
	if err := f.StopRead(1, 7); err != nil {
		t.Fatal(err)
	}
	h.onOpen = func() {
		if err := f.Close(23, nil, now); err != nil {
			t.Fatal(err)
		}
	}
	payload := append(appStream(1, 0, "x", true), byte(zqic.FrameDatagramLen), 1, 'x')
	if err := f.Receive(1, payload, now); err != nil || f.State() != zqic.ConnClosing || h.closeCalls != 1 || h.closeCode != 23 || len(h.datagramData) != 0 {
		t.Fatal("close during introduction", err, f.State(), h.closeCalls, h.closeCode, h.datagramData)
	}
}

func TestPeerStreamReplyAtIntroduction(t *testing.T) {
	now := time.Unix(60, 0)
	for _, tc := range []struct {
		name       string
		role, peer zqic.Role
		id, reply  zqic.StreamID
		control    zqic.FrameType
	}{
		{"client/grant", zqic.ClientRole, zqic.ServerRole, 1, 1, zqic.FrameMaxStreamData},
		{"server/grant", zqic.ServerRole, zqic.ClientRole, 0, 0, zqic.FrameMaxStreamData},
		{"client/stop", zqic.ClientRole, zqic.ServerRole, 1, 0, zqic.FrameStopSending},
		{"server/stop", zqic.ServerRole, zqic.ClientRole, 0, 1, zqic.FrameStopSending},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := appParams()
			peer.InitialMaxData = 1
			value, wantStops := byte(7), 1
			if tc.control == zqic.FrameMaxStreamData {
				peer.InitialMaxStreamDataBL = 0
				value, wantStops = 1, 0
			}
			h := new(testHandler)
			f := appFlight(t, tc.role, appParams(), peer, h)
			calls := 0
			h.onStream = func(id zqic.StreamID) {
				calls++
				if id != tc.id || h.stopSendingSeen != 0 {
					t.Fatal("callback order", id, h.stopSendingSeen)
				}
				if sent := f.SendStream(id, 0, []byte("x"), true); sent != (id == tc.reply) {
					t.Error("reply admitted", sent)
				}
			}
			control := []byte{byte(tc.control), byte(tc.id), value}
			if err := f.Receive(0, append(control, control...), now); err != nil || calls != 1 || h.stopSendingSeen != wantStops {
				t.Fatal("introduction", calls, h.stopSendingSeen, err)
			}
			// A stopped reply must leave the only connection byte for a sibling.
			if tc.id != tc.reply && !f.SendStream(tc.reply, 0, []byte("x"), true) {
				t.Error("stopped stream spent the sibling's byte")
			}
			var buf [1200]byte
			p, wire := appPrepare(t, f, buf[:], now)
			keys := appConfig(t, tc.peer, peer, appParams(), nil).Keys
			_, frames := stopFrames(t, keys, wire, now)
			var resets, replies int
			for _, fr := range frames {
				switch {
				case fr.Type == zqic.FrameResetStream:
					if fr.StreamID != uint64(tc.id) || fr.ErrorCode != 7 || fr.FinalSize != 0 {
						t.Fatal("reset", fr.StreamID, fr.ErrorCode, fr.FinalSize)
					}
					resets++
				case fr.Type.IsStream():
					if fr.StreamID != uint64(tc.reply) || string(fr.Data) != "x" || !fr.Fin {
						t.Fatal("reply", fr.StreamID, fr.Data, fr.Fin)
					}
					replies++
				}
			}
			if resets != wantStops || replies != 1 {
				t.Fatal("resets and replies", resets, replies)
			}
			appSent(t, appPublish(t, p, now), len(wire))
		})
	}
}
