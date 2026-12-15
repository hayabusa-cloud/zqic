// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func stopFlight(t *testing.T, role zqic.Role, local zqic.TransportParams, wakes func(zqic.StreamReader)) (*zqic.ApplicationFlight, *zqic.Stream, zqic.StreamReader) {
	t.Helper()
	cfg := appConfig(t, role, local, appParams(), nil)
	cfg.OnReadable = wakes
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	st, err := f.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	r, err := f.StreamReader(st.ID)
	if err != nil {
		t.Fatal(err)
	}
	return f, st, r
}

func stopFrames(t *testing.T, keys *zqic.ApplicationKeys, data []byte, now time.Time) (int64, []zqic.Frame) {
	t.Helper()
	var plain [1200]byte
	body, pn, err := keys.OpenTo(plain[:], data, 1, now, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var frames []zqic.Frame
	for len(body) > 0 {
		fr, n, err := zqic.ParseFrame(body)
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, fr)
		body = body[n:]
	}
	return pn, frames
}

func TestStopReadCreditAndLateFIN(t *testing.T) {
	for _, pair := range []struct {
		name       string
		role, peer zqic.Role
	}{{"client", zqic.ClientRole, zqic.ServerRole}, {"server", zqic.ServerRole, zqic.ClientRole}} {
		t.Run(pair.name, func(t *testing.T) {
			local := appParams()
			local.InitialMaxData = 8
			local.InitialMaxStreamDataBL = 8
			var wakes []zqic.StreamID
			f, st, r := stopFlight(t, pair.role, local, func(r zqic.StreamReader) { wakes = append(wakes, r.ID()) })
			id := uint64(st.ID)
			now := time.Unix(3000, 0)
			receive := func(pn int64, data []byte) {
				t.Helper()
				if err := f.Receive(pn, data, now); err != nil {
					t.Fatal(err)
				}
			}
			receive(0, appStream(id, 4, "efgh", false))
			receive(1, appStream(id, 0, "ab", false))
			if err := r.Consume(1); err != nil || st.RecvCredit != 8 {
				t.Fatal(err, st.RecvCredit)
			}
			alias := r
			if r.StopRead(zqic.MaxVarint+1) != zqic.ErrVarintTooLarge || alias.StopRead(77) != nil || r.StopRead(77) != nil || r.StopRead(1) != io.ErrClosedPipe {
				t.Fatal("stop code ownership")
			}
			if _, _, err := r.Peek(); err != io.ErrClosedPipe || r.Consume(0) != io.ErrClosedPipe {
				t.Fatal("stopped reader", err)
			}
			if a, b := st.RecvRing.PeekVec(); len(a)+len(b) != 0 || st.RecvRing.Available() != 0 || st.RecvRing.Peek() != nil {
				t.Fatal("discarded payload visible through the ring")
			}
			if _, err := st.RecvRing.NextMessage(); err != iox.ErrWouldBlock {
				t.Fatal("framed read after stop", err)
			}
			next, err := f.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			var wire [1200]byte
			p, data := appPrepare(t, f, wire[:], now)
			keys := appConfig(t, pair.peer, appParams(), appParams(), nil).Keys
			_, frames := stopFrames(t, keys, data, now)
			var stop, grant bool
			for _, fr := range frames {
				switch fr.Type {
				case zqic.FrameStopSending:
					stop = fr.StreamID == id && fr.ErrorCode == 77
				case zqic.FrameMaxData:
					grant = fr.Length == 16
				case zqic.FrameMaxStreamData:
					t.Fatal("new grant on stopped stream", fr)
				}
			}
			if !stop || !grant {
				t.Fatal("stop and eight released bytes", frames)
			}
			a := appPublish(t, p, now)
			receive(2, appStream(uint64(next.ID), 0, "12345678", true))
			if next.RecvCredit != 0 {
				t.Fatal("peer used a provisional connection grant")
			}
			appSent(t, a, len(data))
			if next.RecvCredit != 8 || len(wakes) != 2 || wakes[0] != st.ID || wakes[1] != next.ID {
				t.Fatal("sibling after grant publication", next.RecvCredit, wakes)
			}
			receive(3, appStream(id, 8, "", true))
			if st.RecvState != zqic.StreamRecvSizeKnown {
				t.Fatal("FIN settled an unfilled gap", st.RecvState)
			}
			receive(4, appStream(id, 1, "bcde", false))
			receive(5, appStream(id, 1, "bcde", false))
			if st.RecvState != zqic.StreamRecvDataRead || len(wakes) != 2 || !f.SendStream(st.ID, 0, []byte("reply"), true) {
				t.Fatal("gap completion or reverse write", st.RecvState, wakes)
			}
			p, data = appPrepare(t, f, wire[:], now)
			_, frames = stopFrames(t, keys, data, now)
			reply := false
			for _, fr := range frames {
				if fr.Type == zqic.FrameStopSending || fr.Type == zqic.FrameMaxData && fr.Length > 16 {
					t.Fatal("obsolete stop or duplicated release", fr)
				}
				if fr.Type.IsStream() && fr.StreamID == id && fr.Fin && string(fr.Data) == "reply" {
					reply = true
				}
			}
			if !reply {
				t.Fatal("missing reverse FIN")
			}
			appSent(t, appPublish(t, p, now), len(data))
		})
	}
}

func TestStopReadLossAndPeerReset(t *testing.T) {
	for _, settlement := range []string{"peer reset", "gap filled"} {
		t.Run(settlement, func(t *testing.T) {
			f, st, r := stopFlight(t, zqic.ClientRole, appParams(), func(zqic.StreamReader) {})
			now := time.Unix(3001, 0)
			id := uint64(st.ID)
			if err := f.Receive(0, appStream(id, 1, "b", true), now); err != nil || r.StopRead(91) != nil {
				t.Fatal(err)
			}
			keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
			var wire [1200]byte
			p, data := appPrepare(t, f, wire[:], now)
			first, frames := stopFrames(t, keys, data, now)
			isStop := func(fr zqic.Frame) bool {
				return fr.Type == zqic.FrameStopSending && fr.StreamID == id && fr.ErrorCode == 91
			}
			if !slices.ContainsFunc(frames, isStop) {
				t.Fatal("missing STOP_SENDING", frames)
			}
			appSent(t, appPublish(t, p, now), len(data))
			for range 3 {
				if err := f.QueueDatagram([]byte("x")); err != nil {
					t.Fatal(err)
				}
				p, data = appPrepare(t, f, wire[:], now)
				appSent(t, appPublish(t, p, now), len(data))
			}
			var ack [16]byte
			now = now.Add(time.Millisecond)
			if err := f.Receive(1, appSingleACK(ack[:], first+3), now); err != nil {
				t.Fatal(err)
			}
			p, data = appPrepare(t, f, wire[:], now)
			retry, frames := stopFrames(t, keys, data, now)
			if !slices.ContainsFunc(frames, isStop) || retry <= first+3 {
				t.Fatal("renumbered stop", retry, frames)
			}
			a := appPublish(t, p, now)
			sealed := bytes.Clone(data)
			end := appStream(id, 0, "a", false)
			if settlement == "peer reset" {
				end = []byte{byte(zqic.FrameResetStream), byte(id), 9, 2}
			}
			if err := f.Receive(2, end, now); err != nil || !bytes.Equal(sealed, data) {
				t.Fatal("terminal response altered published packet", err)
			}
			if err := f.Receive(3, appSingleACK(ack[:], first), now); err != nil || r.StopRead(91) != nil {
				t.Fatal("late original acknowledgment", err)
			}
			stale, err := a.Release(zqic.DatagramUnsent, 0)
			if err != nil || stale.Eligible() || stale.Abandon() != nil {
				t.Fatal("settled request offered for another host submission", err)
			}
			if err := f.QueueDatagram([]byte("after")); err != nil {
				t.Fatal(err)
			}
			p, data = appPrepare(t, f, wire[:], now)
			_, frames = stopFrames(t, keys, data, now)
			for _, fr := range frames {
				if fr.Type == zqic.FrameStopSending {
					t.Fatal("stop resurrected after terminal response")
				}
			}
			appSent(t, appPublish(t, p, now), len(data))
		})
	}
}

func TestStopReadPendingReliablePrefix(t *testing.T) {
	for _, tc := range []struct {
		name string
		role zqic.Role
		id   uint64
		keep uint64
	}{
		{"during introduction", zqic.ClientRole, 3, 21},
		{"after reset", zqic.ServerRole, 2, 1026},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const final = 2048
			local := appParams()
			local.InitialMaxData, local.InitialMaxStreamDataUni = final, final
			local.ReliableResetEnabled = true
			h := new(testHandler)
			cfg := appConfig(t, tc.role, local, appParams(), h)
			cfg.StreamBufferSize = final
			cfg.OnReadable = func(zqic.StreamReader) { t.Fatal("stopped reader woke") }
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			id := zqic.StreamID(tc.id)
			stop := func(id zqic.StreamID) {
				if err := f.StopRead(id, 9); err != nil {
					t.Fatal(err)
				}
			}
			if tc.role == zqic.ClientRole {
				h.onStream = stop
			}
			var pn int64
			now := time.Unix(1, 0)
			feed := func(p []byte) {
				t.Helper()
				if err := f.Receive(pn, p, now); err != nil {
					t.Fatal(pn, err)
				}
				pn++
				now = now.Add(time.Millisecond)
			}
			feed(appResetAt(tc.id, final, tc.keep))
			if h.onStream == nil {
				stop(id)
			}
			// Force the gap bitmap, then cover the last promised byte and
			// a distant suffix. Only the missing prefix can delay retirement.
			for i := uint64(1); i < 20; i += 2 {
				feed(appStream(tc.id, i, "x", false))
			}
			feed(appStream(tc.id, tc.keep-1, "x", false))
			feed(appStream(tc.id, final-1, "y", true))
			feed(appResetAt(tc.id, final, 20))
			feed(appResetAt(tc.id, final, tc.keep))
			feed(appStream(tc.id, 1, "xxxxxxxxxxxxxxxxxxxx", false))
			// The output turn collects terminal streams.
			flush := func() {
				var wire [1200]byte
				p, data := appPrepare(t, f, wire[:], now)
				appSent(t, appPublish(t, p, now), len(data))
			}
			flush()
			r, err := f.StreamReader(id)
			if err != nil {
				t.Fatal("retired with a gap", err)
			}
			feed(appStream(tc.id, 0, "x", false))
			flush()
			if _, err := f.StreamReader(id); err != zqic.ErrInvalidTransition {
				t.Fatal("promised bytes complete", err)
			}
			if size, ok := r.FinalSize(); !ok || size != final {
				t.Fatal("final size after stop", size, ok)
			}
		})
	}
}

func TestStopReadReliablePrefixAndTerminalHandles(t *testing.T) {
	var zero zqic.StreamReader
	if zero.StopRead(0) != zqic.ErrInvalidTransition {
		t.Fatal("zero reader accepted a stop")
	}
	local := appParams()
	local.ReliableResetEnabled = true
	wakes := 0
	f, st, r := stopFlight(t, zqic.ClientRole, local, func(zqic.StreamReader) { wakes++ })
	now := time.Unix(3002, 0)
	id := uint64(st.ID)
	var pn int64
	feed := func(data []byte) {
		t.Helper()
		if err := f.Receive(pn, data, now); err != nil {
			t.Fatal(err)
		}
		pn++
	}
	resetAt := func(size uint64) {
		var b [40]byte
		p := zqic.NewPacketBuilder(b[:], len(b))
		if !p.WriteResetStreamAt(zqic.ResetStreamAtFrame{StreamID: id, ErrorCode: 15, FinalSize: 12, ReliableSize: size}) {
			t.Fatal("encode reset")
		}
		feed(p.Bytes())
	}
	if err := r.StopRead(0); err != nil {
		t.Fatal(err)
	}
	feed(appStream(id, 2, "cd", false))
	resetAt(6)
	resetAt(2)
	resetAt(5)
	feed(appStream(id, 1, "b", false))
	if st.RecvState != zqic.StreamRecvSizeKnown || st.ReliableSize != 2 || st.RecvCredit != 12 {
		t.Fatal("premature completion", st.RecvState, st.ReliableSize, st.RecvCredit)
	}
	feed(appStream(id, 0, "a", false))
	if st.RecvState != zqic.StreamRecvResetRead || wakes != 0 || r.StopRead(0) != nil {
		t.Fatal("reliable prefix completed after cancellation", st.RecvState, wakes)
	}
	for _, terminal := range []string{"FIN", "reset"} {
		s, err := f.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		read, err := f.StreamReader(s.ID)
		if err != nil {
			t.Fatal(err)
		}
		if terminal == "FIN" {
			feed(appStream(uint64(s.ID), 0, "", true))
			if read.StopRead(7) != io.EOF {
				t.Fatal("consumed FIN lost its outcome")
			}
		} else {
			feed([]byte{byte(zqic.FrameResetStream), byte(s.ID), 22, 0})
			var reset zqic.StreamResetError
			if err := read.StopRead(7); !errors.As(err, &reset) || reset.Code != 22 {
				t.Fatal("peer reset lost its outcome", err)
			}
		}
	}
	if f.Close(0, nil, now) != nil || r.StopRead(0) != zqic.ErrInvalidTransition {
		t.Fatal("stop after connection close")
	}
}

func TestStopReadStillEnforcesWireLimits(t *testing.T) {
	for _, tc := range []struct {
		name string
		code zqic.TransportError
	}{{"stream credit", zqic.FlowControlError}, {"connection credit", zqic.FlowControlError}, {"final size", zqic.FinalSizeError}} {
		t.Run(tc.name, func(t *testing.T) {
			local := appParams()
			local.InitialMaxStreamDataBL = 8
			if tc.name == "connection credit" {
				local.InitialMaxData = 6
			}
			h := &testHandler{}
			cfg := appConfig(t, zqic.ClientRole, local, appParams(), h)
			cfg.OnReadable = func(zqic.StreamReader) {}
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}
			st, err := f.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			r, err := f.StreamReader(st.ID)
			now := time.Unix(3003, 0)
			id := uint64(st.ID)
			if err != nil || f.Receive(0, appStream(id, 5, "f", false), now) != nil || r.StopRead(4) != nil {
				t.Fatal("setup", err)
			}
			bad := appStream(id, 8, "x", false)
			switch tc.name {
			case "connection credit":
				bad = appStream(id, 6, "g", false)
			case "final size":
				bad = appStream(id, 5, "", true)
			}
			_ = f.Receive(1, bad, now)
			if !h.connClosed || h.closeCode != uint64(tc.code) {
				t.Fatal("wire checks after cancellation", h.connClosed, h.closeCode)
			}
		})
	}
}

// After StopRead the only observation is completion. Repair both sides of
// one position, then send FIN. Only that position's earlier arrival matters.
func TestStopReadCompletionAcrossGap(t *testing.T) {
	const data = "abcde"
	now := time.Unix(42, 0)
	for mask := range 1 << len(data) {
		for i := range len(data) {
			f, s, r := stopFlight(t, zqic.ClientRole, appParams(), func(zqic.StreamReader) {})
			pn := int64(0)
			receive := func(lo, hi int, fin bool) {
				t.Helper()
				if err := f.Receive(pn, appStream(uint64(s.ID), uint64(lo), data[lo:hi], fin), now); err != nil {
					t.Fatal(mask, i, err)
				}
				pn++
			}
			for j := range len(data) {
				if mask&(1<<j) != 0 {
					receive(j, j+1, false)
				}
			}
			if err := r.StopRead(7); err != nil {
				t.Fatal(err)
			}
			if i > 0 {
				receive(0, i, false)
			}
			receive(i+1, len(data), true)
			if done := s.RecvState == zqic.StreamRecvDataRead; done != (mask&(1<<i) != 0) {
				t.Fatalf("arrivals %05b, withheld %d, complete %t", mask, i, done)
			}
			receive(i, i+1, false)
			if s.RecvState != zqic.StreamRecvDataRead {
				t.Fatal("late repair", mask, i)
			}
		}
	}
}

func TestStopReadSparseCoverage(t *testing.T) {
	local := appParams()
	local.InitialMaxStreamDataBL = 128
	f, st, r := stopFlight(t, zqic.ClientRole, local, func(zqic.StreamReader) {})
	now := time.Unix(3004, 0)
	id := uint64(st.ID)
	var pn int64
	one := func(i int, final bool) {
		t.Helper()
		if err := f.Receive(pn, appStream(id, uint64(i), "x", final), now); err != nil {
			t.Fatal(err)
		}
		pn++
	}
	// Both sides of StopRead exceed the inline gap capacity.
	for i := 1; i < 80; i += 2 {
		one(i, false)
	}
	if err := r.StopRead(9); err != nil {
		t.Fatal(err)
	}
	for i := 81; i < 128; i += 2 {
		one(i, i == 127)
	}
	for i := 126; i >= 2; i -= 2 {
		one(i, false)
		one(i, false)
	}
	if st.RecvState != zqic.StreamRecvSizeKnown || st.RecvCredit != 128 {
		t.Fatal("a gap remains at zero", st.RecvState, st.RecvCredit)
	}
	one(0, false)
	if st.RecvState != zqic.StreamRecvDataRead {
		t.Fatal("sparse completion", st.RecvState)
	}
}

func TestRepeatedStopSendingNotifiesOnce(t *testing.T) {
	h := &testHandler{}
	f := appFlight(t, zqic.ClientRole, appParams(), appParams(), h)
	st, err := f.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	for pn, code := range []byte{3, 3, 9} {
		if err := f.Receive(int64(pn), []byte{byte(zqic.FrameStopSending), byte(st.ID), code}, time.Unix(3005, 0)); err != nil {
			t.Fatal(err)
		}
	}
	if h.stopSendingSeen != 1 || h.stopSendingCode != 3 {
		t.Fatal("retransmitted stop on a new packet", h.stopSendingSeen, h.stopSendingCode)
	}
}

func TestStreamGrantBeforeSubmission(t *testing.T) {
	for _, event := range []string{"stop", "FIN with gap", "reset", "unsent after stop"} {
		t.Run(event, func(t *testing.T) {
			local := appParams()
			local.InitialMaxStreamDataBL = 8
			f, st, r := stopFlight(t, zqic.ClientRole, local, func(zqic.StreamReader) {})
			now, id := time.Unix(3006, 0), uint64(st.ID)
			if err := f.Receive(0, appStream(id, 0, "abcd", false), now); err != nil || r.Consume(4) != nil ||
				!f.SendStream(st.ID, 0, []byte("reply"), true) {
				t.Fatal("prepare grant and reply", err)
			}
			var wire [1200]byte
			p, data := appPrepare(t, f, wire[:], now)
			keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
			first, frames := stopFrames(t, keys, data, now)
			if !slices.ContainsFunc(frames, func(fr zqic.Frame) bool {
				return fr.Type == zqic.FrameMaxStreamData && fr.StreamID == id && fr.Length == 12
			}) {
				t.Fatal("missing provisional grant", frames)
			}
			var err error
			switch event {
			case "FIN with gap":
				err = f.Receive(1, appStream(id, 7, "h", true), now)
			case "reset":
				err = f.Receive(1, []byte{byte(zqic.FrameResetStream), byte(id), 7, 8}, now)
			case "stop":
				err = r.StopRead(5)
			case "unsent after stop":
				a := appPublish(t, p, now)
				if err := r.StopRead(5); err != nil {
					t.Fatal(err)
				}
				p, err = a.Release(zqic.DatagramUnsent, 0)
			}
			if err != nil || p.EligibleAt(now) || p.Abandon() != nil {
				t.Fatal("obsolete stream grant", err)
			}
			p, data = appPrepare(t, f, wire[:], now)
			next, frames := stopFrames(t, keys, data, now)
			reply := false
			for _, fr := range frames {
				if fr.Type == zqic.FrameMaxStreamData {
					t.Fatal("reissued grant", fr)
				}
				if fr.Type.IsStream() {
					reply = fr.StreamID == id && fr.Fin && string(fr.Data) == "reply"
				}
			}
			appSent(t, appPublish(t, p, now), len(data))
			if next <= first || !reply || st.RecvMaxData != 8 {
				t.Fatal("rebuilt opposite direction", first, next, st.RecvMaxData, frames)
			}
		})
	}
}

func TestStopReadGrantAlreadyPublished(t *testing.T) {
	for _, sent := range []bool{true, false} {
		name := "unsent"
		if sent {
			name = "sent"
		}
		t.Run(name, func(t *testing.T) {
			local := appParams()
			local.InitialMaxStreamDataBL = 8
			f, st, r := stopFlight(t, zqic.ClientRole, local, func(zqic.StreamReader) {})
			now, id := time.Unix(3006, 0), uint64(st.ID)
			if err := f.Receive(0, appStream(id, 0, "abcd", false), now); err != nil || r.Consume(4) != nil {
				t.Fatal("consumption", err)
			}
			var wire [1200]byte
			p, data := appPrepare(t, f, wire[:], now)
			keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
			_, frames := stopFrames(t, keys, data, now)
			grant := false
			for _, fr := range frames {
				grant = grant || fr.Type == zqic.FrameMaxStreamData && fr.StreamID == id && fr.Length == 12
			}
			if !grant {
				t.Fatal("provisional stream grant", frames)
			}
			a := appPublish(t, p, now)
			if err := r.StopRead(5); err != nil {
				t.Fatal(err)
			}
			if err := f.Receive(1, appStream(id, 8, "ijkl", true), now); err != nil || st.RecvCredit != 4 {
				t.Fatal("deferred stream input", err, st.RecvCredit)
			}
			if !sent {
				_, _ = a.Release(zqic.DatagramUnsent, 0)
				if f.State() != zqic.ConnClosing || st.RecvMaxData != 8 || st.RecvCredit != 4 {
					t.Fatal("unsent grant spent", f.State(), st.RecvMaxData, st.RecvCredit)
				}
				return
			}
			appSent(t, a, len(data))
			if st.RecvMaxData != 12 || st.RecvCredit != 12 || st.RecvState != zqic.StreamRecvSizeKnown {
				t.Fatal("issued grant after local stop", st.RecvMaxData, st.RecvCredit, st.RecvState)
			}
			if err := f.Receive(2, appStream(id, 4, "efgh", false), now); err != nil || st.RecvState != zqic.StreamRecvDataRead {
				t.Fatal("filled previously granted range", err, st.RecvState)
			}
		})
	}
}

func TestStopReadReleasedHighWater(t *testing.T) {
	local := appParams()
	local.InitialMaxData, local.InitialMaxStreamDataBL = 8, 8
	for _, order := range [][]int{{2, 5, 7}, {2, 7, 5}, {5, 2, 7}, {5, 7, 2}, {7, 2, 5}, {7, 5, 2}} {
		f, st, r := stopFlight(t, zqic.ClientRole, local, func(zqic.StreamReader) {})
		if err := r.StopRead(6); err != nil {
			t.Fatal(err)
		}
		keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
		at := time.Unix(3007, 0)
		issued, high := uint64(8), uint64(0)
		var wire [1200]byte
		for i, end := range append(order, 8, 8) {
			body := appStream(uint64(st.ID), uint64(end-1), "x", false)
			if end == 8 {
				body = []byte{byte(zqic.FrameResetStream), byte(st.ID), 13, 8}
			}
			body = zqic.AppendVarint(append(body, byte(zqic.FrameDataBlocked)), issued)
			if err := f.Receive(int64(i), body, at); err != nil || f.QueueDatagram([]byte("x")) != nil {
				t.Fatal(order, err)
			}
			p, data := appPrepare(t, f, wire[:], at)
			_, frames := stopFrames(t, keys, data, at)
			for _, fr := range frames {
				if fr.Type == zqic.FrameMaxData {
					issued = fr.Length
				}
				if fr.Type == zqic.FrameMaxStreamData {
					t.Fatal("fresh stream grant after stop")
				}
			}
			appSent(t, appPublish(t, p, at), len(data))
			high = max(high, uint64(end))
			if issued != 8+high || st.RecvCredit != high {
				t.Fatal("permutation", order, "end", end, "grant", issued, "charged", st.RecvCredit)
			}
		}
	}
}

func TestStopReadRebuildsOtherReliableFrames(t *testing.T) {
	f, st, r := stopFlight(t, zqic.ClientRole, appParams(), func(zqic.StreamReader) {})
	now := time.Unix(3009, 0)
	if err := r.StopRead(7); err != nil || !f.SendStream(st.ID, 0, []byte("reply"), true) {
		t.Fatal("admission", err)
	}
	keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
	var wire [1200]byte
	p, data := appPrepare(t, f, wire[:], now)
	first, frames := stopFrames(t, keys, data, now)
	match := func(fs []zqic.Frame) (stop, reply bool) {
		for _, fr := range fs {
			stop = stop || fr.Type == zqic.FrameStopSending && fr.StreamID == uint64(st.ID)
			reply = reply || fr.Type.IsStream() && fr.StreamID == uint64(st.ID) && fr.Offset == 0 && fr.Fin && string(fr.Data) == "reply"
		}
		return stop, reply
	}
	if stop, reply := match(frames); !stop || !reply {
		t.Fatal("mixed draft", frames)
	}
	sealed := bytes.Clone(data)
	if err := f.Receive(0, appStream(uint64(st.ID), 0, "", true), now); err != nil ||
		p.Eligible() || !bytes.Equal(data, sealed) || p.Abandon() != nil {
		t.Fatal("withdraw obsolete draft", err)
	}
	p, data = appPrepare(t, f, wire[:], now)
	second, frames := stopFrames(t, keys, data, now)
	if stop, reply := match(frames); stop || !reply || second <= first {
		t.Fatal("rebuild owed reply", first, second, frames)
	}
	appSent(t, appPublish(t, p, now), len(data))
	if err := f.Receive(1, appSingleACK(wire[:], second), now); err != nil || !st.IsTerminal() {
		t.Fatal("bidirectional completion", err, st.RecvState, st.SendState)
	}
}

type eagerStopHandler struct {
	testHandler
	data  func(zqic.StreamID, []byte)
	reset func(zqic.StreamID, uint64)
}

func (h *eagerStopHandler) OnStreamData(_ *zqic.ConnState, id zqic.StreamID, p []byte, _ bool) {
	h.data(id, p)
}

func (h *eagerStopHandler) OnStreamReset(_ *zqic.ConnState, id zqic.StreamID, code uint64) {
	h.reset(id, code)
}

func TestStopReadInsideEagerDelivery(t *testing.T) {
	local := appParams()
	local.InitialMaxData = 8
	local.InitialMaxStreamDataBL, local.InitialMaxStreamDataBR, local.InitialMaxStreamDataUni = 8, 8, 8
	local.ReliableResetEnabled = true
	h := &eagerStopHandler{}
	cfg := appConfig(t, zqic.ClientRole, local, appParams(), h)
	cfg.StreamBufferSize = 8
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if f.StopRead(0, 3) != zqic.ErrInvalidTransition {
		t.Fatal("stop created an unopened stream")
	}
	uni, err := f.OpenUniStream()
	if err != nil || f.StopRead(uni.ID, 3) != zqic.ErrInvalidTransition {
		t.Fatal("stop on send-only direction", err)
	}
	st, err := f.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	var calls []string
	h.data = func(id zqic.StreamID, p []byte) {
		calls = append(calls, string(p))
		if string(p) == "gh" && f.StopRead(id, 3) != nil {
			t.Fatal("stop inside first wrapped span")
		}
	}
	var resets int
	h.reset = func(id zqic.StreamID, code uint64) {
		resets++
		var reset zqic.StreamResetError
		if err := f.StopRead(id, 1); !errors.As(err, &reset) || reset.Code != code {
			t.Fatal("reset callback lost the peer cause", err, code)
		}
	}
	now, id := time.Unix(3010, 0), uint64(st.ID)
	if err := f.Receive(0, appStream(id, 0, "abcdef", false), now); err != nil {
		t.Fatal(err)
	}
	var wire [1200]byte
	p, data := appPrepare(t, f, wire[:], now)
	appSent(t, appPublish(t, p, now), len(data))
	if st.RecvMaxData != 14 {
		t.Fatal("missing initial grant", st.RecvMaxData)
	}
	if err := f.Receive(1, appStream(id, 6, "ghij", false), now); err != nil || len(calls) != 2 || calls[0] != "abcdef" || calls[1] != "gh" {
		t.Fatal("second span delivered after stop", calls, err)
	}
	base := []byte{byte(zqic.FrameResetStream), byte(id), 4, 12, byte(zqic.FrameDataBlocked), 14}
	if err := f.Receive(2, base, now); err != nil || resets != 0 {
		t.Fatal("peer reset notified a stopped consumer", err, resets)
	}
	p, data = appPrepare(t, f, wire[:], now)
	keys := appConfig(t, zqic.ServerRole, appParams(), appParams(), nil).Keys
	_, frames := stopFrames(t, keys, data, now)
	grant := false
	for _, fr := range frames {
		switch fr.Type {
		case zqic.FrameMaxData:
			grant = fr.Length == 20
		case zqic.FrameStopSending, zqic.FrameMaxStreamData:
			t.Fatal("obsolete control", fr)
		}
	}
	if !grant {
		t.Fatal("incorrect credit after stop inside callback", frames)
	}
	appSent(t, appPublish(t, p, now), len(data))
	for i := range 2 {
		s, err := f.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		terminal := []byte{byte(zqic.FrameResetStream), byte(s.ID), 11, 0}
		if i == 1 {
			pb := zqic.NewPacketBuilder(wire[:], len(wire))
			pb.WriteResetStreamAt(zqic.ResetStreamAtFrame{StreamID: uint64(s.ID), ErrorCode: 11})
			terminal = pb.Bytes()
		}
		if err := f.Receive(int64(3+i), terminal, now); err != nil || resets != i+1 {
			t.Fatal("already settled receive direction", err, resets)
		}
	}
}

func TestStopReadProvisionedAllocations(t *testing.T) {
	peer := appParams()
	peer.InitialMaxStreamsBidi = 101
	cfg := appConfig(t, zqic.ClientRole, appParams(), peer, nil)
	cfg.OnReadable = func(zqic.StreamReader) {}
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var readers [101]zqic.StreamReader
	for i := range readers {
		st, err := f.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		readers[i], err = f.StreamReader(st.ID)
		if err != nil {
			t.Fatal(err)
		}
	}
	var wire, input [1200]byte
	var ack [16]byte
	at := time.Unix(3008, 0)
	i := 0
	allocs := testing.AllocsPerRun(100, func() {
		r := readers[i]
		if r.StopRead(0) != nil {
			t.Fatal("stop")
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
		buf := zqic.AppendVarint(input[:0], uint64(zqic.FrameResetStream))
		buf = zqic.AppendVarint(buf, uint64(r.ID()))
		buf = append(buf, 0, 0)
		if err := f.Receive(int64(2*i), buf, at); err != nil {
			t.Fatal(err)
		}
		if err := f.Receive(int64(2*i+1), appSingleACK(ack[:], int64(i)), at); err != nil {
			t.Fatal(err)
		}
		i++
		at = at.Add(time.Microsecond)
	})
	if allocs != 0 {
		t.Fatal("stop, protected send, reset and late ACK allocated", allocs)
	}
}
