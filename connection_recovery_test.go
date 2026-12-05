// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func acknowledgeResponse(t *testing.T, c *zqic.Conn, streamID uint64, inbound int64, now time.Time) {
	t.Helper()
	if !c.SendStream(streamID, 0, nil, true) {
		t.Fatal("response FIN refused")
	}
	packet, pn := c.Tick(now)
	found := false
	for _, f := range decodedFrames(t, packet) {
		if f.Type.IsStream() && f.StreamID == streamID && f.Fin {
			found = true
		}
	}
	if !found {
		t.Fatal("missing response FIN")
	}
	if c.H3State.ActiveStreams() == 0 {
		t.Fatal("response retired before ACK")
	}
	receiveACK(c, inbound, pn, pn, now)
}

func decodedFrames(t *testing.T, data []byte) []zqic.Frame {
	t.Helper()
	var out []zqic.Frame
	for len(data) > 0 {
		f, n, err := zqic.ParseFrame(data)
		if err != nil || n <= 0 {
			t.Fatalf("frame decode %v, length %d", err, n)
		}
		out = append(out, f)
		data = data[n:]
	}
	return out
}

func sendPing(t *testing.T, c *zqic.Conn, at time.Time) int64 {
	t.Helper()
	c.Scheduler.EnqueuePing()
	p, pn := c.Tick(at)
	if !slices.Contains(packetFrameTypes(t, p), zqic.FramePing) {
		t.Fatal("PING missing")
	}
	return pn
}

func announceCID(c *zqic.Conn, pn int64, seq, retire uint64, at time.Time) {
	c.OnPacketReceived(pn, []zqic.ParsedFrame{{Type: zqic.FrameNewConnectionID, Sequence: seq, RetirePrior: retire, Data: []byte{0x81, byte(seq >> 8), byte(seq)}, ResetToken: [16]byte{byte(seq >> 8), byte(seq)}}}, at)
}

func TestControlInformationSurvivesLoss(t *testing.T) {
	now := time.Unix(100, 0)
	c := newConnWithStreamCredit(nil, 1000, 2, 2)
	id, _ := zqic.NewConnID([]byte("initial"))
	c.RemoteCIDs.Add(id)
	announceCID(c, 0, 1, 1, now)
	input := []byte("hello")
	if !c.Scheduler.EnqueueCrypto(11, input) || !c.SendStream(1, 0, []byte("body"), false) {
		t.Fatal("admission")
	}
	clear(input)
	first, pn := c.Tick(now)
	want := bytes.Clone(first)
	frames := decodedFrames(t, first)
	if len(frames) != 3 || frames[0].Type != zqic.FrameCrypto || frames[0].Offset != 11 || string(frames[0].Data) != "hello" ||
		frames[1].Type != zqic.FrameRetireConnectionID || frames[1].Sequence != 0 || !frames[2].Type.IsStream() {
		t.Fatalf("original %x", first)
	}
	for range 3 {
		sendPing(t, c, now)
	}
	receiveACK(c, 1, 1, 3, now.Add(time.Millisecond))
	retry, retryPN := c.Tick(now.Add(time.Millisecond))
	if !bytes.Equal(retry, want) || retryPN <= pn {
		t.Fatalf("retry %x, want %x", retry, want)
	}
	receiveACK(c, 2, pn, pn, now.Add(2*time.Millisecond))
	if c.Congestion.BytesInFlight() != len(want) {
		t.Fatal("original ACK removed the new carrier charge")
	}
	for range 3 {
		sendPing(t, c, now.Add(3*time.Millisecond))
	}
	receiveACK(c, 3, retryPN+1, retryPN+3, now.Add(4*time.Millisecond))
	if p, _ := c.Tick(now.Add(5 * time.Millisecond)); len(p) != 0 {
		t.Fatalf("retried acknowledged control %x", p)
	}
}

func TestSplitCryptoRecovery(t *testing.T) {
	now := time.Unix(100, 0)
	c := zqic.NewConn(nil, 4096, 1, 1)
	data := bytes.Repeat([]byte("abcdef"), 300)
	if !c.Scheduler.EnqueueCrypto(0, data) {
		t.Fatal("admission")
	}
	first, firstPN := c.Tick(now)
	want := bytes.Clone(first)
	f := decodedFrames(t, first)[0]
	suffix, second := c.Tick(now)
	remaining := decodedFrames(t, suffix)[0]
	if f.Length == 0 || remaining.Offset != f.Length || !bytes.Equal(remaining.Data, data[f.Length:]) {
		t.Fatal("CRYPTO suffix")
	}
	sendPing(t, c, now)
	last := sendPing(t, c, now)
	receiveACK(c, 0, second, last, now.Add(time.Millisecond))
	retry, retryPN := c.Tick(now.Add(time.Millisecond))
	if retryPN <= firstPN || !bytes.Equal(retry, want) {
		t.Fatal("missing or duplicated CRYPTO interval")
	}
	receiveACK(c, 1, retryPN, retryPN, now.Add(2*time.Millisecond))
	if c.Scheduler.Pending() {
		t.Fatal("acknowledged CRYPTO still pending")
	}
}

func TestDiscardCryptoPreservesStreamAndFlight(t *testing.T) {
	now := time.Unix(100, 0)
	c := newConnWithStreamCredit(nil, 4096, 1, 1)
	if !c.Scheduler.EnqueueCrypto(0, []byte("keys")) || !c.SendStream(1, 0, []byte("body"), true) {
		t.Fatal("admission")
	}
	c.Tick(now)
	for range 3 {
		sendPing(t, c, now)
	}
	stillInFlight := sendPing(t, c, now)
	receiveACK(c, 0, 1, 3, now.Add(time.Millisecond))
	if !c.Scheduler.EnqueueCrypto(4, []byte("queued")) {
		t.Fatal("queued CRYPTO")
	}
	c.Scheduler.DiscardCrypto()
	if c.Congestion.BytesInFlight() != 1 {
		t.Fatal("discard changed another packet's charge")
	}
	c.Scheduler.EnqueuePing()
	p, pn := c.Tick(now.Add(time.Millisecond))
	f := decodedFrames(t, p)
	if len(f) != 2 || f[0].Type != zqic.FramePing || !f[1].Type.IsStream() || !f[1].Fin || string(f[1].Data) != "body" {
		t.Fatalf("output after discarding CRYPTO = %x", p)
	}
	receiveACK(c, 1, stillInFlight, pn, now.Add(2*time.Millisecond))
	if c.Scheduler.Pending() || c.Congestion.BytesInFlight() != 0 {
		t.Fatal("outstanding after ACK")
	}
}

func TestPeerStopCancelsAndReliablyResets(t *testing.T) {
	now := time.Unix(100, 0)
	c := newConnWithStreamCredit(nil, 4096, 8, 8)
	st, _ := c.OpenStream()
	id := uint64(st.ID)
	if !c.SendStream(id, 0, []byte("one"), false) {
		t.Fatal("write")
	}
	c.Tick(now)
	if !c.SendStream(id, 3, []byte("two"), false) {
		t.Fatal("second write")
	}
	stop := []zqic.ParsedFrame{{Type: zqic.FrameStopSending, StreamID: id, ErrorCode: 7}}
	c.OnPacketReceived(0, stop, now)
	c.OnPacketReceived(1, stop, now)
	if c.SendStream(id, 6, nil, false) || c.ResetStreamAt(st.ID, 7, 6, 0) {
		t.Fatal("stopped direction accepted a write or replacement reset")
	}
	r, pn := c.Tick(now)
	want := bytes.Clone(r)
	fr := decodedFrames(t, r)
	if len(fr) != 1 || fr[0].Type != zqic.FrameResetStream || fr[0].ErrorCode != 7 || fr[0].FinalSize != 6 || fr[0].StreamID != id {
		t.Fatalf("reset %x", r)
	}
	for range 3 {
		sendPing(t, c, now)
	}
	receiveACK(c, 2, pn+1, pn+3, now.Add(time.Millisecond))
	r, _ = c.Tick(now.Add(time.Millisecond))
	if !bytes.Equal(r, want) {
		t.Fatalf("recovery %x want only reset %x", r, want)
	}
	receiveACK(c, 3, pn, pn, now.Add(2*time.Millisecond))
	if st.SendState != zqic.StreamSendResetRecvd || st.IsTerminal() {
		t.Fatal("wrong directions after reset ACK")
	}
	c.OnPacketReceived(4, []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: id, Data: []byte("reply"), Fin: true}}, now)
	if !st.IsTerminal() || c.State == zqic.ConnDraining || c.State == zqic.ConnClosing {
		t.Fatal("receive half did not finish")
	}
}

func TestStopQueueAboveFour(t *testing.T) {
	now := time.Unix(100, 0)
	c := newConnWithStreamCredit(nil, 4096, 8, 8)
	var stops []zqic.ParsedFrame
	for range 8 {
		st, _ := c.OpenUniStream()
		if !c.SendStream(uint64(st.ID), 0, []byte("x"), false) {
			t.Fatal("send")
		}
		stops = append(stops, zqic.ParsedFrame{Type: zqic.FrameStopSending, StreamID: uint64(st.ID)})
	}
	c.Tick(now)
	c.OnPacketReceived(0, stops, now)
	c.Scheduler.Reset()
	p, pn := c.Tick(now)
	fr := decodedFrames(t, p)
	if len(fr) != 8 {
		t.Fatalf("%d base resets for 8 stops", len(fr))
	}
	for i, f := range fr {
		if f.Type != zqic.FrameResetStream || f.StreamID != stops[i].StreamID || f.FinalSize != 1 {
			t.Fatal("wrong base reset")
		}
	}
	receiveACK(c, 1, pn, pn, now)
	c.Tick(now)
	if c.Streams.Len() != 0 {
		t.Fatal("acknowledged unidirectional resets still live")
	}
}

func TestCIDRotationUsesResultingActiveSet(t *testing.T) {
	now := time.Unix(100, 0)
	for _, limit := range []uint64{2, 8} {
		c := zqic.NewConn(nil, 100, 1, 1)
		if !c.SetLocalActiveCIDLimit(limit) || c.SetLocalActiveCIDLimit(9) {
			t.Fatal("local CID limit")
		}
		for seq := uint64(0); seq < limit; seq++ {
			announceCID(c, int64(seq), seq, 0, now)
		}
		c.CIDRot = zqic.NewCIDRotator(&c.LocalCIDs, &c.RemoteCIDs)
		in := int64(limit)
		for seq := limit; seq < limit+24; seq++ {
			floor := seq - limit + 1
			announceCID(c, in, seq, floor, now)
			p, pn := c.Tick(now)
			f := decodedFrames(t, p)
			if len(f) != 1 || f[0].Type != zqic.FrameRetireConnectionID || f[0].Sequence != floor-1 ||
				c.RemoteCIDs.Active() != int(limit) || c.CIDRot.CurrentSeq() != floor {
				t.Fatalf("limit %d seq %d, output %x", limit, seq, p)
			}
			receiveACK(c, in+1, pn, pn, now)
			in += 2
		}
		announceCID(c, in, limit+24, 0, now)
		p, _ := c.Tick(now)
		fr := decodedFrames(t, p)
		if len(fr) != 1 || fr[0].ErrorCode != uint64(zqic.ConnectionIDLimitError) || c.RemoteCIDs.Active() != int(limit) {
			t.Fatal("genuine CID excess")
		}
	}
}

func TestPathValidationAndLateFeedback(t *testing.T) {
	now := time.Unix(100, 0)
	for _, migrate := range []bool{false, true} {
		c := newConnWithStreamCredit(nil, 4096, 2, 2)
		seed := sendPing(t, c, now)
		receiveACK(c, 0, seed, seed, now.Add(10*time.Millisecond))
		ch := [8]byte{42}
		if migrate {
			c.Migration = zqic.NewMigrationController()
			c.Migration.BeginProbe(ch, time.Second, now)
		}
		c.SendPathChallenge(ch)
		st, _ := c.OpenUniStream()
		if !c.SendStream(uint64(st.ID), 0, []byte("first"), true) {
			t.Fatal("send")
		}
		p, old := c.Tick(now.Add(11 * time.Millisecond))
		prev := len(p)
		c.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FramePathResponse, Data: ch[:]}}, now.Add(12*time.Millisecond))
		if !c.PathValidated() {
			t.Fatal("path validation")
		}
		wantFlight, wantRTT := prev, 10*time.Millisecond
		if migrate {
			wantFlight, wantRTT = 0, 333*time.Millisecond
		}
		if c.Congestion.BytesInFlight() != wantFlight || c.Loss.SmoothedRTT() != wantRTT {
			t.Fatalf("migration=%t, flight %d, RTT %s", migrate, c.Congestion.BytesInFlight(), c.Loss.SmoothedRTT())
		}
		current := sendPing(t, c, now.Add(13*time.Millisecond))
		receiveACK(c, 2, old, old, now.Add(14*time.Millisecond))
		if c.Congestion.BytesInFlight() != 1 || st.SendState != zqic.StreamSendDataRecvd || migrate && c.Loss.SmoothedRTT() != wantRTT {
			t.Fatal("late ACK changed new-path charge or RTT, or failed to settle data")
		}
		receiveACK(c, 3, current, current, now.Add(19*time.Millisecond))
		if c.Congestion.BytesInFlight() != 0 || migrate && c.Loss.SmoothedRTT() != 6*time.Millisecond {
			t.Fatal("current path feedback")
		}
	}
}

func TestPendingCIDRetirementsSurviveQueueReset(t *testing.T) {
	now := time.Unix(100, 0)
	c := zqic.NewConn(nil, 100, 1, 1)
	for i := range 13 {
		announceCID(c, int64(i), uint64(i), uint64(i), now)
	}
	c.Scheduler.Reset()
	p, _ := c.Tick(now)
	frames := decodedFrames(t, p)
	if len(frames) != 12 || c.RemoteCIDs.Active() != 1 {
		t.Fatal("lost pending retirements", len(frames))
	}
	for i, f := range frames {
		if f.Type != zqic.FrameRetireConnectionID || f.Sequence != uint64(i) {
			t.Fatal("unexpected retirement", i, f.Sequence)
		}
	}
}

func TestTickServicesLossDeadline(t *testing.T) {
	now := time.Unix(100, 0)
	c := newConnWithStreamCredit(nil, 4096, 1, 1)
	if !c.SendStream(3, 0, []byte("x"), true) {
		t.Fatal("write")
	}
	p, original := c.Tick(now)
	want := bytes.Clone(p)
	later := sendPing(t, c, now)
	receiveACK(c, 0, later, later, now.Add(8*time.Millisecond))
	tm, ok := c.LossDeadline()
	if !ok || tm != now.Add(9*time.Millisecond) {
		t.Fatalf("loss deadline %v %v", tm, ok)
	}
	if p, _ := c.Tick(tm.Add(-time.Nanosecond)); len(p) != 0 {
		t.Fatal("early loss")
	}
	p, pn := c.Tick(tm)
	if pn <= later || !bytes.Equal(p, want) {
		t.Fatal("deadline did not recover STREAM and FIN")
	}
	if _, ok := c.LossDeadline(); ok {
		t.Fatal("stale loss timer")
	}
	receiveACK(c, 1, original, original, tm)
	if c.Congestion.BytesInFlight() != len(want) {
		t.Fatal("late ACK removed retry charge")
	}
}

func TestRetiredPathLossUsesOriginalDeadline(t *testing.T) {
	now := time.Unix(100, 0)
	c := newConnWithStreamCredit(nil, 4096, 2, 2)
	seed := sendPing(t, c, now)
	receiveACK(c, 0, seed, seed, now.Add(8*time.Millisecond))
	ch := [8]byte{42}
	c.Migration = zqic.NewMigrationController()
	c.Migration.BeginProbe(ch, time.Second, now)
	c.SendPathChallenge(ch)
	if !c.SendStream(1, 0, []byte("old"), true) {
		t.Fatal("old send")
	}
	c.Tick(now.Add(10 * time.Millisecond))
	c.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FramePathResponse, Data: ch[:]}}, now.Add(11*time.Millisecond))
	current := sendPing(t, c, now.Add(12*time.Millisecond))
	receiveACK(c, 2, current, current, now.Add(13*time.Millisecond))
	deadline, armed := c.LossDeadline()
	if !armed || deadline != now.Add(19*time.Millisecond) {
		t.Fatalf("old-path deadline %v %v", deadline, armed)
	}
	window := c.Congestion.CongestionWindow()
	sendPing(t, c, now.Add(14*time.Millisecond))
	p, _ := c.Tick(deadline)
	f := decodedFrames(t, p)
	if len(f) != 1 || !f[0].Type.IsStream() || string(f[0].Data) != "old" || c.Congestion.BytesInFlight() != 1+len(p) ||
		c.Congestion.CongestionWindow() != window || c.Congestion.InRecovery() {
		t.Fatalf("old-path loss changed new-path accounting, output %x", p)
	}
}

func TestNewRenoOneReductionPerFlight(t *testing.T) {
	now := time.Unix(100, 0)
	c := zqic.NewConn(nil, 100, 1, 1)
	for range 4 {
		sendPing(t, c, now)
	}
	receiveACK(c, 0, 3, 3, now.Add(10*time.Millisecond))
	first := c.Congestion.CongestionWindow()
	if first != 6000 || !c.Congestion.InRecovery() {
		t.Fatal("first congestion event", first)
	}
	pn := sendPing(t, c, now.Add(11*time.Millisecond))
	receiveACK(c, 1, pn, pn, now.Add(12*time.Millisecond))
	if c.Congestion.CongestionWindow() != first || c.Congestion.InRecovery() || c.Congestion.BytesInFlight() != 0 {
		t.Fatal("second reduction for pre-recovery packets")
	}
	for range 4 {
		pn = sendPing(t, c, now.Add(13*time.Millisecond))
	}
	receiveACK(c, 2, pn, pn, now.Add(14*time.Millisecond))
	if c.Congestion.CongestionWindow() != first/2 {
		t.Fatal("new loss episode did not reduce window")
	}
}

func TestTickRemainingWindowAndACK(t *testing.T) {
	now := time.Unix(100, 0)
	c := datagramConn(t, nil, 0, zqic.MaxDatagramSize)
	for i := range 10 {
		size := 1197
		if i == 9 {
			size--
		}
		c.Scheduler.EnqueueDatagram(make([]byte, size))
		if p, _ := c.Tick(now); len(p) != size+3 {
			t.Fatal("fill congestion window")
		}
	}
	if c.Congestion.BytesInFlight() != 11999 {
		t.Fatal(c.Congestion.BytesInFlight())
	}
	if !c.SendStream(1, 0, []byte("abc"), false) || !c.Scheduler.EnqueueDatagram([]byte("xyz")) {
		t.Fatal("enqueue")
	}
	if p, _ := c.Tick(now); len(p) != 0 || !c.Scheduler.Pending() {
		t.Fatal("one byte of budget consumed application output")
	}
	c.ScheduleACK(0, 0)
	p, _ := c.Tick(now)
	if !slices.Equal(packetFrameTypes(t, p), []zqic.FrameType{zqic.FrameACK}) || c.Congestion.BytesInFlight() != 11999 {
		t.Fatal("ACK-only output")
	}
	receiveACK(c, 0, 0, 0, now.Add(time.Millisecond))
	p, _ = c.Tick(now.Add(time.Millisecond))
	fs := decodedFrames(t, p)
	if len(fs) != 2 || !fs[0].Type.IsStream() || fs[1].Type != zqic.FrameDatagramLen {
		t.Fatal("queued output did not resume")
	}
}

func TestACKDelayNegotiation(t *testing.T) {
	now := time.Unix(100, 0)
	c := zqic.NewConn(nil, 100, 1, 1)
	c.AckMgr = zqic.NewAckManager()
	if !c.SetACKDelayExponents(0, 4) || c.SetACKDelayExponents(21, 0) {
		t.Fatal("exponent admission")
	}
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FramePing}}, now)
	p, _ := c.Tick(now.Add(25 * time.Millisecond))
	if got := decodedFrames(t, p)[0].AckDelay; got != 25000 {
		t.Fatal("local exponent", got)
	}
	seed := sendPing(t, c, now.Add(30*time.Millisecond))
	receiveACK(c, 1, seed, seed, now.Add(40*time.Millisecond))
	sent := now.Add(41 * time.Millisecond)
	next := sendPing(t, c, sent)
	a := zqic.AckFrame{LargestAcked: next, AckDelay: 500, Ranges: []zqic.ResolvedRange{{Smallest: next, Largest: next}}}
	c.OnPacketReceived(2, []zqic.ParsedFrame{{Type: zqic.FrameACK, AckFrame: &a}}, sent.Add(20*time.Millisecond))
	if rtt := c.Loss.SmoothedRTT(); rtt != 10250*time.Microsecond {
		t.Fatal("peer exponent", rtt)
	}
}

func TestExplicitStreamGrantAndReply(t *testing.T) {
	now := time.Unix(100, 0)
	c := newConnWithStreamCredit(nil, 64, 0, 0)
	if c.SendStream(1, 0, []byte("x"), false) || c.ResetStreamAt(3, 7, 0, 0) || c.Streams.Len() != 0 || c.SendFlowCtrl.Consumed() != 0 {
		t.Fatal("zero grant bypass")
	}
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameMaxStreamsBidi, StreamID: 3}}, now)
	if c.SendStream(9, 0, make([]byte, 65), false) || c.Streams.Len() != 0 {
		t.Fatal("refused send consumed stream grant")
	}
	if !c.SendStream(9, 0, []byte("query"), false) {
		t.Fatal("explicit local open")
	}
	if _, err := c.OpenStream(); err != zqic.ErrStreamLimit {
		t.Fatal("implicit allocation frontier", err)
	}
	c.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: 9, Data: []byte("reply"), Fin: true}, {Type: zqic.FrameStream, StreamID: 1, Data: []byte("earlier")}}, now)
	if c.State == zqic.ConnDraining || c.State == zqic.ConnClosing || c.Streams.Get(9).RecvState != zqic.StreamRecvDataRead || c.Streams.Get(1) == nil {
		t.Fatal("lost explicit or implicit local receive state")
	}
}

func TestCryptoConsumedPrefix(t *testing.T) {
	c := zqic.NewCryptoState(4)
	if err := c.Write(0, []byte("abcd")); err != nil || string(c.Read()) != "abcd" {
		t.Fatal("initial CRYPTO", err)
	}
	if err := c.Write(0, []byte("abcd")); err != nil || c.Read() != nil {
		t.Fatal("duplicate CRYPTO", err)
	}
	if err := c.Write(2, []byte("cdef")); err != nil || string(c.Read()) != "ef" {
		t.Fatal("overlapping CRYPTO", err)
	}
	if err := c.Write(0, []byte("ab")); err != nil || c.Read() != nil {
		t.Fatal("old consumed bytes", err)
	}
	if err := c.Write(5, []byte("X")); err != zqic.ErrOverlap {
		t.Fatal("retained conflicting byte", err)
	}
}

func TestRetiredStreamIntervals(t *testing.T) {
	allocs := func(count int) float64 {
		return testing.AllocsPerRun(5, func() {
			m := zqic.NewStreamMap(2, 2)
			first := zqic.Stream{ID: 2}
			m.Insert(&first)
			var st zqic.Stream
			for seq := 1; seq <= count; seq++ {
				st.ID = zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamUni, uint64(seq))
				if !m.Insert(&st) {
					t.Fatal("fresh stream rejected")
				}
				m.Remove(st.ID)
			}
			if m.Len() != 1 || m.Insert(&st) {
				t.Fatal("retired ID resurrected")
			}
			m.Remove(first.ID)
			if m.Insert(&first) {
				t.Fatal("retired prefix lost")
			}
		})
	}
	small, large := allocs(16), allocs(4096)
	if large > small+1 {
		t.Fatalf("16 retired streams %.0f allocations, 4096 retired streams %.0f", small, large)
	}
}
