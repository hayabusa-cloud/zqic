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

func TestFeedbackDirectionalStreamCredit(t *testing.T) {
	c := newReliableResetConn(t, nil, 64, 2, 2, 0)
	if c.SendStream(1, 0, []byte("x"), false) || c.ResetStreamAt(3, 0, 1, 0) ||
		c.Streams.Len() != 0 || c.SendFlowCtrl.Consumed() != 0 || c.Scheduler.Pending() {
		t.Fatal("initial byte grant was bypassed or refusal changed state")
	}
	st, err := c.OpenStream()
	if err != nil || !st.SendMaxDataKnown || st.SendMaxData != 0 {
		t.Fatal("explicit stream initial limit", st, err)
	}
	if !c.SetPeerStreamDataLimits(2, 3, 4) || c.SetPeerStreamDataLimits(3, 2, 5) ||
		c.SetPeerStreamDataLimits(3, 4, zqic.MaxVarint+1) || st.SendMaxData != 3 {
		t.Fatal("directional parameter installation")
	}
	now := time.Unix(1, 0)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: 0, Data: []byte("q")}}, now)
	for _, tc := range []struct{ id, limit uint64 }{{0, 2}, {1, 3}, {5, 3}, {3, 4}} {
		if c.SendStream(tc.id, tc.limit, []byte("x"), false) || !c.SendStream(tc.id, tc.limit-1, []byte("x"), false) {
			t.Fatalf("stream %d limit %d", tc.id, tc.limit)
		}
	}
	c.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FrameMaxStreamData, StreamID: 1, MaxStreamData: 9}}, now)
	if !c.SetPeerStreamDataLimits(2, 5, 4) || st.SendMaxData != 9 ||
		c.ResetStreamAt(7, 7, 5, 0) || !c.ResetStreamAt(7, 7, 4, 0) {
		t.Fatal("per-stream increase or reset final size")
	}
}

func TestFeedbackResetPreservesPromisedPrefix(t *testing.T) {
	for _, prefix := range []string{"", "abcd"} {
		c := newReliableResetConn(t, nil, 16, 1, 1, 8)
		if len(prefix) != 0 && !c.SendStream(3, 0, []byte("ab"), false) {
			t.Fatal("first prefix")
		}
		size := uint64(len(prefix))
		if !c.ResetStreamAt(3, 7, size, size) {
			t.Fatal("initial reset")
		}
		if size > 0 && !c.SendStream(3, 2, []byte("cd"), false) {
			t.Fatal("remaining prefix")
		}
		c.Scheduler.Reset()
		if !c.ResetStreamAt(3, 7, size, size) || !c.Scheduler.Pending() {
			t.Fatal("admitted reset lost on retry")
		}
		now := time.Unix(1, 0)
		packet, pn := c.Tick(now)
		var body []byte
		count := 0
		for _, f := range decodedFrames(t, packet) {
			if f.Type.IsStream() {
				body = append(body, f.Data...)
			}
			if f.Type == zqic.FrameResetStreamAt && f.FinalSize == size && f.Offset == size {
				count++
			}
		}
		st := c.Streams.Get(3)
		if count != 1 || string(body) != prefix || st.IsTerminal() {
			t.Fatalf("reset=%d prefix=%q terminal=%t", count, body, st.IsTerminal())
		}
		receiveACK(c, 0, pn, pn, now.Add(time.Millisecond))
		if !st.IsTerminal() || c.Scheduler.Pending() {
			t.Fatal("acknowledged prefix and reset did not settle")
		}
	}
}

func TestFeedbackMixedACKTimestamp(t *testing.T) {
	c := zqic.NewConn(nil, 0, 0, 0)
	now := time.Unix(1, 0)
	lo := sendPing(t, c, now)
	var hi int64
	for i := 1; i <= 20; i++ {
		c.ScheduleACK(0, 0)
		var packet []byte
		packet, hi = c.Tick(now.Add(time.Duration(i) * time.Millisecond))
		if fs := decodedFrames(t, packet); len(fs) != 1 || fs[0].Type != zqic.FrameACK {
			t.Fatal("expected ACK-only output", fs)
		}
	}
	receiveACK(c, 0, lo, hi, now.Add(40*time.Millisecond))
	if c.Loss.SmoothedRTT() != 20*time.Millisecond || c.Congestion.BytesInFlight() != 0 {
		t.Fatal("mixed ACK", c.Loss.SmoothedRTT(), c.Congestion.BytesInFlight())
	}
	receiveACK(c, 1, lo, hi, now.Add(time.Second))
	next := sendPing(t, c, now.Add(2*time.Second))
	c.ScheduleACK(0, 0)
	_, only := c.Tick(now.Add(2*time.Second + time.Millisecond))
	receiveACK(c, 2, only, only, now.Add(3*time.Second))
	receiveACK(c, 3, next, only, now.Add(4*time.Second))
	if c.Loss.SmoothedRTT() != 20*time.Millisecond {
		t.Fatal("largest packet acknowledged twice", c.Loss.SmoothedRTT())
	}
}

func TestFeedbackPeerACKDelayBound(t *testing.T) {
	for _, tc := range []struct {
		state zqic.ConnState
		limit int
		want  time.Duration
	}{{zqic.ConnEstablished, -1, 18125 * time.Microsecond},
		{zqic.ConnEstablished, 10, 20 * time.Millisecond},
		{zqic.ConnEstablished, 0, 21250 * time.Microsecond},
		{zqic.ConnHandshake, 10, 13750 * time.Microsecond}} {
		c := zqic.NewConn(nil, 0, 0, 0)
		c.State = tc.state
		if tc.limit >= 0 && !c.SetPeerMaxACKDelay(uint64(tc.limit)) || c.SetPeerMaxACKDelay(1<<14) {
			t.Fatal("ACK delay parameter")
		}
		now := time.Unix(1, 0)
		first := sendPing(t, c, now)
		receiveACK(c, 0, first, first, now.Add(10*time.Millisecond))
		last := sendPing(t, c, now.Add(20*time.Millisecond))
		ack := zqic.AckFrame{LargestAcked: last, AckDelay: 7500, Ranges: []zqic.ResolvedRange{{Smallest: last, Largest: last}}}
		c.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FrameACK, AckFrame: &ack}}, now.Add(120*time.Millisecond))
		if got := c.Loss.SmoothedRTT(); got != tc.want {
			t.Fatalf("state=%v limit=%d RTT=%v want %v", tc.state, tc.limit, got, tc.want)
		}
	}
}

func TestEndpointACKDelayAtConfirmation(t *testing.T) {
	const firstRTT = 10 * time.Millisecond
	const secondRTT = 100 * time.Millisecond
	const peerMax = 25 * time.Millisecond
	for _, tc := range []struct {
		name      string
		role      zqic.Role
		confirmed bool
		reported  time.Duration
		subtract  time.Duration
	}{
		{"client awaiting confirmation", zqic.ClientRole, false, 60 * time.Millisecond, 60 * time.Millisecond},
		{"client minimum RTT", zqic.ClientRole, false, secondRTT, 0},
		{"confirmed client", zqic.ClientRole, true, 60 * time.Millisecond, peerMax},
		{"confirmed server", zqic.ServerRole, true, 60 * time.Millisecond, peerMax},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := routedCIDRole(t, tc.role, 2)
			var draft [1200]byte
			publish := func() (zqic.DatagramAttempt, int) {
				t.Helper()
				if err := x.flight.QueueDatagram(nil); err != nil {
					t.Fatal(err)
				}
				out, err := x.ep.Prepare(draft[:], x.now)
				if err != nil || out.Conn != x.ref {
					t.Fatal("prepare", out.Conn, err)
				}
				return appPublish(t, out.PreparedDatagram, x.now), out.Size
			}
			target, size := publish()
			appSent(t, target, size)
			x.now = x.now.Add(firstRTT)
			x.open("aa", x.ref, nil, handshakeACK(0, 0)...)

			target, size = publish()
			x.now = x.now.Add(secondRTT)
			if tc.confirmed && tc.role == zqic.ClientRole {
				x.open("aa", x.ref, nil, byte(zqic.FrameHandshakeDone))
			}
			var wireACK [32]byte
			n := zqic.EncodeAckFrame(wireACK[:], zqic.AckFrame{
				LargestAcked: 1, AckDelay: int64(tc.reported / (8 * time.Microsecond)),
				Ranges: []zqic.ResolvedRange{{Smallest: 1, Largest: 1}},
			})
			x.open("aa", x.ref, nil, wireACK[:n]...)
			x.now = x.now.Add(20 * time.Millisecond)
			x.ep.Service(x.now, false)
			appSent(t, target, size)
			if x.flight.BytesInFlight() != 0 || x.flight.HandshakeConfirmed() != tc.confirmed {
				t.Fatal("ACK settlement", x.flight.BytesInFlight(), x.flight.HandshakeConfirmed())
			}
			if !tc.confirmed {
				x.open("aa", x.ref, nil, byte(zqic.FrameHandshakeDone))
			}

			target, size = publish()
			appSent(t, target, size)
			estimate := zqic.NewLossDetector()
			estimate.UpdateRTT(0, firstRTT)
			estimate.UpdateRTT(tc.subtract, secondRTT)
			want := estimate.PTO() + peerMax
			if at, ok := x.ep.Service(x.now, false); !ok || at.Sub(x.now) != want {
				t.Fatalf("next probe in %v (armed %t), want %v", at.Sub(x.now), ok, want)
			}
		})
	}
}

func TestFeedbackPathACK(t *testing.T) {
	c := zqic.NewConn(nil, 0, 0, 0)
	c.PathMgr = zqic.NewPathManager(c.Congestion)
	p0 := c.PathMgr.Get(0)
	cc := zqic.NewNewReno()
	p := c.PathMgr.Add(1, cc)
	now := time.Unix(1, 0)
	p0.RecordSent(17, true, now)
	first, ok := p.RecordSent(40, true, now)
	last, ok2 := p.RecordSent(83, true, now)
	if !ok || !ok2 || first != 0 || last != 1 {
		t.Fatal("path allocation", first, last)
	}
	window := cc.CongestionWindow()
	ack := zqic.AckFrame{LargestAcked: first, Ranges: []zqic.ResolvedRange{{Smallest: first, Largest: first}}}
	frame := zqic.ParsedFrame{Type: zqic.FramePathACKECN, StreamID: 1, AckFrame: &ack}
	for i := range 2 {
		c.OnPacketReceived(int64(i), []zqic.ParsedFrame{frame}, now.Add(time.Millisecond))
		if cc.BytesInFlight() != 83 || cc.CongestionWindow() != window || c.Congestion.BytesInFlight() != 17 {
			t.Fatal("path flight or duplicate feedback", cc.BytesInFlight(), cc.CongestionWindow())
		}
	}
	only, _ := p.RecordSent(5, false, now.Add(2*time.Millisecond))
	ack = zqic.AckFrame{LargestAcked: only, Ranges: []zqic.ResolvedRange{{Smallest: last, Largest: only}}}
	c.OnPacketReceived(2, []zqic.ParsedFrame{frame}, now.Add(3*time.Millisecond))
	if cc.BytesInFlight() != 0 || p.SmoothedRTT() != time.Millisecond || p.PNState().LargestAcked != only {
		t.Fatal("per-path mixed ACK", cc.BytesInFlight(), p.SmoothedRTT())
	}
	// One registered initial path can alternate owner-built and Tick output.
	c.ScheduleACK(0, 0)
	_, hi := c.Tick(now.Add(4 * time.Millisecond))
	if hi != 1 {
		t.Fatal("Tick reused the owner's path-zero packet number", hi)
	}
	receiveACK(c, 3, 0, hi, now.Add(9*time.Millisecond))
	if c.Congestion.BytesInFlight() != 0 || c.Loss.SmoothedRTT() != 5*time.Millisecond {
		t.Fatal("ordinary ACK of path zero", c.Congestion.BytesInFlight(), c.Loss.SmoothedRTT())
	}
	lo := sendPing(t, c, now.Add(10*time.Millisecond))
	hi, _ = p0.RecordSent(5, false, now.Add(11*time.Millisecond))
	ack = zqic.AckFrame{LargestAcked: hi, Ranges: []zqic.ResolvedRange{{Smallest: lo, Largest: hi}}}
	c.OnPacketReceived(4, []zqic.ParsedFrame{{Type: zqic.FramePathACK, StreamID: 0, AckFrame: &ack}}, now.Add(16*time.Millisecond))
	if hi != lo+1 || c.Congestion.BytesInFlight() != 0 || c.Loss.SmoothedRTT() != 5*time.Millisecond {
		t.Fatal("PATH_ACK of Tick output", lo, hi, c.Loss.SmoothedRTT())
	}
}

func TestFeedbackPathStatus(t *testing.T) {
	c := zqic.NewConn(nil, 0, 0, 0)
	c.PathMgr = zqic.NewPathManager(c.Congestion)
	path := c.PathMgr.Add(1, zqic.NewNewReno())
	for i, tc := range []struct {
		seq  uint64
		ft   zqic.FrameType
		want zqic.PathStatus
	}{{2, zqic.FramePathStatusBackup, zqic.PathStandby}, {1, zqic.FramePathStatusAvailable, zqic.PathStandby},
		{2, zqic.FramePathStatusAvailable, zqic.PathStandby}, {3, zqic.FramePathStatusAvailable, zqic.PathAvailable}} {
		c.OnPacketReceived(int64(i), []zqic.ParsedFrame{{Type: tc.ft, StreamID: 1, Sequence: tc.seq}}, time.Time{})
		if path.Status != tc.want {
			t.Fatalf("sequence %d status %v", tc.seq, path.Status)
		}
	}
}

func TestFeedbackPathSendCapacity(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(1, cc)
	now := time.Unix(1, 0)
	for i := range 256 {
		if pn, ok := p.RecordSent(1, true, now); !ok || pn != int64(i) {
			t.Fatal("early refusal", i, pn)
		}
	}
	if pn, ok := p.RecordSent(1, true, now); ok || pn != -1 || cc.BytesInFlight() != 256 {
		t.Fatal("capacity refusal changed flight", pn)
	}
	if pn, ok := p.RecordSent(5, false, now); !ok || pn != 256 || cc.BytesInFlight() != 256 {
		t.Fatal("ACK-only send used flight credit", pn)
	}
	ack := zqic.AckFrame{LargestAcked: 0, Ranges: []zqic.ResolvedRange{{Smallest: 0, Largest: 0}}}
	p.OnACK(&ack, now.Add(time.Millisecond))
	if pn, ok := p.RecordSent(3, true, now); !ok || pn != 257 || cc.BytesInFlight() != 258 {
		t.Fatal("freed slot or number reuse", pn, cc.BytesInFlight())
	}
}

func TestFeedbackPathResponses(t *testing.T) {
	c := zqic.NewConn(nil, 0, 0, 0)
	c.Migration = zqic.NewMigrationController()
	now := time.Unix(1, 0)
	probe := func(n byte) {
		data := [8]byte{n}
		c.OnPacketReceived(int64(n), []zqic.ParsedFrame{{Type: zqic.FramePathChallenge, Data: data[:]}}, now)
	}
	for n := byte(1); n <= 5; n++ {
		probe(n)
	}
	c.Scheduler.Reset()
	var tokens []byte
	for range 5 {
		packet, _ := c.Tick(now)
		fs := decodedFrames(t, packet)
		if len(fs) != 1 || fs[0].Type != zqic.FramePathResponse {
			t.Fatal("expected one response per packet", fs)
		}
		tokens = append(tokens, fs[0].PathData[0])
		if len(tokens) == 1 {
			probe(6)
		}
	}
	if !slices.Equal(tokens, []byte{1, 2, 3, 4, 6}) || c.Scheduler.Pending() {
		t.Fatal("response reservations", tokens)
	}
}

func TestFeedbackReplacementCID(t *testing.T) {
	c := zqic.NewConn(nil, 0, 0, 0)
	for _, b := range []byte{1, 2} {
		id, _ := zqic.NewConnID([]byte{b})
		c.LocalCIDs.Add(id)
	}
	calls := 0
	c.CIDGen = zqic.NewRandomCIDGenerator(2, func(b []byte) {
		calls++
		for i := range b {
			b[i] = byte(calls + i)
		}
	})
	now := time.Unix(1, 0)
	retire := zqic.ParsedFrame{Type: zqic.FrameRetireConnectionID, Sequence: 0}
	c.OnPacketReceived(0, []zqic.ParsedFrame{retire}, now)
	c.Scheduler.Reset()
	packet, original := c.Tick(now)
	wire := bytes.Clone(packet)
	fs := decodedFrames(t, packet)
	if len(fs) != 1 || fs[0].Type != zqic.FrameNewConnectionID || fs[0].Sequence != 2 ||
		fs[0].RetirePrior != 0 || !bytes.Equal(fs[0].ConnID, []byte{1, 2}) || fs[0].ResetToken[15] != 17 || calls != 2 {
		t.Fatalf("replacement CID %x calls %d", packet, calls)
	}
	peer := zqic.NewConn(nil, 0, 0, 0)
	issued, err := fs[0].ParsedFrameChecked()
	if err != nil {
		t.Fatal(err)
	}
	peer.OnPacketReceived(0, []zqic.ParsedFrame{issued}, now)
	if id, ok := peer.RemoteCIDs.Find(2); !ok || !bytes.Equal(id.Bytes(), fs[0].ConnID) {
		t.Fatal("receiver could not install replacement", id)
	}
	c.LocalCIDs.Compact()
	for range 3 {
		sendPing(t, c, now)
	}
	receiveACK(c, 1, 3, 3, now.Add(time.Millisecond))
	resend, copyPN := c.Tick(now.Add(time.Millisecond))
	if copyPN != 4 || !bytes.Equal(resend, wire) || calls != 2 {
		t.Fatal("CID changed on loss", copyPN, resend, wire)
	}
	receiveACK(c, 2, original, original, now.Add(2*time.Millisecond))
	if c.Congestion.BytesInFlight() < len(wire) {
		t.Fatal("late ACK discharged retry packet")
	}
	receiveACK(c, 3, 1, copyPN, now.Add(2*time.Millisecond))
	c.OnPacketReceived(4, []zqic.ParsedFrame{retire}, now)
	if c.Scheduler.Pending() || c.Congestion.BytesInFlight() != 0 || c.LocalCIDs.Active() != 2 || calls != 2 {
		t.Fatal("replacement duplicated after delivery")
	}
}

func TestFeedbackRetireReplacement(t *testing.T) {
	c := zqic.NewConn(nil, 0, 0, 0)
	id, _ := zqic.NewConnID([]byte{1})
	c.LocalCIDs.Add(id)
	var generation byte
	c.CIDGen = zqic.NewLBCIDGenerator(0, []byte{4}, 4, nil, func(b []byte) {
		generation++
		for i := range b {
			b[i] = generation
		}
	})
	now := time.Unix(1, 0)
	retire := func(incoming int64, seq uint64, at time.Time) {
		c.OnPacketReceived(incoming, []zqic.ParsedFrame{{Type: zqic.FrameRetireConnectionID, Sequence: seq}}, at)
	}
	retire(0, 0, now)
	// Leave one byte in the packet budget. Issuance must wait intact.
	reserved := c.Congestion.CongestionWindow() - 1
	c.Congestion.OnPacketSent(reserved, now)
	if b, _ := c.Tick(now); len(b) != 0 || !c.Scheduler.Pending() {
		t.Fatal("short packet lost the announcement")
	}
	c.Congestion.OnPacketAcked(reserved, now, now)
	b, pn := c.Tick(now)
	first := decodedFrames(t, b)
	if len(first) != 1 || first[0].Sequence != 1 || pn != 0 {
		t.Fatal("first replacement", first, pn)
	}
	for range 3 {
		sendPing(t, c, now)
	}
	receiveACK(c, 1, 3, 3, now.Add(time.Millisecond))
	// The peer can retire a CID it received even if its ACK was lost.
	retire(2, 1, now.Add(time.Millisecond))
	c.Scheduler.Reset()
	b, _ = c.Tick(now.Add(time.Millisecond))
	next := decodedFrames(t, b)
	if len(next) != 1 || next[0].Type != zqic.FrameNewConnectionID || next[0].Sequence != 2 || next[0].ResetToken[0] != 4 {
		t.Fatal("retired CID retried or next CID lost", next)
	}
	// A structured ID can be formed without a nonce. It still needs a token.
	c.CIDGen = zqic.NewLBCIDGenerator(0, []byte{9}, 2, nil, nil)
	retire(3, 2, now.Add(time.Millisecond))
	if c.LocalCIDs.Active() != 0 || c.Scheduler.Pending() {
		t.Fatal("created an unadvertisable replacement")
	}
}

func TestFeedbackRejectedRequest(t *testing.T) {
	h := newFinalSizeHandler()
	var finalSizes int
	h.observe = func(id zqic.StreamID, size uint64) {
		finalSizes++
		if id != 0 || size != 1 {
			t.Fatal("unexpected final size", id, size)
		}
	}
	// Even with permission for RESET_STREAM_AT, rejection precedes the peer stop.
	c := newReliableResetConn(t, h, 64, 4, 0, 64)
	h3 := zqic.NewH3ConnStateWithRole(zqic.H3Settings{}, zqic.H3EndpointServer)
	c.H3State = &h3
	now := time.Unix(1, 0)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: 0, Data: []byte("a"), Fin: true}}, now)
	var out [16]byte
	if h3.EncodeGoaway(out[:], 4) == 0 || h3.ActiveStreams() != 1 {
		t.Fatal("request or cutoff")
	}
	c.OnPacketReceived(1, []zqic.ParsedFrame{
		{Type: zqic.FrameStopSending, StreamID: 4, ErrorCode: 7},
		{Type: zqic.FrameStream, StreamID: 4, Data: []byte("skip")},
	}, now)
	c.OnPacketReceived(2, []zqic.ParsedFrame{
		{Type: zqic.FrameResetStream, StreamID: 4, FinalSize: 4, ErrorCode: uint64(zqic.H3RequestCancelled)},
		{Type: zqic.FrameStream, StreamID: 8, Data: []byte("b"), Fin: true},
	}, now)
	if finalSizes != 1 || c.FlowCtrl.Consumed() != 6 {
		t.Fatal("final size notifications and charged bytes", finalSizes, c.FlowCtrl.Consumed())
	}
	if h3.ActiveStreams() != 1 || h.resetCode != 0 || h.stopSendingSeen != 0 ||
		string(h.streamData) != "a" || c.SendStream(4, 0, nil, true) {
		t.Fatal("rejected request leaked into the application or lost transport credit")
	}
	if !c.SendStream(0, 0, nil, true) {
		t.Fatal("response FIN")
	}
	packet, pn := c.Tick(now)
	rejection := false
	for _, f := range decodedFrames(t, packet) {
		if f.Type == zqic.FrameResetStream && f.StreamID == 4 && f.ErrorCode == uint64(zqic.H3RequestRejected) {
			rejection = true
		}
	}
	receiveACK(c, 3, pn, pn, now.Add(time.Millisecond))
	c.Tick(now.Add(time.Millisecond))
	if !rejection || h3.ActiveStreams() != 0 || h3.DrainState() != zqic.H3DrainClosed ||
		c.Streams.Get(4) != nil || c.Streams.Get(8) != nil {
		t.Fatal("rejected stream or accepted exchange failed to retire")
	}
}

func TestFeedbackLocalGoaway(t *testing.T) {
	for _, role := range []zqic.H3EndpointRole{zqic.H3EndpointClient, zqic.H3EndpointServer} {
		h := zqic.NewH3ConnStateWithRole(zqic.H3Settings{}, role)
		h.StreamOpened()
		peerRole := zqic.H3EndpointClient
		if role == peerRole {
			peerRole = zqic.H3EndpointServer
		}
		peer := zqic.NewH3ConnStateWithRole(zqic.H3Settings{}, peerRole)
		var wire [32]byte
		for _, id := range []uint64{8, 8, 4} {
			if h.EncodeGoaway(wire[:1], 0) != 0 {
				t.Fatal("short buffer committed cutoff")
			}
			n := h.EncodeGoaway(wire[:], id)
			if n == 0 {
				t.Fatalf("valid GOAWAY role %v id %d", role, id)
			}
			f, _, err := zqic.ParseH3Frame(wire[:n])
			if err != nil || peer.OnGoawayFrame(f.Payload) != 0 {
				t.Fatal("invalid emitted GOAWAY", id)
			}
		}
		before := wire
		if h.EncodeGoaway(wire[:], 8) != 0 || wire != before || h.EncodeGoaway(wire[:], 0) == 0 {
			t.Fatal("cutoff progression", role)
		}
	}
}
