// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func ownerConn(t *testing.T, local zqic.TransportParams) *zqic.Conn {
	t.Helper()
	peer := zqic.DefaultTransportParams()
	peer.InitialMaxPathID = local.InitialMaxPathID
	c, err := zqic.NewConnWithParams(nil, &local, &peer, 8)
	if err != nil {
		t.Fatal(err)
	}
	c.State = zqic.ConnEstablished
	return c
}

func TestOwnerPublishedGrants(t *testing.T) {
	c := ownerConn(t, zqic.DefaultTransportParams())
	now := time.Unix(20, 0)
	c.Scheduler.EnqueueMaxData(8)
	c.Scheduler.EnqueueMaxData(1)
	c.Scheduler.EnqueueMaxStreamsBidi(2)
	c.Scheduler.EnqueueMaxStreamsBidi(1)
	c.Scheduler.EnqueueMaxStreamsUni(2)
	if c.FlowCtrl.MaxData() != 0 {
		t.Fatal("connection limit advanced before output")
	}
	held := c.Congestion.CongestionWindow() - 1
	c.Congestion.OnPacketSent(held, now)
	if out, _ := c.Tick(now); len(out) != 0 || c.FlowCtrl.MaxData() != 0 {
		t.Fatal("one byte of packet budget committed a grant")
	}
	c.Congestion.OnPacketAcked(held, now, now)
	out, grantPN := c.Tick(now)
	frames := decodedFrames(t, out)
	if len(frames) != 3 || frames[0].ParsedFrame().MaxData != 8 ||
		frames[1].Type != zqic.FrameMaxStreamsBidi || frames[1].StreamID != 2 ||
		frames[2].Type != zqic.FrameMaxStreamsUni || frames[2].StreamID != 2 {
		t.Fatal("published grants", frames)
	}
	// Opening the second stream also opens the first stream of that type.
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: 4}, {Type: zqic.FrameStream, StreamID: 6}}, now)
	for _, id := range []uint64{0, 2} {
		if c.Scheduler.EnqueueMaxStreamData(id, 9) || !c.Scheduler.EnqueueMaxStreamData(id, 4) ||
			!c.Scheduler.EnqueueMaxStreamData(id, 1) || c.Streams.Get(zqic.StreamID(id)).RecvMaxData != 0 {
			t.Fatalf("stream %d grant admission", id)
		}
	}
	if c.Scheduler.EnqueueMaxStreamData(3, 1) || c.Scheduler.EnqueueMaxStreamData(8, 1) {
		t.Fatal("grant on a send-only or unopened stream")
	}
	c.Scheduler.Reset()
	out, streamPN := c.Tick(now)
	frames = decodedFrames(t, out)
	if len(frames) != 2 || frames[0].ParsedFrame().MaxStreamData != 4 || frames[1].ParsedFrame().MaxStreamData != 4 {
		t.Fatal("stream grants", frames)
	}
	// A later packet's ACK declares both grant carriers lost.
	last := streamPN
	for range 3 {
		last = sendPing(t, c, now)
	}
	receiveACK(c, 1, last, last, now)
	out, _ = c.Tick(now)
	frames = decodedFrames(t, out)
	seen := map[zqic.FrameType]int{}
	for _, f := range frames {
		p := f.ParsedFrame()
		switch p.Type {
		case zqic.FrameMaxData:
			if p.MaxData == 8 {
				seen[p.Type]++
			}
		case zqic.FrameMaxStreamData:
			if p.MaxStreamData == 4 {
				seen[p.Type]++
			}
		case zqic.FrameMaxStreamsBidi, zqic.FrameMaxStreamsUni:
			if p.StreamID == 2 {
				seen[p.Type]++
			}
		}
	}
	if grantPN >= streamPN || len(seen) != 4 || seen[zqic.FrameMaxStreamData] != 2 {
		t.Fatal("loss did not preserve all published maxima", frames)
	}
	c.OnPacketReceived(2, []zqic.ParsedFrame{
		{Type: zqic.FrameStream, Data: []byte("abcd")}, {Type: zqic.FrameStream, StreamID: 2, Data: []byte("efgh")},
	}, now)
	if c.State != zqic.ConnEstablished || c.FlowCtrl.Consumed() != 8 {
		t.Fatal("peer could not spend its grants")
	}
	if !c.Scheduler.EnqueueMaxStreamData(0, 8) {
		t.Fatal("open receive direction refused a backed grant")
	}
	c.OnPacketReceived(3, []zqic.ParsedFrame{{Type: zqic.FrameStream, Offset: 4, Fin: true}}, now)
	if c.Scheduler.EnqueueMaxStreamData(0, 8) {
		t.Fatal("accepted new credit after FIN")
	}
	out, _ = c.Tick(now)
	for _, f := range decodedFrames(t, out) {
		if f.Type == zqic.FrameMaxStreamData && f.StreamID == 0 {
			t.Fatal("published a pending grant after FIN")
		}
	}
}

func TestReceiveByteGrantByFrame(t *testing.T) {
	for _, tc := range []struct {
		name    string
		data    string
		blocked bool
	}{{"window", "abcdef", false}, {"blocked", "a", true}} {
		t.Run(tc.name, func(t *testing.T) {
			local := zqic.DefaultTransportParams()
			local.InitialMaxData, local.InitialMaxStreamDataBR, local.InitialMaxStreamsBidi = 12, 8, 1
			c := ownerConn(t, local)
			now := time.Unix(20, 0)
			input := []zqic.ParsedFrame{{Type: zqic.FrameStream, Data: []byte(tc.data)}}
			if tc.blocked {
				input = append(input, zqic.ParsedFrame{Type: zqic.FrameDataBlocked, MaxData: 12},
					zqic.ParsedFrame{Type: zqic.FrameStreamDataBlocked, MaxData: 8})
			}
			c.OnPacketReceived(0, input, now)
			st := c.Streams.Get(0)
			c.Scheduler.Reset()
			if out, pn := c.TickPathWithLimit(0, now, 1); len(out) != 0 || pn != -1 || c.FlowCtrl.MaxData() != 12 || st.RecvMaxData != 8 {
				t.Fatalf("short packet %x, pn=%d, issued=(%d,%d)", out, pn, c.FlowCtrl.MaxData(), st.RecvMaxData)
			}
			released := uint64(len(tc.data))
			out, pn := c.TickPathWithLimit(0, now, 2)
			fs := decodedFrames(t, out)
			if pn != 0 || len(fs) != 1 || fs[0].Type != zqic.FrameMaxData || fs[0].Length != 12+released ||
				c.FlowCtrl.Available() != 12 || st.RecvMaxData != 8 {
				t.Fatalf("connection grant %x, available=%d, stream limit=%d", out, c.FlowCtrl.Available(), st.RecvMaxData)
			}
			out, pn = c.TickPathWithLimit(0, now, 3)
			fs = decodedFrames(t, out)
			if pn != 1 || len(fs) != 1 || fs[0].Type != zqic.FrameMaxStreamData || fs[0].StreamID != 0 ||
				fs[0].Length != 8+released || st.RecvMaxData != 8+released {
				t.Fatalf("stream grant %x, issued=%d", out, st.RecvMaxData)
			}
		})
	}
}

func TestPeerStreamRetirementGrants(t *testing.T) {
	for _, tc := range []struct {
		name    string
		offer   uint64
		blocked bool
		want    uint64
	}{
		{"two retirements", 0, false, 4},
		{"outstanding grant", 10, false, 12},
		{"blocked at issued count", 0, true, 18},
		{"pending at ceiling", zqic.MaxStreamsLimit - 1, false, zqic.MaxStreamsLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(21, 0)
			c := zqic.NewConn(nil, 0, 1, 2)
			if tc.offer != 0 {
				c.Scheduler.EnqueueMaxStreamsUni(tc.offer)
			}
			fin := []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: 2, Fin: true}, {Type: zqic.FrameStream, StreamID: 6, Fin: true}}
			c.OnPacketReceived(0, fin, now)
			if out, pn := c.TickPathWithLimit(0, now, 1); pn != -1 || len(out) != 0 || c.Streams.Len() != 0 {
				t.Fatalf("retiring streams with one byte: pn=%d streams=%d", pn, c.Streams.Len())
			}
			c.OnPacketReceived(1, fin, now)
			if tc.blocked {
				atLimit := []zqic.ParsedFrame{{Type: zqic.FrameStreamsBlockedUni, StreamID: 2}}
				c.OnPacketReceived(2, atLimit, now)
				c.OnPacketReceived(3, atLimit, now)
			}
			c.Scheduler.Reset()
			out, pn := c.Tick(now)
			fs := decodedFrames(t, out)
			if pn != 0 || len(fs) != 1 || fs[0].Type != zqic.FrameMaxStreamsUni || fs[0].StreamID != tc.want {
				t.Fatalf("numbered %x, want MAX_STREAMS_UNI(%d)", out, tc.want)
			}
			c.OnPacketReceived(4, []zqic.ParsedFrame{{Type: zqic.FrameStreamsBlockedUni, StreamID: 2}}, now)
			if c.Scheduler.Pending() {
				t.Fatal("queued a grant for a superseded count")
			}
		})
	}
}

func TestOwnerPathValidationOutput(t *testing.T) {
	local := zqic.DefaultTransportParams()
	local.InitialMaxPathID = 1
	c := ownerConn(t, local)
	now := time.Unix(20, 0)
	cc := zqic.NewNewReno()
	p := c.PathMgr.Add(1, cc)
	token := [8]byte{5, 7, 4}
	p.InitiateValidation([8]byte{8}, now)
	pn, ok := p.RecordSent(cc.CongestionWindow(), true, now)
	if !ok {
		t.Fatal("path send")
	}
	c.OnPathPacketReceived(1, 0, []zqic.ParsedFrame{{Type: zqic.FramePathChallenge, Data: token[:]}}, now)
	if b, _ := c.Tick(now); len(b) != 0 {
		t.Fatal("echo on a different path")
	}
	if b, _ := c.TickPath(1, now); len(b) != 0 {
		t.Fatal("echo exceeded congestion window")
	}
	c.OnPathPacketReceived(0, 0, []zqic.ParsedFrame{contractACK(1, pn, pn)}, now)
	c.Scheduler.EnqueuePing()
	out, responsePN := c.TickPath(1, now)
	fs := decodedFrames(t, out)
	if len(fs) != 1 || fs[0].Type != zqic.FramePathResponse || fs[0].PathData != token ||
		responsePN != pn+1 || cc.BytesInFlight() != len(out) || p.IsValidated() {
		t.Fatal("validation-only packet", fs, responsePN, cc.BytesInFlight())
	}
	if c.PathMgr.Remove(1) || c.PathMgr.Add(1, cc) != nil {
		t.Fatal("detached a live space")
	}
	c.OnPathPacketReceived(0, 1, []zqic.ParsedFrame{contractACK(1, responsePN, responsePN)}, now)
	if cc.BytesInFlight() != 0 {
		t.Fatal("response feedback missed its path")
	}
	out, _ = c.Tick(now)
	if fs := decodedFrames(t, out); len(fs) != 1 || fs[0].Type != zqic.FramePing {
		t.Fatal("ordinary output lost", fs)
	}
	pm := zqic.NewPathManager(c.Congestion)
	standalone := pm.Add(1, cc)
	if !pm.Remove(1) || pm.Add(1, cc) != nil {
		t.Fatal("retired standalone ID was reused")
	}
	if _, ok := standalone.RecordSent(1, true, now); ok {
		t.Fatal("retired standalone handle issued a packet number")
	}
}

func TestOwnerInitialACKPolicy(t *testing.T) {
	for _, mp := range []uint64{0, 1} {
		local := zqic.DefaultTransportParams()
		local.InitialMaxPathID, local.MaxAckDelay = mp, 5
		c := ownerConn(t, local)
		if c.AckMgr == nil {
			t.Fatal("initial ACK manager missing")
		}
		if mp == 0 {
			c.AckMgr = zqic.NewAckManager()
		}
		now := time.Unix(20, 0)
		ping := []zqic.ParsedFrame{{Type: zqic.FramePing}}
		c.OnPacketReceived(0, ping, now)
		if b, _ := c.Tick(now.Add(5*time.Millisecond - time.Nanosecond)); len(b) != 0 {
			t.Fatal("early ACK")
		}
		b, _ := c.Tick(now.Add(5 * time.Millisecond))
		if len(b) == 0 {
			t.Fatal("missed advertised deadline", mp)
		}
		if !c.AckMgr.OnAckFrequency(zqic.AckFreqFrame{RequestMaxAckDelay: 2000, AckElicitingThreshold: 4}) {
			t.Fatal("ACK frequency setup")
		}
		now = now.Add(time.Second)
		c.OnPacketReceived(1, ping, now)
		if b, _ = c.Tick(now.Add(2 * time.Millisecond)); len(b) == 0 {
			t.Fatal("negotiated ACK frequency overwritten")
		}
	}
}

func ownerPushPair(t *testing.T, maxID uint64) (*zqic.H3ConnState, *zqic.H3ConnState) {
	t.Helper()
	client := zqic.NewH3ConnState(zqic.H3Settings{})
	server := zqic.NewH3ConnStateWithRole(zqic.H3Settings{}, zqic.H3EndpointServer)
	client.OnSettingsFrame(nil)
	server.OnSettingsFrame(nil)
	var buf [16]byte
	n := client.EncodeMaxPushID(buf[:], maxID)
	f, _, err := zqic.ParseH3Frame(buf[:n])
	if err != nil || server.ProcessControlFrame(f) != 0 {
		t.Fatal("push grant", err)
	}
	return &client, &server
}

func TestOwnerPushFieldIdentity(t *testing.T) {
	client, server := ownerPushPair(t, 8)
	fields := []zqic.QpackEntry{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/"}, {Name: ":authority", Value: "www.example.com"}}
	enc := zqic.NewQpackEncoder(0)
	var first, alt, dst [128]byte
	n := enc.EncodeFieldSection(first[:], fields)
	prefix := enc.EncodeFieldSection(alt[:], fields[:3])
	// RFC 7541 C.4.1 Huffman encoding of www.example.com, with a static name reference.
	alternate := append(alt[:prefix], 0x50, 0x8c, 0xf1, 0xe3, 0xc2, 0xe5, 0xf2, 0x3a, 0x6b, 0xa0, 0xab, 0x90, 0xf4, 0xff)
	for _, raw := range [][]byte{first[:n], alternate} {
		written := server.EncodePushPromise(dst[:], 0, raw)
		f, _, err := zqic.ParseH3Frame(dst[:written])
		if err != nil || client.ProcessRequestFrame(f) != 0 {
			t.Fatal("equivalent fields refused", err)
		}
	}
	fields[0], fields[1] = fields[1], fields[0]
	n = enc.EncodeFieldSection(first[:], fields)
	saved := dst
	for _, section := range []string{"\x00", "\x00\x00\x21", "\x00\x00\x29\xff\x00", "\x00\x00\x21x\x81\xff"} {
		if server.EncodePushPromise(dst[:], 0, []byte(section)) != 0 || saved != dst {
			t.Fatal("invalid repeat changed a live promise")
		}
	}
	if server.EncodePushPromise(dst[:], 0, first[:n]) != 0 || saved != dst {
		t.Fatal("reordered fields changed a live promise")
	}
	if code := client.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FramePushPromise, Payload: append([]byte{0}, first[:n]...)}); code != zqic.H3GeneralProtocolError {
		t.Fatalf("client accepted inconsistent field order: %#x", code)
	}
	if server.EncodePushPromise(dst[:], 1, []byte{0}) != 0 || server.FinishPush(1) {
		t.Fatal("truncated section committed")
	}
	server.StreamOpened()
	n = client.EncodeGoaway(dst[:], 8)
	goaway, _, err := zqic.ParseH3Frame(dst[:n])
	if err != nil || server.ProcessControlFrame(goaway) != 0 {
		t.Fatal("GOAWAY", err)
	}
	if server.EncodePushPromise(dst[:], 1, alternate) != 0 || server.EncodePushPromise(dst[:], 0, alternate) == 0 {
		t.Fatal("GOAWAY must distinguish new pushes from existing associations")
	}
}

func TestOwnerPushDrainAndSettlement(t *testing.T) {
	client, server := ownerPushPair(t, 3)
	c := newConnWithStreamCredit(nil, 1024, 1, 2)
	c.H3State = server
	now := time.Unix(20, 0)
	var out [128]byte
	server.StreamOpened()
	for id := range uint64(2) {
		n := server.EncodePushPromise(out[:], id, []byte{0, 0})
		promise, _, err := zqic.ParseH3Frame(out[:n])
		if err != nil || client.ProcessRequestFrame(promise) != 0 {
			t.Fatal("promise", err)
		}
	}
	n := server.EncodePushStreamHeader(out[:], 3, 0)
	n += zqic.EncodeH3Frame(out[n:], zqic.H3FrameHeaders, []byte{0, 0, 0xd9}) // 200
	if !c.SendStream(3, 0, out[:n], true) || server.EncodeGoaway(out[:], 4) == 0 {
		t.Fatal("bound push or GOAWAY")
	}
	server.StreamClosedID(0)
	if server.DrainState() != zqic.H3DrainSent || !server.CanOpenStream(3) {
		t.Fatal("open pushes lost on request close")
	}
	if client.EncodeCancelPush(out[:1], 1) != 0 || client.PushCanceled(1) {
		t.Fatal("short cancellation committed")
	}
	n = client.EncodeCancelPush(out[:], 1)
	cancel, _, err := zqic.ParseH3Frame(out[:n])
	if err != nil || server.ProcessControlFrame(cancel) != 0 || !server.PushCanceled(1) {
		t.Fatal("cancel", err)
	}
	wire, pn := c.Tick(now)
	if len(wire) == 0 || server.DrainState() == zqic.H3DrainClosed {
		t.Fatal("push finished before transport settlement")
	}
	receiveACK(c, 0, pn, pn, now)
	if server.DrainState() != zqic.H3DrainClosed || server.FinishPush(0) || !client.FinishPush(0) {
		t.Fatal("last push did not settle exactly once")
	}
}

func TestOwnerPushCutoffAndReset(t *testing.T) {
	client, server := ownerPushPair(t, 8)
	var buf [64]byte
	for id := range uint64(3) {
		n := server.EncodePushPromise(buf[:], id, []byte{0, 0})
		f, _, err := zqic.ParseH3Frame(buf[:n])
		if err != nil || client.ProcessRequestFrame(f) != 0 {
			t.Fatal("promise", id, err)
		}
	}
	n := client.EncodeGoaway(buf[:], 1)
	f, _, err := zqic.ParseH3Frame(buf[:n])
	if err != nil || server.ProcessControlFrame(f) != 0 || server.EncodeGoaway(buf[:], 4) == 0 {
		t.Fatal("GOAWAY", err)
	}
	for _, h := range []*zqic.H3ConnState{client, server} {
		if h.PushCanceled(0) || !h.PushCanceled(1) || !h.PushCanceled(2) || h.DrainState() == zqic.H3DrainClosed {
			t.Fatal("cutoff did not preserve exactly the lower promise")
		}
	}
	c := newReliableResetConn(t, nil, 1024, 1, 1, 1024)
	c.H3State = server
	n = server.EncodePushStreamHeader(buf[:], 3, 0)
	if n == 0 || !c.SendStream(3, 0, buf[:n], false) || !c.ResetStreamAt(3, 7, uint64(n), uint64(n)) {
		t.Fatal("bind and reset push stream")
	}
	now := time.Unix(20, 0)
	wire, pn := c.Tick(now)
	if len(wire) == 0 || server.PushCanceled(0) {
		t.Fatal("push settled before reset acknowledgment")
	}
	receiveACK(c, 0, pn, pn, now)
	if !server.PushCanceled(0) || server.FinishPush(0) || server.DrainState() != zqic.H3DrainClosed {
		t.Fatal("acknowledged reset did not cancel the remaining push")
	}
	if !client.FinishPush(0) || client.DrainState() != zqic.H3DrainClosed {
		t.Fatal("client drain did not finish")
	}
	late := zqic.H3Frame{Type: zqic.H3FramePushPromise, Payload: []byte{1, 0, 0}}
	if client.ProcessRequestFrame(late) != 0 || client.FinishPush(1) || !client.PushCanceled(1) {
		t.Fatal("late promise reopened a canceled push")
	}
}

func TestOwnerPushSlotReuse(t *testing.T) {
	client, server := ownerPushPair(t, zqic.MaxVarint)
	var frame [1024]byte
	enc := zqic.NewQpackEncoder(0)
	var section [512]byte
	n := enc.EncodeFieldSection(section[:], []zqic.QpackEntry{{Name: "x-resource", Value: string(bytes.Repeat([]byte("a"), 256))}})
	raw := section[:n]
	var id uint64
	allocs := testing.AllocsPerRun(1000, func() {
		var fieldBuf [512]byte
		local := fieldBuf[:copy(fieldBuf[:], raw)]
		var frame [1024]byte
		for range 2 {
			size := server.EncodePushPromise(frame[:], id, local)
			f, _, err := zqic.ParseH3Frame(frame[:size])
			if err != nil || client.ProcessRequestFrame(f) != 0 {
				panic("push admission")
			}
		}
		size := server.EncodeCancelPush(frame[:], id)
		f, _, err := zqic.ParseH3Frame(frame[:size])
		if err != nil || client.ProcessControlFrame(f) != 0 || !client.PushCanceled(id) {
			panic("cancel")
		}
		id++
	})
	if allocs != 0 {
		t.Fatalf("warmed push, reassociation and cancellation: %g allocations", allocs)
	}
	if server.EncodePushPromise(frame[:], 0, raw) != 0 || !server.PushCanceled(0) {
		t.Fatal("slot reuse revived an old ID")
	}
	start := id
	for range 32 {
		if server.EncodePushPromise(frame[:], id, raw) == 0 {
			t.Fatal("live slot", id)
		}
		id++
	}
	if server.EncodePushPromise(frame[:], id, raw) != 0 {
		t.Fatal("exceeded simultaneous capacity")
	}
	if server.EncodePushStreamHeader(frame[:], 3, start+8) == 0 || !server.FinishPush(start+8) ||
		server.EncodePushPromise(frame[:], id, raw) == 0 || server.EncodePushStreamHeader(frame[:], 3, id) != 0 {
		t.Fatal("slot reuse lost the push or stream identity")
	}
}
