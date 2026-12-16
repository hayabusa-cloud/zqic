// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"strconv"
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func TestContractDirectionalParams(t *testing.T) {
	local, peer := zqic.DefaultTransportParams(), zqic.DefaultTransportParams()
	local.InitialMaxData, local.InitialMaxStreamsBidi, local.InitialMaxStreamsUni = 8, 1, 1
	local.InitialMaxStreamDataBL, local.InitialMaxStreamDataBR, local.InitialMaxStreamDataUni = 1, 3, 2
	peer.InitialMaxData, peer.InitialMaxStreamDataBL = 2, 2
	c, err := zqic.NewConnWithParams(nil, &local, &peer, 4)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(10, 0)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream, Data: []byte("a")}}, now)
	if c.Streams.Get(0) == nil || c.State == zqic.ConnDraining || c.State == zqic.ConnClosing || c.FlowCtrl.MaxData() != 8 ||
		c.SendFlowCtrl.MaxData() != 2 || c.SendStream(1, 0, nil, true) || !c.SendStream(0, 0, []byte("ok"), true) {
		t.Fatal("asymmetric request/response grants")
	}
	c.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: 2, Offset: 2, Data: []byte("x")}}, now)
	out, _ := c.Tick(now)
	fs := decodedFrames(t, out)
	if len(fs) != 1 || fs[0].ErrorCode != uint64(zqic.FlowControlError) {
		t.Fatalf("unidirectional receive window: %v", fs)
	}
	peer.InitialMaxStreamsBidi, peer.InitialMaxStreamDataBR = 1, 2
	c, err = zqic.NewConnWithParams(nil, &local, &peer, 4)
	if err != nil {
		t.Fatal(err)
	}
	st, err := c.OpenStream()
	if err != nil || st.RecvMaxData != 1 || st.SendMaxData != 2 {
		t.Fatal("local bidirectional limits", err)
	}
	if _, err = zqic.NewConnWithParams(nil, &local, &peer, 2); err == nil {
		t.Fatal("advertised window exceeds receive storage")
	}
}

func contractPaths(t *testing.T, now time.Time) (*zqic.Conn, *zqic.Path) {
	t.Helper()
	c := zqic.NewConn(nil, 4096, 4, 4)
	c.State = zqic.ConnEstablished
	c.PathMgr = zqic.NewPathManager(c.Congestion)
	p := c.PathMgr.Add(1, zqic.NewNewReno())
	p.InitiateValidation([8]byte{}, now)
	if !p.OnPathResponse([8]byte{}, now) {
		t.Fatal("path validation")
	}
	return c, p
}

func contractACK(path uint64, low, high int64) zqic.ParsedFrame {
	return zqic.ParsedFrame{Type: zqic.FramePathACK, StreamID: path, AckFrame: &zqic.AckFrame{
		LargestAcked: high, FirstAckRange: high - low, Ranges: []zqic.ResolvedRange{{Smallest: low, Largest: high}},
	}}
}

func TestContractPathSpaces(t *testing.T) {
	now := time.Unix(10, 0)
	c, p := contractPaths(t, now)
	p0 := c.PathMgr.Get(0)
	if _, ok := p0.RecordSent(40, true, now); !ok {
		t.Fatal("path zero send")
	}
	if _, ok := p.RecordSent(83, true, now); !ok {
		t.Fatal("path one send")
	}
	// Cross the ACK carrier and its subject. Each incoming packet is numbered zero.
	c.OnPathPacketReceived(1, 0, []zqic.ParsedFrame{contractACK(0, 0, 0)}, now)
	c.OnPathPacketReceived(0, 0, []zqic.ParsedFrame{contractACK(1, 0, 0)}, now)
	if c.Congestion.BytesInFlight() != 0 || p.CC().(*zqic.NewReno).BytesInFlight() != 0 {
		t.Fatal("flight on distinct paths")
	}
	c.AckMgr = zqic.NewAckManager()
	ping := []zqic.ParsedFrame{{Type: zqic.FramePing}, {Type: zqic.FrameImmediateACK}}
	c.OnPathPacketReceived(1, 2, ping, now)
	c.OnPathPacketReceived(1, 2, ping, now)
	c.OnPathPacketReceived(0, 1, ping, now)
	packet, _ := c.Tick(now)
	var first, second bool
	for _, f := range decodedFrames(t, packet) {
		switch f.Type {
		case zqic.FrameACK:
			first = f.LargestAcked == 1
		case zqic.FramePathACK:
			second = f.StreamID == 1 && f.LargestAcked == 2
		}
	}
	if !first || !second || p.PNState().LargestRecv != 2 || p0.PNState().LargestRecv != 1 {
		t.Fatal("ACK histories lost their path")
	}
	if b, _ := c.Tick(now); len(b) != 0 {
		t.Fatal("ACK epoch failed to commit")
	}
}

func TestContractPathTimeout(t *testing.T) {
	now := time.Unix(10, 0)
	c, p := contractPaths(t, now)
	p.RecordSent(40, true, now)
	p.RecordSent(83, true, now.Add(time.Millisecond))
	c.OnPacketReceived(0, []zqic.ParsedFrame{contractACK(1, 1, 1)}, now.Add(11*time.Millisecond))
	want := now.Add(11250 * time.Microsecond)
	d, ok := c.LossDeadline()
	if !ok || !d.Equal(want) {
		t.Fatalf("deadline %v, %v; want %v", d, ok, want)
	}
	c.Tick(d.Add(-time.Nanosecond))
	cc := p.CC().(*zqic.NewReno)
	if cc.BytesInFlight() != 40 {
		t.Fatal("released flight early")
	}
	c.Tick(d)
	if _, ok := c.LossDeadline(); ok || cc.BytesInFlight() != 0 {
		t.Fatal("timer-only loss did not settle")
	}
}

func TestContractAbandonAndRecoverAcrossPaths(t *testing.T) {
	now := time.Unix(10, 0)
	c, p := contractPaths(t, now)
	c.SetPeerStreamDataLimits(0, 0, 64)
	st, err := c.OpenUniStream()
	if err != nil || !c.SendStream(uint64(st.ID), 0, []byte("world"), true) {
		t.Fatal("stream setup", err)
	}
	wire, zero := c.Tick(now)
	if zero != 0 || len(wire) == 0 {
		t.Fatal("initial stream packet")
	}
	c.OnPathPacketReceived(1, 0, []zqic.ParsedFrame{{Type: zqic.FramePathAbandon, StreamID: 0}}, now)
	old := c.PathMgr.Get(0)
	if old == nil || old.Status != zqic.PathAbandoned || c.PathMgr.Active() != p {
		t.Fatal("retained path or owner failover")
	}
	if _, ok := old.RecordSent(10, true, now); ok {
		t.Fatal("ordinary send on abandoned path")
	}
	if b, _ := c.Tick(now); len(b) != 0 {
		t.Fatal("published on retired initial path")
	}
	c.Scheduler.Reset()
	wire, pn := c.TickPath(1, now)
	f := decodedFrames(t, wire)
	if pn != 0 || len(f) != 1 || f[0].Type != zqic.FramePathAbandon || f[0].StreamID != 0 {
		t.Fatalf("reciprocal control %v %d", f, pn)
	}
	c.OnPathPacketReceived(1, 1, []zqic.ParsedFrame{{Type: zqic.FramePathAbandon, StreamID: 0}}, now)
	for i := range 3 {
		c.Scheduler.EnqueuePing()
		c.TickPath(1, now.Add(time.Duration(i+1)*time.Millisecond))
	}
	c.OnPathPacketReceived(1, 2, []zqic.ParsedFrame{contractACK(1, 1, 3)}, now.Add(4*time.Millisecond))
	wire, retry := c.TickPath(1, now.Add(4*time.Millisecond))
	replies := 0
	for _, f := range decodedFrames(t, wire) {
		if f.Type == zqic.FramePathAbandon {
			replies++
		}
	}
	if replies != 1 || retry != 4 {
		t.Fatal("lost reciprocal control not recovered once", replies, retry)
	}
	c.OnPathPacketReceived(1, 3, []zqic.ParsedFrame{contractACK(1, retry, retry)}, now.Add(5*time.Millisecond))
	if st.SendState == zqic.StreamSendDataRecvd {
		t.Fatal("path-one feedback settled path-zero STREAM")
	}
	deadline, ok := c.LossDeadline()
	if !ok {
		t.Fatal("missing path retirement deadline")
	}
	wire, streamPN := c.TickPath(1, deadline)
	if c.PathMgr.Get(0) != nil || c.PathMgr.Add(0, zqic.NewNewReno()) != nil || c.Congestion.BytesInFlight() != 0 {
		t.Fatal("retired number space or flight")
	}
	found := false
	for _, f := range decodedFrames(t, wire) {
		if f.Type.IsStream() && string(f.Data) == "world" {
			found = true
		}
	}
	if !found {
		t.Fatal("stream obligation lost with path zero")
	}
	c.OnPathPacketReceived(1, 4, []zqic.ParsedFrame{contractACK(1, streamPN, streamPN)}, deadline.Add(time.Millisecond))
	if st.SendState != zqic.StreamSendDataRecvd {
		t.Fatal("retransmitted stream not settled")
	}
}

func TestContractSchedulerCredit(t *testing.T) {
	c := zqic.NewConn(nil, 4096, 1, 1)
	now := time.Unix(10, 0)
	var body [1024]byte
	for i := range 4 {
		c.OnPacketReceived(int64(i), []zqic.ParsedFrame{{Type: zqic.FrameStream, Offset: uint64(i * len(body)), Data: body[:]}}, now)
	}
	c.OnPacketReceived(4, []zqic.ParsedFrame{{Type: zqic.FrameStreamsBlockedBidi, StreamID: 1}}, now)
	c.Scheduler.Reset()
	out, _ := c.Tick(now)
	var conn, stream, count bool
	for _, f := range decodedFrames(t, out) {
		p, err := f.ParsedFrameChecked()
		if err != nil {
			t.Fatal(err)
		}
		switch p.Type {
		case zqic.FrameMaxData:
			conn = p.MaxData == 8192
		case zqic.FrameMaxStreamData:
			stream = p.StreamID == 0 && p.MaxStreamData == 8192
		case zqic.FrameMaxStreamsBidi:
			count = p.StreamID > 1
		}
	}
	if !conn || !stream || !count {
		t.Fatal("committed grants missing", conn, stream, count)
	}
}

func TestContractPathLimits(t *testing.T) {
	local, peer := zqic.DefaultTransportParams(), zqic.DefaultTransportParams()
	local.HasInitialMaxPathID, peer.InitialMaxPathID = true, 2
	var buf [256]byte
	n := zqic.MarshalTransportParams(&local, buf[:])
	parsed, err := zqic.ParseTransportParams(buf[:n])
	if err != nil || !parsed.HasInitialMaxPathID || parsed.InitialMaxPathID != 0 {
		t.Fatal("zero path-ID parameter", err)
	}
	local.InitialMaxPathID = zqic.MaxPathIDLimit - 1
	c, err := zqic.NewConnWithParams(nil, &local, &peer, 1024)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(20, 0)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameMaxPathID, MaxData: 12}, {Type: zqic.FrameMaxPathID, MaxData: 4}, {Type: zqic.FramePathsBlocked, MaxData: local.InitialMaxPathID}}, now)
	c.Scheduler.Reset()
	out, _ := c.Tick(now)
	grants := 0
	for _, f := range decodedFrames(t, out) {
		if f.Type == zqic.FrameMaxPathID && f.Length == zqic.MaxPathIDLimit {
			grants++
		}
	}
	l, r := c.PathIDLimits()
	if grants != 1 || l != zqic.MaxPathIDLimit || r != 12 {
		t.Fatal("directional path bounds", grants, l, r)
	}
	c.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FramePathsBlocked, MaxData: zqic.MaxPathIDLimit}}, now)
	out, _ = c.Tick(now)
	for _, f := range decodedFrames(t, out) {
		if f.Type == zqic.FrameMaxPathID {
			t.Fatal("grant above ceiling")
		}
	}
	c.OnPacketReceived(2, []zqic.ParsedFrame{{Type: zqic.FrameMaxPathID, MaxData: 1}}, now)
	out, _ = c.Tick(now)
	fs := decodedFrames(t, out)
	if len(fs) != 1 || fs[0].ErrorCode != uint64(zqic.ProtocolViolation) {
		t.Fatal("grant below peer initial value")
	}
}

func TestContractACKBeforeSettlement(t *testing.T) {
	now := time.Unix(10, 0)
	for _, id := range []uint64{0, 1} {
		c, p := contractPaths(t, now)
		cc := p.CC().(*zqic.NewReno)
		if id == 0 {
			cc = c.Congestion
			c.PathMgr = nil
		}
		c.SetPeerStreamDataLimits(0, 0, 8)
		st, err := c.OpenUniStream()
		if err != nil || !c.SendStream(uint64(st.ID), 0, []byte("x"), true) {
			t.Fatal("setup", err)
		}
		out, sent := c.TickPath(id, now)
		size := len(out)
		if sent != 0 || size == 0 {
			t.Fatal("first packet")
		}
		ack := contractACK(id, 0, 1)
		if id == 0 {
			ack.Type = zqic.FrameACK
		}
		c.OnPacketReceived(0, []zqic.ParsedFrame{ack}, now)
		if c.State != zqic.ConnClosing || cc.BytesInFlight() != size || st.SendState == zqic.StreamSendDataRecvd {
			t.Fatal("invalid ACK changed delivery or flight", id)
		}
		wire, _ := c.Tick(now)
		fs := decodedFrames(t, wire)
		if len(fs) != 1 || fs[0].ErrorCode != uint64(zqic.ProtocolViolation) {
			t.Fatal("missing protocol error", id)
		}
	}
}

func TestContractResponseSequence(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.H3Settings{})
	enc := zqic.NewQpackEncoder(0)
	var buf [128]byte
	for _, status := range []string{"100", "103", "200"} {
		n := enc.EncodeFieldSection(buf[:], []zqic.QpackEntry{{Name: ":status", Value: status}, {Name: "x-result", Value: "ok"}})
		if n == 0 || h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameHeaders, Payload: buf[:n]}) != 0 {
			t.Fatal("headers", status)
		}
		if code := h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameData}); (code == 0) != (status == "200") {
			t.Fatal("DATA after", status, code)
		}
	}
	if code := h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameHeaders, Payload: []byte{0, 0}}); code != 0 {
		t.Fatal("trailers", code)
	}
	if code := h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameData}); code != zqic.H3FrameUnexpected {
		t.Fatal("DATA after trailers", code)
	}
}

func TestContractResponseFields(t *testing.T) {
	// QPACK literal name and value, both Huffman encoded. The name is
	// :status. A decoded length of four must not be mistaken for three.
	const status = "\x2d\xb8\x84\x8d\x36\xa3"
	const ok = status + "\x82\x10\x01"
	const tag = "\x2c\xf2\xb2\x47\x37\x82\x1c\x64" // x-tag: abc
	for _, tc := range []struct {
		name, fields string
		want         zqic.H3Error
	}{
		{"literal status and field", ok + tag, 0},
		{"missing status", tag, zqic.H3MessageError},
		{"status after regular field", tag + ok, zqic.H3MessageError},
		{"method before status", "\xd1\xd9", zqic.H3MessageError},
		{"path after status", ok + "\xc1", zqic.H3MessageError},
		{"unknown pseudo-header", ok + "\x22:x\x00", zqic.H3MessageError},
		{"duplicate status", ok + ok, zqic.H3MessageError},
		{"four digits", status + "\x83\x10\x00\x0f", zqic.H3MessageError},
		{"switching protocols", status + "\x03" + "101", zqic.H3MessageError},
		{"truncated literal", status, zqic.QpackDecompressionFailed},
		{"invalid name padding", "\x29\xff\x00", zqic.QpackDecompressionFailed},
		{"invalid status padding", status + "\x81\xff", zqic.QpackDecompressionFailed},
		{"invalid field padding", ok + "\x21x\x81\xff", zqic.QpackDecompressionFailed},
		{"invalid pseudo-header padding", ok + "\x22:x\x81\xff", zqic.QpackDecompressionFailed},
		{"bad encoding after misplaced status", tag + ok + "\x80", zqic.QpackDecompressionFailed},
	} {
		h := zqic.NewH3ConnState(zqic.H3Settings{})
		headers := zqic.H3Frame{Type: zqic.H3FrameHeaders, Payload: []byte("\x00\x00" + tc.fields)}
		if code := h.ProcessRequestFrame(headers); code != tc.want {
			t.Errorf("%s returned %v, want %v", tc.name, code, tc.want)
		}
		if code := h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameData}); (code == 0) != (tc.want == 0) {
			t.Errorf("DATA after %s returned %v", tc.name, code)
		}
	}
}

func TestContractResponseTrailers(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.H3Settings{})
	headers := func(fields string) zqic.H3Error {
		return h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameHeaders, Payload: []byte("\x00\x00" + fields)})
	}
	if code := headers("\xd9"); code != 0 { // :status 200
		t.Fatal("response", code)
	}
	for _, field := range []string{"\xd9", "\xc1", "\x22:x\x00"} {
		if code := headers(field); code != zqic.H3MessageError {
			t.Fatalf("pseudo-header %x in trailers returned %v", field, code)
		}
	}
	data := zqic.H3Frame{Type: zqic.H3FrameData}
	if code := h.ProcessRequestFrame(data); code != 0 {
		t.Fatal("rejected trailers ended the body", code)
	}
	if code := headers("\x21x\x01y"); code != 0 {
		t.Fatal("regular trailers", code)
	}
	if code := h.ProcessRequestFrame(data); code != zqic.H3FrameUnexpected {
		t.Fatal("DATA after trailers", code)
	}
}

func TestContractDecodedResponses(t *testing.T) {
	server := zqic.NewH3ConnStateWithRole(zqic.H3Settings{}, zqic.H3EndpointServer)
	if code := server.ProcessResponseHeaders(0, 200); code != zqic.H3FrameUnexpected {
		t.Fatal("server processed response", code)
	}
	h := zqic.NewH3ConnState(zqic.H3Settings{})
	for _, step := range []struct {
		id     uint64
		status int
		want   zqic.H3Error
	}{
		{0, 103, 0}, {4, 201, 0},
		{8, 204, 0}, {12, 304, 0},
		{0, 0, zqic.H3MessageError}, {4, 200, zqic.H3MessageError},
		{8, 0, zqic.H3MessageError}, {12, 0, zqic.H3MessageError},
		{0, 200, 0}, {4, 0, 0},
		{4, 0, zqic.H3FrameUnexpected}, {0, 0, 0},
	} {
		if got := h.ProcessResponseHeaders(step.id, step.status); got != step.want {
			t.Fatalf("stream %d status %d returned %v, want %v", step.id, step.status, got, step.want)
		}
	}
}

func TestContractHeadersOnlyResponses(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	headers := func(name, value string) zqic.H3Frame {
		t.Helper()
		var buf [64]byte
		n := enc.EncodeFieldSection(buf[:], []zqic.QpackEntry{{Name: name, Value: value}})
		if n == 0 {
			t.Fatal("encode", name, value)
		}
		return zqic.H3Frame{Type: zqic.H3FrameHeaders, Payload: buf[:n]}
	}
	for _, status := range []int{204, 304} {
		final := headers(":status", strconv.Itoa(status))
		for _, next := range []zqic.H3Frame{
			{Type: zqic.H3FrameData},
			{Type: zqic.H3FrameData, Payload: []byte("x")},
			headers("x-trailer", "end"),
		} {
			h := zqic.NewH3ConnState(zqic.H3Settings{})
			if code := h.ProcessRequestFrame(final); code != 0 {
				t.Fatal("final response", status, code)
			}
			if code := h.ProcessRequestFrame(next); code != zqic.H3MessageError {
				t.Errorf("wire status %d followed by %+v returned %v", status, next, code)
			}
			var s zqic.H3RequestStreamState
			if code := s.ProcessResponseHeaders(status); code != 0 {
				t.Fatal("decoded status", status, code)
			}
			if code := s.ProcessFrame(next); code != zqic.H3MessageError {
				t.Errorf("decoded status %d followed by %+v returned %v", status, next, code)
			}
		}
	}
}

func TestContractRequestPriorityLifetime(t *testing.T) {
	h := zqic.NewH3ConnStateWithRole(zqic.H3Settings{}, zqic.H3EndpointServer)
	p := zqic.H3Priority{Urgency: 1}
	h.SetStreamPriority(8, p) // Can arrive before the stream.
	h.StreamOpened()
	h.SetStreamPriority(4, p)
	h.StreamClosedID(4)
	if h.StreamPriority(4) != zqic.DefaultH3Priority() || h.StreamPriority(8) != p {
		t.Error("closing the last active request must release only its priority")
	}
	h.SetStreamPriority(4, p)
	h.SetStreamPriority(0, p) // Lower stream still outstanding.
	if h.StreamPriority(4) != zqic.DefaultH3Priority() || h.StreamPriority(0) != p {
		t.Error("only stream 0 should accept the update")
	}
}

func TestContractRetiredRequestPriorities(t *testing.T) {
	c := newConnWithStreamCredit(nil, 4096, 64, 0)
	c.State = zqic.ConnEstablished
	h := zqic.NewH3ConnStateWithRole(zqic.H3Settings{}, zqic.H3EndpointServer)
	c.H3State = &h
	if code := h.OnSettingsFrame(nil); code != 0 {
		t.Fatal(code)
	}
	now := time.Unix(10, 0)
	var pn int64
	open := func(id uint64) {
		c.OnPacketReceived(pn, []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: id, Fin: true}}, now)
		pn++
	}
	update := func(id uint64) {
		t.Helper()
		payload := append(zqic.AppendVarint(nil, id), "u=0"...)
		if code := h.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FramePriorityUpdateRequest, Payload: payload}); code != 0 {
			t.Fatalf("priority for %d returned %v", id, code)
		}
	}
	// A full table's worth of delayed updates must leave room for a live request.
	for id := uint64(0); id < 128; id += 4 {
		open(id)
		acknowledgeResponse(t, c, id, pn, now)
		pn++
		now = now.Add(time.Millisecond)
		c.Tick(now)
		if c.Streams.Get(zqic.StreamID(id)) != nil || h.ActiveStreams() != 0 {
			t.Fatalf("stream %d still active", id)
		}
		update(id)
	}
	for _, id := range []uint64{128, 132} {
		open(id)
		if !c.SendStream(id, 0, []byte("response"), true) {
			t.Fatalf("response on %d refused", id)
		}
	}
	update(132)
	packet, _ := c.Tick(now)
	var order []uint64
	for _, f := range decodedFrames(t, packet) {
		if f.Type.IsStream() {
			order = append(order, f.StreamID)
		}
	}
	if len(order) != 2 || order[0] != 132 || order[1] != 128 {
		t.Fatalf("scheduled %v, want [132 128]", order)
	}
}

func TestContractPushOwnership(t *testing.T) {
	client := zqic.NewH3ConnState(zqic.H3Settings{})
	server := zqic.NewH3ConnStateWithRole(zqic.H3Settings{}, zqic.H3EndpointServer)
	client.OnSettingsFrame(nil)
	server.OnSettingsFrame(nil)
	var buf [128]byte
	n := client.EncodeMaxPushID(buf[:], 1)
	maxPush, _, err := zqic.ParseH3Frame(buf[:n])
	if err != nil || server.ProcessControlFrame(maxPush) != 0 {
		t.Fatal("push grant", err)
	}
	cancel := zqic.H3Frame{Type: zqic.H3FrameCancelPush, Payload: []byte{0}}
	if client.ProcessControlFrame(cancel) != 0 || !client.PushCanceled(0) {
		t.Fatal("cancel before promise")
	}
	if n := server.EncodePushPromise(buf[:1], 0, []byte{0, 0}); n != 0 {
		t.Fatal("short promise output")
	}
	if code := server.ProcessControlFrame(cancel); code != zqic.H3IDError {
		t.Fatal("uncommitted promise", code)
	}
	n = server.EncodePushPromise(buf[:], 0, []byte{0, 0})
	promise, _, err := zqic.ParseH3Frame(buf[:n])
	if err != nil || client.ProcessRequestFrame(promise) != 0 || !client.PushCanceled(0) {
		t.Fatal("late promise", err)
	}
	server.SetStreamPriority(0, zqic.H3Priority{Urgency: 1})
	update := zqic.H3Frame{Type: zqic.H3FramePriorityUpdatePush, Payload: []byte{0, 'u', '=', '7'}}
	for _, typ := range []zqic.H3FrameType{zqic.H3FramePriorityUpdatePush, zqic.H3FramePriorityUpdateRequest} {
		if code := server.ProcessControlFrame(zqic.H3Frame{Type: typ, Payload: []byte("\x01u=2")}); code != zqic.H3IDError {
			t.Fatal("unpromised push or invalid request ID", typ, code)
		}
	}
	if code := server.ProcessControlFrame(update); code != 0 || server.StreamPriority(0).Urgency != 1 || server.PushPriority(0).Urgency != 7 {
		t.Fatal("push priority", code)
	}
	update.Payload = []byte("\x00u=2, i, ext=(1 \"u=0, i=?0\")")
	want := zqic.H3Priority{Urgency: 2, Incremental: true}
	if code := server.ProcessControlFrame(update); code != 0 || server.PushPriority(0) != want {
		t.Fatal("structured push priority", code, server.PushPriority(0))
	}
	update.Payload = []byte("\x00u=4, ext=")
	if code := server.ProcessControlFrame(update); code != 0 || server.PushPriority(0) != want {
		t.Fatal("malformed update changed the previous push priority", code, server.PushPriority(0))
	}
	if n := server.EncodePushStreamHeader(buf[:1], 3, 0); n != 0 {
		t.Fatal("short push header")
	}
	if n := server.EncodePushStreamHeader(buf[:], 3, 0); n != 2 || server.StreamPriority(3) != want {
		t.Fatal("push stream binding", n)
	}
	if server.EncodePushStreamHeader(buf[:], 7, 0) != 0 || server.EncodePushStreamHeader(buf[:], 1, 0) != 0 {
		t.Fatal("rebound a live push")
	}
	c := newConnWithStreamCredit(nil, 64, 1, 1)
	c.H3State = &server
	now := time.Unix(10, 0)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream}}, now)
	if !c.SendStream(0, 0, []byte("r"), false) || !c.SendStream(3, 0, buf[:2], false) {
		t.Fatal("queued request and push")
	}
	update.Payload = []byte("\x00u=0")
	if server.ProcessControlFrame(update) != 0 {
		t.Fatal("push reprioritization")
	}
	out, _ := c.Tick(now)
	frames := decodedFrames(t, out)
	if len(frames) != 2 || !frames[0].Type.IsStream() || frames[0].StreamID != 3 || frames[1].StreamID != 0 {
		t.Fatal("queued push urgency did not affect the bound push stream", frames)
	}
	if client.ProcessControlFrame(update) != zqic.H3FrameUnexpected {
		t.Fatal("client accepted server priority update")
	}
	if server.ProcessControlFrame(cancel) != 0 || !server.PushCanceled(0) || server.EncodePushPromise(buf[:], 0, []byte{0, 0}) != 0 {
		t.Fatal("server canceled promise")
	}
	if server.ProcessControlFrame(update) != 0 || server.PushPriority(0) != zqic.DefaultH3Priority() {
		t.Fatal("late priority update revived a canceled push")
	}
}

func TestContractSettings(t *testing.T) {
	explicit := []byte{byte(zqic.H3SettingMaxFieldSectionSize), 0}
	s, err := zqic.ParseH3Settings(explicit)
	var buf [64]byte
	if err != nil || !s.HasMaxFieldSectionSize || !bytes.Equal(buf[:zqic.MarshalH3Settings(buf[:], s)], explicit) {
		t.Fatal("zero field-section limit", err)
	}
	absent, _ := zqic.ParseH3Settings(nil)
	if absent.HasMaxFieldSectionSize || zqic.MarshalH3Settings(buf[:], absent) != 0 {
		t.Fatal("absent field-section limit")
	}
	h := zqic.NewH3ConnState(zqic.H3Settings{MaxFieldSectionSize: zqic.MaxVarint + 1})
	before := buf
	if n := h.EncodeLocalSettings(buf[:]); n != 0 || before != buf {
		t.Fatal("failed settings encode changed output")
	}
	h.LocalSettings = absent
	if n := h.EncodeLocalSettings(buf[:]); n != 2 || buf[0] != byte(zqic.H3FrameSettings) || buf[1] != 0 {
		t.Fatal("valid empty SETTINGS", n)
	}
}

func TestContractPathFeedbackDuringRetirement(t *testing.T) {
	now := time.Unix(10, 0)
	c, p := contractPaths(t, now)
	p.RecordSent(40, true, now)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FramePathAbandon, StreamID: 1}}, now)
	d, ok := c.LossDeadline()
	if !ok || !d.After(now) || c.PathMgr.Active().PathID != 0 {
		t.Fatal("retirement deadline or active path")
	}
	wantDeadline(t, c, now, d)
	before := d.Add(-time.Nanosecond)
	c.OnPathPacketReceived(1, 0, []zqic.ParsedFrame{contractACK(1, 0, 0), {Type: zqic.FramePing}}, before)
	out, _ := c.Tick(before)
	var ack, reply bool
	for _, f := range decodedFrames(t, out) {
		if f.Type == zqic.FramePathACK && f.StreamID == 1 && f.LargestAcked == 0 {
			ack = true
		}
		if f.Type == zqic.FramePathAbandon && f.StreamID == 1 {
			reply = true
		}
	}
	if !ack || !reply || p.CC().(*zqic.NewReno).BytesInFlight() != 0 || c.PathMgr.Get(1) == nil {
		t.Fatal("delayed feedback during retirement", ack, reply)
	}
	c.Tick(d)
	if c.PathMgr.Get(1) != nil || c.PathMgr.Add(1, zqic.NewNewReno()) != nil {
		t.Fatal("path ID reused")
	}
	c.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FramePathAbandon}}, d)
	out, _ = c.Tick(d)
	fs := decodedFrames(t, out)
	if len(fs) != 1 || fs[0].Type != zqic.FrameConnectionClose || fs[0].ErrorCode != uint64(zqic.NoViablePath) {
		t.Fatal("last path closure", fs)
	}
}

func TestContractNegotiatedPathAdmission(t *testing.T) {
	local, peer := zqic.DefaultTransportParams(), zqic.DefaultTransportParams()
	local.InitialMaxPathID, peer.InitialMaxPathID = 3, 1
	c, err := zqic.NewConnWithParams(nil, &local, &peer, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if c.PathMgr.Add(2, zqic.NewNewReno()) != nil {
		t.Fatal("opened path beyond peer grant")
	}
	now := time.Unix(10, 0)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameMaxPathID, MaxData: 2}, {Type: zqic.FrameImmediateACK}}, now)
	if c.PathMgr.Add(2, zqic.NewNewReno()) == nil {
		t.Fatal("increased peer grant was ignored")
	}
	out, _ := c.Tick(now)
	fs := decodedFrames(t, out)
	if len(fs) != 1 || fs[0].Type != zqic.FramePathACK || fs[0].StreamID != 0 {
		t.Fatal("negotiated initial-path ACK", fs)
	}
}

func TestContractSteadyStateAllocations(t *testing.T) {
	now := time.Unix(10, 0)
	c, _ := contractPaths(t, now)
	ack := zqic.AckFrame{Ranges: []zqic.ResolvedRange{{}}}
	feedback := []zqic.ParsedFrame{{Type: zqic.FramePathACK, StreamID: 1, AckFrame: &ack}}
	var incoming int64
	allocs := testing.AllocsPerRun(1000, func() {
		c.Scheduler.EnqueuePing()
		out, pn := c.TickPath(1, now)
		if len(out) == 0 {
			panic("path output")
		}
		ack.LargestAcked = pn
		ack.Ranges[0] = zqic.ResolvedRange{Smallest: pn, Largest: pn}
		c.OnPathPacketReceived(0, incoming, feedback, now)
		incoming++
	})
	if allocs != 0 {
		t.Fatalf("path send and feedback: %g allocations", allocs)
	}
	h := zqic.NewH3ConnState(zqic.H3Settings{})
	enc := zqic.NewQpackEncoder(0)
	var buf [128]byte
	n := enc.EncodeFieldSection(buf[:], []zqic.QpackEntry{{Name: ":status", Value: "199"}, {Name: "x-name", Value: "literal"}})
	headers := zqic.H3Frame{Type: zqic.H3FrameHeaders, Payload: buf[:n]}
	allocs = testing.AllocsPerRun(1000, func() {
		if h.ProcessRequestFrame(headers) != 0 {
			panic("informational field section")
		}
	})
	if allocs != 0 {
		t.Fatalf("literal response field section: %g allocations", allocs)
	}
	var id uint64
	allocs = testing.AllocsPerRun(1000, func() {
		h.StreamOpened()
		h.SetStreamPriority(id, zqic.H3Priority{})
		h.StreamClosedID(id)
		id += 4
	})
	if allocs != 0 {
		t.Fatalf("in-order request completion: %g allocations", allocs)
	}
}
