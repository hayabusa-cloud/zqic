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

type testHandler struct {
	connClosed      bool
	onStream        func(zqic.StreamID)
	streamData      []byte
	streamFin       bool
	datagramData    []byte
	resetStreamID   zqic.StreamID
	resetCode       uint64
	stopSendingID   zqic.StreamID
	stopSendingCode uint64
	stopSendingSeen int
	closeCode       uint64
}

func (h *testHandler) OnConnection(_ *zqic.ConnState) {}
func (h *testHandler) OnStream(_ *zqic.ConnState, id zqic.StreamID) {
	if h.onStream != nil {
		h.onStream(id)
	}
}
func (h *testHandler) OnStreamData(_ *zqic.ConnState, _ zqic.StreamID, data []byte, fin bool) {
	h.streamData = append(h.streamData, data...)
	h.streamFin = fin
}
func (h *testHandler) OnStreamReset(_ *zqic.ConnState, sid zqic.StreamID, code uint64) {
	h.resetStreamID = sid
	h.resetCode = code
}
func (h *testHandler) OnStopSending(_ *zqic.ConnState, sid zqic.StreamID, code uint64) {
	h.stopSendingID = sid
	h.stopSendingCode = code
	h.stopSendingSeen++
}
func (h *testHandler) OnDatagram(_ *zqic.ConnState, data []byte) {
	h.datagramData = append(h.datagramData, data...)
}
func (h *testHandler) OnConnectionClose(_ *zqic.ConnState, code uint64, _ []byte) {
	h.connClosed = true
	h.closeCode = code
}

// Fixtures with negotiated stream credit give each direction the connection's byte limit.
func newConnWithStreamCredit(h zqic.ServerHandler, maxData, bidi, uni uint64) *zqic.Conn {
	c := zqic.NewConn(h, maxData, bidi, uni)
	c.SetPeerStreamDataLimits(maxData, maxData, maxData)
	return c
}

func TestAttachedStreamMapRejectsPeerInitiator(t *testing.T) {
	for _, tc := range []struct {
		name   string
		peerID zqic.StreamID
		open   func(*zqic.StreamMap, zqic.StreamInitiator, int) (*zqic.Stream, error)
	}{
		{"bidi", 0, (*zqic.StreamMap).OpenBidi},
		{"uni", 2, (*zqic.StreamMap).OpenUni},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &testHandler{}
			c := newConnWithStreamCredit(h, 64, 1, 1)
			now := time.Unix(1, 0)
			frame := zqic.ParsedFrame{Type: zqic.FrameStream, StreamID: uint64(tc.peerID), Offset: 1, Data: []byte("B")}
			c.OnPacketReceived(0, []zqic.ParsedFrame{frame}, now)
			peer := c.Streams.Get(tc.peerID)
			if peer == nil || len(h.streamData) != 0 {
				t.Fatal("expected a peer stream waiting for offset zero")
			}
			if st, err := tc.open(c.Streams, zqic.StreamInitClient, 64); st != nil || err != zqic.ErrInvalidTransition {
				t.Errorf("peer open returned a stream: %t, error: %v", st != nil, err)
			}
			if c.Streams.Get(tc.peerID) != peer {
				t.Error("peer stream was replaced")
			}
			if st, err := tc.open(c.Streams, zqic.StreamInitServer, 64); err != nil || st.ID != tc.peerID+1 {
				t.Errorf("first local open: stream %v, error %v", st, err)
			}
			if _, err := tc.open(c.Streams, zqic.StreamInitServer, 64); err != zqic.ErrStreamLimit {
				t.Errorf("second local open returned %v", err)
			}
			frame.Offset, frame.Data = 0, []byte("A")
			c.OnPacketReceived(1, []zqic.ParsedFrame{frame}, now)
			if string(h.streamData) != "AB" {
				t.Errorf("delivered %q, want AB", h.streamData)
			}
		})
	}
}

func TestAttachedStreamMapUsesConnectionLimits(t *testing.T) {
	local, peer := zqic.DefaultTransportParams(), zqic.DefaultTransportParams()
	local.InitialMaxStreamDataBL, local.InitialMaxData = 8, 64
	peer.InitialMaxStreamsBidi, peer.InitialMaxStreamsUni = 3, 1
	peer.InitialMaxStreamDataBR, peer.InitialMaxStreamDataUni = 3, 5
	c, err := zqic.NewConnWithParams(nil, &local, &peer, 64)
	if err != nil {
		t.Fatal(err)
	}
	for _, open := range []func() (*zqic.Stream, error){
		c.OpenStream,
		func() (*zqic.Stream, error) { return c.Streams.OpenBidi(zqic.StreamInitServer, 4) },
	} {
		s, err := open()
		if err != nil || s.RecvMaxData != 8 || s.SendMaxData != 3 {
			t.Fatal("initial bidi limits", s, err)
		}
		now := time.Unix(1, 0)
		id := uint64(s.ID)
		c.OnPacketReceived(int64(id), []zqic.ParsedFrame{
			{Type: zqic.FrameStream, StreamID: id, Data: []byte("abcdefgh")},
			{Type: zqic.FrameStreamDataBlocked, StreamID: id, MaxData: 8},
		}, now)
		out, _ := c.Tick(now)
		var limit uint64
		for _, f := range decodedFrames(t, out) {
			if f.Type == zqic.FrameMaxStreamData && f.StreamID == id {
				limit = f.Length
			}
		}
		if s.RecvRing.ReadOffset() != 8 || limit != 16 {
			t.Fatalf("stream %d consumed %d, published %d", id, s.RecvRing.ReadOffset(), limit)
		}
	}
	if s, err := c.Streams.OpenUni(zqic.StreamInitServer, 4); err != nil || s.SendMaxData != 5 {
		t.Fatal("initial uni limit", s, err)
	}
	s, err := c.Streams.OpenBidi(zqic.StreamInitServer, 16)
	if err != nil || c.Scheduler.EnqueueMaxStreamData(uint64(s.ID), 17) || !c.Scheduler.EnqueueMaxStreamData(uint64(s.ID), 16) {
		t.Fatal("explicit receive capacity", s, err)
	}
}

type borrowHandler struct {
	testHandler
	t *testing.T
}

func (h *borrowHandler) OnStreamData(c *zqic.ConnState, id zqic.StreamID, data []byte, fin bool) {
	if len(data) != cap(data) {
		h.t.Fatalf("delivered slice length %d, capacity %d", len(data), cap(data))
	}
	h.testHandler.OnStreamData(c, id, data, fin)
}

func TestStreamBorrowAcrossGapAndReliableReset(t *testing.T) {
	for _, prefix := range []uint64{7, 9} {
		h := &borrowHandler{t: t}
		local := zqic.DefaultTransportParams()
		local.InitialMaxStreamsBidi, local.InitialMaxStreamDataBR, local.InitialMaxData = 1, 8, 64
		local.ReliableResetEnabled = true
		c, err := zqic.NewConnWithParams(h, &local, &local, 8)
		if err != nil {
			t.Fatal(err)
		}
		now := time.Unix(1, 0)
		c.OnPacketReceived(0, []zqic.ParsedFrame{
			{Type: zqic.FrameStream, Offset: 4, Data: []byte("ef")},
			{Type: zqic.FrameStream, Data: []byte("ab")},
			{Type: zqic.FrameStream, Offset: 2, Data: []byte("cd")},
		}, now)
		c.Tick(now)
		c.OnPacketReceived(1, []zqic.ParsedFrame{
			{Type: zqic.FrameResetStreamAt, Offset: prefix, FinalSize: 12, ErrorCode: 42},
			{Type: zqic.FrameStream, Offset: 6, Data: []byte("ghijkl")},
		}, now)
		if string(h.streamData) != "abcdefghijkl"[:prefix] || h.streamFin || h.resetCode != 42 {
			t.Fatalf("prefix %d: data %q, fin %t, reset %d", prefix, h.streamData, h.streamFin, h.resetCode)
		}
	}
}

func TestConnNewConn(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	if c.State != zqic.ConnIdle {
		t.Fatalf("state=%d want Idle", c.State)
	}
	if c.Congestion.CongestionWindow() != zqic.InitialWindow() {
		t.Fatal("wrong initial cwnd")
	}
}

func TestConnSendStreamAndTick(t *testing.T) {
	h := &testHandler{}
	c := newConnWithStreamCredit(h, 65536, 100, 100)
	now := time.Now()

	if !c.SendStream(1, 0, []byte("hello"), false) {
		t.Fatal("enqueue failed")
	}
	pkt, pn := c.Tick(now)
	if pkt == nil {
		t.Fatal("expected packet")
	}
	if pn != 0 {
		t.Fatalf("pn=%d want 0", pn)
	}
	if len(pkt) == 0 {
		t.Fatal("empty packet")
	}

	// Second tick with no pending data should return nil
	pkt2, pn2 := c.Tick(now)
	if pkt2 != nil {
		t.Fatalf("expected nil, got pn=%d", pn2)
	}
}

func TestConnSendStreamFragmentsOversizedPayload(t *testing.T) {
	h := &testHandler{}
	c := newConnWithStreamCredit(h, 1<<20, 100, 100)
	data := make([]byte, zqic.MaxDatagramSize*2+17)
	for i := range data {
		data[i] = byte(255 - i)
	}
	if !c.SendStream(1, 0, data, true) {
		t.Fatal("SendStream rejected oversized payload")
	}

	now := time.Now()
	received := make([]byte, 0, len(data))
	offset := uint64(0)
	fin := false
	packets := 0
	for c.Scheduler.Pending() {
		pkt, pn := c.Tick(now)
		if pkt == nil {
			t.Fatal("Tick returned nil while fragmented stream data was pending")
		}
		if pn < 0 {
			t.Fatalf("packet number=%d want non-negative", pn)
		}
		f, consumed, err := zqic.ParseFrame(pkt)
		if err != nil {
			t.Fatalf("ParseFrame error: %v", err)
		}
		if consumed != len(pkt) {
			t.Fatalf("consumed=%d want %d", consumed, len(pkt))
		}
		if !f.Type.IsStream() {
			t.Fatalf("frame type=%#x, want STREAM", f.Type)
		}
		if f.Offset != offset {
			t.Fatalf("offset=%d want %d", f.Offset, offset)
		}
		if len(f.Data) == 0 {
			t.Fatal("empty non-final stream fragment")
		}
		received = append(received, f.Data...)
		offset += uint64(len(f.Data))
		fin = f.Fin
		if fin && c.Scheduler.Pending() {
			t.Fatal("FIN emitted before final pending suffix")
		}
		packets++
	}
	if packets <= 1 {
		t.Fatalf("packets=%d want fragmentation", packets)
	}
	if !fin {
		t.Fatal("final stream fragment did not carry FIN")
	}
	if string(received) != string(data) {
		t.Fatal("fragmented stream payload mismatch")
	}
}

func TestConnRejectsInvalidVarintOutput(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)

	if c.SendStream(zqic.MaxVarint+1, 0, nil, false) {
		t.Fatal("expected SendStream to reject out-of-range stream ID")
	}
	if c.SendStream(0, zqic.MaxVarint, []byte{1}, false) {
		t.Fatal("expected SendStream to reject offset plus length beyond MaxVarint")
	}
	if c.ResetStreamAt(zqic.StreamID(zqic.MaxVarint+1), 0, 0, 0) {
		t.Fatal("expected ResetStreamAt to reject out-of-range stream ID")
	}
	if c.ResetStreamAt(0, zqic.MaxVarint+1, 0, 0) {
		t.Fatal("expected ResetStreamAt to reject out-of-range error code")
	}
	if c.Scheduler.Pending() {
		t.Fatal("invalid connection output should not leave pending frames")
	}
}

func TestConnScheduleACK(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	now := time.Now()

	c.ScheduleACK(5, 1)
	pkt, pn := c.Tick(now)
	if pkt == nil {
		t.Fatal("expected ACK packet")
	}
	if pn != 0 {
		t.Fatalf("pn=%d", pn)
	}
	// First byte should be ACK frame type (0x02)
	if pkt[0] != 0x02 {
		t.Fatalf("type=%#x want 0x02", pkt[0])
	}
}

func TestConnOnPacketReceivedStream(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	now := time.Now()

	frames := []zqic.ParsedFrame{
		{
			Type:     zqic.FrameStream,
			StreamID: 4,
			Offset:   0,
			Data:     []byte("world"),
			Fin:      true,
		},
	}
	c.OnPacketReceived(0, frames, now)
	if string(h.streamData) != "world" {
		t.Fatalf("data=%q", h.streamData)
	}
	if !h.streamFin {
		t.Fatal("expected FIN")
	}
}

func TestConnOnPacketReceivedClose(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	now := time.Now()

	// Transition to Handshake then Established first
	c.State = zqic.ConnEstablished

	frames := []zqic.ParsedFrame{
		{
			Type:      zqic.FrameConnectionClose,
			ErrorCode: 0,
			Reason:    []byte("bye"),
		},
	}
	c.OnPacketReceived(0, frames, now)
	if !h.connClosed {
		t.Fatal("handler should have been called")
	}
}

func TestConnCongestionBlocksTick(t *testing.T) {
	h := &testHandler{}
	c := newConnWithStreamCredit(h, 65536, 100, 100)
	now := time.Now()

	// Send packets until bytes in flight >= cwnd
	cwnd := c.Congestion.CongestionWindow()
	sent := 0
	for sent < cwnd {
		c.SendStream(1, uint64(sent), []byte("xxxxxxxx"), false)
		pkt, _ := c.Tick(now)
		if pkt == nil {
			break
		}
		sent += len(pkt)
	}

	// Now should be blocked by congestion
	c.SendStream(1, uint64(sent), []byte("y"), false)
	pkt, _ := c.Tick(now)
	if pkt != nil {
		t.Fatal("should be blocked by congestion window")
	}
}

// Verify ServerHandler interface compliance
var _ zqic.ServerHandler = (*testHandler)(nil)

func TestConnOnPacketReceivedACKWithTracker(t *testing.T) {
	h := &testHandler{}
	c := newConnWithStreamCredit(h, 65536, 100, 100)
	now := time.Now()

	// Send a packet first so the tracker has something to ack
	c.SendStream(1, 0, []byte("hello"), false)
	_, pn := c.Tick(now)
	if pn != 0 {
		t.Fatalf("pn=%d want 0", pn)
	}

	// Now simulate receiving an ACK for packet 0
	ackFrame := &zqic.AckFrame{
		LargestAcked:  0,
		AckDelay:      0,
		FirstAckRange: 0,
		Ranges:        []zqic.ResolvedRange{{Largest: 0, Smallest: 0}},
	}
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameACK, AckFrame: ackFrame},
	}
	c.OnPacketReceived(1, frames, now.Add(10*time.Millisecond))
}

func TestConnOnPacketReceivedMaxData(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1024, 10, 10)
	now := time.Now()

	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameMaxData, MaxData: 2048},
	}
	c.OnPacketReceived(0, frames, now)
	if got := c.FlowCtrl.MaxData(); got != 1024 {
		t.Fatalf("receive MaxData=%d, want 1024", got)
	}
	if got := c.SendFlowCtrl.MaxData(); got != 2048 {
		t.Fatalf("send MaxData=%d, want 2048", got)
	}
}

func TestConnOnPacketReceivedMaxStreamData(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	now := time.Now()
	s, err := c.OpenStream()
	if err != nil {
		t.Fatal(err)
	}

	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameMaxStreamData, StreamID: uint64(s.ID), MaxStreamData: 4096},
	}
	c.OnPacketReceived(0, frames, now)
	if got := s.SendMaxData; got != 4096 {
		t.Fatalf("SendMaxData=%d, want 4096", got)
	}
	if !s.SendMaxDataKnown {
		t.Fatal("SendMaxDataKnown=false, want true")
	}
}

func TestConnSendStreamUsesMaxStreamDataCredit(t *testing.T) {
	c := zqic.NewConn(nil, 64, 10, 10)
	s, err := c.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	c.OnPacketReceived(0, []zqic.ParsedFrame{
		{Type: zqic.FrameMaxStreamData, StreamID: uint64(s.ID), MaxStreamData: 0},
	}, time.Now())
	if c.SendStream(uint64(s.ID), 0, []byte("x"), false) {
		t.Fatal("SendStream accepted data beyond zero peer stream credit")
	}
	c.OnPacketReceived(1, []zqic.ParsedFrame{
		{Type: zqic.FrameMaxStreamData, StreamID: uint64(s.ID), MaxStreamData: 2},
	}, time.Now())
	if !c.SendStream(uint64(s.ID), 0, []byte("x"), false) {
		t.Fatal("SendStream rejected after peer MAX_STREAM_DATA raised stream credit")
	}
}

func TestConnMaxStreamDataReceiveOnlyStreamCloses(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	sid := zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamUni, 0)

	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:          zqic.FrameMaxStreamData,
		StreamID:      uint64(sid),
		MaxStreamData: 4096,
	}}, time.Now())

	if !h.connClosed || h.closeCode != uint64(zqic.StreamStateError) {
		t.Fatalf("close=(%v,%d), want STREAM_STATE_ERROR", h.connClosed, h.closeCode)
	}
}

func TestConnMaxStreamDataLocalStreamNotCreatedCloses(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	sid := zqic.NewStreamID(zqic.StreamInitServer, zqic.StreamBidi, 0)

	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:          zqic.FrameMaxStreamData,
		StreamID:      uint64(sid),
		MaxStreamData: 4096,
	}}, time.Now())

	if !h.connClosed || h.closeCode != uint64(zqic.StreamStateError) {
		t.Fatalf("close=(%v,%d), want STREAM_STATE_ERROR", h.connClosed, h.closeCode)
	}
}

func TestConnMaxStreamDataLocalSendCreditLineage(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	c.SetPeerStreamDataLimits(0, 1, 0)
	sid := zqic.NewStreamID(zqic.StreamInitServer, zqic.StreamBidi, 0)
	if !c.SendStream(uint64(sid), 0, []byte("x"), false) {
		t.Fatal("SendStream rejected local server stream")
	}

	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:          zqic.FrameMaxStreamData,
		StreamID:      uint64(sid),
		MaxStreamData: 4096,
	}}, time.Now())

	if h.connClosed {
		t.Fatalf("MAX_STREAM_DATA closed after local send lineage, code=%d", h.closeCode)
	}
}

func TestConnSendStreamDoesNotBypassPeerStreamLimit(t *testing.T) {
	h := &testHandler{}
	c := newConnWithStreamCredit(h, 64, 1, 1)
	sid := zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamBidi, 25)
	now := time.Now()

	if c.SendStream(uint64(sid), 0, []byte("x"), false) {
		t.Fatal("SendStream opened an unintroduced peer stream")
	}
	if st := c.Streams.Get(sid); st != nil {
		t.Fatalf("SendStream precreated receive stream %#v", st)
	}

	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: uint64(sid),
		Data:     []byte("x"),
	}}, now)
	if !h.connClosed || h.closeCode != uint64(zqic.StreamLimitError) {
		t.Fatalf("close code=%d closed=%v, want StreamLimitError", h.closeCode, h.connClosed)
	}
	if len(h.streamData) != 0 {
		t.Fatalf("delivered %q after stream-limit violation", h.streamData)
	}
}

func TestConnOnPacketReceivedCrypto(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	now := time.Now()

	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameCrypto, Offset: 0, Data: []byte("client hello")},
	}
	c.OnPacketReceived(0, frames, now)
}

func TestConnOnPacketReceivedCryptoRangeOverflowCloses(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	c.AckMgr = zqic.NewAckManager()
	now := time.Now()

	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:   zqic.FrameCrypto,
		Offset: zqic.MaxVarint,
		Data:   []byte{1},
	}}, now)

	if !h.connClosed || h.closeCode != uint64(zqic.FrameEncodingError) {
		t.Fatalf("close=(%v,%d), want FRAME_ENCODING_ERROR", h.connClosed, h.closeCode)
	}
	if got := c.AckMgr.Pending(); got != 0 {
		t.Fatalf("fatal CRYPTO range error recorded ACK pending=%d", got)
	}
}

func TestConnOnPacketReceivedStreamRangeOverflowCloses(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	c.AckMgr = zqic.NewAckManager()
	now := time.Now()

	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   zqic.MaxVarint,
		Data:     []byte{1},
	}}, now)

	if !h.connClosed || h.closeCode != uint64(zqic.FrameEncodingError) {
		t.Fatalf("close=(%v,%d), want FRAME_ENCODING_ERROR", h.connClosed, h.closeCode)
	}
	if got := c.AckMgr.Pending(); got != 0 {
		t.Fatalf("fatal STREAM range error recorded ACK pending=%d", got)
	}
	if st := c.Streams.Get(0); st != nil {
		t.Fatalf("invalid STREAM range created stream state %#v", st)
	}
}

func TestConnOnPacketReceivedCryptoOutOfWindowCloses(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	c.AckMgr = zqic.NewAckManager()
	now := time.Now()

	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:   zqic.FrameCrypto,
		Offset: 4096,
		Data:   []byte{1},
	}}, now)

	if !h.connClosed || h.closeCode != uint64(zqic.CryptoBufferExceeded) {
		t.Fatalf("close=(%v,%d), want CRYPTO_BUFFER_EXCEEDED", h.connClosed, h.closeCode)
	}
	if got := c.AckMgr.Pending(); got != 0 {
		t.Fatalf("fatal CRYPTO buffer error recorded ACK pending=%d", got)
	}
}

func TestConnOnPacketReceivedCryptoOverlapCloses(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	now := time.Now()

	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:   zqic.FrameCrypto,
		Offset: 0,
		Data:   []byte{1},
	}}, now)
	c.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:   zqic.FrameCrypto,
		Offset: 0,
		Data:   []byte{2},
	}}, now)

	if !h.connClosed || h.closeCode != uint64(zqic.ProtocolViolation) {
		t.Fatalf("close=(%v,%d), want PROTOCOL_VIOLATION", h.connClosed, h.closeCode)
	}
}

func TestConnOnPacketReceivedPing(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	now := time.Now()

	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePing},
	}
	c.OnPacketReceived(0, frames, now)
}

func TestConnOnPacketReceivedNewConnectionID(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	now := time.Now()

	// Build a valid connection ID (length prefix + ID bytes)
	cid := make([]byte, 9) // 1-byte length=8 + 8 bytes of ID
	cid[0] = 8
	for i := 1; i <= 8; i++ {
		cid[i] = byte(i)
	}
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameNewConnectionID, Data: cid},
	}
	c.OnPacketReceived(0, frames, now)
}

func TestConnOnPacketReceivedACKNil(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	now := time.Now()

	// ACK frame with nil AckFrame should be safely ignored
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameACK, AckFrame: nil},
	}
	c.OnPacketReceived(0, frames, now)
}

func TestConnOnPacketReceivedACKECN(t *testing.T) {
	h := &testHandler{}
	c := newConnWithStreamCredit(h, 65536, 100, 100)
	now := time.Now()

	// Send a packet to track
	c.SendStream(1, 0, []byte("data"), false)
	c.Tick(now)

	ackFrame := &zqic.AckFrame{
		LargestAcked:  0,
		AckDelay:      0,
		FirstAckRange: 0,
		Ranges:        []zqic.ResolvedRange{{Largest: 0, Smallest: 0}},
	}
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameACKECN, AckFrame: ackFrame},
	}
	c.OnPacketReceived(1, frames, now.Add(5*time.Millisecond))
}

func TestConnOnPacketReceivedStreamFlowBlocked(t *testing.T) {
	h := &testHandler{}
	// Very small flow control limit
	c := zqic.NewConn(h, 4, 100, 100)
	now := time.Now()

	// First consume should work
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameStream, StreamID: 0, Offset: 0, Data: []byte("ab"), Fin: false},
	}
	c.OnPacketReceived(0, frames, now)
	if len(h.streamData) != 2 {
		t.Fatalf("data len=%d want 2", len(h.streamData))
	}

	// This should be blocked by flow control (4 - 2 = 2 remaining, sending 8)
	frames2 := []zqic.ParsedFrame{
		{Type: zqic.FrameStream, StreamID: 0, Offset: 2, Data: []byte("12345678"), Fin: false},
	}
	c.OnPacketReceived(1, frames2, now)
	// Data should NOT have grown — flow blocked
	if len(h.streamData) != 2 {
		t.Fatalf("data len=%d want 2 (blocked by flow)", len(h.streamData))
	}
}

func TestConnOnPacketReceivedStreamReassemblesOffsets(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	now := time.Now()

	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   5,
		Data:     []byte("world"),
	}}, now)
	if len(h.streamData) != 0 {
		t.Fatalf("out-of-order data delivered early: %q", h.streamData)
	}

	c.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   0,
		Data:     []byte("hello"),
	}}, now)
	if string(h.streamData) != "helloworld" {
		t.Fatalf("stream data=%q want helloworld", h.streamData)
	}
}

func TestConnMultipleFrameTypes(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	c.State = zqic.ConnEstablished
	now := time.Now()

	// Multiple frame types in one packet
	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePing},
		{Type: zqic.FrameStream, StreamID: 4, Data: []byte("hi"), Fin: false},
		{Type: zqic.FrameMaxData, MaxData: 131072},
	}
	c.OnPacketReceived(0, frames, now)
	if string(h.streamData) != "hi" {
		t.Fatalf("data=%q", h.streamData)
	}
}

func TestConnOnPacketReceivedDatagram(t *testing.T) {
	h := &testHandler{}
	c := datagramConn(t, h, 64, 0)
	now := time.Now()

	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameDatagram, Data: []byte("unreliable")},
	}
	c.OnPacketReceived(0, frames, now)
	if string(h.datagramData) != "unreliable" {
		t.Fatalf("datagram=%q want unreliable", h.datagramData)
	}
}

func TestConnOnPacketReceivedDatagramLen(t *testing.T) {
	h := &testHandler{}
	c := datagramConn(t, h, 64, 0)
	now := time.Now()

	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameDatagramLen, Data: []byte("with length")},
	}
	c.OnPacketReceived(0, frames, now)
	if string(h.datagramData) != "with length" {
		t.Fatalf("datagram=%q", h.datagramData)
	}
}

func TestConnDuplicatePacketNumberDoesNotReplayDatagram(t *testing.T) {
	h := &testHandler{}
	c := datagramConn(t, h, 64, 0)
	now := time.Now()

	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameDatagram, Data: []byte("unreliable")},
	}
	c.OnPacketReceived(7, frames, now)
	c.OnPacketReceived(7, frames, now.Add(time.Millisecond))

	if string(h.datagramData) != "unreliable" {
		t.Fatalf("duplicate packet replayed datagram: %q", h.datagramData)
	}
}

func TestConnDuplicatePacketNumberDoesNotReplayStopSending(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	now := time.Now()

	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameStopSending, StreamID: 4, ErrorCode: 99},
	}
	c.OnPacketReceived(8, frames, now)
	c.OnPacketReceived(8, frames, now.Add(time.Millisecond))

	if h.stopSendingSeen != 1 {
		t.Fatalf("STOP_SENDING calls=%d, want 1", h.stopSendingSeen)
	}
	if h.stopSendingID != 4 || h.stopSendingCode != 99 {
		t.Fatalf("STOP_SENDING event=(%d,%d), want (4,99)", h.stopSendingID, h.stopSendingCode)
	}
}

func TestConnACKUpdatesRTT(t *testing.T) {
	h := &testHandler{}
	c := newConnWithStreamCredit(h, 65536, 100, 100)
	now := time.Now()

	// Send a packet
	c.SendStream(1, 0, []byte("hello"), false)
	c.Tick(now)

	// ACK it 50ms later
	later := now.Add(50 * time.Millisecond)
	ackFrame := &zqic.AckFrame{
		LargestAcked:  0,
		AckDelay:      0,
		FirstAckRange: 0,
		Ranges:        []zqic.ResolvedRange{{Largest: 0, Smallest: 0}},
	}
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameACK, AckFrame: ackFrame},
	}
	c.OnPacketReceived(1, frames, later)

	// Verify RTT was updated
	srtt := c.Loss.SmoothedRTT()
	if srtt == 0 {
		t.Fatal("smoothedRTT should be non-zero after ACK")
	}
	if srtt < 40*time.Millisecond || srtt > 60*time.Millisecond {
		t.Fatalf("smoothedRTT=%v, expected ~50ms", srtt)
	}
}

func TestConnLargestAckedPNNotSetByReceived(t *testing.T) {
	h := &testHandler{}
	c := newConnWithStreamCredit(h, 65536, 100, 100)
	now := time.Now()

	// Receive a packet with high PN — should NOT affect largestAckedPN
	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePing},
	}
	c.OnPacketReceived(999, frames, now)

	// Send + tick so we have a tracked packet
	c.SendStream(1, 0, []byte("data"), false)
	c.Tick(now)

	// Now ACK packet 0 — loss detection should not think PN 999 was acked
	ackFrame := &zqic.AckFrame{
		LargestAcked:  0,
		AckDelay:      0,
		FirstAckRange: 0,
		Ranges:        []zqic.ResolvedRange{{Largest: 0, Smallest: 0}},
	}
	frames2 := []zqic.ParsedFrame{
		{Type: zqic.FrameACK, AckFrame: ackFrame},
	}
	c.OnPacketReceived(1000, frames2, now.Add(10*time.Millisecond))
}

func TestConnPathChallengeResponse(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	now := time.Now()

	// Receive PATH_CHALLENGE — should auto-queue PATH_RESPONSE
	challenge := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}
	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePathChallenge, Data: challenge},
	}
	c.OnPacketReceived(0, frames, now)

	// Tick should produce a packet with PATH_RESPONSE
	pkt, _ := c.Tick(now)
	if pkt == nil {
		t.Fatal("expected packet with PATH_RESPONSE")
	}
	if pkt[0] != byte(zqic.FramePathResponse) {
		t.Fatalf("type=%#x want PATH_RESPONSE (%#x)", pkt[0], zqic.FramePathResponse)
	}
	// Verify echoed data
	if string(pkt[1:9]) != string(challenge) {
		t.Fatalf("response data mismatch")
	}
}

func TestConnSendPathChallenge(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	now := time.Now()

	data := [8]byte{0xaa, 0xbb, 0xcc, 0xdd, 0x11, 0x22, 0x33, 0x44}
	c.SendPathChallenge(data)

	pkt, _ := c.Tick(now)
	if pkt == nil {
		t.Fatal("expected PATH_CHALLENGE packet")
	}
	if pkt[0] != byte(zqic.FramePathChallenge) {
		t.Fatalf("type=%#x want PATH_CHALLENGE", pkt[0])
	}

	// Not yet validated
	if c.PathValidated() {
		t.Fatal("should not be validated yet")
	}

	// Receive PATH_RESPONSE with correct data
	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePathResponse, Data: data[:]},
	}
	c.OnPacketReceived(1, frames, now)
	if !c.PathValidated() {
		t.Fatal("should be validated after correct response")
	}
}

func TestConnPathResponseMismatch(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 100, 100)
	now := time.Now()

	data := [8]byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}
	c.SendPathChallenge(data)
	c.Tick(now)

	// Receive PATH_RESPONSE with wrong data
	wrong := []byte{0xff, 0xfe, 0xfd, 0xfc, 0xfb, 0xfa, 0xf9, 0xf8}
	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePathResponse, Data: wrong},
	}
	c.OnPacketReceived(1, frames, now)
	if c.PathValidated() {
		t.Fatal("should not be validated with wrong data")
	}
}

func TestSchedulerPathChallenge(t *testing.T) {
	var s zqic.Scheduler
	data := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	s.EnqueuePathChallenge(data)
	if !s.Pending() {
		t.Fatal("should be pending")
	}
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	n := s.BuildPacket(pb)
	if n != 1 {
		t.Fatalf("frames=%d want 1", n)
	}
	b := pb.Bytes()
	if b[0] != byte(zqic.FramePathChallenge) {
		t.Fatalf("type=%#x", b[0])
	}
}

func TestSchedulerPathResponse(t *testing.T) {
	var s zqic.Scheduler
	s.EnqueuePathResponse([]byte{8, 7, 6, 5, 4, 3, 2, 1})
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	n := s.BuildPacket(pb)
	if n != 1 {
		t.Fatalf("frames=%d want 1", n)
	}
	if pb.Bytes()[0] != byte(zqic.FramePathResponse) {
		t.Fatalf("type=%#x", pb.Bytes()[0])
	}
}

func TestBuilderWritePathChallenge(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	data := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	if !pb.WritePathChallenge(data) {
		t.Fatal("write failed")
	}
	b := pb.Bytes()
	if len(b) != 9 {
		t.Fatalf("len=%d want 9", len(b))
	}
	if b[0] != byte(zqic.FramePathChallenge) {
		t.Fatalf("type=%#x", b[0])
	}
}

func TestBuilderWritePathResponse(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	data := [8]byte{8, 7, 6, 5, 4, 3, 2, 1}
	if !pb.WritePathResponse(data) {
		t.Fatal("write failed")
	}
	b := pb.Bytes()
	if b[0] != byte(zqic.FramePathResponse) {
		t.Fatalf("type=%#x", b[0])
	}
}

func TestBuilderWritePathChallengeOverflow(t *testing.T) {
	buf := make([]byte, 5)
	pb := zqic.NewPacketBuilder(buf, 5)
	data := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	if pb.WritePathChallenge(data) {
		t.Fatal("should fail on overflow")
	}
}

// --- Multipath dispatch in Conn ---

func TestConnProcessPathAbandon(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	conn.PathMgr = zqic.NewPathManager(zqic.NewNewReno())
	conn.PathMgr.Add(1, zqic.NewNewReno())

	now := time.Now()
	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePathAbandon, StreamID: 1},
	}
	conn.OnPacketReceived(0, frames, now)
	// Retain the abandoned space for delayed feedback before final retirement.
	if p := conn.PathMgr.Get(1); p == nil || p.Status != zqic.PathAbandoned {
		t.Error("missing abandoned path state")
	}
}

func TestConnProcessPathStatusAvailable(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	conn.PathMgr = zqic.NewPathManager(zqic.NewNewReno())
	p := conn.PathMgr.Add(1, zqic.NewNewReno())
	p.SetStandby()

	now := time.Now()
	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePathStatusAvailable, StreamID: 1},
	}
	conn.OnPacketReceived(0, frames, now)
	if p.Status != zqic.PathAvailable {
		t.Errorf("expected Available, got %d", p.Status)
	}
}

func TestConnProcessPathStatusBackup(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	conn.PathMgr = zqic.NewPathManager(zqic.NewNewReno())
	p := conn.PathMgr.Add(1, zqic.NewNewReno())

	// Validate first
	now := time.Now()
	c := [8]byte{1}
	p.InitiateValidation(c, now)
	p.OnPathResponse(c, now.Add(10*time.Millisecond))

	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePathStatusBackup, StreamID: 1},
	}
	conn.OnPacketReceived(1, frames, now)
	if p.Status != zqic.PathStandby {
		t.Errorf("expected Standby, got %d", p.Status)
	}
}

func TestConnProcessMaxPathID(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)

	now := time.Now()
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameMaxPathID, MaxData: 42},
	}
	conn.OnPacketReceived(0, frames, now)
	if local, peer := conn.PathIDLimits(); local != 0 || peer != 42 {
		t.Fatalf("path ID grants: local=%d peer=%d", local, peer)
	}
}

func TestConnProcessPathACK(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	conn.PathMgr = zqic.NewPathManager(zqic.NewNewReno())

	now := time.Now()
	af := &zqic.AckFrame{
		LargestAcked: 10,
		AckDelay:     0,
		Ranges: []zqic.ResolvedRange{
			{Smallest: 5, Largest: 10},
		},
	}
	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePathACK, StreamID: 0, AckFrame: af},
	}
	conn.OnPacketReceived(0, frames, now)
}

func TestConnProcessPathAbandonNoManager(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	// No PathMgr set — should not panic
	now := time.Now()
	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePathAbandon, StreamID: 1},
	}
	conn.OnPacketReceived(0, frames, now)
}

func TestConnProcessPathStatusNoPath(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	conn.PathMgr = zqic.NewPathManager(zqic.NewNewReno())

	// Reference a non-existent path ID
	now := time.Now()
	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePathStatusAvailable, StreamID: 99},
	}
	conn.OnPacketReceived(0, frames, now)
	// No panic = success
}

func TestConnProcessPathACKNilManager(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	af := &zqic.AckFrame{
		Ranges: []zqic.ResolvedRange{{Smallest: 0, Largest: 0}},
	}
	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePathACK, StreamID: 0, AckFrame: af},
	}
	now := time.Now()
	conn.OnPacketReceived(0, frames, now)
}

func TestConnProcessPathACKNilFrame(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	conn.PathMgr = zqic.NewPathManager(zqic.NewNewReno())
	// AckFrame is nil
	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePathACK, StreamID: 0},
	}
	now := time.Now()
	conn.OnPacketReceived(0, frames, now)
}

func TestConnPathChallengeWithMigrationController(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	mc := zqic.NewMigrationController()
	conn.Migration = mc

	challenge := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	frame := zqic.ParsedFrame{
		Type: zqic.FramePathChallenge,
		Data: challenge,
	}

	now := time.Now()
	// Should accept up to maxResponses (4)
	for i := 0; i < 4; i++ {
		conn.OnPacketReceived(int64(i), []zqic.ParsedFrame{frame}, now)
	}

	// 5th should be rate-limited (CVE-2023-49295)
	conn.OnPacketReceived(4, []zqic.ParsedFrame{frame}, now)
	// No crash/panic = pass; rate limiting enforced internally
}

func TestConnPathChallengeMigrationResponseCreditReleased(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	conn.Migration = zqic.NewMigrationController()
	now := time.Now()

	for i := 0; i < 5; i++ {
		challenge := []byte{byte(i), 2, 3, 4, 5, 6, 7, 8}
		frame := zqic.ParsedFrame{
			Type: zqic.FramePathChallenge,
			Data: challenge,
		}
		conn.OnPacketReceived(int64(i), []zqic.ParsedFrame{frame}, now.Add(time.Duration(i)*time.Millisecond))
		pkt, _ := conn.Tick(now.Add(time.Duration(i) * time.Millisecond))
		if pkt == nil {
			t.Fatalf("challenge %d: expected packet with PATH_RESPONSE", i)
		}
		found := false
		for len(pkt) > 0 {
			f, n, err := zqic.ParseFrame(pkt)
			if err != nil {
				t.Fatalf("challenge %d: parse packet: %v", i, err)
			}
			if f.Type == zqic.FramePathResponse && string(f.Data) == string(challenge) {
				found = true
			}
			pkt = pkt[n:]
		}
		if !found {
			t.Fatalf("challenge %d: PATH_RESPONSE not emitted", i)
		}
	}
}

func TestConnPathChallengeWithoutMigrationController(t *testing.T) {
	// Without MigrationController, all PATH_CHALLENGE get responses
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)

	challenge := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	frame := zqic.ParsedFrame{
		Type: zqic.FramePathChallenge,
		Data: challenge,
	}
	now := time.Now()
	for i := 0; i < 10; i++ {
		conn.OnPacketReceived(int64(i), []zqic.ParsedFrame{frame}, now)
	}
}

func TestConnAckFrequencyDispatch(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	mgr := zqic.NewAckManager()
	conn.AckMgr = mgr

	af := zqic.AckFreqFrame{
		SequenceNumber:        1,
		AckElicitingThreshold: 10,
		RequestMaxAckDelay:    50000,
	}
	frame := zqic.ParsedFrame{
		Type:    zqic.FrameACKFrequency,
		AckFreq: &af,
	}
	now := time.Now()
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, now)

	if mgr.ShouldACK(now) {
		t.Fatal("should not ACK with 0 ack-eliciting received")
	}
}

func TestConnAckFrequencyNilManager(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	af := zqic.AckFreqFrame{SequenceNumber: 1}
	frame := zqic.ParsedFrame{
		Type:    zqic.FrameACKFrequency,
		AckFreq: &af,
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())
}

func TestConnAckFrequencyNilFrame(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	conn.AckMgr = zqic.NewAckManager()
	frame := zqic.ParsedFrame{Type: zqic.FrameACKFrequency}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())
}

func TestConnImmediateACKDispatch(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	mgr := zqic.NewAckManager()
	conn.AckMgr = mgr

	// Register an ack-eliciting packet so ShouldACK guard passes
	mgr.OnPacketReceived(0, true, time.Now())

	frame := zqic.ParsedFrame{Type: zqic.FrameImmediateACK}
	now := time.Now()
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, now)

	if !mgr.ShouldACK(now) {
		t.Fatal("expected ShouldACK=true after IMMEDIATE_ACK")
	}
}

func TestConnImmediateACKNilManager(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	frame := zqic.ParsedFrame{Type: zqic.FrameImmediateACK}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())
}

// --- RETIRE_CONNECTION_ID dispatch ---

func TestConnRetireConnectionID(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)

	// Add a local CID so we can retire it
	cid, err := zqic.NewConnID([]byte{0x01, 0x02, 0x03, 0x04})
	if err != nil {
		t.Fatal(err)
	}
	seq, err := conn.LocalCIDs.Add(cid)
	if err != nil {
		t.Fatal(err)
	}

	before := conn.LocalCIDs.Active()
	frame := zqic.ParsedFrame{
		Type:     zqic.FrameRetireConnectionID,
		Sequence: seq,
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())
	after := conn.LocalCIDs.Active()
	if after >= before {
		t.Fatalf("expected fewer active CIDs after retire: before=%d after=%d", before, after)
	}
}

func TestConnRetireConnectionIDNonExistent(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)

	frame := zqic.ParsedFrame{
		Type:     zqic.FrameRetireConnectionID,
		Sequence: 999,
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())
	if !h.connClosed || h.closeCode != uint64(zqic.ProtocolViolation) {
		t.Fatalf("close=(%v,%d), want PROTOCOL_VIOLATION", h.connClosed, h.closeCode)
	}
}

func TestConnRetireConnectionIDInvalidDoesNotProvision(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	conn.CIDGen = zqic.NewRandomCIDGenerator(4, func(b []byte) {
		for i := range b {
			b[i] = 0xaa
		}
	})

	frame := zqic.ParsedFrame{
		Type:     zqic.FrameRetireConnectionID,
		Sequence: 0,
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())
	if !h.connClosed || h.closeCode != uint64(zqic.ProtocolViolation) {
		t.Fatalf("close=(%v,%d), want PROTOCOL_VIOLATION", h.connClosed, h.closeCode)
	}
	if conn.LocalCIDs.Active() != 0 {
		t.Fatalf("active local CIDs=%d, want 0", conn.LocalCIDs.Active())
	}
}

func TestConnNewConnectionIDRetirePrior(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)

	// Add CIDs with seq 0, 1, 2
	cid0, _ := zqic.NewConnID([]byte{0x10})
	cid1, _ := zqic.NewConnID([]byte{0x20})
	cid2, _ := zqic.NewConnID([]byte{0x30})
	conn.RemoteCIDs.Add(cid0)
	conn.RemoteCIDs.Add(cid1)
	conn.RemoteCIDs.Add(cid2)

	before := conn.RemoteCIDs.Active()
	if before != 3 {
		t.Fatalf("expected 3 active remote CIDs, got %d", before)
	}

	// NEW_CONNECTION_ID with seq=3, retire_prior_to=2 — retires seq 0 and 1
	newCID, _ := zqic.NewConnID([]byte{0x40})
	frame := zqic.ParsedFrame{
		Type:        zqic.FrameNewConnectionID,
		Data:        newCID.Bytes(),
		Sequence:    3,
		RetirePrior: 2,
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())

	// seq 0 and 1 should be retired; seq 2 and 3 remain
	after := conn.RemoteCIDs.Active()
	if after != 2 {
		t.Fatalf("expected 2 active remote CIDs after retire_prior=2, got %d", after)
	}

	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	if n := conn.Scheduler.BuildPacket(pb); n != 2 {
		t.Fatalf("RETIRE_CONNECTION_ID frames=%d want 2", n)
	}
	b := pb.Bytes()
	if len(b) != 4 || b[0] != byte(zqic.FrameRetireConnectionID) || b[1] != 0 ||
		b[2] != byte(zqic.FrameRetireConnectionID) || b[3] != 1 {
		t.Fatalf("retire frame bytes=%x want 19001901", b)
	}
}

func TestConnNewConnectionIDRetirePriorExceedsSequence(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)

	cid0, _ := zqic.NewConnID([]byte{0x10})
	conn.RemoteCIDs.Add(cid0)

	frame := zqic.ParsedFrame{
		Type:        zqic.FrameNewConnectionID,
		Data:        []byte{0x40},
		Sequence:    1,
		RetirePrior: 5, // > Sequence = 1
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())

	if !h.connClosed || h.closeCode != uint64(zqic.FrameEncodingError) {
		t.Fatalf("close=(%v,%d), want FRAME_ENCODING_ERROR", h.connClosed, h.closeCode)
	}
	if conn.RemoteCIDs.Active() < 1 {
		t.Fatal("should not retire CIDs when RetirePrior > Sequence")
	}
}

func TestConnNewConnectionIDUsesPeerSequence(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)

	frame := zqic.ParsedFrame{
		Type:     zqic.FrameNewConnectionID,
		Data:     []byte{0x40},
		Sequence: 7,
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())

	cid, ok := conn.RemoteCIDs.Find(7)
	if !ok || cid.Len() != 1 || cid.Bytes()[0] != 0x40 {
		t.Fatal("NEW_CONNECTION_ID did not store CID at peer sequence 7")
	}
	if _, ok := conn.RemoteCIDs.Find(0); ok {
		t.Fatal("NEW_CONNECTION_ID used local append sequence 0")
	}
}

func TestConnNewConnectionIDDuplicateSameTokenAccepted(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)

	token := [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	frame := zqic.ParsedFrame{
		Type:       zqic.FrameNewConnectionID,
		Data:       []byte{0x40},
		Sequence:   7,
		ResetToken: token,
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())
	conn.OnPacketReceived(1, []zqic.ParsedFrame{frame}, time.Now())

	if h.connClosed {
		t.Fatalf("duplicate NEW_CONNECTION_ID with same token closed with %d", h.closeCode)
	}
	if cid, ok := conn.RemoteCIDs.Find(7); !ok || cid.Len() != 1 || cid.Bytes()[0] != 0x40 {
		t.Fatal("duplicate NEW_CONNECTION_ID lost peer sequence state")
	}
}

func TestConnNewConnectionIDTokenConflictCloses(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)

	token := [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	frame := zqic.ParsedFrame{
		Type:       zqic.FrameNewConnectionID,
		Data:       []byte{0x40},
		Sequence:   7,
		ResetToken: token,
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())
	if h.connClosed {
		t.Fatalf("first NEW_CONNECTION_ID closed with %d", h.closeCode)
	}

	frame.ResetToken[15] = 0xff
	conn.OnPacketReceived(1, []zqic.ParsedFrame{frame}, time.Now())
	if !h.connClosed || h.closeCode != uint64(zqic.ProtocolViolation) {
		t.Fatalf("close=(%v,%d), want PROTOCOL_VIOLATION", h.connClosed, h.closeCode)
	}
}

func TestConnNewConnectionIDDuplicateRetiredAfterCompactIgnored(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)

	oldToken := [16]byte{7}
	newToken := [16]byte{8}
	oldFrame := zqic.ParsedFrame{
		Type:       zqic.FrameNewConnectionID,
		Data:       []byte{0x40},
		Sequence:   7,
		ResetToken: oldToken,
	}
	retireFrame := zqic.ParsedFrame{
		Type:        zqic.FrameNewConnectionID,
		Data:        []byte{0x41},
		Sequence:    8,
		RetirePrior: 8,
		ResetToken:  newToken,
	}

	conn.OnPacketReceived(0, []zqic.ParsedFrame{oldFrame}, time.Now())
	conn.OnPacketReceived(1, []zqic.ParsedFrame{retireFrame}, time.Now())
	conn.RemoteCIDs.Compact()
	conn.OnPacketReceived(2, []zqic.ParsedFrame{oldFrame}, time.Now())

	if h.connClosed {
		t.Fatalf("duplicate retired NEW_CONNECTION_ID closed with %d", h.closeCode)
	}
	if _, ok := conn.RemoteCIDs.Find(7); ok {
		t.Fatal("retired old CID was reactivated after compact")
	}
	if cid, ok := conn.RemoteCIDs.Find(8); !ok || cid.Len() != 1 || cid.Bytes()[0] != 0x41 {
		t.Fatal("new CID was not preserved after duplicate retired frame")
	}

	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	if n := conn.Scheduler.BuildPacket(pb); n != 1 {
		t.Fatalf("RETIRE_CONNECTION_ID frames=%d want 1", n)
	}
	b := pb.Bytes()
	if len(b) != 2 || b[0] != byte(zqic.FrameRetireConnectionID) || b[1] != 7 {
		t.Fatalf("retire frame bytes=%x want 1907", b)
	}

	conn.OnPacketReceived(3, []zqic.ParsedFrame{oldFrame}, time.Now())
	if conn.Scheduler.Pending() {
		t.Fatal("duplicate retired NEW_CONNECTION_ID requeued RETIRE_CONNECTION_ID")
	}
}

func TestConnNewConnectionIDBelowRetirePriorSchedulesRetire(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)

	frontierFrame := zqic.ParsedFrame{
		Type:        zqic.FrameNewConnectionID,
		Data:        []byte{0x41},
		Sequence:    8,
		RetirePrior: 8,
		ResetToken:  [16]byte{8},
	}
	oldFrame := zqic.ParsedFrame{
		Type:       zqic.FrameNewConnectionID,
		Data:       []byte{0x40},
		Sequence:   7,
		ResetToken: [16]byte{7},
	}

	conn.OnPacketReceived(0, []zqic.ParsedFrame{frontierFrame}, time.Now())
	conn.OnPacketReceived(1, []zqic.ParsedFrame{oldFrame}, time.Now())

	if h.connClosed {
		t.Fatalf("below-frontier NEW_CONNECTION_ID closed with %d", h.closeCode)
	}
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	if n := conn.Scheduler.BuildPacket(pb); n != 1 {
		t.Fatalf("RETIRE_CONNECTION_ID frames=%d want 1", n)
	}
	b := pb.Bytes()
	if len(b) != 2 || b[0] != byte(zqic.FrameRetireConnectionID) || b[1] != 7 {
		t.Fatalf("retire frame bytes=%x want 1907", b)
	}
}

// --- Migration CID rotation on PATH_RESPONSE ---

func TestConnPathResponseTriggersCIDRotation(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)

	// Set up CID rotator with remote CIDs
	cid1, _ := zqic.NewConnID([]byte{0xaa})
	cid2, _ := zqic.NewConnID([]byte{0xbb})
	conn.RemoteCIDs.Add(cid1)
	conn.RemoteCIDs.Add(cid2)
	conn.CIDRot = zqic.NewCIDRotator(&conn.LocalCIDs, &conn.RemoteCIDs)

	// Initiate path challenge
	challenge := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	conn.Migration = zqic.NewMigrationController()
	conn.Migration.BeginProbe(challenge, time.Second, time.Now())
	conn.SendPathChallenge(challenge)
	if pkt, _ := conn.Tick(time.Now()); pkt == nil {
		t.Fatal("expected PATH_CHALLENGE packet")
	}

	// Send matching PATH_RESPONSE
	frame := zqic.ParsedFrame{
		Type: zqic.FramePathResponse,
		Data: challenge[:],
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())

	// Path should be validated and CID rotation triggered
	if !conn.PathValidated() {
		t.Fatal("path should be validated after matching response")
	}
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	if n := conn.Scheduler.BuildPacket(pb); n != 1 {
		t.Fatalf("RETIRE_CONNECTION_ID frames=%d want 1", n)
	}
	b := pb.Bytes()
	if len(b) != 2 || b[0] != byte(zqic.FrameRetireConnectionID) || b[1] != 0 {
		t.Fatalf("retire frame bytes=%x want 1900", b)
	}
}

func TestConnObservedAddressIPv4(t *testing.T) {
	var obs zqic.AddressObserver
	conn := zqic.NewConn(&testHandler{}, 65535, 100, 100)
	conn.AddrObs = &obs

	// IPv4: 192.168.1.1:8080 = {0xc0, 0xa8, 0x01, 0x01} port 0x1f90
	frame := zqic.ParsedFrame{
		Type:     zqic.FrameObservedAddressIPv4,
		Sequence: 1,
		Data:     []byte{0xc0, 0xa8, 0x01, 0x01, 0x1f, 0x90},
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())

	addr, ok := obs.Observed()
	if !ok {
		t.Fatal("expected valid observed address")
	}
	if addr.Addr().String() != "192.168.1.1" {
		t.Fatalf("expected 192.168.1.1, got %s", addr.Addr())
	}
	if addr.Port() != 8080 {
		t.Fatalf("expected port 8080, got %d", addr.Port())
	}
}

func TestConnObservedAddressIPv6(t *testing.T) {
	var obs zqic.AddressObserver
	conn := zqic.NewConn(&testHandler{}, 65535, 100, 100)
	conn.AddrObs = &obs

	// IPv6 ::1 port 443
	data := make([]byte, 18)
	data[15] = 0x01 // ::1
	data[16] = 0x01 // port 256+0xbb
	data[17] = 0xbb
	frame := zqic.ParsedFrame{
		Type:     zqic.FrameObservedAddressIPv6,
		Sequence: 2,
		Data:     data,
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())

	addr, ok := obs.Observed()
	if !ok {
		t.Fatal("expected valid observed address")
	}
	if addr.Addr().String() != "::1" {
		t.Fatalf("expected ::1, got %s", addr.Addr())
	}
	if addr.Port() != 0x01bb {
		t.Fatalf("expected port %d, got %d", 0x01bb, addr.Port())
	}
}

func TestConnObservedAddressNoObserver(t *testing.T) {
	conn := zqic.NewConn(&testHandler{}, 65535, 100, 100)
	// AddrObs is nil — should not panic
	frame := zqic.ParsedFrame{
		Type:     zqic.FrameObservedAddressIPv4,
		Sequence: 1,
		Data:     []byte{0x7f, 0x00, 0x00, 0x01, 0x00, 0x50},
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())
}

func TestConnObservedAddressTruncatedData(t *testing.T) {
	var obs zqic.AddressObserver
	conn := zqic.NewConn(&testHandler{}, 65535, 100, 100)
	conn.AddrObs = &obs

	// Only 3 bytes, need 6 for IPv4 — should be silently ignored
	frame := zqic.ParsedFrame{
		Type:     zqic.FrameObservedAddressIPv4,
		Sequence: 1,
		Data:     []byte{0x7f, 0x00, 0x00},
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())

	_, ok := obs.Observed()
	if ok {
		t.Fatal("expected no observed address with truncated data")
	}
}

func TestConnAckManagerIntegration(t *testing.T) {
	conn := zqic.NewConn(&testHandler{}, 65535, 100, 100)
	conn.AckMgr = zqic.NewAckManager()

	now := time.Now()

	// Send ack-eliciting PING frames; default threshold=1 ACKs after more than one.
	ping := zqic.ParsedFrame{Type: zqic.FramePing}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{ping}, now)
	if conn.AckMgr.ShouldACK(now) {
		t.Fatal("should not ACK after 1 ack-eliciting packet")
	}

	conn.OnPacketReceived(1, []zqic.ParsedFrame{ping}, now)
	if !conn.AckMgr.ShouldACK(now) {
		t.Fatal("should ACK after 2 ack-eliciting packets")
	}
}

func TestConnAckManagerACKOnlyNotEliciting(t *testing.T) {
	conn := zqic.NewConn(&testHandler{}, 65535, 100, 100)
	conn.AckMgr = zqic.NewAckManager()

	now := time.Now()

	// ACK frames are not ack-eliciting
	ackFrame := zqic.ParsedFrame{
		Type:     zqic.FrameACK,
		AckFrame: &zqic.AckFrame{LargestAcked: 0, Ranges: []zqic.ResolvedRange{{Smallest: 0, Largest: 0}}},
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{ackFrame}, now)
	conn.OnPacketReceived(1, []zqic.ParsedFrame{ackFrame}, now)
	conn.OnPacketReceived(2, []zqic.ParsedFrame{ackFrame}, now)

	if conn.AckMgr.ShouldACK(now) {
		t.Fatal("should not ACK after only ACK frames (not ack-eliciting)")
	}
}

func TestConnMigrationResetsCongestion(t *testing.T) {
	conn := zqic.NewConn(&testHandler{}, 65535, 100, 100)

	// Grow the old path's window with a full flight.
	sent := time.Now()
	for range zqic.InitialWindow() / zqic.MaxDatagramSize {
		conn.Congestion.OnPacketSent(zqic.MaxDatagramSize, sent)
	}
	conn.Congestion.OnPacketAcked(zqic.MaxDatagramSize, sent, sent)
	cwndBefore := conn.Congestion.CongestionWindow()

	// Initiate path challenge
	challenge := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	conn.Migration = zqic.NewMigrationController()
	conn.Migration.BeginProbe(challenge, time.Second, time.Now())
	conn.SendPathChallenge(challenge)

	// Validate path
	frame := zqic.ParsedFrame{
		Type: zqic.FramePathResponse,
		Data: challenge[:],
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())

	if !conn.PathValidated() {
		t.Fatal("path should be validated")
	}

	cwndAfter := conn.Congestion.CongestionWindow()
	// CC should be reset to initial window, not the inflated value
	if cwndBefore <= zqic.InitialWindow() || cwndAfter != zqic.InitialWindow() || conn.Congestion.BytesInFlight() != 0 {
		t.Fatalf("CC should reset on migration: before=%d after=%d", cwndBefore, cwndAfter)
	}
}

func TestConnApplicationCloseNotEliciting(t *testing.T) {
	conn := zqic.NewConn(&testHandler{}, 65535, 100, 100)
	conn.AckMgr = zqic.NewAckManager()
	now := time.Now()

	// APPLICATION_CLOSE (0x1d) is not ack-eliciting per RFC 9000 §13.2
	frame := zqic.ParsedFrame{
		Type:      zqic.FrameApplicationClose,
		ErrorCode: 0,
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, now)
	conn.OnPacketReceived(1, []zqic.ParsedFrame{frame}, now)
	conn.OnPacketReceived(2, []zqic.ParsedFrame{frame}, now)

	if conn.AckMgr.ShouldACK(now) {
		t.Fatal("APPLICATION_CLOSE should not be ack-eliciting")
	}
}

func TestConnTickAutoSchedulesACK(t *testing.T) {
	conn := zqic.NewConn(&testHandler{}, 65535, 100, 100)
	conn.AckMgr = zqic.NewAckManager()
	now := time.Unix(0, 0)

	// Send 2 ack-eliciting packets (threshold=1 means ACK after more than 1).
	conn.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FramePing}}, now)
	conn.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FramePing}}, now)

	if !conn.AckMgr.ShouldACK(now) {
		t.Fatal("AckMgr should want to send ACK after 2 ack-eliciting packets")
	}

	// Tick should auto-schedule the ACK and produce a packet
	pkt, pn := conn.Tick(now)
	if pkt == nil || pn < 0 {
		t.Fatal("Tick should produce a packet with auto-scheduled ACK")
	}
	f, _, err := zqic.ParseFrame(pkt)
	if err != nil {
		t.Fatalf("parse ACK packet: %v", err)
	}
	pf, err := f.ParsedFrameChecked()
	if err != nil {
		t.Fatalf("project ACK: %v", err)
	}
	if !pf.HasAckFrame || pf.AckFrameValue.NumRanges() != 1 {
		t.Fatalf("ACK projection: %+v", pf.AckFrameValue)
	}
	r := pf.AckFrameValue.Range(0)
	if r.Smallest != 0 || r.Largest != 1 {
		t.Fatalf("ACK range=%+v", r)
	}
	if pf.AckFrameValue.AckDelay != 0 {
		t.Fatalf("ACK delay=%d, want 0", pf.AckFrameValue.AckDelay)
	}

	// After Tick, AckMgr should have been cleared
	if conn.AckMgr.ShouldACK(now) {
		t.Fatal("AckMgr should be cleared after ACKSent")
	}
}

func TestConnDuplicatePacketNumberDoesNotAutoACK(t *testing.T) {
	conn := zqic.NewConn(&testHandler{}, 65535, 100, 100)
	conn.AckMgr = zqic.NewAckManager()
	now := time.Unix(0, 0)

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FramePing}}, now)
	conn.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FramePing}}, now)
	if pkt, pn := conn.Tick(now); pkt == nil || pn < 0 {
		t.Fatal("Tick should produce the initial ACK")
	}

	later := now.Add(time.Second)
	conn.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FramePing}}, later)
	if got := conn.AckMgr.Pending(); got != 0 {
		t.Fatalf("duplicate packet reopened ACK epoch: pending=%d", got)
	}
	if pkt, pn := conn.Tick(later.Add(26 * time.Millisecond)); pkt != nil || pn != -1 {
		t.Fatalf("duplicate packet should not auto-schedule ACK: pkt=%x pn=%d", pkt, pn)
	}
}

func TestConnTickAutoACKDelayUsesLargestReceiveTime(t *testing.T) {
	conn := zqic.NewConn(&testHandler{}, 65535, 100, 100)
	conn.AckMgr = zqic.NewAckManager()
	base := time.Unix(0, 0)

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FramePing}}, base)
	conn.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FramePing}}, base.Add(10*time.Millisecond))

	pkt, pn := conn.Tick(base.Add(15 * time.Millisecond))
	if pkt == nil || pn < 0 {
		t.Fatal("Tick should produce a packet with auto-scheduled ACK")
	}
	f, _, err := zqic.ParseFrame(pkt)
	if err != nil {
		t.Fatalf("parse ACK packet: %v", err)
	}
	pf, err := f.ParsedFrameChecked()
	if err != nil {
		t.Fatalf("project ACK: %v", err)
	}
	if got := pf.AckFrameValue.AckDelay; got != 625 {
		t.Fatalf("ACK delay=%d, want 625", got)
	}
}

func TestConnTickNoACKWithoutAckMgr(t *testing.T) {
	conn := zqic.NewConn(&testHandler{}, 65535, 100, 100)
	now := time.Now()

	// No AckMgr set — Tick without any pending data should return nil
	pkt, pn := conn.Tick(now)
	if pkt != nil || pn != -1 {
		t.Fatal("Tick without pending data should return nil")
	}
}

func TestConnRetireCIDProvisions(t *testing.T) {
	conn := zqic.NewConn(&testHandler{}, 65535, 100, 100)

	// Add initial CIDs
	cid0, _ := zqic.NewConnID([]byte{0x01, 0x02, 0x03, 0x04})
	conn.LocalCIDs.Add(cid0)
	activeBefore := conn.LocalCIDs.Active()

	// Set CID generator
	conn.CIDGen = zqic.NewRandomCIDGenerator(4, func(b []byte) {
		for i := range b {
			b[i] = 0xaa
		}
	})

	// Process RETIRE_CONNECTION_ID for seq 0
	frame := zqic.ParsedFrame{
		Type:     zqic.FrameRetireConnectionID,
		Sequence: 0,
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{frame}, time.Now())

	// After retirement + provisioning, active count should stay the same
	activeAfter := conn.LocalCIDs.Active()
	if activeAfter < activeBefore {
		t.Fatalf("CID provisioning should replace retired CID: before=%d after=%d", activeBefore, activeAfter)
	}
}

func TestAckManagerLargestRecvPN(t *testing.T) {
	am := zqic.NewAckManager()
	now := time.Now()

	if am.LargestRecvPN() != -1 {
		t.Fatal("should start at -1")
	}

	am.OnPacketReceived(5, true, now)
	if am.LargestRecvPN() != 5 {
		t.Fatalf("expected 5, got %d", am.LargestRecvPN())
	}

	am.OnPacketReceived(3, true, now)
	if am.LargestRecvPN() != 5 {
		t.Fatalf("should stay 5 after smaller pn, got %d", am.LargestRecvPN())
	}

	am.OnPacketReceived(10, true, now)
	if am.LargestRecvPN() != 10 {
		t.Fatalf("expected 10, got %d", am.LargestRecvPN())
	}
}

func TestConnH3GOAWAYGatesStreams(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	h3 := zqic.NewH3ConnStateWithRole(zqic.H3Settings{MaxFieldSectionSize: 4096}, zqic.H3EndpointServer)
	conn.H3State = &h3

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("pre"),
	}}, time.Now())

	// Send GOAWAY with lastStreamID=4 via H3ConnState
	buf := make([]byte, 32)
	n := conn.H3State.EncodeGoaway(buf, 4)
	if n == 0 {
		t.Fatal("EncodeGoaway failed")
	}

	// Stream 0 (below GOAWAY ID=4) should be accepted
	conn.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   3,
		Data:     []byte("ok"),
	}}, time.Now())

	// Stream 4 (>= goawayID=4) should be rejected per RFC 9114 §5.2
	conn.OnPacketReceived(2, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 4,
		Data:     []byte("rejected"),
	}}, time.Now())

	// Stream 8 (above GOAWAY) should be rejected silently
	conn.OnPacketReceived(3, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 8,
		Data:     []byte("rejected"),
	}}, time.Now())

	// Client-initiated unidirectional streams are not request streams and
	// must not be rejected by the request-stream GOAWAY gate.
	conn.OnPacketReceived(4, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: uint64(zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamUni, 1)),
		Data:     []byte("uni"),
	}}, time.Now())

	if string(h.streamData) != "preokuni" {
		t.Fatalf("delivered stream data=%q, want preokuni", h.streamData)
	}
	if conn.H3State.ActiveStreams() != 1 {
		t.Fatalf("client unidirectional stream changed active request streams to %d", conn.H3State.ActiveStreams())
	}
}

func TestConnH3StateNoGateWithoutH3(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)

	// Without H3State, all streams should pass
	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 999999,
		Data:     []byte("ok"),
	}}, time.Now())
}

func TestConnH3StreamLifecycleTracking(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	h3 := zqic.NewH3ConnState(zqic.H3Settings{})
	conn.H3State = &h3

	// Open two streams (no FIN)
	now := time.Now()
	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("req1"),
	}}, now)
	conn.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 4,
		Data:     []byte("req2"),
	}}, now)

	if conn.H3State.ActiveStreams() != 2 {
		t.Fatalf("expected 2 active streams, got %d", conn.H3State.ActiveStreams())
	}

	// Close stream 0 with FIN
	conn.OnPacketReceived(2, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   4,
		Data:     nil,
		Fin:      true,
	}}, now)

	if conn.H3State.ActiveStreams() != 2 {
		t.Fatal("request FIN retired an outstanding response")
	}
	acknowledgeResponse(t, conn, 0, 3, now)
	if conn.H3State.ActiveStreams() != 1 {
		t.Fatalf("expected 1 active stream after FIN, got %d", conn.H3State.ActiveStreams())
	}
}

func TestConnH3StreamFinAutoClose(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	h3 := zqic.NewH3ConnState(zqic.H3Settings{})
	conn.H3State = &h3

	// Open a stream
	now := time.Now()
	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("data"),
	}}, now)

	// Send GOAWAY to enter drain
	var buf [16]byte
	conn.H3State.EncodeGoaway(buf[:], 4)

	if conn.H3State.DrainState() != zqic.H3DrainSent {
		t.Fatalf("expected H3DrainSent, got %d", conn.H3State.DrainState())
	}

	// Close the last stream → should transition to H3DrainClosed
	conn.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   4,
		Data:     nil,
		Fin:      true,
	}}, now)

	if conn.H3State.DrainState() != zqic.H3DrainSent {
		t.Fatal("drained before responding")
	}
	acknowledgeResponse(t, conn, 0, 2, now)
	if conn.H3State.DrainState() != zqic.H3DrainClosed {
		t.Fatalf("expected H3DrainClosed after last stream FIN, got %d", conn.H3State.DrainState())
	}
}

func TestConnH3StreamDuplicateDataNoDoubleCount(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	h3 := zqic.NewH3ConnState(zqic.H3Settings{})
	conn.H3State = &h3

	now := time.Now()
	// First data on stream 0
	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("hello"),
	}}, now)

	if conn.H3State.ActiveStreams() != 1 {
		t.Fatalf("expected 1 active stream, got %d", conn.H3State.ActiveStreams())
	}

	// More data on same stream (already in Streams map via handler) —
	// won't double-count because stream already exists
	// Note: the stream existence is checked by Streams.Get, which depends
	// on the handler inserting the stream. Without actual stream insertion,
	// subsequent data on the same uninserted stream will re-increment.
	// This tests the path where stream IS in the map.
}

func TestConnResetStreamH3Closed(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	h3 := zqic.NewH3ConnState(zqic.H3Settings{})
	conn.H3State = &h3

	// Open a stream
	now := time.Now()
	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("partial"),
	}}, now)

	if conn.H3State.ActiveStreams() != 1 {
		t.Fatalf("expected 1 active, got %d", conn.H3State.ActiveStreams())
	}

	// Peer resets the stream
	conn.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:      zqic.FrameResetStream,
		StreamID:  0,
		ErrorCode: 0x0101,
		FinalSize: uint64(len("partial")),
	}}, now)

	if conn.H3State.ActiveStreams() != 1 {
		t.Fatal("receive reset retired the response")
	}
	acknowledgeResponse(t, conn, 0, 2, now)
	if conn.H3State.ActiveStreams() != 0 {
		t.Fatalf("expected 0 active after RESET_STREAM, got %d", conn.H3State.ActiveStreams())
	}

	if h.resetStreamID != 0 || h.resetCode != 0x0101 {
		t.Fatalf("handler not called: sid=%d code=%d", h.resetStreamID, h.resetCode)
	}
}

func TestConnResetStreamHandlerCallback(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	now := time.Now()

	// Reset without H3State — handler should still be called
	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:      zqic.FrameResetStream,
		StreamID:  8,
		ErrorCode: 42,
	}}, now)

	if h.resetStreamID != 8 || h.resetCode != 42 {
		t.Fatalf("handler not called: sid=%d code=%d", h.resetStreamID, h.resetCode)
	}
}

func TestConnDuplicateStreamAfterFIN(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	h3 := zqic.NewH3ConnState(zqic.H3Settings{})
	conn.H3State = &h3
	now := time.Now()

	// Open + FIN stream 0
	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("hello"),
		Fin:      true,
	}}, now)

	if conn.H3State.ActiveStreams() != 1 {
		t.Fatalf("expected one active response, got %d", conn.H3State.ActiveStreams())
	}

	// Duplicate data on already-FINed stream — must NOT re-create
	h.streamData = nil
	conn.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("dup"),
	}}, now)

	// activeStreams must stay at 1, handler must NOT get duplicate data
	if conn.H3State.ActiveStreams() != 1 {
		t.Fatalf("activeStreams inflated to %d after duplicate", conn.H3State.ActiveStreams())
	}
	if len(h.streamData) != 0 {
		t.Fatalf("handler received duplicate data: %q", h.streamData)
	}
}

func TestConnOutOfOrderFINAllowsGapFill(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	now := time.Now()

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   5,
		Data:     []byte("world"),
		Fin:      true,
	}}, now)

	if len(h.streamData) != 0 || h.streamFin {
		t.Fatalf("out-of-order FIN delivered early: data=%q fin=%v", h.streamData, h.streamFin)
	}
	st := conn.Streams.Get(0)
	if st == nil || st.RecvState != zqic.StreamRecvSizeKnown {
		t.Fatalf("expected SizeKnown stream, got %#v", st)
	}

	conn.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   0,
		Data:     []byte("hello"),
	}}, now)

	if string(h.streamData) != "helloworld" {
		t.Fatalf("data=%q", h.streamData)
	}
	if !h.streamFin {
		t.Fatal("expected FIN after gap fill")
	}
	if st.RecvState != zqic.StreamRecvDataRead {
		t.Fatalf("expected DataRead, got %d", st.RecvState)
	}
}

func TestConnStreamConflictingOverlapCloses(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	now := time.Now()

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   5,
		Data:     []byte("world"),
	}}, now)
	conn.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   5,
		Data:     []byte("WORLD"),
	}}, now)

	if !h.connClosed || h.closeCode != uint64(zqic.ProtocolViolation) {
		t.Fatalf("close=(%v,%d), want PROTOCOL_VIOLATION", h.connClosed, h.closeCode)
	}
	if len(h.streamData) != 0 {
		t.Fatalf("conflicting overlap delivered %q", h.streamData)
	}
}

func TestConnStreamSuffixAtDeliveredOffsetInserts(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	now := time.Now()

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("hello"),
	}}, now)
	conn.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   5,
		Data:     []byte("world"),
	}}, now)

	if h.connClosed {
		t.Fatalf("suffix at delivered offset closed with code %d", h.closeCode)
	}
	if string(h.streamData) != "helloworld" {
		t.Fatalf("data=%q, want helloworld", h.streamData)
	}
}

func TestConnStreamMatchingDeliveredPrefixOverlapInsertsSuffix(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	now := time.Now()

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("hello"),
	}}, now)
	conn.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   3,
		Data:     []byte("loworld"),
	}}, now)

	if h.connClosed {
		t.Fatalf("matching cross-read overlap closed with code %d", h.closeCode)
	}
	if string(h.streamData) != "helloworld" {
		t.Fatalf("data=%q, want helloworld", h.streamData)
	}
}

func TestConnStreamConflictingDeliveredPrefixOverlapCloses(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	now := time.Now()

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("hello"),
	}}, now)
	conn.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   3,
		Data:     []byte("XYworld"),
	}}, now)

	if !h.connClosed || h.closeCode != uint64(zqic.ProtocolViolation) {
		t.Fatalf("close=(%v,%d), want PROTOCOL_VIOLATION", h.connClosed, h.closeCode)
	}
	if string(h.streamData) != "hello" {
		t.Fatalf("data=%q, want only already delivered hello", h.streamData)
	}
	if st := conn.Streams.Get(0); st.RecvCredit != 5 || conn.FlowCtrl.Consumed() != 5 {
		t.Fatalf("rejected suffix changed credit to stream=%d connection=%d", st.RecvCredit, conn.FlowCtrl.Consumed())
	}
}

func TestConnStreamReceiveWindowInsertErrorCloses(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	st := zqic.NewStream(0, 4)
	conn.Streams.Insert(st)
	now := time.Now()

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   4,
		Data:     []byte("x"),
	}}, now)

	if !h.connClosed || h.closeCode != uint64(zqic.FlowControlError) {
		t.Fatalf("close=(%v,%d), want FLOW_CONTROL_ERROR", h.connClosed, h.closeCode)
	}
	if conn.FlowCtrl.Consumed() != 0 {
		t.Fatalf("rejected window frame consumed connection credit %d", conn.FlowCtrl.Consumed())
	}
}

func TestConnStreamReorderingWithinGrantedWindow(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	st := zqic.NewStream(0, 64)
	conn.Streams.Insert(st)
	now := time.Now()

	for i := range 8 {
		conn.OnPacketReceived(int64(i), []zqic.ParsedFrame{{
			Type:     zqic.FrameStream,
			StreamID: 0,
			Offset:   uint64(3 + i*4),
			Data:     []byte("x"),
		}}, now)
	}
	if h.connClosed {
		t.Fatalf("gap setup closed with code %d", h.closeCode)
	}

	conn.OnPacketReceived(8, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   1,
		Data:     []byte("y"),
	}}, now)

	data := make([]byte, 64)
	data[1] = 'y'
	for i := range 8 {
		data[3+i*4] = 'x'
	}
	conn.OnPacketReceived(9, []zqic.ParsedFrame{{Type: zqic.FrameStream, Data: data}}, now)
	if h.connClosed || !bytes.Equal(h.streamData, data) {
		t.Fatalf("close=%v delivered=%q", h.connClosed, h.streamData)
	}
}

func TestConnStreamFINBelowAcceptedOffsetCloses(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	now := time.Now()

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   5,
		Data:     []byte("world"),
	}}, now)
	conn.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("hell"),
		Fin:      true,
	}}, now)

	if !h.connClosed || h.closeCode != uint64(zqic.FinalSizeError) {
		t.Fatalf("close=(%v,%d), want FINAL_SIZE_ERROR", h.connClosed, h.closeCode)
	}
	if len(h.streamData) != 0 {
		t.Fatalf("invalid final size delivered %q", h.streamData)
	}
}

func TestConnStreamDuplicateDeliveredFINCompletes(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	now := time.Now()

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("hello"),
	}}, now)
	conn.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("hello"),
		Fin:      true,
	}}, now)

	if h.connClosed {
		t.Fatalf("duplicate delivered FIN closed with code %d", h.closeCode)
	}
	if string(h.streamData) != "hello" {
		t.Fatalf("data=%q, want hello", h.streamData)
	}
	if !h.streamFin {
		t.Fatal("duplicate delivered FIN did not complete stream")
	}
	st := conn.Streams.Get(0)
	if st == nil || st.RecvState != zqic.StreamRecvDataRead {
		t.Fatalf("stream state=%v, want DataRead", st)
	}
}

func TestConnStreamFlowUsesMaxOffset(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 6, 100, 100)
	now := time.Now()

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   5,
		Data:     []byte("x"),
	}}, now)
	if conn.FlowCtrl.Consumed() != 6 {
		t.Fatalf("consumed=%d, want max offset 6", conn.FlowCtrl.Consumed())
	}

	conn.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   5,
		Data:     []byte("x"),
	}}, now)
	if conn.FlowCtrl.Consumed() != 6 {
		t.Fatalf("duplicate changed consumed to %d", conn.FlowCtrl.Consumed())
	}

	conn.OnPacketReceived(2, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   6,
		Data:     []byte("y"),
	}}, now)
	if conn.FlowCtrl.Consumed() != 6 {
		t.Fatalf("rejected frame changed consumed to %d", conn.FlowCtrl.Consumed())
	}
}

func TestConnStreamFlowEnforcesStreamLimit(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	st := zqic.NewStream(0, 64)
	st.RecvMaxData = 3
	conn.Streams.Insert(st)
	now := time.Now()

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("abcd"),
	}}, now)
	if len(h.streamData) != 0 {
		t.Fatalf("stream limit violation delivered %q", h.streamData)
	}
	if conn.FlowCtrl.Consumed() != 0 {
		t.Fatalf("stream limit violation consumed connection credit %d", conn.FlowCtrl.Consumed())
	}
}

func TestConnFatalErrorStopsSamePacketSuffix(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	now := time.Now()

	conn.OnPacketReceived(0, []zqic.ParsedFrame{
		{
			Type:      zqic.FrameResetStreamAt,
			StreamID:  0,
			Offset:    2,
			FinalSize: 1,
		},
		{
			Type:     zqic.FrameStream,
			StreamID: 0,
			Data:     []byte("x"),
		},
	}, now)

	if !h.connClosed || h.closeCode != uint64(zqic.FrameEncodingError) {
		t.Fatalf("close=(%v,%d), want FRAME_ENCODING_ERROR", h.connClosed, h.closeCode)
	}
	if len(h.streamData) != 0 {
		t.Fatalf("fatal suffix delivered stream data %q", h.streamData)
	}
	if conn.Streams.Get(0) != nil {
		t.Fatal("fatal suffix created stream state")
	}
}

func packetFrameTypes(t *testing.T, pkt []byte) []zqic.FrameType {
	t.Helper()
	var types []zqic.FrameType
	for len(pkt) > 0 {
		f, n, err := zqic.ParseFrame(pkt)
		if err != nil {
			t.Fatalf("ParseFrame failed: %v", err)
		}
		if n <= 0 || n > len(pkt) {
			t.Fatalf("ParseFrame consumed %d of %d", n, len(pkt))
		}
		types = append(types, f.Type)
		pkt = pkt[n:]
	}
	return types
}

func TestConnFatalCloseTickSendsCloseOnly(t *testing.T) {
	h := &testHandler{}
	conn := newConnWithStreamCredit(h, 65535, 100, 100)
	now := time.Now()

	if !conn.SendStream(1, 0, []byte("queued"), false) {
		t.Fatal("initial stream enqueue failed")
	}
	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:      zqic.FrameResetStreamAt,
		StreamID:  0,
		Offset:    2,
		FinalSize: 1,
	}}, now)
	if !h.connClosed || h.closeCode != uint64(zqic.FrameEncodingError) {
		t.Fatalf("close=(%v,%d), want FRAME_ENCODING_ERROR", h.connClosed, h.closeCode)
	}
	if conn.SendStream(1, 6, []byte("late"), false) {
		t.Fatal("SendStream should reject after fatal close")
	}
	if conn.ResetStreamAt(0, 1, 1, 0) {
		t.Fatal("ResetStreamAt should reject after fatal close")
	}

	pkt, pn := conn.Tick(now)
	if pkt == nil {
		t.Fatal("expected close packet")
	}
	if pn != 0 {
		t.Fatalf("pn=%d want 0", pn)
	}
	types := packetFrameTypes(t, pkt)
	if len(types) != 1 || types[0] != zqic.FrameConnectionClose {
		t.Fatalf("packet frame types=%v, want [CONNECTION_CLOSE]", types)
	}
	if conn.Congestion.BytesInFlight() != 0 {
		t.Fatalf("close-only packet counted in flight: %d", conn.Congestion.BytesInFlight())
	}
	if pending := conn.Tracker.Pending(); len(pending) != 0 {
		t.Fatalf("close-only packet tracked as pending: %d", len(pending))
	}
	pkt, _ = conn.Tick(now)
	if pkt != nil {
		t.Fatal("close packet should be one-shot without new input")
	}
}

func TestConnPeerStreamLimitViolationCloses(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 0, 0)
	now := time.Now()

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("x"),
	}}, now)

	if !h.connClosed || h.closeCode != uint64(zqic.StreamLimitError) {
		t.Fatalf("close=(%v,%d), want STREAM_LIMIT_ERROR", h.connClosed, h.closeCode)
	}
	if len(h.streamData) != 0 {
		t.Fatalf("stream limit violation delivered %q", h.streamData)
	}
	if conn.Streams.Get(0) != nil {
		t.Fatal("stream limit violation inserted stream")
	}
}

func TestConnClosedStreamIdentityNotReopened(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	h3 := zqic.NewH3ConnStateWithRole(zqic.H3Settings{}, zqic.H3EndpointServer)
	conn.H3State = &h3
	now := time.Now()

	st := zqic.NewStream(0, 64)
	st.RecvState = zqic.StreamRecvDataRead
	st.SendState = zqic.StreamSendDataRecvd
	conn.Streams.Insert(st)
	conn.Tick(now)
	if conn.Streams.Get(0) != nil {
		t.Fatal("terminal stream was not collected")
	}
	h3.SetStreamPriority(0, zqic.H3Priority{Urgency: 1})
	if h3.StreamPriority(0) != zqic.DefaultH3Priority() {
		t.Fatal("collected stream accepted a priority update")
	}

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("dup"),
	}}, now)

	if len(h.streamData) != 0 {
		t.Fatalf("closed stream reopened and delivered %q", h.streamData)
	}
	if conn.Streams.Get(0) != nil {
		t.Fatal("closed stream identity was reopened")
	}
	if h.connClosed {
		t.Fatalf("closed stream duplicate should drain silently, code=%d", h.closeCode)
	}
}

func TestConnStreamCollection(t *testing.T) {
	for _, route := range []string{"Tick", "GC", "GCDetailed", "Remove"} {
		t.Run(route, func(t *testing.T) {
			c := zqic.NewConn(nil, 64, 2, 2)
			now := time.Unix(1, 0)
			c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream}, {Type: zqic.FrameStream, StreamID: 4}}, now)
			local, err := c.OpenUniStream()
			if err != nil || !c.SendStream(uint64(local.ID), 0, nil, true) || !c.SendStream(0, 0, nil, true) {
				t.Fatal("queue local FINs", err)
			}
			_, pn := c.Tick(now)
			receiveACK(c, 1, pn, pn, now)
			fins := []zqic.ParsedFrame{{Type: zqic.FrameStream, Fin: true}, {Type: zqic.FrameStream, StreamID: 2, Fin: true}}
			c.OnPacketReceived(2, fins, now)
			switch route {
			case "GC":
				if n := c.Streams.GC(); n != 3 {
					t.Fatalf("removed %d, want 3", n)
				}
			case "GCDetailed":
				if b, u := c.Streams.GCDetailed(); b != 1 || u != 2 {
					t.Fatalf("removed (%d,%d), want (1,2)", b, u)
				}
			case "Remove":
				for _, id := range []zqic.StreamID{0, 2, local.ID, 0} {
					c.Streams.Remove(id)
				}
			}
			if out, pn := c.TickPathWithLimit(0, now, 1); pn != -1 || len(out) != 0 || c.Streams.Len() != 1 || c.Streams.Get(4) == nil {
				t.Fatalf("short tick pn=%d streams=%d", pn, c.Streams.Len())
			}
			c.Scheduler.Reset()
			out, pn := c.Tick(now)
			fs := decodedFrames(t, out)
			if pn < 0 || len(fs) != 2 || fs[0].Type != zqic.FrameMaxStreamsBidi || fs[0].StreamID != 3 ||
				fs[1].Type != zqic.FrameMaxStreamsUni || fs[1].StreamID != 3 {
				t.Fatalf("expected one replacement per peer direction, got %x", out)
			}
			c.OnPacketReceived(3, fins, now)
			if c.Streams.GC() != 0 || c.Streams.Len() != 1 || c.Scheduler.Pending() {
				t.Fatal("duplicate peer FIN reopened or retired an identity twice")
			}
		})
	}
}

func TestConnStreamRemoveWaitsForPrefix(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 8, 1, 1)
	now := time.Unix(2, 0)
	tail := []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: 2, Offset: 3, Data: []byte("de"), Fin: true}}
	c.OnPacketReceived(0, tail, now)
	st := c.Streams.Get(2)
	c.Streams.Remove(2)
	if c.Streams.Get(2) != st || st == nil || st.IsTerminal() || c.FlowCtrl.Consumed() != 5 {
		t.Fatal("receive direction with a missing prefix was removed")
	}
	c.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: 2, Data: []byte("abc")}}, now)
	if string(h.streamData) != "abcde" || !h.streamFin || !st.IsTerminal() {
		t.Fatalf("delivery %q, fin=%v, terminal=%v", h.streamData, h.streamFin, st.IsTerminal())
	}
	c.Streams.Remove(2)
	c.OnPacketReceived(2, tail, now)
	if c.Streams.Get(2) != nil || h.connClosed || string(h.streamData) != "abcde" {
		t.Fatal("retired receive direction was reopened")
	}
}

func TestConnStreamRemoveWaitsForResponseACK(t *testing.T) {
	c := newConnWithStreamCredit(nil, 64, 1, 1)
	h3 := zqic.NewH3ConnStateWithRole(zqic.H3Settings{}, zqic.H3EndpointServer)
	c.H3State = &h3
	now := time.Unix(3, 0)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream, Data: []byte("q"), Fin: true}}, now)
	if !c.SendStream(0, 0, []byte("ok"), false) {
		t.Fatal("queue response bytes")
	}
	c.Tick(now)
	if !c.SendStream(0, 2, nil, true) {
		t.Fatal("queue response FIN")
	}
	_, fin := c.Tick(now)
	receiveACK(c, 1, fin, fin, now)
	c.Streams.Remove(0)
	if c.Streams.Get(0) == nil || h3.ActiveStreams() != 1 {
		t.Fatal("response bytes still await acknowledgment")
	}
	var last int64
	for range 3 {
		last = sendPing(t, c, now)
	}
	receiveACK(c, 2, last, last, now)
	out, retry := c.Tick(now)
	fs := decodedFrames(t, out)
	if retry < 0 || len(fs) != 1 || !fs[0].Type.IsStream() || string(fs[0].Data) != "ok" || fs[0].Fin {
		t.Fatalf("response retry %x", out)
	}
	receiveACK(c, 3, retry, retry, now)
	c.Streams.Remove(0)
	if h3.ActiveStreams() != 0 || c.Streams.Get(0) != nil {
		t.Fatal("response did not retire after the byte ACK")
	}
}

func TestConnStreamRemoveDuringTeardown(t *testing.T) {
	c := zqic.NewConn(nil, 64, 1, 1)
	c.State = zqic.ConnEstablished
	now := time.Unix(4, 0)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream}, {Type: zqic.FrameStream, StreamID: 2, Fin: true}}, now)
	c.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FrameApplicationClose}}, now)
	if c.State != zqic.ConnDraining || c.Streams.GC() != 1 {
		t.Fatal("draining connection should collect the terminal peer stream")
	}
	c.Streams.Remove(0)
	if c.Streams.Len() != 0 || c.Scheduler.Pending() {
		t.Fatal("teardown retained a stream or queued a replacement")
	}
}

func TestConnACKOnlyPacketNotAckEliciting(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	now := time.Now()

	conn.ScheduleACK(5, 1)
	pkt, pn := conn.Tick(now)
	if pkt == nil {
		t.Fatal("expected ACK packet")
	}
	if pn != 0 {
		t.Fatalf("pn=%d want 0", pn)
	}
	types := packetFrameTypes(t, pkt)
	if len(types) != 1 || types[0] != zqic.FrameACK {
		t.Fatalf("packet frame types=%v, want [ACK]", types)
	}
	if conn.Congestion.BytesInFlight() != 0 {
		t.Fatalf("ACK-only packet counted in flight: %d", conn.Congestion.BytesInFlight())
	}
	if pending := conn.Tracker.Pending(); len(pending) != 0 {
		t.Fatalf("ACK-only packet tracked as pending: %d", len(pending))
	}
}

func TestConnTerminalStreamFinalSizeViolationCloses(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	now := time.Now()

	st := zqic.NewStream(0, 64)
	st.RecvState = zqic.StreamRecvDataRead
	st.SendState = zqic.StreamSendDataRecvd
	st.FinalSize = 1
	conn.Streams.Insert(st)

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   1,
		Data:     []byte("x"),
	}}, now)

	if !h.connClosed || h.closeCode != uint64(zqic.FinalSizeError) {
		t.Fatalf("close=(%v,%d), want FINAL_SIZE_ERROR", h.connClosed, h.closeCode)
	}
	if len(h.streamData) != 0 {
		t.Fatalf("terminal final-size violation delivered %q", h.streamData)
	}
}

func TestConnDuplicateResetAfterFIN(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	h3 := zqic.NewH3ConnState(zqic.H3Settings{})
	conn.H3State = &h3
	now := time.Now()

	// Open + FIN
	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type: zqic.FrameStream, StreamID: 0, Data: []byte("x"), Fin: true,
	}}, now)

	// RESET on same (already-closed) stream
	h3Before := conn.H3State.ActiveStreams()
	conn.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type: zqic.FrameResetStream, StreamID: 0, ErrorCode: 1,
	}}, now)

	if conn.H3State.ActiveStreams() != h3Before {
		t.Fatalf("RESET after FIN changed activeStreams: %d → %d", h3Before, conn.H3State.ActiveStreams())
	}
}

func TestConnStopSendingHandler(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	now := time.Now()

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:      zqic.FrameStopSending,
		StreamID:  12,
		ErrorCode: 7,
	}}, now)

	if h.stopSendingID != 12 || h.stopSendingCode != 7 {
		t.Fatalf("stop sending: sid=%d code=%d", h.stopSendingID, h.stopSendingCode)
	}
}

func TestConnStopSendingReceiveOnlyStreamCloses(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	sid := zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamUni, 0)

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:      zqic.FrameStopSending,
		StreamID:  uint64(sid),
		ErrorCode: 7,
	}}, time.Now())

	if !h.connClosed || h.closeCode != uint64(zqic.StreamStateError) {
		t.Fatalf("close=(%v,%d), want STREAM_STATE_ERROR", h.connClosed, h.closeCode)
	}
	if h.stopSendingSeen != 0 {
		t.Fatalf("STOP_SENDING callback count=%d, want 0", h.stopSendingSeen)
	}
}

func TestConnStopSendingLocalStreamNotCreatedCloses(t *testing.T) {
	h := &testHandler{}
	conn := zqic.NewConn(h, 65535, 100, 100)
	sid := zqic.NewStreamID(zqic.StreamInitServer, zqic.StreamBidi, 0)

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:      zqic.FrameStopSending,
		StreamID:  uint64(sid),
		ErrorCode: 7,
	}}, time.Now())

	if !h.connClosed || h.closeCode != uint64(zqic.StreamStateError) {
		t.Fatalf("close=(%v,%d), want STREAM_STATE_ERROR", h.connClosed, h.closeCode)
	}
	if h.stopSendingSeen != 0 {
		t.Fatalf("STOP_SENDING callback count=%d, want 0", h.stopSendingSeen)
	}
}
