// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"encoding/hex"
	"maps"
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func receiveACK(c *zqic.Conn, incoming, low, high int64, now time.Time) {
	ack := zqic.AckFrame{LargestAcked: high, FirstAckRange: high - low,
		Ranges: []zqic.ResolvedRange{{Smallest: low, Largest: high}}}
	c.OnPacketReceived(incoming, []zqic.ParsedFrame{{Type: zqic.FrameACK, AckFrame: &ack}}, now)
}

func newReliableResetConn(t *testing.T, h zqic.ServerHandler, maxData, bidi, uni, streamLimit uint64) *zqic.Conn {
	t.Helper()
	local := zqic.DefaultTransportParams()
	local.InitialMaxData, local.InitialMaxStreamsBidi, local.InitialMaxStreamsUni = maxData, bidi, uni
	local.InitialMaxStreamDataBL, local.InitialMaxStreamDataBR, local.InitialMaxStreamDataUni = 4096, 4096, 4096
	peer := local
	peer.InitialMaxStreamDataBL, peer.InitialMaxStreamDataBR, peer.InitialMaxStreamDataUni = streamLimit, streamLimit, streamLimit
	peer.ReliableResetEnabled = true
	c, err := zqic.NewConnWithParams(h, &local, &peer, 4096)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestStreamRecoveryLateACK(t *testing.T) {
	now := time.Unix(100, 0)
	c := datagramConn(t, nil, 0, 64)
	s, err := c.OpenUniStream()
	if err != nil {
		t.Fatal(err)
	}
	input := []byte("claim")
	if !c.SendStream(uint64(s.ID), 0, input, true) {
		t.Fatal("write refused")
	}
	clear(input)
	c.Scheduler.EnqueueDatagram([]byte("pose"))
	pkt, original := c.Tick(now)
	if len(packetFrameTypes(t, pkt)) != 2 {
		t.Fatal("expected STREAM and DATAGRAM")
	}
	for range 3 {
		c.Scheduler.EnqueuePing()
		c.Tick(now)
	}
	receiveACK(c, 0, 1, 3, now.Add(time.Millisecond))
	pkt, retry := c.Tick(now.Add(2 * time.Millisecond))
	f, n, err := zqic.ParseFrame(pkt)
	if err != nil || n != len(pkt) || !f.Type.IsStream() || !f.Fin || string(f.Data) != "claim" || retry <= original {
		t.Fatalf("retry pn=%d bytes=%x error=%v", retry, pkt, err)
	}
	charge := c.Congestion.BytesInFlight()
	receiveACK(c, 1, original, original, now.Add(3*time.Millisecond))
	c.Tick(now)
	if charge == 0 || c.Congestion.BytesInFlight() != charge || c.Streams.Get(s.ID) != nil {
		t.Fatalf("late ACK: charge=%d/%d live=%v", c.Congestion.BytesInFlight(), charge, c.Streams.Get(s.ID) != nil)
	}
	receiveACK(c, 2, retry, retry, now.Add(4*time.Millisecond))
	if c.Congestion.BytesInFlight() != 0 || c.Scheduler.Pending() {
		t.Fatal("retry did not settle")
	}
}

func TestTrackerCapacityPreservesOutput(t *testing.T) {
	c := zqic.NewConn(nil, 4096, 2, 2)
	now := time.Unix(100, 0)
	for i := range 256 {
		c.Scheduler.EnqueuePing()
		if _, pn := c.Tick(now); pn != int64(i) {
			t.Fatal(pn)
		}
	}
	c.Scheduler.EnqueuePing()
	if p, _ := c.Tick(now); p != nil {
		t.Fatal("untracked PING emitted")
	}
	c.ScheduleACK(0, 0)
	p, pn := c.Tick(now)
	if !slices.Equal(packetFrameTypes(t, p), []zqic.FrameType{zqic.FrameACK}) || pn != 256 {
		t.Fatal("ACK-only output blocked")
	}
	receiveACK(c, 0, 0, 255, now.Add(time.Millisecond))
	p, pn = c.Tick(now)
	if pn != 257 || !slices.Equal(packetFrameTypes(t, p), []zqic.FrameType{zqic.FramePing}) {
		t.Fatal("pending PING lost")
	}
	receiveACK(c, 1, pn, pn, now.Add(2*time.Millisecond))
	if c.Congestion.BytesInFlight() != 0 {
		t.Fatal(c.Congestion.BytesInFlight())
	}
}

func TestCreditFollowsConsumption(t *testing.T) {
	c := zqic.NewConn(nil, 4096, 4, 4)
	now := time.Unix(100, 0)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: 0, Offset: 4095, Data: []byte{1}},
		{Type: zqic.FrameStreamDataBlocked, StreamID: 0, MaxData: 4096}}, now)
	if got := c.Streams.Get(0).RecvMaxData; got != 4096 {
		t.Fatalf("unbacked grant %d", got)
	}
	for i := range 4 {
		length := min(1024, 4095-i*1024)
		c.OnPacketReceived(int64(i+1), []zqic.ParsedFrame{{Type: zqic.FrameStream, Offset: uint64(i * 1024), Data: make([]byte, length)}}, now)
	}
	p, _ := c.Tick(now)
	var conn, stream uint64
	for len(p) != 0 {
		f, n, err := zqic.ParseFrame(p)
		if err != nil {
			t.Fatal(err)
		}
		switch f.Type {
		case zqic.FrameMaxStreamData:
			stream = f.Length
		case zqic.FrameMaxData:
			conn = f.Length
		}
		p = p[n:]
	}
	if stream != 8192 || conn != 8192 {
		t.Fatalf("consumed 4096, grants conn=%d stream=%d", conn, stream)
	}
}

type eventHandler struct {
	testHandler
	opens, resets []zqic.StreamID
	events        []string
}

func (h *eventHandler) OnStream(_ *zqic.ConnState, id zqic.StreamID) {
	h.opens = append(h.opens, id)
	h.events = append(h.events, "open")
}
func (h *eventHandler) OnStreamReset(_ *zqic.ConnState, id zqic.StreamID, _ uint64) {
	h.resets = append(h.resets, id)
	h.events = append(h.events, "reset")
}

func TestStreamLimitsAndPeerIntroductions(t *testing.T) {
	h := new(eventHandler)
	c := zqic.NewConn(h, 4096, 1, 1)
	now := time.Unix(100, 0)
	for _, x := range []struct {
		pn    int64
		grant uint64
	}{{2, 4}, {1, 2}} {
		c.OnPacketReceived(x.pn, []zqic.ParsedFrame{{Type: zqic.FrameMaxStreamsBidi, StreamID: x.grant}, {Type: zqic.FrameMaxStreamsUni, StreamID: x.grant}}, now)
	}
	for _, open := range []func() (*zqic.Stream, error){c.OpenStream, c.OpenUniStream} {
		for range 4 {
			if _, err := open(); err != nil {
				t.Fatal(err)
			}
		}
	}
	c.OnPacketReceived(3, []zqic.ParsedFrame{{Type: zqic.FrameResetStream, StreamID: 0}, {Type: zqic.FrameStream, StreamID: 2, Data: []byte{1}, Fin: true}}, now)
	if !slices.Equal(h.opens, []zqic.StreamID{0, 2}) || !slices.Equal(h.events, []string{"open", "reset", "open"}) {
		t.Fatalf("opens=%v events=%v", h.opens, h.events)
	}
	c.Tick(now)
	if c.Streams.Get(2) != nil || c.Streams.Get(0) == nil {
		t.Fatal("incorrect stream directions on retirement")
	}
}

func TestQpackHuffmanLiterals(t *testing.T) {
	literal, _ := hex.DecodeString("f1e3c2e5f23a6ba0ab90f4ff")
	for _, x := range []struct {
		prefix      []byte
		suffix      []byte
		name, value string
	}{
		{[]byte{0, 0, 0x50, 0x8c}, nil, ":authority", "www.example.com"},
		{[]byte{0, 0, 0x2f, 5}, []byte{1, 'x'}, "www.example.com", "x"},
	} {
		data := append(append(slices.Clone(x.prefix), literal...), x.suffix...)
		before := bytes.Clone(data)
		var got zqic.QpackEntry
		n, err := zqic.NewQpackDecoder(0).DecodeFieldSection(data, func(e zqic.QpackEntry) { got = e })
		if err != nil || n != len(data) || got.Name != x.name || got.Value != x.value || !bytes.Equal(data, before) {
			t.Fatalf("got %q=%q size=%d err=%v", got.Name, got.Value, n, err)
		}
	}
}

func TestStreamRecoveryFragmentACKOrder(t *testing.T) {
	c := newConnWithStreamCredit(nil, 1<<17, 4, 4)
	st, err := c.OpenUniStream()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	input := bytes.Repeat([]byte("abcd"), 550)
	want := bytes.Clone(input)
	if !c.SendStream(uint64(st.ID), 0, input, true) {
		t.Fatal("write refused")
	}
	clear(input)
	if c.SendStream(uint64(st.ID), 7, nil, true) || c.SendStream(uint64(st.ID), uint64(len(input)), []byte{1}, false) {
		t.Fatal("admitted a conflicting final size")
	}
	var output []byte
	var last int64
	for c.Scheduler.Pending() {
		p, pn := c.Tick(now)
		f, n, err := zqic.ParseFrame(p)
		if err != nil || n != len(p) || !f.Type.IsStream() || f.Offset != uint64(len(output)) {
			t.Fatalf("fragment pn=%d off=%d size=%d error=%v", pn, f.Offset, n, err)
		}
		output = append(output, f.Data...)
		if f.Fin != (len(output) == len(want)) {
			t.Fatal("misplaced FIN")
		}
		last = pn
	}
	if last < 1 || !bytes.Equal(output, want) {
		t.Fatal("fragmentation changed source")
	}
	receiveACK(c, 0, last, last, now)
	c.Tick(now)
	if st.SendState != zqic.StreamSendDataSent || c.Streams.Get(st.ID) == nil {
		t.Fatal("FIN ACK retired missing prefix")
	}
	receiveACK(c, 1, 0, last-1, now)
	c.Tick(now)
	if c.Streams.Get(st.ID) != nil || c.SendStream(uint64(st.ID), 0, nil, false) {
		t.Fatal("acknowledged send-only stream reopened")
	}
}

func TestStreamRecoveryShorterReset(t *testing.T) {
	for _, order := range []string{"ACK first", "shorten first"} {
		t.Run(order, func(t *testing.T) {
			now := time.Unix(100, 0)
			c := newReliableResetConn(t, nil, 4, 0, 1, 4)
			st, err := c.OpenUniStream()
			if err != nil {
				t.Fatal(err)
			}
			if !c.ResetStreamAt(st.ID, 7, 4, 4) || !c.SendStream(uint64(st.ID), 0, []byte("ab"), false) {
				t.Fatal("initial reset and data refused")
			}
			p, old := c.Tick(now)
			if frames := decodedFrames(t, p); len(frames) != 2 || frames[0].Type != zqic.FrameResetStreamAt ||
				frames[0].Offset != 4 || !frames[1].Type.IsStream() || string(frames[1].Data) != "ab" {
				t.Fatalf("initial packet %v", frames)
			}
			if order == "ACK first" {
				receiveACK(c, 0, old, old, now)
			}
			if !c.ResetStreamAt(st.ID, 7, 4, 2) {
				t.Fatal("shorter reset refused")
			}
			p, current := c.Tick(now)
			if frames := decodedFrames(t, p); len(frames) != 1 || frames[0].Type != zqic.FrameResetStreamAt ||
				frames[0].Offset != 2 || frames[0].FinalSize != 4 || frames[0].ErrorCode != 7 {
				t.Fatalf("replacement packet %v", frames)
			}
			if order == "shorten first" {
				receiveACK(c, 0, old, old, now)
			}
			if st.IsTerminal() {
				t.Fatal("old ACK settled the replacement reset")
			}
			receiveACK(c, 1, current, current, now)
			if !st.IsTerminal() {
				t.Fatal("lost the prefix ACK when replacing the reset")
			}
		})
	}
}

func TestStreamRecoveryReliableReset(t *testing.T) {
	now := time.Unix(100, 0)
	c := newReliableResetConn(t, nil, 4096, 4, 4, 4096)
	st, err := c.OpenUniStream()
	if err != nil {
		t.Fatal(err)
	}
	sid := uint64(st.ID)
	if !c.SendStream(sid, 0, []byte("abcdef"), true) {
		t.Fatal("write refused")
	}
	_, original := c.Tick(now)
	if !c.ResetStreamAt(st.ID, 42, 6, 5) {
		t.Fatal("initial reset refused")
	}
	c.Tick(now)
	if !c.ResetStreamAt(st.ID, 42, 6, 3) || c.ResetStreamAt(st.ID, 42, 6, 4) ||
		c.ResetStreamAt(st.ID, 41, 6, 3) || c.SendStream(sid, 3, []byte("d"), false) {
		t.Fatal("revised reset did not preserve the final size, code and reliable prefix")
	}
	for range 4 {
		c.Scheduler.EnqueuePing()
		c.Tick(now)
	}
	// Both earlier resets and the original data packet disappear. Recover only
	// the most recent reset and the three bytes the peer is still owed.
	receiveACK(c, 0, 3, 5, now)
	p, retry := c.Tick(now)
	var prefix []byte
	sawReset := false
	for len(p) > 0 {
		f, n, err := zqic.ParseFrame(p)
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case f.Type.IsStream():
			if f.Fin || f.Offset != 0 {
				t.Fatalf("retry FIN=%v offset=%d", f.Fin, f.Offset)
			}
			prefix = append(prefix, f.Data...)
		case f.Type == zqic.FrameResetStreamAt:
			if sawReset || f.Offset != 3 || f.FinalSize != 6 || f.ErrorCode != 42 {
				t.Fatalf("repeat=%v prefix=%d final=%d code=%d", sawReset, f.Offset, f.FinalSize, f.ErrorCode)
			}
			sawReset = true
		default:
			t.Fatalf("unexpected retry %v", f.Type)
		}
		p = p[n:]
	}
	if !sawReset || string(prefix) != "abc" || retry <= original {
		t.Fatalf("reset=%v data=%q retry=%d", sawReset, prefix, retry)
	}
	receiveACK(c, 1, original, original, now)
	if st.IsTerminal() {
		t.Fatal("prefix ACK retired the reset before its ACK")
	}
	receiveACK(c, 2, retry, retry, now)
	c.Tick(now)
	if c.Streams.Get(st.ID) != nil || st.SendState != zqic.StreamSendDataRecvd {
		t.Fatal("reset did not retire")
	}
}

func TestCreditQueueAndLoss(t *testing.T) {
	const streams = 10
	now := time.Unix(100, 0)
	c := zqic.NewConn(nil, 4096*streams, streams, 0)
	data := make([]byte, 4096)
	for i := range streams {
		c.OnPacketReceived(int64(i), []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: uint64(i * 4), Data: data}}, now)
	}
	if c.FlowCtrl.Available() != 0 {
		t.Fatalf("before MAX_DATA, available=%d", c.FlowCtrl.Available())
	}
	for i := range streams {
		if limit := c.Streams.Get(zqic.StreamID(i * 4)).RecvMaxData; limit != 4096 {
			t.Fatalf("before first packet, stream %d limit=%d", i*4, limit)
		}
	}
	readGrants := func(p []byte) (map[uint64]uint64, uint64) {
		t.Helper()
		grants := map[uint64]uint64{}
		var conn uint64
		for len(p) > 0 {
			f, n, err := zqic.ParseFrame(p)
			if err != nil {
				t.Fatal(err)
			}
			switch f.Type {
			case zqic.FrameMaxStreamData:
				grants[f.StreamID] = f.Length
			case zqic.FrameMaxData:
				conn = f.Length
			default:
				t.Fatalf("unexpected credit packet frame %v", f.Type)
			}
			p = p[n:]
		}
		return grants, conn
	}
	p, first := c.Tick(now)
	grants, conn := readGrants(p)
	if len(grants) != 8 || conn != 2*4096*streams {
		t.Fatalf("first grants=%v max_data=%d", grants, conn)
	}
	for i := range streams {
		id := zqic.StreamID(i * 4)
		if got, want := c.Streams.Get(id).RecvMaxData, max(4096, grants[uint64(id)]); got != want {
			t.Fatalf("after first packet, stream %d limit=%d, want %d", id, got, want)
		}
	}
	if !c.Scheduler.Pending() {
		t.Fatal("remaining grants lost at queue capacity")
	}
	p, second := c.Tick(now)
	rest, _ := readGrants(p)
	for i := range streams {
		id := uint64(i * 4)
		if max(grants[id], rest[id]) != 8192 {
			t.Fatalf("missing grant for stream %d", id)
		}
	}
	c.OnPacketReceived(10, []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: 0, Offset: 4096, Data: data[:2048]}}, now)
	p, _ = c.Tick(now)
	newer, _ := readGrants(p)
	if newer[0] != 10240 {
		t.Fatalf("newer grant %v", newer)
	}
	c.Scheduler.EnqueuePing()
	_, last := c.Tick(now)
	receiveACK(c, 11, second, last, now)
	p, retry := c.Tick(now)
	repeated, limit := readGrants(p)
	delete(grants, 0)
	// Renew the lost connection grant with the 2048 bytes released
	// since its first transmission. Stream 0 has a newer carrier.
	if want := conn + 2048; retry <= first || limit != want || !maps.Equal(grants, repeated) {
		t.Fatalf("retry %d stream grants %v want %v, connection limit %d want %d", retry, repeated, grants, limit, want)
	}
}

func TestCreditAfterStreamRetirement(t *testing.T) {
	now := time.Unix(100, 0)
	c := zqic.NewConn(nil, 4096, 1, 1)
	c.OnPacketReceived(0, []zqic.ParsedFrame{
		{Type: zqic.FrameStream, StreamID: 0, Data: make([]byte, 500)},
		{Type: zqic.FrameStream, StreamID: 2, Offset: 1000, Data: []byte{1}},
	}, now)
	if !c.SendStream(0, 0, nil, true) {
		t.Fatal("local FIN refused")
	}
	_, fin := c.Tick(now)
	receiveACK(c, 1, fin, fin, now)
	resets := []zqic.ParsedFrame{
		{Type: zqic.FrameResetStream, StreamID: 0, FinalSize: 1312},
		{Type: zqic.FrameResetStream, StreamID: 2, FinalSize: 2784},
	}
	c.OnPacketReceived(2, resets, now)
	c.OnPacketReceived(3, resets, now)
	p, grants := c.Tick(now)
	if c.Streams.Len() != 0 || c.FlowCtrl.Consumed() != 4096 || c.FlowCtrl.MaxData() != 8192 {
		t.Fatalf("streams=%d charged=%d max=%d", c.Streams.Len(), c.FlowCtrl.Consumed(), c.FlowCtrl.MaxData())
	}
	want := bytes.Clone(p)
	if !slices.Equal(packetFrameTypes(t, p), []zqic.FrameType{zqic.FrameMaxData, zqic.FrameMaxStreamsBidi, zqic.FrameMaxStreamsUni}) {
		t.Fatalf("missing retirement grants: %x", p)
	}
	for range 3 {
		c.Scheduler.EnqueuePing()
		c.Tick(now)
	}
	receiveACK(c, 4, grants+1, grants+3, now)
	retry, _ := c.Tick(now)
	if !bytes.Equal(retry, want) {
		t.Fatalf("retried grants %x want %x", retry, want)
	}
}

func TestRecoveryWarmedAllocations(t *testing.T) {
	now := time.Unix(100, 0)
	c := newConnWithStreamCredit(nil, 1<<24, 4, 4)
	st, err := c.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("claim")
	ack := zqic.AckFrame{Ranges: make([]zqic.ResolvedRange, 1)}
	frames := []zqic.ParsedFrame{{Type: zqic.FrameACK, AckFrame: &ack}}
	var incoming int64
	var offset uint64
	mark := func(lo, hi int64) {
		ack.LargestAcked, ack.FirstAckRange = hi, hi-lo
		ack.Ranges[0] = zqic.ResolvedRange{Smallest: lo, Largest: hi}
		c.OnPacketReceived(incoming, frames, now)
		incoming++
	}
	allocs := testing.AllocsPerRun(1000, func() {
		if !c.SendStream(uint64(st.ID), offset, data, false) {
			t.Fatal("admission blocked")
		}
		_, pn := c.Tick(now)
		for range 3 {
			c.Scheduler.EnqueuePing()
			c.Tick(now)
		}
		mark(pn+1, pn+3)
		p, retry := c.Tick(now)
		if len(p) == 0 || retry <= pn {
			t.Fatal("retry blocked")
		}
		mark(pn, pn)
		mark(retry, retry)
		offset += uint64(len(data))
	})
	if allocs != 0 || c.Congestion.BytesInFlight() != 0 {
		t.Fatalf("allocations=%v outstanding=%d", allocs, c.Congestion.BytesInFlight())
	}
}

func TestPeerStreamFirstControl(t *testing.T) {
	h := new(eventHandler)
	c := zqic.NewConn(h, 4096, 4, 4)
	now := time.Unix(100, 0)
	for i, f := range []zqic.ParsedFrame{
		{Type: zqic.FrameMaxStreamData, StreamID: 0, MaxStreamData: 32},
		{Type: zqic.FrameStopSending, StreamID: 4},
		{Type: zqic.FrameStreamDataBlocked, StreamID: 2, MaxData: 4096},
		{Type: zqic.FrameResetStreamAt, StreamID: 6},
		{Type: zqic.FrameResetStream, StreamID: 2},
	} {
		c.OnPacketReceived(int64(i), []zqic.ParsedFrame{f}, now)
	}
	if !slices.Equal(h.opens, []zqic.StreamID{0, 4, 2, 6}) || !slices.Equal(h.resets, []zqic.StreamID{6, 2}) {
		t.Fatalf("introductions %v resets %v", h.opens, h.resets)
	}
	c.Tick(now)
	c.OnPacketReceived(5, []zqic.ParsedFrame{{Type: zqic.FrameStreamDataBlocked, StreamID: 2}}, now)
	if c.Streams.Get(2) != nil || c.Streams.Get(6) != nil || len(h.opens) != 4 || h.connClosed {
		t.Fatal("retired stream reintroduced")
	}
}

func TestTrackerInteriorCapacity(t *testing.T) {
	var tr zqic.SentPacketTracker
	for i := range 256 {
		if !tr.Track(zqic.SentPacket{PacketNumber: int64(i)}) {
			t.Fatal(i)
		}
	}
	tr.Remove(23)
	if !tr.Track(zqic.SentPacket{PacketNumber: 256}) || tr.Track(zqic.SentPacket{PacketNumber: 257}) {
		t.Fatal("incorrect capacity after interior removal")
	}
	pending := tr.Pending()
	if len(pending) != 256 || pending[0].PacketNumber != 0 || pending[23].PacketNumber != 24 || pending[255].PacketNumber != 256 {
		t.Fatal("reclamation changed the order of live packets")
	}
}

func TestQpackHuffmanCodewords(t *testing.T) {
	// RFC 7541 C.4.3, with QPACK literal-name and value prefixes.
	field, err := hex.DecodeString("00002f0125a849e95ba97d7f8925a849e95bb8e8b4bf")
	if err != nil {
		t.Fatal(err)
	}
	var got zqic.QpackEntry
	dec := zqic.NewQpackDecoder(0)
	n, err := dec.DecodeFieldSection(field, func(e zqic.QpackEntry) { got = e })
	if err != nil || n != len(field) || got.Name != "custom-key" || got.Value != "custom-value" {
		t.Fatalf("field=%v n=%d err=%v", got, n, err)
	}
	for _, lit := range [][]byte{{0x81, 0x18}, {0x81, 0xff}, {0x84, 0xff, 0xff, 0xff, 0xff}, {0x82, 0x1f}} {
		field := append([]byte{0, 0, 0x50}, lit...)
		_, err := dec.DecodeFieldSection(field, func(zqic.QpackEntry) { t.Fatal("emitted an invalid literal") })
		if err == nil {
			t.Fatalf("accepted %x", lit)
		}
	}
}

func TestStreamRecoveryIntermediateACK(t *testing.T) {
	now := time.Unix(100, 0)
	c := newConnWithStreamCredit(nil, 8192, 4, 4)
	st, err := c.OpenUniStream()
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, zqic.MaxDatagramSize-5) // one full-size STREAM at offset zero
	if !c.SendStream(uint64(st.ID), 0, payload, true) {
		t.Fatal("write refused")
	}
	p, original := c.Tick(now)
	if len(p) < zqic.MaxDatagramSize-1 || c.Scheduler.Pending() {
		t.Fatalf("fixture fragmented: %d", len(p))
	}
	lose := func(incoming, pn int64) {
		for range 3 {
			c.Scheduler.EnqueuePing()
			c.Tick(now)
		}
		receiveACK(c, incoming, pn+1, pn+3, now)
	}
	lose(0, original)
	p, middle := c.Tick(now)
	f, n, err := zqic.ParseFrame(p)
	if err != nil || n != len(p) || !f.Fin || !f.Type.IsStream() {
		t.Fatal("full-size retry starved")
	}
	lose(1, middle)
	c.ScheduleACK(0, 0)
	p, latest := c.Tick(now)
	frames := decodedFrames(t, p)
	if latest <= middle || len(frames) != 2 || frames[0].Type != zqic.FrameACK ||
		!frames[1].Type.IsStream() || frames[1].Fin || len(frames[1].Data) == 0 {
		t.Fatal("smaller retry after an ACK", frames)
	}
	charge := c.Congestion.BytesInFlight()
	receiveACK(c, 2, middle, middle, now)
	c.Tick(now)
	if !st.IsTerminal() || c.Streams.Get(st.ID) != nil || c.Scheduler.Pending() || charge != c.Congestion.BytesInFlight() {
		t.Fatal("ACK for intermediate carrier failed to settle stream independently")
	}
	receiveACK(c, 3, latest, latest, now)
	if c.Congestion.BytesInFlight() != 0 {
		t.Fatal("final packet charge survived ACK")
	}
}

func TestStreamRecoveryFragmentCapacity(t *testing.T) {
	now := time.Unix(100, 0)
	c := newConnWithStreamCredit(nil, 1<<20, 4, 4)
	st, err := c.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte{7}
	offset := uint64(0)
	for range 16 {
		for range 16 {
			if !c.SendStream(uint64(st.ID), offset, payload, false) {
				t.Fatal("early admission refusal", offset)
			}
			offset++
		}
		if p, _ := c.Tick(now); len(p) == 0 {
			t.Fatal("packet blocked")
		}
	}
	if c.SendStream(uint64(st.ID), offset, payload, false) {
		t.Fatal("admitted an unowned source")
	}
	receiveACK(c, 0, 1, 1, now)
	if !c.SendStream(uint64(st.ID), offset, payload, true) {
		t.Fatal("interior ACK did not free sources")
	}
	p, pn := c.Tick(now)
	f, n, err := zqic.ParseFrame(p)
	if err != nil || n != len(p) || f.Offset != offset || !f.Fin {
		t.Fatal("refused data changed offsets or leaked into output")
	}
	receiveACK(c, 1, 0, pn, now)
	if st.SendState != zqic.StreamSendDataRecvd || c.Congestion.BytesInFlight() != 0 {
		t.Fatal("out-of-order fragments did not settle")
	}
}

func TestResetStreamAtQueueAdmission(t *testing.T) {
	c := newReliableResetConn(t, nil, 1<<16, 8, 4, 1<<16)
	now := time.Unix(100, 0)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: 12}}, now)
	for i := range 4 {
		if !c.ResetStreamAt(zqic.StreamID(4*i), 9, 4, 3) {
			t.Fatal("initial reset refused", i)
		}
	}
	st, err := c.OpenUniStream()
	if err != nil {
		t.Fatal(err)
	}
	id := uint64(st.ID)
	if !c.SendStream(id, 0, []byte("ab"), false) || !c.SendStream(id, 2, []byte("cdef"), true) {
		t.Fatal("queue refused data")
	}
	credit := c.SendFlowCtrl.Consumed()
	if c.ResetStreamAt(st.ID, 7, 6, 1) || st.SendState != zqic.StreamSendSend || c.SendFlowCtrl.Consumed() != credit {
		t.Fatal("failed reset changed existing send")
	}
	if !c.ResetStreamAt(0, 9, 4, 1) {
		t.Fatal("reduction of queued reset refused")
	}
	p, _ := c.Tick(now)
	var sent []byte
	for len(p) > 0 {
		f, n, err := zqic.ParseFrame(p)
		if err != nil {
			t.Fatal(err)
		}
		if f.Type.IsStream() {
			sent = append(sent, f.Data...)
		}
		if f.Type == zqic.FrameResetStreamAt && f.StreamID == 0 && f.Offset != 1 {
			t.Fatal("obsolete queued reset")
		}
		p = p[n:]
	}
	if string(sent) != "abcdef" {
		t.Fatal("queue refusal discarded bytes")
	}
	// An implicitly opened peer stream can receive its first data later, after a reset or ACK has already updated the sending half.
	if !c.SendStream(0, 0, []byte{'a'}, false) {
		t.Fatal("missing prefix refused")
	}
	_, last := c.Tick(now)
	receiveACK(c, 1, 0, last, now)
	c.OnPacketReceived(2, []zqic.ParsedFrame{{Type: zqic.FrameStream, Fin: true}}, now)
	peer := c.Streams.Get(0)
	if peer == nil || !peer.IsTerminal() {
		t.Fatal("lost send state on peer introduction")
	}
}
