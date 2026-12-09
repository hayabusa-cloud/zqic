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

var edgeTestNow = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// testHandler2 is a minimal ServerHandler for coverage edge tests.
type testHandler2 struct{}

func (*testHandler2) OnConnection(*zqic.ConnState)                              {}
func (*testHandler2) OnStream(*zqic.ConnState, zqic.StreamID)                   {}
func (*testHandler2) OnStreamData(*zqic.ConnState, zqic.StreamID, []byte, bool) {}
func (*testHandler2) OnStreamReset(*zqic.ConnState, zqic.StreamID, uint64)      {}
func (*testHandler2) OnStopSending(*zqic.ConnState, zqic.StreamID, uint64)      {}
func (*testHandler2) OnDatagram(*zqic.ConnState, []byte)                        {}
func (*testHandler2) OnConnectionClose(*zqic.ConnState, uint64, []byte)         {}

func newH3() *zqic.H3ConnState {
	s := zqic.NewH3ConnState(zqic.H3Settings{})
	return &s
}

// ParseH3Frame: hit the off >= len(data) truncation after frame type varint
func TestParseH3FrameTypeOnly(t *testing.T) {
	// Frame type varint only, no length varint
	buf := []byte{0x00} // DATA frame type, no length
	_, _, err := zqic.ParseH3Frame(buf)
	if err == nil {
		t.Fatal("should fail with only frame type")
	}
}

// ParseH3Frame: second ConsumeVarint returns 0 (truncated length varint)
func TestParseH3FrameLengthTruncated(t *testing.T) {
	// 4-byte frame type (0x3fff = 0x7fff), then truncated 2-byte length varint
	buf := []byte{0x7f, 0xff, 0x40} // type=0x3fff, length starts as 2-byte but only 1 byte present
	_, _, err := zqic.ParseH3Frame(buf)
	if err == nil {
		t.Fatal("should fail with truncated length")
	}
}

// parseACKFrequency: hit Reordering Threshold truncation (pos >= len)
func TestParseACKFrequencyReorderingTruncated(t *testing.T) {
	// Build: type ACK_FREQUENCY + SeqNum + Threshold + MaxAckDelay, but no reordering threshold
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FrameACKFrequency))
	buf = zqic.AppendVarint(buf, 1)  // sequence
	buf = zqic.AppendVarint(buf, 10) // threshold
	buf = zqic.AppendVarint(buf, 25) // max ack delay
	// no reordering threshold

	_, _, err := zqic.ParseFrame(buf)
	if err == nil {
		t.Fatal("should fail without reordering byte")
	}
}

// parseResetStreamAt: hit truncation at ErrorCode
func TestParseResetStreamAtErrorCodeTruncated(t *testing.T) {
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FrameResetStreamAt))
	buf = zqic.AppendVarint(buf, 1) // stream ID
	// no error code

	_, _, err := zqic.ParseFrame(buf)
	if err == nil {
		t.Fatal("should fail without error code")
	}
}

// parseResetStreamAt: hit truncation at FinalSize
func TestParseResetStreamAtFinalSizeTruncated(t *testing.T) {
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FrameResetStreamAt))
	buf = zqic.AppendVarint(buf, 1)    // stream ID
	buf = zqic.AppendVarint(buf, 0x42) // error code
	// no final size

	_, _, err := zqic.ParseFrame(buf)
	if err == nil {
		t.Fatal("should fail without final size")
	}
}

// parseResetStreamAt: hit truncation at ReliableSize
func TestParseResetStreamAtReliableSizeTruncated(t *testing.T) {
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FrameResetStreamAt))
	buf = zqic.AppendVarint(buf, 1)    // stream ID
	buf = zqic.AppendVarint(buf, 0x42) // error code
	buf = zqic.AppendVarint(buf, 100)  // final size
	// no reliable size

	_, _, err := zqic.ParseFrame(buf)
	if err == nil {
		t.Fatal("should fail without reliable size")
	}
}

// PathManager.Active with non-matching activeID
func TestPathManagerActiveNotFound(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	// Remove path 0 by switching active then removing
	// Actually, Active() returns nil if activeID not found.
	// Let's add path 1, switch to it, then remove path 0
	p1 := pm.Add(1, zqic.NewNewReno())
	p1.InitiateValidation([8]byte{1}, edgeTestNow)
	p1.OnPathResponse([8]byte{1}, edgeTestNow)
	pm.SwitchActive(1)
	pm.Remove(0)
	// Now internally we have only path 1 with activeID=1
	// Active should return p1
	a := pm.Active()
	if a == nil || a.PathID != 1 {
		t.Fatal("should find active path 1")
	}
}

// ParseAckFrame: hit the gap underflow check
func TestParseAckFrameGapUnderflow(t *testing.T) {
	// Build ACK: LargestAcked=5, FirstAckRange=3, 1 gap
	// gap=0, ackRange=0 → ack block is [2,2], gap covers 1 →
	// smallest = 5-3 = 2, then 2 - 0 - 2 = 0, then 0 - 0 = 0, valid
	// But a large gap causing underflow:
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FrameACK))
	buf = zqic.AppendVarint(buf, 5) // largest acked
	buf = zqic.AppendVarint(buf, 0) // ack delay
	buf = zqic.AppendVarint(buf, 0) // first ack range (ack block = [5,5])
	buf = zqic.AppendVarint(buf, 1) // ack range count = 1
	buf = zqic.AppendVarint(buf, 0) // gap = 0 → 2 subtracted
	buf = zqic.AppendVarint(buf, 0) // ack range = 0

	// This should parse: [5,5] gap=2 [2,2]
	f, _, err := zqic.ParseFrame(buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if f.Type != zqic.FrameACK {
		t.Fatalf("expected ACK, got %d", f.Type)
	}
}

// Tracker: test Pending with interleaved removes (gaps in ring)
func TestTrackerPendingWithGaps(t *testing.T) {
	var tr zqic.SentPacketTracker
	tr.Track(zqic.SentPacket{PacketNumber: 0, Size: 100, AckEliciting: true})
	tr.Track(zqic.SentPacket{PacketNumber: 1, Size: 200, AckEliciting: true})
	tr.Track(zqic.SentPacket{PacketNumber: 2, Size: 300, AckEliciting: true})

	// Remove middle packet
	tr.Remove(1)

	pending := tr.Pending()
	if len(pending) != 2 {
		t.Fatalf("expected 2 pending, got %d", len(pending))
	}
}

// Tracker: Pending with all removed (triggers head compaction loop)
func TestTrackerPendingAllRemoved(t *testing.T) {
	var tr zqic.SentPacketTracker
	tr.Track(zqic.SentPacket{PacketNumber: 0, Size: 100, AckEliciting: true})
	tr.Track(zqic.SentPacket{PacketNumber: 1, Size: 200, AckEliciting: true})
	tr.Remove(0)
	tr.Remove(1)

	pending := tr.Pending()
	if len(pending) != 0 {
		t.Fatalf("expected 0 pending, got %d", len(pending))
	}
}

// PathManager.Get returns nil for non-existent path
func TestPathManagerGetNil(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	p := pm.Get(99)
	if p != nil {
		t.Fatal("expected nil for non-existent path")
	}
}

// builder.Remaining edge: fill then check
func TestPacketBuilderRemainingFillAndCheck(t *testing.T) {
	buf := make([]byte, 10)
	pb := zqic.NewPacketBuilder(buf, 5)
	// Write small frame to fill some
	af := zqic.AckFrame{LargestAcked: 0, Ranges: []zqic.ResolvedRange{{Smallest: 0, Largest: 0}}}
	pb.WriteACK(af)
	if pb.Remaining() < 0 {
		t.Fatal("Remaining should never be negative")
	}
}

func TestParseFrameObservedAddressIPv4(t *testing.T) {
	// OBSERVED_ADDRESS_IPv4 type = 0x9f81a6 (3-byte varint: 0x80|0x9f>>2=0xa7? let me encode properly)
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FrameObservedAddressIPv4))
	// Sequence = 5
	buf = zqic.AppendVarint(buf, 5)
	// IPv4 192.168.1.1 + port 8080
	buf = append(buf, 0xc0, 0xa8, 0x01, 0x01, 0x1f, 0x90)

	f, n, err := zqic.ParseFrame(buf)
	if err != nil {
		t.Fatalf("ParseFrame error: %v", err)
	}
	if n != len(buf) {
		t.Fatalf("consumed %d, want %d", n, len(buf))
	}
	if f.Type != zqic.FrameObservedAddressIPv4 {
		t.Fatalf("type = %d, want OBSERVED_ADDRESS_IPv4", f.Type)
	}
	if f.Sequence != 5 {
		t.Fatalf("sequence = %d, want 5", f.Sequence)
	}
	if len(f.Data) != 6 {
		t.Fatalf("data len = %d, want 6", len(f.Data))
	}
}

func TestParseFrameObservedAddressIPv6(t *testing.T) {
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FrameObservedAddressIPv6))
	buf = zqic.AppendVarint(buf, 10) // Sequence = 10
	// IPv6 ::1 + port 443
	addr := make([]byte, 16)
	addr[15] = 0x01
	buf = append(buf, addr...)
	buf = append(buf, 0x01, 0xbb) // port 443

	f, n, err := zqic.ParseFrame(buf)
	if err != nil {
		t.Fatalf("ParseFrame error: %v", err)
	}
	if n != len(buf) {
		t.Fatalf("consumed %d, want %d", n, len(buf))
	}
	if f.Type != zqic.FrameObservedAddressIPv6 {
		t.Fatalf("type = %d, want OBSERVED_ADDRESS_IPv6", f.Type)
	}
	if f.Sequence != 10 {
		t.Fatalf("sequence = %d, want 10", f.Sequence)
	}
	if len(f.Data) != 18 {
		t.Fatalf("data len = %d, want 18", len(f.Data))
	}
}

func TestParseFrameObservedAddressTruncated(t *testing.T) {
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FrameObservedAddressIPv4))
	buf = zqic.AppendVarint(buf, 1) // Sequence
	buf = append(buf, 0xc0, 0xa8)   // only 2 bytes, need 6

	_, _, err := zqic.ParseFrame(buf)
	if err == nil {
		t.Fatal("expected error for truncated OBSERVED_ADDRESS")
	}
}

// --- H3 GOAWAY edge cases ---

func TestH3EncodeGoawayTinyBuffer(t *testing.T) {
	s := zqic.H3Settings{MaxFieldSectionSize: 4096}
	h := zqic.NewH3ConnState(s)
	// Buffer too small for H3 frame encoding
	n := h.EncodeGoaway(make([]byte, 1), 0)
	if n != 0 {
		t.Fatal("should return 0 with tiny buffer")
	}
	// Drain state should NOT change on failed encode
	if h.IsDraining() {
		t.Fatal("should not be draining after failed encode")
	}
}

// --- Tracker.Pending with middle gaps ---

func TestTrackerPendingMiddleGap(t *testing.T) {
	var tr zqic.SentPacketTracker
	now := time.Now()

	tr.Track(zqic.SentPacket{PacketNumber: 0, TimeSent: now, AckEliciting: true, Size: 100})
	tr.Track(zqic.SentPacket{PacketNumber: 1, TimeSent: now, AckEliciting: true, Size: 100})
	tr.Track(zqic.SentPacket{PacketNumber: 2, TimeSent: now, AckEliciting: true, Size: 100})

	// Remove middle creates a gap
	tr.Remove(1)

	pending := tr.Pending()
	if len(pending) != 2 {
		t.Fatalf("expected 2 pending, got %d", len(pending))
	}
	if pending[0].PacketNumber != 0 || pending[1].PacketNumber != 2 {
		t.Fatalf("expected PN 0,2 but got %d,%d", pending[0].PacketNumber, pending[1].PacketNumber)
	}
}

func TestTrackerPendingHeadRemoval(t *testing.T) {
	var tr zqic.SentPacketTracker
	now := time.Now()

	tr.Track(zqic.SentPacket{PacketNumber: 0, TimeSent: now, AckEliciting: true, Size: 100})
	tr.Track(zqic.SentPacket{PacketNumber: 1, TimeSent: now, AckEliciting: true, Size: 100})

	// Remove head — Pending() should compact
	tr.Remove(0)

	pending := tr.Pending()
	if len(pending) != 1 {
		t.Fatalf("expected 1 pending, got %d", len(pending))
	}
	if pending[0].PacketNumber != 1 {
		t.Fatal("expected PN 1")
	}
}

// --- QPACK decode non-static indexed ---

func TestQpackDecodeIndexedDynamic(t *testing.T) {
	// Indexed with T=0 (dynamic table) — 0x80 without 0x40
	buf := []byte{0x00, 0x00, 0x80}
	dec := zqic.NewQpackDecoder(0)
	_, err := dec.DecodeFieldSection(buf, func(zqic.QpackEntry) {})
	if err == nil {
		t.Fatal("expected error for unsupported dynamic indexed reference")
	}
}

// QPACK encoder: encodeIndexed with high index needs multi-byte, tiny buffer
func TestQpackEncodeIndexedHighIndexTinyBuf(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	// ":status" + "100" = static index 63 (needs multi-byte with 6-bit prefix, max=63)
	// 2 bytes for prefix + 1 byte for indexed → buffer too small
	dst := make([]byte, 3)
	fields := []zqic.QpackEntry{{Name: ":status", Value: "100"}}
	n := enc.EncodeFieldSection(dst, fields)
	if n != 0 {
		t.Fatalf("expected 0 (buffer too small for high-index indexed), got %d", n)
	}
}

// Tracker.Pending: remove head + middle to force both compaction and gap skip
func TestTrackerPendingHeadAndMiddleGap(t *testing.T) {
	var tr zqic.SentPacketTracker
	now := time.Now()
	for i := int64(0); i < 5; i++ {
		tr.Track(zqic.SentPacket{PacketNumber: i, TimeSent: now, AckEliciting: true, Size: 100})
	}
	// Remove head (0) and middle (2)
	tr.Remove(0)
	tr.Remove(2)

	pending := tr.Pending()
	if len(pending) != 3 {
		t.Fatalf("expected 3 pending, got %d", len(pending))
	}
	// Should be 1, 3, 4
	expected := []int64{1, 3, 4}
	for i, e := range expected {
		if pending[i].PacketNumber != e {
			t.Fatalf("pending[%d] = %d, want %d", i, pending[i].PacketNumber, e)
		}
	}
}

// QPACK encoder: encodeLiteralNameRef with too-small buffer for value
func TestQpackEncodeLiteralNameRefTinyBuf(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	// Encode :method = VERY_LONG_VALUE — buffer too small for value
	dst := make([]byte, 5) // enough for prefix + name ref, not for value
	fields := []zqic.QpackEntry{{Name: ":method", Value: "EXTREMELY_LONG_VALUE_THAT_WONT_FIT"}}
	n := enc.EncodeFieldSection(dst, fields)
	if n != 0 {
		t.Fatalf("expected 0 (buffer too small), got %d", n)
	}
}

// QPACK encoder: encodeStringWithPrefix overflow (n+len(s) > len(dst))
func TestQpackEncodeStringOverflow(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	// Use a literal name that requires full encoding
	// Buffer exactly 2 for prefix, but name is too long
	dst := make([]byte, 5) // prefix + partial
	fields := []zqic.QpackEntry{{Name: "x-custom-long-header", Value: "val"}}
	n := enc.EncodeFieldSection(dst, fields)
	if n != 0 {
		t.Fatalf("expected 0 (buffer too small for literal name), got %d", n)
	}
}

// QPACK decoder: decodeLiteralNameRef with non-static (T=0) — dynamic ref
func TestQpackDecodeLiteralNameRefDynamic(t *testing.T) {
	// 0100_NNNN: literal with name ref, T=0 (dynamic), nameIdx=1
	// Then value string: length=3, "abc"
	buf := []byte{
		0x00, 0x00, // prefix: reqInsertCnt=0, deltaBase=0
		0x41,                // 0100_0001: literal name ref, T=0, nameIdx=1
		0x03, 'a', 'b', 'c', // value string, len=3
	}
	dec := zqic.NewQpackDecoder(4096)
	emitted := 0
	_, err := dec.DecodeFieldSection(buf, func(zqic.QpackEntry) {
		emitted++
	})
	if err == nil {
		t.Fatal("expected error for unsupported dynamic literal name reference")
	}
	if emitted != 0 {
		t.Fatalf("expected 0 emitted entries for dynamic ref, got %d", emitted)
	}
}

// QPACK decoder: decodeLiteralNameRef truncated value
func TestQpackDecodeLiteralNameRefTruncValue(t *testing.T) {
	buf := []byte{
		0x00, 0x00, // prefix
		0x51, // literal name ref, T=1 (static), nameIdx=1
		0x05, // value length=5, but no value bytes follow
	}
	dec := zqic.NewQpackDecoder(0)
	_, err := dec.DecodeFieldSection(buf, func(zqic.QpackEntry) {})
	if err == nil {
		t.Fatal("expected truncation error")
	}
}

// H3 OnGoawayFrame with truncated payload
func TestH3OnGoawayFrameTruncated(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	code := h.OnGoawayFrame(nil)
	if code == 0 {
		t.Fatal("expected error for nil payload")
	}
}

// EncodeGoaway: DrainSent with 0 streams → auto-close
func TestH3EncodeGoawaySentAutoClose(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	buf := make([]byte, 64)
	n := h.EncodeGoaway(buf, 0)
	if n == 0 {
		t.Fatal("EncodeGoaway failed")
	}
	// 0 active streams + DrainSent → should auto-close to DrainClosed
	if h.DrainState() != zqic.H3DrainClosed {
		t.Fatalf("state=%d, want H3DrainClosed", h.DrainState())
	}
}

// --- Scheduler priority ordering tests ---

func TestSchedulerStreamPriorityOrdering(t *testing.T) {
	var s zqic.Scheduler
	// Enqueue streams with different urgencies (out of order)
	s.EnqueueStreamWithPriority(100, 0, []byte("low"), false, 7)
	s.EnqueueStreamWithPriority(200, 0, []byte("high"), false, 0)
	s.EnqueueStreamWithPriority(300, 0, []byte("mid"), false, 3)

	buf := make([]byte, 1472)
	pb := zqic.NewPacketBuilder(buf, 1472)
	n := s.BuildPacket(pb)
	if n != 3 {
		t.Fatalf("expected 3 frames, got %d", n)
	}

	// Verify streams were written in urgency order by parsing the output.
	written := pb.Bytes()
	if len(written) == 0 {
		t.Fatal("no data written")
	}

	var streamIDs []uint64
	pos := 0
	for pos < len(written) {
		f, consumed, err := zqic.ParseFrame(written[pos:])
		if err != nil || consumed == 0 {
			break
		}
		if f.Type.IsStream() {
			streamIDs = append(streamIDs, f.StreamID)
		}
		pos += consumed
	}

	if len(streamIDs) != 3 {
		t.Fatalf("parsed %d stream frames, want 3", len(streamIDs))
	}
	// Urgency 0 (stream 200) → urgency 3 (stream 300) → urgency 7 (stream 100)
	if streamIDs[0] != 200 || streamIDs[1] != 300 || streamIDs[2] != 100 {
		t.Fatalf("wrong order: %v, want [200 300 100]", streamIDs)
	}
}

func TestSchedulerStreamDefaultUrgency(t *testing.T) {
	var s zqic.Scheduler
	s.EnqueueStream(42, 0, []byte("data"), false)
	if !s.Pending() {
		t.Fatal("should be pending")
	}
	buf := make([]byte, 1472)
	pb := zqic.NewPacketBuilder(buf, 1472)
	n := s.BuildPacket(pb)
	if n != 1 {
		t.Fatalf("expected 1 frame, got %d", n)
	}
}

func TestSchedulerStreamPrioritySameUrgency(t *testing.T) {
	var s zqic.Scheduler
	// Same urgency — FIFO order preserved (insertion sort is stable)
	s.EnqueueStreamWithPriority(10, 0, []byte("a"), false, 3)
	s.EnqueueStreamWithPriority(20, 0, []byte("b"), false, 3)
	s.EnqueueStreamWithPriority(30, 0, []byte("c"), false, 3)

	buf := make([]byte, 1472)
	pb := zqic.NewPacketBuilder(buf, 1472)
	n := s.BuildPacket(pb)
	if n != 3 {
		t.Fatalf("expected 3 frames, got %d", n)
	}

	written := pb.Bytes()
	var streamIDs []uint64
	pos := 0
	for pos < len(written) {
		f, consumed, err := zqic.ParseFrame(written[pos:])
		if err != nil || consumed == 0 {
			break
		}
		if f.Type.IsStream() {
			streamIDs = append(streamIDs, f.StreamID)
		}
		pos += consumed
	}
	// Same urgency → FIFO: 10, 20, 30
	if len(streamIDs) != 3 || streamIDs[0] != 10 || streamIDs[1] != 20 || streamIDs[2] != 30 {
		t.Fatalf("wrong order: %v, want [10 20 30]", streamIDs)
	}
}

// --- H3 Priority tests ---

func TestH3StreamPrioritySetAndGet(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())

	// Default priority
	p := h.StreamPriority(0)
	if p.Urgency != 3 || p.Incremental {
		t.Fatalf("default=%+v, want {3, false}", p)
	}

	// Set explicit priority
	h.SetStreamPriority(0, zqic.H3Priority{Urgency: 1, Incremental: true})
	p = h.StreamPriority(0)
	if p.Urgency != 1 || !p.Incremental {
		t.Fatalf("got=%+v, want {1, true}", p)
	}

	// Update existing
	h.SetStreamPriority(0, zqic.H3Priority{Urgency: 5, Incremental: false})
	p = h.StreamPriority(0)
	if p.Urgency != 5 || p.Incremental {
		t.Fatalf("updated=%+v, want {5, false}", p)
	}
}

func TestH3StreamPriorityUrgencyClamp(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	h.SetStreamPriority(42, zqic.H3Priority{Urgency: 99})
	p := h.StreamPriority(42)
	if p.Urgency != 7 {
		t.Fatalf("urgency=%d, want 7 (clamped)", p.Urgency)
	}
}

func TestH3StreamPriorityRemove(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	h.SetStreamPriority(10, zqic.H3Priority{Urgency: 0})
	h.RemoveStreamPriority(10)
	p := h.StreamPriority(10)
	if p.Urgency != 3 {
		t.Fatalf("after remove urgency=%d, want 3", p.Urgency)
	}
}

func TestH3StreamPriorityRemoveNonExistent(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	h.RemoveStreamPriority(999)
}

func TestH3StreamPriorityFull(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	for i := 0; i < 32; i++ {
		h.SetStreamPriority(uint64(i*4), zqic.H3Priority{Urgency: uint8(i % 8)})
	}
	// 33rd insert silently ignored
	h.SetStreamPriority(1000, zqic.H3Priority{Urgency: 0})
	p := h.StreamPriority(1000)
	if p.Urgency != 3 {
		t.Fatalf("overflow entry urgency=%d, want default 3", p.Urgency)
	}
}

func TestH3ProcessControlFramePriorityUpdate(t *testing.T) {
	h := zqic.NewH3ConnStateWithRole(zqic.DefaultH3Settings(), zqic.H3EndpointServer)
	h.OnSettingsFrame(nil)

	var payload []byte
	payload = zqic.AppendVarint(payload, 4)
	payload = append(payload, []byte("u=1, i=?1")...)

	f := zqic.H3Frame{
		Type:    zqic.H3FramePriorityUpdateRequest,
		Payload: payload,
	}
	code := h.ProcessControlFrame(f)
	if code != 0 {
		t.Fatalf("ProcessControlFrame returned error %d", code)
	}

	p := h.StreamPriority(4)
	if p.Urgency != 1 || !p.Incremental {
		t.Fatalf("priority=%+v, want {1, true}", p)
	}
}

func TestH3ProcessControlFramePriorityUpdateTruncated(t *testing.T) {
	h := zqic.NewH3ConnStateWithRole(zqic.DefaultH3Settings(), zqic.H3EndpointServer)
	h.OnSettingsFrame(nil)
	f := zqic.H3Frame{
		Type:    zqic.H3FramePriorityUpdateRequest,
		Payload: nil,
	}
	code := h.ProcessControlFrame(f)
	if code == 0 {
		t.Fatal("expected error for truncated PRIORITY_UPDATE")
	}
}

func TestConnSendStreamWithH3Priority(t *testing.T) {
	h := &testHandler{}
	conn := newConnWithStreamCredit(h, 65535, 100, 100)
	h3 := zqic.NewH3ConnState(zqic.H3Settings{})
	conn.H3State = &h3

	conn.H3State.SetStreamPriority(0, zqic.H3Priority{Urgency: 0})
	conn.H3State.SetStreamPriority(4, zqic.H3Priority{Urgency: 7})

	conn.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: 4}}, time.Now())
	conn.SendStream(4, 0, []byte("low"), false)
	conn.SendStream(0, 0, []byte("high"), false)

	now := time.Now()
	pkt, _ := conn.Tick(now)
	if pkt == nil {
		t.Fatal("expected packet")
	}

	var streamIDs []uint64
	pos := 0
	for pos < len(pkt) {
		f, consumed, err := zqic.ParseFrame(pkt[pos:])
		if err != nil || consumed == 0 {
			break
		}
		if f.Type.IsStream() {
			streamIDs = append(streamIDs, f.StreamID)
		}
		pos += consumed
	}

	if len(streamIDs) != 2 {
		t.Fatalf("expected 2 stream frames, got %d", len(streamIDs))
	}
	if streamIDs[0] != 0 || streamIDs[1] != 4 {
		t.Fatalf("wrong order: %v, want [0 4]", streamIDs)
	}
}

// builder.go: Remaining when maxSize < off (r < 0).
func TestPacketBuilderRemainingNeg(t *testing.T) {
	buf := make([]byte, 10)
	pb := zqic.NewPacketBuilder(buf, -1)
	if got := pb.Remaining(); got != 0 {
		t.Fatalf("Remaining() = %d, want 0", got)
	}
}

// tracker.go: Pending compaction — soft-deleted entry becomes head after removals.
func TestTrackerPendingCompactHead(t *testing.T) {
	var tr zqic.SentPacketTracker
	now := time.Now()
	for i := int64(0); i < 4; i++ {
		tr.Track(zqic.SentPacket{PacketNumber: i, TimeSent: now, AckEliciting: true, Size: 100})
	}
	// Soft-delete entry 2 (non-head, stays as PN=-1 in ring)
	tr.Remove(2)
	// Head-remove 0, 1 → head advances to index 2 (which has PN=-1)
	tr.Remove(0)
	tr.Remove(1)
	// Now head=2, entries[2].PN=-1 → compaction loop fires
	pending := tr.Pending()
	if len(pending) != 1 {
		t.Fatalf("expected 1 pending, got %d", len(pending))
	}
	if pending[0].PacketNumber != 3 {
		t.Fatalf("expected PN=3, got %d", pending[0].PacketNumber)
	}
}

// ParseAckFrame: truncated at ackDelay position.
func TestParseAckFrameTruncatedAckDelay(t *testing.T) {
	// Encode just LargestAcked (1 varint byte), then truncate before ackDelay.
	data := []byte{0x05} // LargestAcked=5
	_, err := zqic.ParseAckFrame(data, false)
	if err == nil {
		t.Fatal("expected error for truncated ackDelay")
	}
}

// ParseAckFrame: truncated at ackRangeCount position.
func TestParseAckFrameTruncatedRangeCount(t *testing.T) {
	data := []byte{0x05, 0x00} // LargestAcked=5, AckDelay=0, then truncated
	_, err := zqic.ParseAckFrame(data, false)
	if err == nil {
		t.Fatal("expected error for truncated ackRangeCount")
	}
}

// ParseAckFrame: truncated at firstAckRange position.
func TestParseAckFrameTruncatedFirstRange(t *testing.T) {
	data := []byte{0x05, 0x00, 0x00} // LargestAcked=5, AckDelay=0, RangeCount=0, then truncated
	_, err := zqic.ParseAckFrame(data, false)
	if err == nil {
		t.Fatal("expected error for truncated firstAckRange")
	}
}

// ParseLongHeader: truncated at SCID length position.
func TestParseLongHeaderTruncatedSCID(t *testing.T) {
	// Long header: 0xC0, version(4 bytes), dcidLen=1, dcid(1 byte) = 7 bytes total
	// After DCID: pos=7 >= len(b)=7 → truncated at SCID length
	data := []byte{0xC0, 0x00, 0x00, 0x00, 0x01, 0x01, 0xAA}
	_, _, err := zqic.ParseLongHeader(data)
	if err == nil {
		t.Fatal("expected truncation error at SCID position")
	}
}

// MarshalH3Priority: urgency > 7 clamped.
func TestMarshalH3PriorityUrgencyClamp(t *testing.T) {
	dst := make([]byte, 10)
	p := zqic.H3Priority{Urgency: 10, Incremental: false}
	n := zqic.MarshalH3Priority(dst, p)
	if n == 0 {
		t.Fatal("MarshalH3Priority returned 0")
	}
	// Should encode "u=7" (clamped)
	if string(dst[:n]) != "u=7" {
		t.Fatalf("got %q, want %q", string(dst[:n]), "u=7")
	}
}

// LBCIDGenerator: cidLen > 20 clamped.
func TestLBCIDGeneratorCIDLenClamp(t *testing.T) {
	gen := zqic.NewLBCIDGenerator(0, []byte{0x01, 0x02}, 25, nil, func(b []byte) {
		for i := range b {
			b[i] = byte(i)
		}
	})
	if gen == nil {
		t.Fatal("expected non-nil generator")
	}
	cid, err := gen.GenerateCID(0)
	if err != nil {
		t.Fatalf("GenerateCID: %v", err)
	}
	// CID length should be clamped to 20
	if len(cid.Bytes()) > 20 {
		t.Fatalf("CID length %d exceeds 20", len(cid.Bytes()))
	}
}

// ParseH3Frame: truncated type varint (multi-byte form).
func TestParseH3FrameTruncatedTypeMultiByte(t *testing.T) {
	// 0x40 starts a 2-byte varint, but only 1 byte provided
	data := []byte{0x40}
	_, _, err := zqic.ParseH3Frame(data)
	if err == nil {
		t.Fatal("expected truncation error for H3 frame type")
	}
}

// QpackPrefixInt: multi-byte encoding truncated mid-loop.
func TestQpackPrefixIntTruncatedLoop(t *testing.T) {
	// prefix=1 → maxPrefix=1, value=16641 → after subtract: 16640
	// 16640 >= 128 → writes dst[1], shifts; 130 >= 128 → n=2 >= len(dst)=2 → return 0
	dst := make([]byte, 2)
	n := zqic.QpackPrefixInt(dst, 16641, 1)
	if n != 0 {
		t.Fatalf("expected 0 (truncated), got %d", n)
	}
}

// QPACK encoder: encodeIndexed with zero-length sub-buffer.
// When EncodeFieldSection prefix takes 2 bytes, remaining dst is empty.
func TestQpackEncodeIndexedEmptySubBuf(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	// Buffer of exactly 2 bytes → prefix takes all space, encodeField gets empty slice
	dst := make([]byte, 2)
	fields := []zqic.QpackEntry{{Name: ":status", Value: "200"}}
	n := enc.EncodeFieldSection(dst, fields)
	if n != 0 {
		t.Fatalf("expected 0 (buffer too small for indexed), got %d", n)
	}
}

// QPACK encoder: encodeStringWithPrefix with empty dst → return 0.
// This hits when encodeLiteralFull is called with a 3-byte buffer and
// encodeStringWithPrefix gets an empty sub-slice after prefix byte.
func TestQpackEncodeLiteralFullTinyBuf(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	// Buffer: 2 for EncodeFieldSection prefix + 1 for literal prefix = barely enough
	// But encodeLiteralFull needs at least 3 bytes, then encodeStringWithPrefix
	// gets called. With 3 total, EncodeFieldSection uses 2, leaving 1 for the field.
	// encodeLiteralFull checks len(dst) < 3 → returns 0.
	dst := make([]byte, 3)
	fields := []zqic.QpackEntry{{Name: "x-custom", Value: "val"}}
	n := enc.EncodeFieldSection(dst, fields)
	if n != 0 {
		t.Fatalf("expected 0, got %d", n)
	}
}

// QPACK decoder: DecodeFieldSection truncated reqInsertCnt (multi-byte).
func TestQpackDecodeFieldSectionTruncDeltaBase(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	// reqInsertCnt uses 8-bit prefix. byte[0]=0xFF signals multi-byte (all 8 bits set).
	// byte[1]=0x80 has continuation bit set, needs more bytes → truncated.
	data := []byte{0xFF, 0x80}
	_, err := dec.DecodeFieldSection(data, func(zqic.QpackEntry) {})
	if err == nil {
		t.Fatal("expected error for truncated reqInsertCnt")
	}
}

// QPACK decoder: DecodeFieldSection truncated delta base (separate from reqInsertCnt).
func TestQpackDecodeFieldSectionTruncDeltaBase2(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	// reqInsertCnt = 0 (byte 0x00 with 8-bit prefix, consumes 1 byte).
	// Then delta base at offset 1 uses 7-bit prefix. byte[1]=0xFF:
	// lower 7 bits = 0x7F = 127 = maxPrefix → multi-byte, but no continuation.
	data := []byte{0x00, 0xFF}
	_, err := dec.DecodeFieldSection(data, func(zqic.QpackEntry) {})
	if err == nil {
		t.Fatal("expected error for truncated delta base")
	}
}

// QPACK decoder: decodeLiteralNameRef truncated name index.
func TestQpackDecodeLiteralNameRefTruncatedIndex(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	// Prefix: reqInsertCnt=0, deltaBase=0 (2 bytes)
	// Then field byte: 0x5F = literal with name ref, T=1 (static), index uses multi-byte
	// 0x5F: 0101_1111 → name ref, T=1, index = 0x0F (all 4 bits set) → multi-byte needed
	// But no continuation byte → truncated
	data := []byte{0x00, 0x00, 0x5F}
	_, err := dec.DecodeFieldSection(data, func(zqic.QpackEntry) {})
	if err == nil {
		t.Fatal("expected error for truncated name index")
	}
}

// QPACK decoder: decodeLiteralNameRef with non-static (T=0, dynamic) reference.
func TestQpackDecodeLiteralNameRefDynamicSkip(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	// Prefix: reqInsertCnt=0, deltaBase=0 (2 bytes)
	// Field byte: 0x40 = literal with name ref, T=0 (dynamic), nameIdx=0
	// Value: length=3, "abc"
	data := []byte{0x00, 0x00, 0x40, 0x03, 'a', 'b', 'c'}
	var entries []zqic.QpackEntry
	_, err := dec.DecodeFieldSection(data, func(e zqic.QpackEntry) {
		entries = append(entries, e)
	})
	if err == nil {
		t.Fatal("expected error for unsupported dynamic literal name reference")
	}
	if len(entries) != 0 {
		t.Fatalf("expected 0 emitted entries for dynamic ref, got %d", len(entries))
	}
}

// parseResetStreamAt: truncated at first varint (streamID).
func TestParseResetStreamAtTruncatedFirst(t *testing.T) {
	// Frame type 0x24 (RESET_STREAM_AT), then empty payload
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FrameResetStreamAt))
	_, _, err := zqic.ParseFrame(buf)
	if err == nil {
		t.Fatal("expected error for truncated RESET_STREAM_AT")
	}
}

// parseResetStreamAt: reliable_size > final_size → error.
func TestParseResetStreamAtReliableSizeExceedsFinal(t *testing.T) {
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FrameResetStreamAt))
	buf = zqic.AppendVarint(buf, 4)    // streamID
	buf = zqic.AppendVarint(buf, 0x00) // errorCode
	buf = zqic.AppendVarint(buf, 100)  // finalSize
	buf = zqic.AppendVarint(buf, 200)  // reliableSize > finalSize → error
	_, _, err := zqic.ParseFrame(buf)
	if err != zqic.ErrFrameEncoding {
		t.Fatalf("err=%v, want ErrFrameEncoding", err)
	}
}

// parseObservedAddr: truncated at sequence varint.
func TestParseObservedAddrTruncated(t *testing.T) {
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FrameObservedAddressIPv4))
	// No sequence number → truncated
	_, _, err := zqic.ParseFrame(buf)
	if err == nil {
		t.Fatal("expected error for truncated OBSERVED_ADDRESS")
	}
}

// H3ConnState: OnGoawayFrame triggers auto-close when activeStreams==0 and both sides draining.
func TestH3GoawayAutoClose(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.H3Settings{})
	// Send goaway first (sets drainSent → H3DrainSent)
	dst := make([]byte, 32)
	n := h.EncodeGoaway(dst, 0)
	if n == 0 {
		t.Fatal("EncodeGoaway returned 0")
	}
	// Receive goaway (H3DrainSent → H3DrainBoth, then auto-close since activeStreams==0)
	goawayPayload := zqic.AppendVarint(nil, 0)
	if errCode := h.OnGoawayFrame(goawayPayload); errCode != 0 {
		t.Fatalf("OnGoawayFrame returned error code %d", errCode)
	}
	if h.DrainState() != zqic.H3DrainClosed {
		t.Fatalf("expected H3DrainClosed, got %d", h.DrainState())
	}
}

// RingBuffer: gap tracking overflow — insert enough gaps to exceed maxGaps=8.
func TestRingBufferGapOverflow(t *testing.T) {
	rb := zqic.NewRingBuffer(256)
	// Insert at offset 0 to initialize
	if err := rb.Insert(0, []byte{0x01}); err != nil {
		t.Fatalf("initial insert: %v", err)
	}
	// Create 9 gaps by inserting at non-contiguous offsets.
	// Each creates a gap between the previous highOff and the new offset.
	for i := 0; i < 9; i++ {
		off := uint64(2 + i*4) // offsets: 2, 6, 10, 14, 18, 22, 26, 30, 34
		err := rb.Insert(off, []byte{byte(i)})
		if i < 8 && err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
		if i == 8 {
			if err != zqic.ErrGapOverflow {
				t.Fatalf("expected ErrGapOverflow, got %v", err)
			}
			if rb.WriteOffset() != 31 {
				t.Fatalf("failed insert advanced write offset to %d", rb.WriteOffset())
			}
			return
		}
	}
	t.Fatal("expected gap overflow")
}

func TestQpackExtendedStaticNameReference(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	fields := []zqic.QpackEntry{{Name: "server", Value: "x"}}
	// Static index 92 uses a four-bit prefix and a continuation byte.
	want := []byte{0, 0, 0x5f, 92 - 15, 1, 'x'}
	fill := bytes.Repeat([]byte{0xa5}, len(want))
	dst := bytes.Clone(fill)
	if n := enc.EncodeFieldSection(dst[:len(dst)-1], fields); n != 0 || !bytes.Equal(dst, fill) {
		t.Fatalf("short buffer: wrote %d, bytes %x", n, dst)
	}
	if n := enc.EncodeFieldSection(dst, fields); n != len(want) || !bytes.Equal(dst, want) {
		t.Fatalf("exact fit: wrote %d, bytes %x, want %x", n, dst, want)
	}
}

// ParseTransportParams: MinAckDelay exceeds limit.
func TestParseTransportParamsMinAckDelayExceeds(t *testing.T) {
	tp := zqic.TransportParams{
		MaxIdleTimeout:          30000,
		MaxUDPPayloadSize:       1200,
		InitialMaxData:          65536,
		InitialMaxStreamDataBL:  32768,
		InitialMaxStreamDataBR:  32768,
		InitialMaxStreamDataUni: 32768,
		InitialMaxStreamsBidi:   100,
		InitialMaxStreamsUni:    100,
		ActiveCIDLimit:          8,
		AckDelayExponent:        3,       // 2^3 = 8
		MaxAckDelay:             25,      // 25 ms
		MinAckDelay:             1000000, // exceeds MaxAckDelay * 1000 = 25000 microseconds
	}
	// Marshal then parse to trigger validation
	size := zqic.MarshalTransportParamsSize(&tp)
	buf := make([]byte, size)
	zqic.MarshalTransportParams(&tp, buf)
	_, err := zqic.ParseTransportParams(buf)
	if err == nil {
		t.Fatal("expected error for MinAckDelay exceeding limit")
	}
}

// GapSet: merge where existing gap extends beyond new gap end.
func TestGapSetMergeExtendEnd(t *testing.T) {
	var gs zqic.GapSet
	// Add gap [10, 30)
	if err := gs.Add(10, 30); err != nil {
		t.Fatalf("Add [10,30): %v", err)
	}
	// Add gap [5, 20) — overlaps [10, 30), existing end (30) > new end (20)
	if err := gs.Add(5, 20); err != nil {
		t.Fatalf("Add [5,20): %v", err)
	}
	// Should merge into [5, 30)
	if gs.Len() != 1 {
		t.Fatalf("expected 1 gap after merge, got %d", gs.Len())
	}
}

// MAX_STREAMS bidi: peer raises our stream limit.
func TestConnMaxStreamsBidi(t *testing.T) {
	h := &testHandler2{}
	c := zqic.NewConn(h, 1<<20, 0, 0) // start with 0 bidi limit
	// OpenStream should fail — no bidi streams allowed.
	_, err := c.OpenStream()
	if err == nil {
		t.Fatal("expected error opening stream with 0 limit")
	}
	// Peer sends MAX_STREAMS_BIDI raising limit to 10.
	now := time.Now()
	c.OnPacketReceived(0, []zqic.ParsedFrame{
		{Type: zqic.FrameMaxStreamsBidi, StreamID: 10},
	}, now)
	// Now open should succeed.
	s, err := c.OpenStream()
	if err != nil {
		t.Fatalf("OpenStream after MAX_STREAMS: %v", err)
	}
	if s == nil {
		t.Fatal("expected non-nil stream")
	}
}

// MAX_STREAMS uni: peer raises our uni stream limit.
func TestConnMaxStreamsUni(t *testing.T) {
	h := &testHandler2{}
	c := zqic.NewConn(h, 1<<20, 0, 0) // start with 0 uni limit
	_, err := c.OpenUniStream()
	if err == nil {
		t.Fatal("expected error opening uni stream with 0 limit")
	}
	now := time.Now()
	c.OnPacketReceived(0, []zqic.ParsedFrame{
		{Type: zqic.FrameMaxStreamsUni, StreamID: 5},
	}, now)
	s, err := c.OpenUniStream()
	if err != nil {
		t.Fatalf("OpenUniStream after MAX_STREAMS: %v", err)
	}
	if s == nil {
		t.Fatal("expected non-nil stream")
	}
}

// STREAMS_BLOCKED: informational, no error, ACK-eliciting.
func TestConnStreamsBlocked(t *testing.T) {
	h := &testHandler2{}
	c := zqic.NewConn(h, 1<<20, 10, 10)
	now := time.Now()
	// Should process without panic.
	c.OnPacketReceived(0, []zqic.ParsedFrame{
		{Type: zqic.FrameStreamsBlockedBidi, StreamID: 5},
	}, now)
	c.OnPacketReceived(1, []zqic.ParsedFrame{
		{Type: zqic.FrameStreamsBlockedUni, StreamID: 3},
	}, now)
}

// DATA_BLOCKED: informational.
func TestConnDataBlocked(t *testing.T) {
	h := &testHandler2{}
	c := zqic.NewConn(h, 1<<20, 10, 10)
	now := time.Now()
	c.OnPacketReceived(0, []zqic.ParsedFrame{
		{Type: zqic.FrameDataBlocked, StreamID: 1024},
	}, now)
}

// STREAM_DATA_BLOCKED: informational.
func TestConnStreamDataBlocked(t *testing.T) {
	h := &testHandler2{}
	c := zqic.NewConn(h, 1<<20, 10, 10)
	now := time.Now()
	c.OnPacketReceived(0, []zqic.ParsedFrame{
		{Type: zqic.FrameStreamDataBlocked, StreamID: 4},
	}, now)
}

// OpenStream respects stream limit.
func TestConnOpenStreamLimit(t *testing.T) {
	h := &testHandler2{}
	c := zqic.NewConn(h, 1<<20, 2, 1)
	s1, err := c.OpenStream()
	if err != nil || s1 == nil {
		t.Fatalf("OpenStream 1: %v", err)
	}
	s2, err := c.OpenStream()
	if err != nil || s2 == nil {
		t.Fatalf("OpenStream 2: %v", err)
	}
	_, err = c.OpenStream()
	if err == nil {
		t.Fatal("expected stream limit error on 3rd open")
	}
}

// OpenUniStream respects limit.
func TestConnOpenUniStreamLimit(t *testing.T) {
	h := &testHandler2{}
	c := zqic.NewConn(h, 1<<20, 10, 1)
	s, err := c.OpenUniStream()
	if err != nil || s == nil {
		t.Fatalf("OpenUniStream: %v", err)
	}
	_, err = c.OpenUniStream()
	if err == nil {
		t.Fatal("expected stream limit error")
	}
}

// OpenStream with H3State does not track server-initiated bidi as a request.
func TestConnOpenStreamH3DoesNotTrackLocalBidi(t *testing.T) {
	h := &testHandler2{}
	c := zqic.NewConn(h, 1<<20, 10, 10)
	c.H3State = newH3()
	s, err := c.OpenStream()
	if err != nil || s == nil {
		t.Fatalf("OpenStream H3: %v", err)
	}
	if c.H3State.ActiveStreams() != 0 {
		t.Fatalf("expected 0 active request streams, got %d", c.H3State.ActiveStreams())
	}
}

// OpenUniStream with H3State does not track unidirectional streams as requests.
func TestConnOpenUniStreamH3DoesNotTrackLocalUni(t *testing.T) {
	h := &testHandler2{}
	c := zqic.NewConn(h, 1<<20, 10, 10)
	c.H3State = newH3()
	s, err := c.OpenUniStream()
	if err != nil || s == nil {
		t.Fatalf("OpenUniStream H3: %v", err)
	}
	if c.H3State.ActiveStreams() != 0 {
		t.Fatalf("expected 0 active request streams, got %d", c.H3State.ActiveStreams())
	}
}

// ACK continue path: ACK range contains PN not in tracker (non-largest).
func TestConnACKContinueNonFound(t *testing.T) {
	h := &testHandler2{}
	c := zqic.NewConn(h, 1<<20, 10, 10)
	now := time.Now()
	// Track packet 0 and 2 only (not 1).
	c.Tracker.Track(zqic.SentPacket{PacketNumber: 0, Size: 100, TimeSent: now})
	c.Tracker.Track(zqic.SentPacket{PacketNumber: 2, Size: 100, TimeSent: now})
	// ACK range [0,2] — PN 1 is not in tracker → triggers continue (line 309).
	c.OnPacketReceived(10, []zqic.ParsedFrame{
		{Type: zqic.FrameACK, AckFrame: &zqic.AckFrame{
			Ranges: []zqic.ResolvedRange{{Smallest: 0, Largest: 2}},
		}},
	}, now.Add(time.Millisecond))
}

// Tick with empty scheduler returns nil.
func TestConnTickEmpty(t *testing.T) {
	h := &testHandler2{}
	c := zqic.NewConn(h, 1<<20, 10, 10)
	pkt, pn := c.Tick(time.Now())
	if pkt != nil {
		t.Fatal("expected nil packet from empty scheduler")
	}
	if pn != -1 {
		t.Fatalf("expected pn=-1, got %d", pn)
	}
}

// CIDRot rotation after RETIRE_CONNECTION_ID.
func TestConnCIDRotOnRetire(t *testing.T) {
	h := &testHandler2{}
	c := zqic.NewConn(h, 1<<20, 10, 10)
	cid, _ := zqic.NewConnID([]byte{0x01})
	c.LocalCIDs.Add(cid)
	rot := zqic.NewCIDRotator(&c.LocalCIDs, &c.RemoteCIDs)
	rot.MarkRetired() // set rotation pending
	c.CIDRot = rot
	now := time.Now()
	// Process RETIRE_CONNECTION_ID to trigger rotation check.
	c.OnPacketReceived(0, []zqic.ParsedFrame{
		{Type: zqic.FrameRetireConnectionID, Sequence: 0},
	}, now)
	// After processing, NeedsRotation should be false (rotation completed).
	if rot.NeedsRotation() {
		t.Fatal("expected rotation completed after RETIRE_CONNECTION_ID")
	}
}

// Migration.OnPathResponse triggered on successful path validation.
func TestConnMigrationOnPathResponse(t *testing.T) {
	h := &testHandler2{}
	c := zqic.NewConn(h, 1<<20, 10, 10)
	mc := zqic.NewMigrationController()
	c.Migration = mc
	challenge := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	c.SendPathChallenge(challenge)
	now := time.Now()
	// Simulate PATH_RESPONSE with matching data.
	c.OnPacketReceived(0, []zqic.ParsedFrame{
		{Type: zqic.FramePathResponse, Data: challenge[:]},
	}, now)
}

// Tick with AckMgr but empty scheduler after ACK scheduling.
func TestConnTickAckOnlyEmptyScheduler(t *testing.T) {
	h := &testHandler2{}
	c := zqic.NewConn(h, 1<<20, 10, 10)
	am := zqic.NewAckManager()
	c.AckMgr = am
	now := time.Now()
	// Record a packet so ShouldACK can potentially fire.
	am.OnPacketReceived(0, true, now)
	// Tick right away — ShouldACK depends on timing.
	// Even if ACK not due yet, scheduler empty → nil.
	pkt, pn := c.Tick(now)
	if pkt != nil && pn == -1 {
		t.Fatal("unexpected")
	}
}

// Stream.IsTerminal: non-terminal states.
func TestStreamIsTerminalFalse(t *testing.T) {
	s := zqic.NewStream(0, 256)
	if s.IsTerminal() {
		t.Fatal("new stream should not be terminal")
	}
	s.RecvState = zqic.StreamRecvDataRead
	if s.IsTerminal() {
		t.Fatal("recv-done but send not done should not be terminal")
	}
	s.RecvState = zqic.StreamRecvRecv
	s.SendState = zqic.StreamSendDataRecvd
	if s.IsTerminal() {
		t.Fatal("send-done but recv not done should not be terminal")
	}
}

// Stream.IsTerminal: terminal states.
func TestStreamIsTerminalTrue(t *testing.T) {
	s := zqic.NewStream(0, 256)
	s.RecvState = zqic.StreamRecvDataRead
	s.SendState = zqic.StreamSendDataRecvd
	if !s.IsTerminal() {
		t.Fatal("both sides done should be terminal")
	}
	// Also terminal with reset states.
	s.RecvState = zqic.StreamRecvResetRead
	s.SendState = zqic.StreamSendResetRecvd
	if !s.IsTerminal() {
		t.Fatal("both sides reset should be terminal")
	}
}

// StreamMap.GC removes terminal streams.
func TestStreamMapGC(t *testing.T) {
	m := zqic.NewStreamMap(10, 10)
	s0 := zqic.NewStream(0, 256)
	s1 := zqic.NewStream(1, 256)
	s2 := zqic.NewStream(4, 256) // stream 4 = client bidi seq 1
	m.Insert(s0)
	m.Insert(s1)
	m.Insert(s2)
	if m.Len() != 3 {
		t.Fatalf("expected 3 streams, got %d", m.Len())
	}
	// Mark s0 as terminal.
	s0.RecvState = zqic.StreamRecvDataRead
	s0.SendState = zqic.StreamSendDataRecvd
	// Mark s2 as terminal via reset.
	s2.RecvState = zqic.StreamRecvResetRead
	s2.SendState = zqic.StreamSendResetRecvd
	// s1 stays non-terminal.
	n := m.GC()
	if n != 2 {
		t.Fatalf("expected 2 removed, got %d", n)
	}
	if m.Len() != 1 {
		t.Fatalf("expected 1 remaining, got %d", m.Len())
	}
	if m.Get(1) == nil {
		t.Fatal("stream 1 should still exist")
	}
}

// StreamMap.GC with no terminal streams.
func TestStreamMapGCNoTerminal(t *testing.T) {
	m := zqic.NewStreamMap(10, 10)
	m.Insert(zqic.NewStream(0, 256))
	m.Insert(zqic.NewStream(1, 256))
	n := m.GC()
	if n != 0 {
		t.Fatalf("expected 0 removed, got %d", n)
	}
	if m.Len() != 2 {
		t.Fatalf("expected 2 remaining, got %d", m.Len())
	}
}

// MapPacketType: v1 identity mapping.
func TestMapPacketTypeV1(t *testing.T) {
	tests := []struct {
		wire uint8
		want zqic.PacketType
	}{
		{0, zqic.PacketInitial},
		{1, zqic.PacketZeroRTT},
		{2, zqic.PacketHandshake},
		{3, zqic.PacketRetry},
	}
	for _, tt := range tests {
		got := zqic.MapPacketType(tt.wire, zqic.Version1)
		if got != tt.want {
			t.Errorf("v1 wire %d: got %d, want %d", tt.wire, got, tt.want)
		}
	}
}

// MapPacketType: v2 remapped per RFC 9369 §3.1.
func TestMapPacketTypeV2(t *testing.T) {
	tests := []struct {
		wire uint8
		want zqic.PacketType
	}{
		{0, zqic.PacketRetry},
		{1, zqic.PacketInitial},
		{2, zqic.PacketZeroRTT},
		{3, zqic.PacketHandshake},
	}
	for _, tt := range tests {
		got := zqic.MapPacketType(tt.wire, zqic.Version2)
		if got != tt.want {
			t.Errorf("v2 wire %d: got %d, want %d", tt.wire, got, tt.want)
		}
	}
}

// UnmapPacketType: v1 identity.
func TestUnmapPacketTypeV1(t *testing.T) {
	for pt := zqic.PacketType(0); pt <= 3; pt++ {
		got := zqic.UnmapPacketType(pt, zqic.Version1)
		if got != uint8(pt) {
			t.Errorf("v1 unmap %d: got %d", pt, got)
		}
	}
}

// UnmapPacketType: v2 inverse of map.
func TestUnmapPacketTypeV2(t *testing.T) {
	tests := []struct {
		pt   zqic.PacketType
		want uint8
	}{
		{zqic.PacketRetry, 0},
		{zqic.PacketInitial, 1},
		{zqic.PacketZeroRTT, 2},
		{zqic.PacketHandshake, 3},
	}
	for _, tt := range tests {
		got := zqic.UnmapPacketType(tt.pt, zqic.Version2)
		if got != tt.want {
			t.Errorf("v2 unmap %d: got %d, want %d", tt.pt, got, tt.want)
		}
	}
}

// MapPacketType ↔ UnmapPacketType roundtrip.
func TestPacketTypeRoundtrip(t *testing.T) {
	for _, ver := range []uint32{zqic.Version1, zqic.Version2} {
		for wire := uint8(0); wire <= 3; wire++ {
			pt := zqic.MapPacketType(wire, ver)
			got := zqic.UnmapPacketType(pt, ver)
			if got != wire {
				t.Errorf("ver %x wire %d: roundtrip got %d", ver, wire, got)
			}
		}
	}
}

// Version information transport parameter marshal/parse roundtrip.
func TestVersionInfoRoundtrip(t *testing.T) {
	tp := zqic.DefaultTransportParams()
	tp.ChosenVersion = zqic.Version2
	tp.CompatibleVersions = []uint32{zqic.Version2, zqic.Version1}
	size := zqic.MarshalTransportParamsSize(&tp)
	buf := make([]byte, size)
	n := zqic.MarshalTransportParams(&tp, buf)
	if n != size {
		t.Fatalf("marshal size mismatch: wrote %d, expected %d", n, size)
	}
	got, err := zqic.ParseTransportParams(buf[:n])
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if got.ChosenVersion != zqic.Version2 {
		t.Fatalf("ChosenVersion=%x want %x", got.ChosenVersion, zqic.Version2)
	}
	if len(got.CompatibleVersions) != 2 {
		t.Fatalf("CompatibleVersions len=%d want 2", len(got.CompatibleVersions))
	}
	if got.CompatibleVersions[0] != zqic.Version2 || got.CompatibleVersions[1] != zqic.Version1 {
		t.Fatalf("CompatibleVersions=%v", got.CompatibleVersions)
	}
}

// Version information not sent when ChosenVersion is 0.
func TestVersionInfoNotSent(t *testing.T) {
	tp := zqic.DefaultTransportParams()
	// Don't set ChosenVersion — should not be encoded.
	size := zqic.MarshalTransportParamsSize(&tp)
	buf := make([]byte, size)
	n := zqic.MarshalTransportParams(&tp, buf)
	got, err := zqic.ParseTransportParams(buf[:n])
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if got.ChosenVersion != 0 {
		t.Fatalf("ChosenVersion=%x want 0", got.ChosenVersion)
	}
	if len(got.CompatibleVersions) != 0 {
		t.Fatalf("CompatibleVersions should be empty")
	}
}

// ParseLongHeader with v2 version remaps packet type.
func TestParseLongHeaderV2(t *testing.T) {
	// Build a v2 Initial packet header (wire bits = 0b01 for v2 Initial)
	var hdr [32]byte
	hdr[0] = 0xC0 | (0x01 << 4) // long header + type bits 0b01
	// Version field: 0x6b3343cf
	hdr[1] = 0x6b
	hdr[2] = 0x33
	hdr[3] = 0x43
	hdr[4] = 0xcf
	// DCID len=4
	hdr[5] = 4
	hdr[6] = 0x01
	hdr[7] = 0x02
	hdr[8] = 0x03
	hdr[9] = 0x04
	// SCID len=0
	hdr[10] = 0
	// Token length=0 (varint)
	hdr[11] = 0
	// Payload length=1 (varint)
	hdr[12] = 1
	// PN byte
	hdr[13] = 0

	h, _, err := zqic.ParseLongHeader(hdr[:14])
	if err != nil {
		t.Fatalf("ParseLongHeader v2: %v", err)
	}
	if h.Version != zqic.Version2 {
		t.Fatalf("Version=%x want %x", h.Version, zqic.Version2)
	}
	if h.Type != zqic.PacketInitial {
		t.Fatalf("Type=%d want PacketInitial(%d)", h.Type, zqic.PacketInitial)
	}
}

// VersionConfig for v1 and v2.
func TestVersionConfigs(t *testing.T) {
	vc1, ok := zqic.VersionConfigFor(zqic.Version1)
	if !ok {
		t.Fatal("v1 not found")
	}
	if vc1.Version != zqic.Version1 {
		t.Fatalf("v1 version=%x", vc1.Version)
	}
	vc2, ok := zqic.VersionConfigFor(zqic.Version2)
	if !ok {
		t.Fatal("v2 not found")
	}
	if vc2.Version != zqic.Version2 {
		t.Fatalf("v2 version=%x", vc2.Version)
	}
	// Salt must differ between v1 and v2.
	if vc1.InitSalt == vc2.InitSalt {
		t.Fatal("v1 and v2 should have different salts")
	}
	// Unknown version.
	_, ok = zqic.VersionConfigFor(0xdeadbeef)
	if ok {
		t.Fatal("unknown version should return false")
	}
}

// GCDetailed returns separate bidi/uni counts.
func TestStreamMapGCDetailed(t *testing.T) {
	m := zqic.NewStreamMap(10, 10)
	// Open 2 bidi + 1 uni.
	s0, _ := m.OpenBidi(zqic.StreamInitServer, 64)
	s1, _ := m.OpenBidi(zqic.StreamInitServer, 64)
	s2, _ := m.OpenUni(zqic.StreamInitServer, 64)
	// Mark s0 (bidi) and s2 (uni) as terminal.
	s0.RecvState = zqic.StreamRecvDataRead
	s0.SendState = zqic.StreamSendDataRecvd
	s2.RecvState = zqic.StreamRecvDataRead
	s2.SendState = zqic.StreamSendDataRecvd
	// s1 not terminal.
	_ = s1

	bidi, uni := m.GCDetailed()
	if bidi != 1 {
		t.Fatalf("bidi=%d want 1", bidi)
	}
	if uni != 1 {
		t.Fatalf("uni=%d want 1", uni)
	}
	if m.Len() != 1 {
		t.Fatalf("Len=%d want 1", m.Len())
	}
}

// GCDetailed with no terminal streams returns zero counts.
func TestStreamMapGCDetailedEmpty(t *testing.T) {
	m := zqic.NewStreamMap(5, 5)
	m.OpenBidi(zqic.StreamInitServer, 64)
	bidi, uni := m.GCDetailed()
	if bidi != 0 || uni != 0 {
		t.Fatalf("GCDetailed non-terminal: bidi=%d uni=%d", bidi, uni)
	}
}

// VersionConfig key labels are version-specific.
func TestVersionConfigKeyLabels(t *testing.T) {
	v1 := zqic.VersionConfig1()
	if v1.LabelKey != "quic key" {
		t.Fatalf("v1 LabelKey=%q", v1.LabelKey)
	}
	if v1.LabelHP != "quic hp" {
		t.Fatalf("v1 LabelHP=%q", v1.LabelHP)
	}
	if v1.LabelIV != "quic iv" {
		t.Fatalf("v1 LabelIV=%q", v1.LabelIV)
	}
	if v1.LabelKU != "quic ku" {
		t.Fatalf("v1 LabelKU=%q", v1.LabelKU)
	}
	v2 := zqic.VersionConfig2()
	if v2.LabelKey != "quicv2 key" {
		t.Fatalf("v2 LabelKey=%q", v2.LabelKey)
	}
	if v2.LabelHP != "quicv2 hp" {
		t.Fatalf("v2 LabelHP=%q", v2.LabelHP)
	}
	if v2.LabelIV != "quicv2 iv" {
		t.Fatalf("v2 LabelIV=%q", v2.LabelIV)
	}
	if v2.LabelKU != "quicv2 ku" {
		t.Fatalf("v2 LabelKU=%q", v2.LabelKU)
	}
}

// RFC 9368 section 3 permits an empty server Available Versions list.
func TestVersionInfoValidation(t *testing.T) {
	// Craft a raw TP payload with version_information that has ChosenVersion
	// but no compatible versions (4-byte value = only chosen version).
	base := zqic.DefaultTransportParams()
	size := zqic.MarshalTransportParamsSize(&base)
	buf := make([]byte, size+16)
	off := zqic.MarshalTransportParams(&base, buf)
	// Append hand-crafted version_information: ChosenVersion only, no compatible list.
	buf[off] = 0x11 // ParamVersionInformation varint
	off++
	buf[off] = 4 // length: 4 bytes (only chosen version)
	off++
	buf[off] = 0x00
	buf[off+1] = 0x00
	buf[off+2] = 0x00
	buf[off+3] = 0x01 // Version1
	off += 4
	parsed, err := zqic.ParseTransportParams(buf[:off])
	if err != nil || parsed.ChosenVersion != zqic.Version1 || len(parsed.CompatibleVersions) != 0 {
		t.Fatalf("server's empty Available Versions list: %+v, %v", parsed, err)
	}
}

// Proactive MAX_STREAMS: Tick GCs terminal streams and enqueues MAX_STREAMS.
func TestConnTickGCMaxStreams(t *testing.T) {
	h := &testHandler2{}
	c := zqic.NewConn(h, 65536, 10, 5)
	// Simulate a peer-initiated bidi stream that reaches terminal state.
	s := zqic.NewStream(zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamBidi, 0), 64)
	s.RecvState = zqic.StreamRecvDataRead
	s.SendState = zqic.StreamSendDataRecvd
	c.Streams.Insert(s)

	now := time.Now()
	pkt, pn := c.Tick(now)
	// GC should have found 1 bidi terminal stream and enqueued MAX_STREAMS_BIDI.
	if pkt == nil {
		t.Fatal("expected packet from Tick after GC")
	}
	if pn < 0 {
		t.Fatal("expected valid PN")
	}
	// Stream should have been removed.
	if c.Streams.Len() != 0 {
		t.Fatalf("expected 0 streams after GC, got %d", c.Streams.Len())
	}
}

// Scheduler: EnqueueMaxStreamsBidi / EnqueueMaxStreamsUni.
func TestSchedulerMaxStreams(t *testing.T) {
	var s zqic.Scheduler
	if s.Pending() {
		t.Fatal("empty scheduler should not be pending")
	}
	s.EnqueueMaxStreamsBidi(100)
	if !s.Pending() {
		t.Fatal("scheduler should be pending after EnqueueMaxStreamsBidi")
	}
	s.Reset()
	if s.Pending() {
		t.Fatal("scheduler should not be pending after Reset")
	}
	s.EnqueueMaxStreamsUni(50)
	if !s.Pending() {
		t.Fatal("scheduler should be pending after EnqueueMaxStreamsUni")
	}
}

// PacketBuilder: WriteMaxStreamsBidi / WriteMaxStreamsUni.
func TestBuilderMaxStreams(t *testing.T) {
	var buf [128]byte
	pb := zqic.NewPacketBuilder(buf[:], 128)
	if !pb.WriteMaxStreamsBidi(42) {
		t.Fatal("WriteMaxStreamsBidi failed")
	}
	if !pb.WriteMaxStreamsUni(7) {
		t.Fatal("WriteMaxStreamsUni failed")
	}
	if pb.Written() == 0 {
		t.Fatal("expected non-zero written bytes")
	}
}

// Scheduler BuildPacket includes MAX_STREAMS frames.
func TestSchedulerBuildMaxStreams(t *testing.T) {
	var s zqic.Scheduler
	s.EnqueueMaxStreamsBidi(100)
	s.EnqueueMaxStreamsUni(50)
	var buf [256]byte
	pb := zqic.NewPacketBuilder(buf[:], 256)
	n := s.BuildPacket(pb)
	if n != 2 {
		t.Fatalf("BuildPacket frames=%d want 2", n)
	}
	// After build, should no longer be pending.
	if s.Pending() {
		t.Fatal("scheduler should not be pending after BuildPacket")
	}
}

// Tick with uni-only GC.
func TestConnTickGCMaxStreamsUni(t *testing.T) {
	h := &testHandler2{}
	c := zqic.NewConn(h, 65536, 10, 5)
	// Insert a terminal uni stream.
	s := zqic.NewStream(zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamUni, 0), 64)
	s.RecvState = zqic.StreamRecvDataRead
	s.SendState = zqic.StreamSendDataRecvd
	c.Streams.Insert(s)

	pkt, pn := c.Tick(time.Now())
	if pkt == nil || pn < 0 {
		t.Fatal("expected packet from Tick after uni GC")
	}
	if c.Streams.Len() != 0 {
		t.Fatalf("expected 0 streams, got %d", c.Streams.Len())
	}
}

func TestResetStreamSizeKnownTransitionsResetRecvd(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 100, 100)
	st := zqic.NewStream(0, 1024)
	st.RecvState = zqic.StreamRecvSizeKnown
	st.FinalSize = 1000
	c.Streams.Insert(st)

	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:      zqic.FrameResetStream,
		StreamID:  0,
		ErrorCode: 77,
		FinalSize: 1000,
	}}, time.Now())

	if st.RecvState != zqic.StreamRecvResetRecvd {
		t.Fatalf("expected StreamRecvResetRecvd, got %d", st.RecvState)
	}
	if h.resetStreamID != 0 || h.resetCode != 77 {
		t.Fatalf("handler: sid=%d code=%d", h.resetStreamID, h.resetCode)
	}
}

// TestResetStreamAt verifies RESET_STREAM_AT defers reset until the reliable prefix arrives.
func TestResetStreamAt(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 100, 100)
	c.Streams.Insert(zqic.NewStream(0, 1024))

	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:      zqic.FrameResetStreamAt,
		StreamID:  0,
		ErrorCode: 42,
		FinalSize: 1000,
		Offset:    500, // ReliableSize
	}}, time.Now())

	st := c.Streams.Get(0)
	if st == nil {
		t.Fatal("stream should exist")
	}
	if st.RecvState != zqic.StreamRecvSizeKnown {
		t.Fatalf("expected StreamRecvSizeKnown, got %d", st.RecvState)
	}
	if st.FinalSize != 1000 {
		t.Fatalf("expected FinalSize 1000, got %d", st.FinalSize)
	}
	if st.ReliableSize != 500 {
		t.Fatalf("expected ReliableSize 500, got %d", st.ReliableSize)
	}
	if !st.ReliableSizeKnown {
		t.Fatal("expected ReliableSizeKnown")
	}
	if h.resetCode != 0 {
		t.Fatalf("handler should not reset before reliable prefix, code=%d", h.resetCode)
	}

	prefix := make([]byte, 600)
	c.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   0,
		Data:     prefix,
	}}, time.Now())

	if st.RecvState != zqic.StreamRecvDataRecvd {
		t.Fatalf("expected StreamRecvDataRecvd after reliable prefix, got %d", st.RecvState)
	}
	if h.resetStreamID != 0 || h.resetCode != 42 {
		t.Fatalf("handler: sid=%d code=%d", h.resetStreamID, h.resetCode)
	}
	if len(h.streamData) != 500 {
		t.Fatalf("expected 500 prefix bytes, got %d", len(h.streamData))
	}
	if h.streamFin {
		t.Fatal("reliable reset prefix must not be delivered as FIN")
	}
}

// TestResetStreamAtDuplicate verifies that a larger duplicate reliable size is ignored.
func TestResetStreamAtDuplicate(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 100, 100)
	st := zqic.NewStream(0, 1024)
	st.RecvState = zqic.StreamRecvSizeKnown
	st.FinalSize = 1000
	c.Streams.Insert(st)

	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:      zqic.FrameResetStreamAt,
		StreamID:  0,
		ErrorCode: 42,
		FinalSize: 1000,
		Offset:    500,
	}}, time.Now())

	c.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:      zqic.FrameResetStreamAt,
		StreamID:  0,
		ErrorCode: 99,
		FinalSize: 1000,
		Offset:    700,
	}}, time.Now())

	if st.RecvState != zqic.StreamRecvSizeKnown {
		t.Fatalf("expected StreamRecvSizeKnown, got %d", st.RecvState)
	}
	if st.ReliableSize != 500 {
		t.Fatalf("expected ReliableSize 500, got %d", st.ReliableSize)
	}
	if h.resetCode != 0 {
		t.Fatalf("handler should not reset before reliable prefix, code=%d", h.resetCode)
	}
}

// TestResetStreamAtNoStream verifies RESET_STREAM_AT with no existing stream.
func TestResetStreamAtNoStream(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 100, 100)

	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:      zqic.FrameResetStreamAt,
		StreamID:  0,
		ErrorCode: 7,
		FinalSize: 2000,
		Offset:    1000,
	}}, time.Now())

	if h.resetCode != 0 {
		t.Fatalf("handler should not reset before reliable prefix, code=%d", h.resetCode)
	}
	st := c.Streams.Get(0)
	if st == nil {
		t.Fatal("stream should exist until reliable prefix arrives")
	}
	if st.RecvState != zqic.StreamRecvSizeKnown || st.ReliableSize != 1000 {
		t.Fatalf("state=%d reliable=%d", st.RecvState, st.ReliableSize)
	}

	c.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     make([]byte, 1000),
	}}, time.Now())

	if h.resetStreamID != 0 || h.resetCode != 7 {
		t.Fatalf("handler: sid=%d code=%d", h.resetStreamID, h.resetCode)
	}
}

// TestResetStreamAtWithH3 verifies H3 layer is notified on RESET_STREAM_AT.
func TestResetStreamAtWithH3(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 100, 100)
	c.H3State = newH3()
	c.H3State.StreamOpened()
	st := zqic.NewStream(0, 4096)
	st.RecvMaxData = 5000
	c.Streams.Insert(st)

	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:      zqic.FrameResetStreamAt,
		StreamID:  0,
		ErrorCode: 99,
		FinalSize: 5000,
		Offset:    2500,
	}}, time.Now())

	st = c.Streams.Get(0)
	if st == nil {
		t.Fatal("stream should exist")
	}
	if st.RecvState != zqic.StreamRecvSizeKnown {
		t.Fatalf("expected StreamRecvSizeKnown before reliable prefix, got %d", st.RecvState)
	}
	if c.H3State.ActiveStreams() != 1 {
		t.Fatalf("expected 1 active stream before reliable prefix, got %d", c.H3State.ActiveStreams())
	}

	prefix := make([]byte, 2500)
	c.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   0,
		Data:     prefix,
	}}, time.Now())

	if st.RecvState != zqic.StreamRecvDataRecvd {
		t.Fatalf("expected StreamRecvDataRecvd after reliable prefix, got %d", st.RecvState)
	}
	if c.H3State.ActiveStreams() != 1 {
		t.Fatal("reliable receive reset retired the response")
	}
	acknowledgeResponse(t, c, 0, 2, time.Now())
	if c.H3State.ActiveStreams() != 0 {
		t.Fatalf("active streams after response ACK = %d", c.H3State.ActiveStreams())
	}
}

// TestStreamsBlockedReactive verifies that STREAMS_BLOCKED triggers MAX_STREAMS.
func TestStreamsBlockedReactiveBidi(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 100, 100)

	// Peer signals it's blocked at bidi limit 100 (our initial limit)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStreamsBlockedBidi,
		StreamID: 100,
	}}, time.Now())

	// Scheduler should have a pending MAX_STREAMS_BIDI
	if !c.Scheduler.Pending() {
		t.Fatal("expected Scheduler.Pending() after STREAMS_BLOCKED")
	}

	pkt, pn := c.Tick(time.Now())
	if pkt == nil || pn < 0 {
		t.Fatal("expected packet with MAX_STREAMS_BIDI")
	}
}

// TestStreamsBlockedReactiveUni verifies STREAMS_BLOCKED uni triggers MAX_STREAMS uni.
func TestStreamsBlockedReactiveUni(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 100, 100)

	c.OnPacketReceived(0, []zqic.ParsedFrame{{
		Type:     zqic.FrameStreamsBlockedUni,
		StreamID: 100,
	}}, time.Now())

	if !c.Scheduler.Pending() {
		t.Fatal("expected Scheduler.Pending() after STREAMS_BLOCKED uni")
	}
}

func TestStreamsBlockedUsesIssuedCount(t *testing.T) {
	c := zqic.NewConn(nil, 4096, 2, 3)
	c.Scheduler.EnqueueMaxStreamsUni(10)
	c.OnPacketReceived(0, []zqic.ParsedFrame{
		{Type: zqic.FrameStreamsBlockedBidi, StreamID: 1},
		{Type: zqic.FrameStreamsBlockedUni, StreamID: 10},
	}, edgeTestNow)
	out, pn := c.Tick(edgeTestNow)
	fs := decodedFrames(t, out)
	if pn != 0 || len(fs) != 1 || fs[0].Type != zqic.FrameMaxStreamsUni || fs[0].StreamID != 10 {
		t.Fatalf("expected only the queued uni grant, got %x", out)
	}
	c.OnPacketReceived(1, []zqic.ParsedFrame{
		{Type: zqic.FrameStreamsBlockedBidi, StreamID: 2},
		{Type: zqic.FrameStreamsBlockedUni, StreamID: 3},
	}, edgeTestNow)
	out, pn = c.Tick(edgeTestNow)
	fs = decodedFrames(t, out)
	if pn != 1 || len(fs) != 1 || fs[0].Type != zqic.FrameMaxStreamsBidi || fs[0].StreamID != 18 {
		t.Fatalf("expected a grant at the issued bidi count, got %x", out)
	}
}

// TestSchedulerResetStreamAt verifies RESET_STREAM_AT scheduling.
func TestSchedulerResetStreamAt(t *testing.T) {
	var s zqic.Scheduler
	ok := s.EnqueueResetStreamAt(4, 0x0101, 5000, 2500)
	if !ok {
		t.Fatal("EnqueueResetStreamAt failed")
	}
	if !s.Pending() {
		t.Fatal("expected Pending() after EnqueueResetStreamAt")
	}

	pb := zqic.NewPacketBuilder(make([]byte, 1472), 1472)
	n := s.BuildPacket(pb)
	if n < 1 {
		t.Fatalf("expected at least 1 frame, got %d", n)
	}
	if s.Pending() {
		t.Fatal("expected no pending after BuildPacket")
	}
}

// TestSchedulerResetStreamAtOverflow verifies queue saturation.
func TestSchedulerResetStreamAtOverflow(t *testing.T) {
	var s zqic.Scheduler
	for i := 0; i < 4; i++ {
		if !s.EnqueueResetStreamAt(uint64(i*4), 1, 100, 50) {
			t.Fatalf("enqueue %d failed", i)
		}
	}
	// 5th should fail (capacity 4)
	if s.EnqueueResetStreamAt(16, 1, 100, 50) {
		t.Fatal("expected overflow")
	}
}

// TestSchedulerResetStreamAtReset verifies Reset clears RESET_STREAM_AT.
func TestSchedulerResetStreamAtReset(t *testing.T) {
	var s zqic.Scheduler
	s.EnqueueResetStreamAt(0, 1, 100, 50)
	s.Reset()
	if s.Pending() {
		t.Fatal("expected no pending after Reset")
	}
}

// TestConnResetStreamAt verifies Conn.ResetStreamAt end-to-end.
func TestConnResetStreamAt(t *testing.T) {
	h := &testHandler{}
	c := newReliableResetConn(t, h, 1<<20, 100, 100, 1<<20)
	c.Streams.Insert(zqic.NewStream(4, 1024))

	ok := c.ResetStreamAt(4, 0x0101, 5000, 2500)
	if !ok {
		t.Fatal("ResetStreamAt failed")
	}

	st := c.Streams.Get(4)
	if st == nil {
		t.Fatal("stream should exist")
	}
	if st.SendState != zqic.StreamSendResetSent {
		t.Fatalf("expected SendState=ResetSent, got %d", st.SendState)
	}

	pkt, pn := c.Tick(time.Now())
	if pkt == nil || pn < 0 {
		t.Fatal("expected packet with RESET_STREAM_AT")
	}
}

// TestConnResetStreamAtNoStream verifies ResetStreamAt without existing stream.
func TestConnResetStreamAtNoStream(t *testing.T) {
	h := &testHandler{}
	c := newReliableResetConn(t, h, 1<<20, 100, 100, 1<<20)

	ok := c.ResetStreamAt(1, 0x0101, 5000, 2500)
	if !ok {
		t.Fatal("ResetStreamAt should succeed even without stream")
	}

	pkt, pn := c.Tick(time.Now())
	if pkt == nil || pn < 0 {
		t.Fatal("expected packet")
	}
}

// TestNegotiateVersionMatch verifies successful version negotiation.
func TestNegotiateVersionMatch(t *testing.T) {
	local := []uint32{zqic.Version2, zqic.Version1}
	peer := &zqic.TransportParams{
		ChosenVersion:      zqic.Version1,
		CompatibleVersions: []uint32{zqic.Version1, zqic.Version2},
	}
	got := zqic.NegotiateVersion(local, peer)
	if got != zqic.Version2 {
		t.Fatalf("expected Version2 (0x%x), got 0x%x", zqic.Version2, got)
	}
}

// TestNegotiateVersionNoMatch verifies negotiation failure.
func TestNegotiateVersionNoMatch(t *testing.T) {
	local := []uint32{0xdeadbeef}
	peer := &zqic.TransportParams{
		ChosenVersion:      zqic.Version1,
		CompatibleVersions: []uint32{zqic.Version1, zqic.Version2},
	}
	got := zqic.NegotiateVersion(local, peer)
	if got != 0 {
		t.Fatalf("expected 0 (no match), got 0x%x", got)
	}
}

// TestNegotiateVersionEmpty verifies empty peer info returns 0.
func TestNegotiateVersionEmpty(t *testing.T) {
	local := []uint32{zqic.Version1}
	peer := &zqic.TransportParams{}
	got := zqic.NegotiateVersion(local, peer)
	if got != 0 {
		t.Fatalf("expected 0, got 0x%x", got)
	}
}

// TestIsVersionCompatible verifies compatible version checks.
func TestIsVersionCompatible(t *testing.T) {
	tp := &zqic.TransportParams{
		ChosenVersion:      zqic.Version1,
		CompatibleVersions: []uint32{zqic.Version1, zqic.Version2},
	}
	if !zqic.IsVersionCompatible(zqic.Version1, tp) {
		t.Fatal("Version1 should be compatible (chosen)")
	}
	if !zqic.IsVersionCompatible(zqic.Version2, tp) {
		t.Fatal("Version2 should be compatible (in list)")
	}
	if zqic.IsVersionCompatible(0xdeadbeef, tp) {
		t.Fatal("0xdeadbeef should not be compatible")
	}
}

// TestNegotiateVersionPreference verifies local preference order.
func TestNegotiateVersionPreference(t *testing.T) {
	local := []uint32{zqic.Version1, zqic.Version2}
	peer := &zqic.TransportParams{
		ChosenVersion:      zqic.Version2,
		CompatibleVersions: []uint32{zqic.Version2, zqic.Version1},
	}
	got := zqic.NegotiateVersion(local, peer)
	// Local prefers v1, peer supports both → should get v1
	if got != zqic.Version1 {
		t.Fatalf("expected Version1 (local preference), got 0x%x", got)
	}
}

// --- APPLICATION_CLOSE, HANDSHAKE_DONE, NEW_TOKEN ---

func TestApplicationClose(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 128, 128)
	c.State = zqic.ConnEstablished

	frames := []zqic.ParsedFrame{{
		Type:      zqic.FrameApplicationClose,
		ErrorCode: 0x42,
		Reason:    []byte("app error"),
	}}
	c.OnPacketReceived(1, frames, edgeTestNow)

	if c.State != zqic.ConnDraining {
		t.Fatalf("state=%d, want Draining", c.State)
	}
	if h.resetCode != 0 {
		// Ensure we didn't accidentally trigger stream reset handler
		t.Fatal("unexpected stream reset")
	}
}

func TestHandshakeDone(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 128, 128)
	c.State = zqic.ConnHandshake

	frames := []zqic.ParsedFrame{{Type: zqic.FrameHandshakeDone}}
	c.OnPacketReceived(1, frames, edgeTestNow)

	if c.State != zqic.ConnClosing {
		t.Fatalf("state=%d, want Closing", c.State)
	}
	if !h.connClosed || h.closeCode != uint64(zqic.ProtocolViolation) {
		t.Fatalf("close=(%v,%d), want PROTOCOL_VIOLATION", h.connClosed, h.closeCode)
	}
}

func TestHandshakeDoneWrongState(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 128, 128)
	c.State = zqic.ConnEstablished // already established

	frames := []zqic.ParsedFrame{{Type: zqic.FrameHandshakeDone}}
	c.OnPacketReceived(1, frames, edgeTestNow)

	if c.State != zqic.ConnClosing {
		t.Fatalf("state=%d, want Closing", c.State)
	}
	if !h.connClosed || h.closeCode != uint64(zqic.ProtocolViolation) {
		t.Fatalf("close=(%v,%d), want PROTOCOL_VIOLATION", h.connClosed, h.closeCode)
	}
}

func TestNewToken(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 128, 128)
	c.State = zqic.ConnEstablished

	token := []byte{0xDE, 0xAD, 0xBE, 0xEF}
	frames := []zqic.ParsedFrame{{
		Type: zqic.FrameNewToken,
		Data: token,
	}}
	c.OnPacketReceived(1, frames, edgeTestNow)

	if c.State != zqic.ConnClosing {
		t.Fatalf("state=%d, want Closing", c.State)
	}
	if !h.connClosed || h.closeCode != uint64(zqic.ProtocolViolation) {
		t.Fatalf("close=(%v,%d), want PROTOCOL_VIOLATION", h.connClosed, h.closeCode)
	}
	if len(c.Token) != 0 {
		t.Fatalf("token len=%d, want 0", len(c.Token))
	}
}

func TestNewTokenEmpty(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 128, 128)
	c.State = zqic.ConnEstablished
	c.Token = []byte{9}

	frames := []zqic.ParsedFrame{{
		Type: zqic.FrameNewToken,
		Data: nil,
	}}
	c.OnPacketReceived(1, frames, edgeTestNow)

	if c.State != zqic.ConnClosing {
		t.Fatalf("state=%d, want Closing", c.State)
	}
	if !h.connClosed || h.closeCode != uint64(zqic.ProtocolViolation) {
		t.Fatalf("close=(%v,%d), want PROTOCOL_VIOLATION", h.connClosed, h.closeCode)
	}
	if len(c.Token) != 1 || c.Token[0] != 9 {
		t.Fatalf("token=%v, want [9]", c.Token)
	}
}

func TestNewTokenReplace(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 128, 128)
	c.State = zqic.ConnEstablished
	c.Token = []byte{1, 2, 3}

	frames := []zqic.ParsedFrame{{Type: zqic.FrameNewToken, Data: []byte{4, 5}}}
	c.OnPacketReceived(1, frames, edgeTestNow)
	if c.State != zqic.ConnClosing {
		t.Fatalf("state=%d, want Closing", c.State)
	}
	if !h.connClosed || h.closeCode != uint64(zqic.ProtocolViolation) {
		t.Fatalf("close=(%v,%d), want PROTOCOL_VIOLATION", h.connClosed, h.closeCode)
	}
	if len(c.Token) != 3 || c.Token[0] != 1 || c.Token[1] != 2 || c.Token[2] != 3 {
		t.Fatalf("token=%v, want [1 2 3]", c.Token)
	}
}

// --- PATHS_BLOCKED reactive MAX_PATH_ID ---

func TestPathsBlockedReactive(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 128, 128)
	c.State = zqic.ConnEstablished

	frames := []zqic.ParsedFrame{{
		Type:    zqic.FramePathsBlocked,
		MaxData: 0, // peer blocked at pathID 0
	}}
	c.OnPacketReceived(1, frames, edgeTestNow)

	// Should have enqueued MAX_PATH_ID
	if !c.Scheduler.Pending() {
		t.Fatal("expected pending MAX_PATH_ID")
	}

	buf := make([]byte, 256)
	pb := zqic.NewPacketBuilder(buf, 256)
	n := c.Scheduler.BuildPacket(pb)
	if n == 0 {
		t.Fatal("BuildPacket produced no frames")
	}
}

func TestPathsBlockedBelowLimit(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 128, 128)
	c.State = zqic.ConnEstablished

	c.Scheduler.EnqueueMaxPathID(10)
	c.Tick(edgeTestNow)
	c.OnPacketReceived(2, []zqic.ParsedFrame{{Type: zqic.FramePathsBlocked, MaxData: 5}}, edgeTestNow)
	if c.Scheduler.Pending() {
		t.Fatal("stale blocked report queued another grant")
	}
}

func TestSchedulerEnqueueMaxPathID(t *testing.T) {
	var s zqic.Scheduler
	s.EnqueueMaxPathID(8)

	if !s.Pending() {
		t.Fatal("expected pending")
	}

	buf := make([]byte, 64)
	pb := zqic.NewPacketBuilder(buf, 64)
	n := s.BuildPacket(pb)
	if n == 0 {
		t.Fatal("expected MAX_PATH_ID frame")
	}

	if s.Pending() {
		t.Fatal("should not be pending after build")
	}
}

func TestSchedulerMaxPathIDReset(t *testing.T) {
	var s zqic.Scheduler
	s.EnqueueMaxPathID(4)
	s.Reset()

	if s.Pending() {
		t.Fatal("should not be pending after reset")
	}
}

func TestDataBlockedReactive(t *testing.T) {
	c := zqic.NewConn(&testHandler2{}, 1024, 4, 4)
	c.State = zqic.ConnEstablished

	// The peer is at the limit and the application has returned no capacity.
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameDataBlocked, MaxData: 1024},
	}
	c.OnPacketReceived(1, frames, edgeTestNow)

	if c.FlowCtrl.MaxData() != 1024 {
		t.Fatalf("unbacked connection grant %d", c.FlowCtrl.MaxData())
	}
	if c.Scheduler.Pending() {
		t.Fatal("unexpected credit update")
	}
}

func TestDataBlockedBelowLimit(t *testing.T) {
	c := zqic.NewConn(&testHandler2{}, 1024, 4, 4)
	c.State = zqic.ConnEstablished

	// Peer reports blocked below our limit — no action.
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameDataBlocked, MaxData: 512},
	}
	c.OnPacketReceived(1, frames, edgeTestNow)

	if c.FlowCtrl.MaxData() != 1024 {
		t.Fatalf("expected MaxData=1024 unchanged, got %d", c.FlowCtrl.MaxData())
	}
}

func TestStreamDataBlockedReactive(t *testing.T) {
	c := zqic.NewConn(&testHandler2{}, 65536, 4, 4)
	c.State = zqic.ConnEstablished

	// Create a stream with initial RecvMaxData
	s := zqic.NewStream(0, 8192)
	s.RecvMaxData = 4096
	c.Streams.Insert(s)

	// The remaining ring capacity backs an additional grant.
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameStreamDataBlocked, StreamID: 0, MaxData: 4096},
	}
	c.OnPacketReceived(1, frames, edgeTestNow)

	if s.RecvMaxData != 4096 || !c.Scheduler.Pending() {
		t.Fatalf("issued=%d pending=%v", s.RecvMaxData, c.Scheduler.Pending())
	}
	out, pn := c.Tick(edgeTestNow)
	fs := decodedFrames(t, out)
	if pn < 0 || len(fs) != 1 || fs[0].Type != zqic.FrameMaxStreamData || fs[0].Length != 8192 || s.RecvMaxData != 8192 {
		t.Fatalf("numbered stream grant %x, issued=%d", out, s.RecvMaxData)
	}
}

func TestStreamDataBlockedUnknownStream(t *testing.T) {
	h := new(testHandler)
	c := zqic.NewConn(h, 65536, 4, 4)
	c.State = zqic.ConnEstablished

	// The peer cannot send on a server-initiated unidirectional stream.
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameStreamDataBlocked, StreamID: 99, MaxData: 4096},
	}
	c.OnPacketReceived(1, frames, edgeTestNow)

	if !h.connClosed || h.closeCode != uint64(zqic.StreamStateError) {
		t.Fatalf("expected STREAM_STATE_ERROR, got closed=%v code=%d", h.connClosed, h.closeCode)
	}
}

func TestStreamDataBlockedBelowLimit(t *testing.T) {
	c := zqic.NewConn(&testHandler2{}, 65536, 4, 4)
	c.State = zqic.ConnEstablished

	s := zqic.NewStream(0, 8192)
	s.RecvMaxData = 4096
	c.Streams.Insert(s)

	// Peer blocked below our limit — no action.
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameStreamDataBlocked, StreamID: 0, MaxData: 2048},
	}
	c.OnPacketReceived(1, frames, edgeTestNow)

	if s.RecvMaxData != 4096 {
		t.Fatalf("expected RecvMaxData=4096 unchanged, got %d", s.RecvMaxData)
	}
}

func TestDataBlockedZeroMaxData(t *testing.T) {
	c := zqic.NewConn(&testHandler2{}, 0, 4, 4)
	c.State = zqic.ConnEstablished

	// A zero window stays closed until the owner supplies capacity.
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameDataBlocked, MaxData: 0},
	}
	c.OnPacketReceived(1, frames, edgeTestNow)

	if c.FlowCtrl.MaxData() != 0 || c.Scheduler.Pending() {
		t.Fatalf("unexpected grant for zero window: %d", c.FlowCtrl.MaxData())
	}
}

func TestStreamDataBlockedZeroRecvMax(t *testing.T) {
	c := zqic.NewConn(&testHandler2{}, 65536, 4, 4)
	c.State = zqic.ConnEstablished

	s := zqic.NewStream(0, 8192)
	s.RecvMaxData = 0
	c.Streams.Insert(s)

	// The stream has an 8192-byte ring behind its initial zero grant.
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameStreamDataBlocked, StreamID: 0, MaxData: 0},
	}
	c.OnPacketReceived(1, frames, edgeTestNow)

	if out, pn := c.TickPathWithLimit(0, edgeTestNow, 1); len(out) != 0 || pn != -1 || s.RecvMaxData != 0 {
		t.Fatalf("short packet %x, pn=%d, issued=%d", out, pn, s.RecvMaxData)
	}
	out, pn := c.Tick(edgeTestNow)
	fs := decodedFrames(t, out)
	if pn < 0 || len(fs) != 1 || fs[0].Type != zqic.FrameMaxStreamData || fs[0].Length != 8192 || s.RecvMaxData != 8192 {
		t.Fatalf("numbered stream grant %x, issued=%d", out, s.RecvMaxData)
	}
}

func TestAckFrameUnderflow(t *testing.T) {
	// FirstAckRange > LargestAcked — must return ErrFrameEncoding.
	var buf []byte
	buf = append(buf, byte(zqic.FrameACK))
	buf = zqic.AppendVarint(buf, 100) // LargestAcked=100
	buf = zqic.AppendVarint(buf, 0)   // AckDelay=0
	buf = zqic.AppendVarint(buf, 0)   // AckRangeCount=0
	buf = zqic.AppendVarint(buf, 101) // FirstAckRange=101 > LargestAcked

	_, err := zqic.ParseAckFrame(buf[1:], false)
	if err != zqic.ErrFrameEncoding {
		t.Fatalf("expected ErrFrameEncoding for underflow, got %v", err)
	}
}

func TestAckFrameRangeUnderflow(t *testing.T) {
	// Subsequent ACK range causes underflow.
	var buf []byte
	buf = append(buf, byte(zqic.FrameACK))
	buf = zqic.AppendVarint(buf, 10)  // LargestAcked=10
	buf = zqic.AppendVarint(buf, 0)   // AckDelay=0
	buf = zqic.AppendVarint(buf, 1)   // AckRangeCount=1
	buf = zqic.AppendVarint(buf, 2)   // FirstAckRange=2 → smallest=8
	buf = zqic.AppendVarint(buf, 0)   // Gap=0 → largest=8-0-2=6
	buf = zqic.AppendVarint(buf, 100) // AckRange=100 → smallest=6-100=-94

	_, err := zqic.ParseAckFrame(buf[1:], false)
	if err != zqic.ErrFrameEncoding {
		t.Fatalf("expected ErrFrameEncoding for range underflow, got %v", err)
	}
}

func TestDataBlockedLargeWindow(t *testing.T) {
	c := zqic.NewConn(&testHandler2{}, zqic.MaxVarint/2+1, 4, 4)
	c.State = zqic.ConnEstablished

	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameDataBlocked, MaxData: zqic.MaxVarint/2 + 1},
	}
	c.OnPacketReceived(1, frames, edgeTestNow)

	if c.FlowCtrl.MaxData() != zqic.MaxVarint/2+1 || c.Scheduler.Pending() {
		t.Fatalf("unbacked connection grant %d", c.FlowCtrl.MaxData())
	}
}

func TestStreamDataBlockedDoesNotEnlargeUnbackedGrant(t *testing.T) {
	c := zqic.NewConn(&testHandler2{}, 65536, 4, 4)
	c.State = zqic.ConnEstablished

	s := zqic.NewStream(0, 8192)
	s.RecvMaxData = zqic.MaxVarint/2 + 1
	c.Streams.Insert(s)

	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameStreamDataBlocked, StreamID: 0, MaxData: zqic.MaxVarint/2 + 1},
	}
	c.OnPacketReceived(1, frames, edgeTestNow)

	if s.RecvMaxData != zqic.MaxVarint/2+1 || c.Scheduler.Pending() {
		t.Fatalf("unbacked stream grant enlarged to %d", s.RecvMaxData)
	}
}

func TestResetStreamAtInvalidReliableSize(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 65536, 4, 4)
	c.State = zqic.ConnEstablished

	s := zqic.NewStream(0, 8192)
	c.Streams.Insert(s)

	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameResetStreamAt, StreamID: 0, ErrorCode: 1,
			FinalSize: 100, Offset: 200},
	}
	c.OnPacketReceived(1, frames, edgeTestNow)

	if !h.connClosed || h.closeCode != uint64(zqic.FrameEncodingError) {
		t.Fatalf("close=%v code=%d", h.connClosed, h.closeCode)
	}
	if s.RecvState != zqic.StreamRecvRecv {
		t.Fatalf("expected stream state unchanged, got %d", s.RecvState)
	}
}

func TestResetStreamFinalSizeFlowControl(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 128, 4, 4)
	c.State = zqic.ConnEstablished
	st := zqic.NewStream(0, 256)
	c.Streams.Insert(st)

	c.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:      zqic.FrameResetStream,
		StreamID:  0,
		ErrorCode: 1,
		FinalSize: 129,
	}}, edgeTestNow)

	if !h.connClosed || h.closeCode != uint64(zqic.FlowControlError) {
		t.Fatalf("close=%v code=%d", h.connClosed, h.closeCode)
	}
	if c.FlowCtrl.Consumed() != 0 {
		t.Fatalf("flow credit consumed on rejected reset: %d", c.FlowCtrl.Consumed())
	}
}

func TestResetStreamAtErrorCodeChangeCloses(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 4, 4)
	c.State = zqic.ConnEstablished
	st := zqic.NewStream(0, 1024)
	c.Streams.Insert(st)

	c.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:      zqic.FrameResetStreamAt,
		StreamID:  0,
		ErrorCode: 7,
		FinalSize: 100,
		Offset:    80,
	}}, edgeTestNow)
	c.OnPacketReceived(2, []zqic.ParsedFrame{{
		Type:      zqic.FrameResetStreamAt,
		StreamID:  0,
		ErrorCode: 8,
		FinalSize: 100,
		Offset:    40,
	}}, edgeTestNow)

	if !h.connClosed || h.closeCode != uint64(zqic.StreamStateError) {
		t.Fatalf("close=%v code=%d", h.connClosed, h.closeCode)
	}
	if st.ReliableSize != 80 {
		t.Fatalf("reliable size changed after rejected error-code change: %d", st.ReliableSize)
	}
}

func TestReliableResetGC(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1<<20, 4, 4)
	st := zqic.NewStream(0, 1024)
	st.SendState = zqic.StreamSendDataRecvd
	c.Streams.Insert(st)

	c.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:      zqic.FrameResetStreamAt,
		StreamID:  0,
		ErrorCode: 7,
		FinalSize: 100,
		Offset:    4,
	}}, edgeTestNow)
	c.OnPacketReceived(2, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Data:     []byte("data"),
	}}, edgeTestNow)

	if !st.IsTerminal() {
		t.Fatal("reliable reset should be terminal after prefix and reset callback")
	}
	c.Tick(edgeTestNow)
	if c.Streams.Get(0) != nil {
		t.Fatal("expected reliable reset stream to be collected")
	}
}

func TestStreamsBlockedOverflowCap(t *testing.T) {
	const nearMax = zqic.MaxStreamsLimit - 5
	c := zqic.NewConn(nil, 1<<20, nearMax, nearMax)
	c.OnPacketReceived(0, []zqic.ParsedFrame{
		{Type: zqic.FrameStreamsBlockedBidi, StreamID: nearMax},
		{Type: zqic.FrameStreamsBlockedUni, StreamID: nearMax},
	}, edgeTestNow)
	out, pn := c.Tick(edgeTestNow)
	fs := decodedFrames(t, out)
	if pn < 0 || len(fs) != 2 || fs[0].Type != zqic.FrameMaxStreamsBidi || fs[1].Type != zqic.FrameMaxStreamsUni ||
		fs[0].StreamID != zqic.MaxStreamsLimit || fs[1].StreamID != zqic.MaxStreamsLimit {
		t.Fatalf("count grants at the ceiling %x", out)
	}
	c.OnPacketReceived(1, []zqic.ParsedFrame{
		{Type: zqic.FrameStreamsBlockedBidi, StreamID: zqic.MaxStreamsLimit},
		{Type: zqic.FrameStreamsBlockedUni, StreamID: zqic.MaxStreamsLimit},
	}, edgeTestNow)
	if c.Scheduler.Pending() {
		t.Fatal("queued another increase at the ceiling")
	}
}

func TestConnMaxStreamsAboveLimitCloses(t *testing.T) {
	for _, ft := range []zqic.FrameType{
		zqic.FrameMaxStreamsBidi,
		zqic.FrameMaxStreamsUni,
	} {
		h := &testHandler{}
		c := zqic.NewConn(h, 1<<20, 100, 100)
		c.State = zqic.ConnEstablished
		c.OnPacketReceived(1, []zqic.ParsedFrame{{
			Type:     ft,
			StreamID: zqic.MaxStreamsLimit + 1,
		}}, edgeTestNow)
		if !h.connClosed || h.closeCode != uint64(zqic.FrameEncodingError) {
			t.Fatalf("frame %#x close=(%v,%d), want FrameEncodingError", ft, h.connClosed, h.closeCode)
		}
		pkt, _ := c.Tick(edgeTestNow)
		types := packetFrameTypes(t, pkt)
		if len(types) != 1 || types[0] != zqic.FrameConnectionClose {
			t.Fatalf("frame %#x packet frame types=%v, want [CONNECTION_CLOSE]", ft, types)
		}
		if c.AckMgr != nil && c.AckMgr.ShouldACK(edgeTestNow) {
			t.Fatalf("frame %#x should not record ACK state after fatal range error", ft)
		}
	}
}

func TestConnStreamsBlockedAboveLimitCloses(t *testing.T) {
	for _, ft := range []zqic.FrameType{
		zqic.FrameStreamsBlockedBidi,
		zqic.FrameStreamsBlockedUni,
	} {
		h := &testHandler{}
		c := zqic.NewConn(h, 1<<20, 100, 100)
		c.State = zqic.ConnEstablished
		c.OnPacketReceived(1, []zqic.ParsedFrame{{
			Type:     ft,
			StreamID: zqic.MaxStreamsLimit + 1,
		}}, edgeTestNow)
		if !h.connClosed || h.closeCode != uint64(zqic.FrameEncodingError) {
			t.Fatalf("frame %#x close=(%v,%d), want FrameEncodingError", ft, h.connClosed, h.closeCode)
		}
		pkt, _ := c.Tick(edgeTestNow)
		types := packetFrameTypes(t, pkt)
		if len(types) != 1 || types[0] != zqic.FrameConnectionClose {
			t.Fatalf("frame %#x packet frame types=%v, want [CONNECTION_CLOSE]", ft, types)
		}
		if c.AckMgr != nil && c.AckMgr.ShouldACK(edgeTestNow) {
			t.Fatalf("frame %#x should not record ACK state after fatal range error", ft)
		}
	}
}

func TestPathsBlockedOutsideProfile(t *testing.T) {
	c := zqic.NewConn(&testHandler2{}, 1<<20, 100, 100)
	c.State = zqic.ConnEstablished

	nearMax := uint64(zqic.MaxVarint) - 2
	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePathsBlocked, MaxData: nearMax},
	}
	c.OnPacketReceived(1, frames, edgeTestNow)

	pkt, _ := c.Tick(edgeTestNow)
	fs := decodedFrames(t, pkt)
	if len(fs) != 1 || fs[0].Type != zqic.FrameConnectionClose || fs[0].ErrorCode != uint64(zqic.ProtocolViolation) {
		t.Fatalf("outside-profile path limit: %v", fs)
	}
}

func TestOnRTTUpdateNoOp(t *testing.T) {
	// NewReno.OnRTTUpdate and BBR.OnRTTUpdate are no-ops.
	// Call them to ensure coverage of the empty method bodies.
	nr := zqic.NewNewReno()
	nr.OnRTTUpdate(10*time.Millisecond, 5*time.Millisecond)

	bbr := zqic.NewBBR()
	bbr.OnRTTUpdate(10*time.Millisecond, 5*time.Millisecond)
}

func TestTickGCMaxStreamsCap(t *testing.T) {
	// Verify that Tick's proactive stream GC respects MaxStreamsLimit.
	c := zqic.NewConn(&testHandler2{}, 1<<20, zqic.MaxStreamsLimit-1, zqic.MaxStreamsLimit-1)
	c.State = zqic.ConnEstablished

	// Insert and close a bidi stream to trigger GC.
	s := &zqic.Stream{
		ID:        zqic.StreamID(0),
		SendState: zqic.StreamSendResetRecvd,
		RecvState: zqic.StreamRecvResetRead,
	}
	c.Streams.Insert(s)

	pkt, _ := c.Tick(edgeTestNow)
	if pkt == nil {
		t.Fatal("expected packet from Tick with GC-raised max streams")
	}
}

// WriteMaxStreamsBidi with value exceeding MaxVarint (VarintLen returns -1).
func TestBuilderMaxStreamsBidiOverMaxVarint(t *testing.T) {
	var buf [128]byte
	pb := zqic.NewPacketBuilder(buf[:], 128)
	if pb.WriteMaxStreamsBidi(zqic.MaxVarint + 1) {
		t.Fatal("WriteMaxStreamsBidi should reject values > MaxVarint")
	}
}

// WriteMaxStreamsUni with value exceeding MaxVarint.
func TestBuilderMaxStreamsUniOverMaxVarint(t *testing.T) {
	var buf [128]byte
	pb := zqic.NewPacketBuilder(buf[:], 128)
	if pb.WriteMaxStreamsUni(zqic.MaxVarint + 1) {
		t.Fatal("WriteMaxStreamsUni should reject values > MaxVarint")
	}
}

// WriteMaxStreamsBidi when packet is too full.
func TestBuilderMaxStreamsBidiBufferFull(t *testing.T) {
	var buf [16]byte
	pb := zqic.NewPacketBuilder(buf[:], 3) // only 3 bytes available
	// MaxStreamsBidi with value 1000 needs 1 (type) + 2 (varint) = 3 bytes — exact fit
	if !pb.WriteMaxStreamsBidi(1000) {
		t.Fatal("WriteMaxStreamsBidi should succeed with exact fit")
	}
	// Now no space left
	if pb.WriteMaxStreamsBidi(1) {
		t.Fatal("WriteMaxStreamsBidi should fail when full")
	}
}

// PathManager.Active returns nil when activeID doesn't match.
func TestPathManagerActiveNil(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	// Default: path 0 is active and validated. Add path 1 and validate it.
	p1 := pm.Add(1, zqic.NewNewReno())
	p1.State = zqic.PathValidated
	if !pm.SwitchActive(1) {
		t.Fatal("SwitchActive(1) failed")
	}
	// Remove path 0 (no longer active)
	if !pm.Remove(0) {
		t.Fatal("Remove(0) failed")
	}
	// Active should be path 1
	active := pm.Active()
	if active == nil || active.PathID != 1 {
		t.Fatalf("expected active path 1, got %v", active)
	}
	// Get for non-existent path
	if pm.Get(999) != nil {
		t.Fatal("Get(999) should return nil")
	}
	// SwitchActive to non-existent path should fail
	if pm.SwitchActive(999) {
		t.Fatal("SwitchActive(999) should fail")
	}
}

// QpackDecoder: decode post-base indexed field (unsupported, returns error).
func TestQpackDecodePostBaseIndexed(t *testing.T) {
	dec := zqic.NewQpackDecoder(4096)
	// 2-byte prefix (reqInsertCnt=0, deltaBase=0) then a post-base indexed byte.
	// Byte 0x10: bits = 00010000 → not 0x80, not 0x40, not 0x20 → post-base indexed → ErrFrameType
	input := []byte{0x00, 0x00, 0x10}
	_, err := dec.DecodeFieldSection(input, func(e zqic.QpackEntry) {})
	if err == nil {
		t.Fatal("expected error for post-base indexed field")
	}
}

// QpackEncoder encodeIndexed with zero-length buffer.
func TestQpackEncodeEmptyBuffer(t *testing.T) {
	enc := zqic.NewQpackEncoder(4096)
	// Encode into a very small buffer — should produce truncated output
	var buf [2]byte
	n := enc.EncodeFieldSection(buf[:], []zqic.QpackEntry{
		{Name: ":method", Value: "GET"},
		{Name: ":path", Value: "/"},
		{Name: ":scheme", Value: "https"},
	})
	// With only 2 bytes, we can fit at most one indexed entry
	if n > 2 {
		t.Fatalf("encoded %d bytes into 2-byte buffer", n)
	}
}

func TestBBRProbeRTTBackToStartupCwndRestore(t *testing.T) {
	b := zqic.NewBBR()
	start := time.Unix(1, 0)
	b.OnPacketSent(1200, start)
	b.OnPacketAcked(1200, start, start.Add(20*time.Millisecond))
	saved := b.CongestionWindow()

	drained := start.Add(11 * time.Second)
	sent := drained.Add(-10 * time.Millisecond)
	b.OnPacketSent(1200, sent)
	b.OnPacketAcked(1200, sent, drained)
	if b.InSlowStart() || b.CongestionWindow() != 4*zqic.MaxDatagramSize || b.RTprop() != 10*time.Millisecond {
		t.Fatalf("expired minimum with a smaller sample: mode %d, window %d, RTT %v", b.Mode(), b.CongestionWindow(), b.RTprop())
	}
	done := drained.Add(200 * time.Millisecond)
	b.OnPacketSent(1200, drained)
	b.OnPacketAcked(1200, drained, done)
	if !b.InSlowStart() || b.CongestionWindow() < saved {
		t.Fatalf("at probe exit: mode %d, window %d, saved %d", b.Mode(), b.CongestionWindow(), saved)
	}

	// The minimum-RTT window starts again on completion of the probe.
	next := done.Add(10*time.Second - time.Nanosecond)
	b.OnPacketSent(1200, next.Add(-20*time.Millisecond))
	b.OnPacketAcked(1200, next.Add(-20*time.Millisecond), next)
	if b.Mode() == 3 {
		t.Fatal("probe reentered before the new minimum-RTT window expired")
	}
}

// encodeStringWithPrefix when buffer too small for string data.
func TestQpackEncodeStringTruncated(t *testing.T) {
	enc := zqic.NewQpackEncoder(4096)
	// Encode a long value into a small buffer
	var buf [4]byte
	n := enc.EncodeFieldSection(buf[:], []zqic.QpackEntry{
		{Name: "x-long-header", Value: "this-is-a-very-long-value-that-wont-fit"},
	})
	// Should either fit partially or not at all
	if n > 4 {
		t.Fatalf("encoded %d bytes into 4-byte buffer", n)
	}
}
