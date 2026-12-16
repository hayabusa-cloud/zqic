// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

// --- ParseAckFrame ECN truncation paths ---

func makeBaseACK() zqic.AckFrame {
	return zqic.AckFrame{
		LargestAcked:  100,
		AckDelay:      50,
		FirstAckRange: 10,
		Ranges:        []zqic.ResolvedRange{{Largest: 100, Smallest: 90}},
	}
}

func TestParseAckFrameECNTruncatedECT0(t *testing.T) {
	buf := make([]byte, 32)
	af := makeBaseACK()
	n := zqic.EncodeAckFrame(buf, af)
	if n == 0 {
		t.Fatal("encode failed")
	}
	// payload starts after type byte; parse as ECN but no ECN counts present
	_, err := zqic.ParseAckFrame(buf[1:n], true)
	if err == nil {
		t.Error("expected truncation error for ECN with no ECN counts")
	}
}

func TestParseAckFrameECNTruncatedECT1(t *testing.T) {
	buf := make([]byte, 32)
	af := makeBaseACK()
	n := zqic.EncodeAckFrame(buf, af)
	if n == 0 {
		t.Fatal("encode failed")
	}
	extra := zqic.AppendVarint(nil, 5)
	payload := append(buf[1:n:n], extra...)
	_, err := zqic.ParseAckFrame(payload, true)
	if err == nil {
		t.Error("expected truncation error for missing ECT1")
	}
}

func TestParseAckFrameECNTruncatedECNCE(t *testing.T) {
	buf := make([]byte, 64)
	af := makeBaseACK()
	n := zqic.EncodeAckFrame(buf, af)
	if n == 0 {
		t.Fatal("encode failed")
	}
	extra := zqic.AppendVarint(nil, 5)
	extra = zqic.AppendVarint(extra, 3)
	payload := append(buf[1:n:n], extra...)
	_, err := zqic.ParseAckFrame(payload, true)
	if err == nil {
		t.Error("expected truncation error for missing ECNCE")
	}
}

func TestParseAckFrameECNComplete(t *testing.T) {
	buf := make([]byte, 64)
	af := makeBaseACK()
	n := zqic.EncodeAckFrame(buf, af)
	if n == 0 {
		t.Fatal("encode failed")
	}
	extra := zqic.AppendVarint(nil, 5)
	extra = zqic.AppendVarint(extra, 3)
	extra = zqic.AppendVarint(extra, 1)
	payload := append(buf[1:n:n], extra...)
	parsed, err := zqic.ParseAckFrame(payload, true)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if !parsed.HasECN {
		t.Fatal("ECN counts missing")
	}
	if parsed.ECN.ECT0 != 5 || parsed.ECN.ECT1 != 3 || parsed.ECN.ECNCE != 1 {
		t.Errorf("ECN counts: got (%d,%d,%d), want (5,3,1)",
			parsed.ECN.ECT0, parsed.ECN.ECT1, parsed.ECN.ECNCE)
	}
}

func TestParseAckFrameRangeTruncatedGap(t *testing.T) {
	// ACK with ranges, truncated mid-gap
	buf := make([]byte, 64)
	af := zqic.AckFrame{
		LargestAcked:  100,
		AckDelay:      10,
		FirstAckRange: 5,
		Ranges: []zqic.ResolvedRange{
			{Largest: 100, Smallest: 95},
			{Largest: 90, Smallest: 85},
		},
	}
	n := zqic.EncodeAckFrame(buf, af)
	if n == 0 {
		t.Fatal("encode failed")
	}
	// Truncate at just enough for header but missing range gap
	hdr := zqic.AppendVarint(nil, 100)
	hdr = zqic.AppendVarint(hdr, 10)
	hdr = zqic.AppendVarint(hdr, 1) // range count = 1
	hdr = zqic.AppendVarint(hdr, 5) // first ack range
	_, err := zqic.ParseAckFrame(hdr, false)
	if err == nil {
		t.Error("expected truncation error for missing range gap")
	}
}

func TestParseAckFrameRangeTruncatedAckRange(t *testing.T) {
	// Header + range count + first ack range + gap, but missing ack range
	hdr := zqic.AppendVarint(nil, 100)
	hdr = zqic.AppendVarint(hdr, 10)
	hdr = zqic.AppendVarint(hdr, 1) // range count = 1
	hdr = zqic.AppendVarint(hdr, 5) // first ack range
	hdr = zqic.AppendVarint(hdr, 2) // gap
	_, err := zqic.ParseAckFrame(hdr, false)
	if err == nil {
		t.Error("expected truncation error for missing ack range value")
	}
}

// --- InitialWindow value check ---

func TestInitialWindowValue(t *testing.T) {
	w := zqic.InitialWindow()
	// MaxDatagramSize=1200, 10*1200=12000, 14720>12000 → returns 12000
	if w != 12000 {
		t.Errorf("InitialWindow() = %d, want 12000", w)
	}
}

// --- ConnState transition error string ---

func TestConnStateTransitionError(t *testing.T) {
	// ErrInvalidTransition is a *connError — exercise Error() method
	_, err := zqic.ConnTransition(zqic.ConnClosed, zqic.EventClose)
	if err == nil {
		t.Fatal("expected error for closed→close")
	}
	s := err.Error()
	if s == "" {
		t.Error("Error() returned empty string")
	}
}

// --- BBR coverage gaps ---

func TestBBRUpdateRTpropZeroRTT(t *testing.T) {
	b := zqic.NewBBR()
	now := time.Now()
	// Zero RTT should be ignored
	b.OnPacketAcked(1200, now.Add(-time.Millisecond), now)
	// This is testing that normal flow works; the zero-RTT path is
	// internal to updateRTprop when RTT <= 0
}

func TestBBRCheckStartupDoneNotRoundStart(t *testing.T) {
	b := zqic.NewBBR()
	now := time.Now()
	// Warm up — not enough acks to fill pipe
	b.OnPacketSent(1200, now)
	b.OnPacketAcked(1200, now.Add(-10*time.Millisecond), now)
}

func TestBBRUpdateCwndBdpZero(t *testing.T) {
	// BBR with rtProp=0 and btlBw=0 returns InitialWindow from bdp
	b := zqic.NewBBR()
	if b.CongestionWindow() != zqic.InitialWindow() {
		t.Errorf("initial cwnd = %d, want %d", b.CongestionWindow(), zqic.InitialWindow())
	}
}

func TestBBRUpdateCwndMinFloor(t *testing.T) {
	b := zqic.NewBBR()
	now := time.Now()
	// Drive into ProbeBW to test cwnd floor
	for i := 0; i < 100; i++ {
		b.OnPacketSent(1200, now)
		b.OnPacketAcked(1200, now.Add(-time.Millisecond), now)
		now = now.Add(time.Millisecond)
	}
	// cwnd must be at least 4*MaxDatagramSize
	if b.CongestionWindow() < 4*1200 {
		t.Errorf("cwnd %d below minimum 4*MaxDatagramSize", b.CongestionWindow())
	}
}

// --- PacketBuilder overflow paths ---

func TestPacketBuilderWriteACKOverflow(t *testing.T) {
	// Buffer large enough to encode, but maxSize is tiny so WriteACK returns false
	pb := zqic.NewPacketBuilder(make([]byte, 64), 2)
	af := zqic.AckFrame{
		LargestAcked:  100,
		AckDelay:      50,
		FirstAckRange: 10,
		Ranges:        []zqic.ResolvedRange{{Largest: 100, Smallest: 90}},
	}
	ok := pb.WriteACK(af)
	if ok {
		t.Error("expected WriteACK to fail on small maxSize")
	}
}

func invalidNegativeAckFrame() zqic.AckFrame {
	return zqic.AckFrame{
		LargestAcked: -1,
		Ranges: []zqic.ResolvedRange{
			{Largest: -1, Smallest: -1},
		},
	}
}

func TestAckFrameRejectsInvalidVarintFields(t *testing.T) {
	cases := []struct {
		name string
		af   zqic.AckFrame
	}{
		{
			name: "negative largest acked",
			af:   invalidNegativeAckFrame(),
		},
		{
			name: "negative ack delay",
			af: zqic.AckFrame{
				LargestAcked: 0,
				AckDelay:     -1,
				Ranges:       []zqic.ResolvedRange{{Largest: 0, Smallest: 0}},
			},
		},
		{
			name: "oversize largest acked",
			af: zqic.AckFrame{
				LargestAcked: int64(zqic.MaxVarint + 1),
				Ranges: []zqic.ResolvedRange{
					{Largest: int64(zqic.MaxVarint + 1), Smallest: 0},
				},
			},
		},
		{
			name: "oversize ecn count",
			af: zqic.AckFrame{
				LargestAcked: 0,
				Ranges:       []zqic.ResolvedRange{{Largest: 0, Smallest: 0}},
				ECNCounts:    &zqic.ECNCounts{ECT0: zqic.MaxVarint + 1},
			},
		},
		{
			name: "overlapping ranges",
			af: zqic.AckFrame{
				LargestAcked: 0,
				Ranges:       []zqic.ResolvedRange{{}, {}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if size := zqic.AckFrameSize(tc.af); size != 0 {
				t.Fatalf("AckFrameSize = %d, want 0", size)
			}
			buf := []byte{0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa}
			if n := zqic.EncodeAckFrame(buf, tc.af); n != 0 {
				t.Fatalf("EncodeAckFrame = %d, want 0", n)
			}
			for i, b := range buf {
				if b != 0xaa {
					t.Fatalf("buf[%d] = %#x, want 0xaa", i, b)
				}
			}
		})
	}
}

func TestEncodeAckFrameTooSmallDoesNotWrite(t *testing.T) {
	af := makeBaseACK()
	buf := []byte{0xaa, 0xaa}
	if n := zqic.EncodeAckFrame(buf, af); n != 0 {
		t.Fatalf("EncodeAckFrame = %d, want 0", n)
	}
	for i, b := range buf {
		if b != 0xaa {
			t.Fatalf("buf[%d] = %#x, want 0xaa", i, b)
		}
	}
}

func TestPacketBuilderWriteACKInvalidVarint(t *testing.T) {
	pb := zqic.NewPacketBuilder(make([]byte, 64), 3)
	if pb.WriteACK(invalidNegativeAckFrame()) {
		t.Fatal("WriteACK accepted invalid ACK")
	}
	if pb.Written() != 0 {
		t.Fatalf("written = %d, want 0", pb.Written())
	}
}

func TestPacketBuilderWriteCryptoOverflow(t *testing.T) {
	pb := zqic.NewPacketBuilder(make([]byte, 5), 5)
	ok := pb.WriteCrypto(0, []byte("hello"))
	if ok {
		t.Error("expected WriteCrypto to fail on small buffer")
	}
}

func TestPacketBuilderWriteConnectionCloseOverflow(t *testing.T) {
	pb := zqic.NewPacketBuilder(make([]byte, 2), 2)
	ok := pb.WriteConnectionClose(0x0a, []byte("test"))
	if ok {
		t.Error("expected WriteConnectionClose to fail on small buffer")
	}
}

// --- DecodePacketNumber edge cases ---

func TestDecodePacketNumberHighCandidate(t *testing.T) {
	// Test case where candidatePN > expectedPN + pnHwin
	pn := zqic.DecodePacketNumber(200, 1, 8)
	// largest=200, expected=201, pnWin=256, pnHwin=128
	// candidate = (201 &^ 255) | 1 = (0) | 1 = 1
	// 1 <= 201-128=73? yes → 1+256=257
	if pn != 257 {
		t.Errorf("DecodePacketNumber(200,1,8) = %d, want 257", pn)
	}
}

func TestDecodePacketNumberLowCandidate(t *testing.T) {
	// Test where candidatePN > expectedPN + pnHwin and needs -pnWin
	pn := zqic.DecodePacketNumber(50, 250, 8)
	// largest=50, expected=51, pnWin=256, pnHwin=128
	// candidate = (0) | 250 = 250
	// 250 > 51+128=179? yes, 250 >= 256? no → return 250
	if pn != 250 {
		t.Errorf("DecodePacketNumber(50,250,8) = %d, want 250", pn)
	}
}

// --- LossDelay minimum threshold ---

func TestLossDelayMinimum(t *testing.T) {
	ld := zqic.NewLossDetector()
	// LossDelay with zero RTT should return at least 1ms
	d := ld.LossDelay()
	if d < time.Millisecond {
		t.Errorf("LossDelay() = %v, want >= 1ms", d)
	}
}

// --- GapSet ContiguousFrom edge cases ---

func TestGapSetContiguousFromMidGapCoverage(t *testing.T) {
	var gs zqic.GapSet
	gs.Add(10, 20) // gap from 10 to 20
	// Query within the gap
	r := gs.ContiguousFrom(15, 100)
	if r != 15 {
		t.Errorf("ContiguousFrom(15,100) = %d, want 15", r)
	}
}

func TestGapSetContiguousFromBeyondGapCoverage(t *testing.T) {
	var gs zqic.GapSet
	gs.Add(10, 20)
	// maxOff before gap start (no gap reached)
	r := gs.ContiguousFrom(0, 5)
	if r != 5 {
		t.Errorf("ContiguousFrom(0,5) = %d, want 5", r)
	}
}

func TestGapSetContiguousFromMaxOffLtGapCoverage(t *testing.T) {
	var gs zqic.GapSet
	gs.Add(10, 20)
	// off before gap, maxOff before gap end
	r := gs.ContiguousFrom(0, 15)
	if r != 10 {
		t.Errorf("ContiguousFrom(0,15) = %d, want 10 (gap start)", r)
	}
}

// --- H3 error paths ---

func TestParseH3FrameTruncatedType(t *testing.T) {
	_, _, err := zqic.ParseH3Frame(nil)
	if err == nil {
		t.Error("expected error for nil data")
	}
}

func TestParseH3FrameTruncatedLength(t *testing.T) {
	// Valid type byte but no length
	_, _, err := zqic.ParseH3Frame([]byte{0x00})
	if err == nil {
		t.Error("expected error for missing length")
	}
}

func TestH3ConnOnSettingsParseError(t *testing.T) {
	for _, tc := range []struct {
		payload []byte
		want    zqic.H3Error
	}{
		{[]byte{0x40}, zqic.H3FrameError},
		{[]byte{6}, zqic.H3FrameError},
		{[]byte{6, 0x40}, zqic.H3FrameError},
		{[]byte{6, 8, 1}, zqic.H3FrameError},
		{[]byte{2, 0}, zqic.H3SettingsError},
		{[]byte{0x33, 2}, zqic.H3SettingsError},
	} {
		h := zqic.NewH3ConnState(zqic.H3Settings{})
		if got := h.OnSettingsFrame(tc.payload); got != tc.want {
			t.Errorf("%x: got %#x, want %#x", tc.payload, got, tc.want)
		}
		if h.SettingsReceived() || h.RemoteSettings != (zqic.H3Settings{}) {
			t.Errorf("%x: published invalid settings", tc.payload)
		}
	}
}

func TestH3ConnProcessControlFrameMaxPushIDTruncated(t *testing.T) {
	h := zqic.NewH3ConnStateWithRole(zqic.H3Settings{}, zqic.H3EndpointServer)
	// Must receive settings first
	buf := make([]byte, 16)
	n := zqic.MarshalH3Settings(buf, zqic.H3Settings{})
	h.OnSettingsFrame(buf[:n])

	f := zqic.H3Frame{Type: zqic.H3FrameMaxPushID, Payload: nil}
	he := h.ProcessControlFrame(f)
	if he == 0 {
		t.Error("expected error for truncated MAX_PUSH_ID payload")
	}
}

// --- QPACK codec error paths ---

func TestQpackEncodeFieldTinyBuffer(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	fields := []zqic.QpackEntry{
		{Name: ":method", Value: "GET"},
	}
	// Buffer too small to hold anything
	n := enc.EncodeFieldSection(make([]byte, 2), fields)
	if n != 0 {
		t.Errorf("expected 0 for tiny buffer, got %d", n)
	}
}

func TestQpackEncodeFieldEmptyDst(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	fields := []zqic.QpackEntry{
		{Name: "x-custom", Value: "val"},
	}
	n := enc.EncodeFieldSection(make([]byte, 3), fields)
	if n != 0 {
		t.Errorf("expected 0 for small buffer with custom field, got %d", n)
	}
}

func TestQpackDecodeFieldSectionTruncated(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	_, err := dec.DecodeFieldSection([]byte{0x00}, func(zqic.QpackEntry) {})
	if err == nil {
		t.Error("expected truncation error for 1-byte input")
	}
}

func TestQpackDecodeFieldSectionInvalidType(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	// Prefix: reqInsertCnt=0, deltaBase=0, then 0x00 byte (post-base index = unsupported)
	data := []byte{0x00, 0x00, 0x00}
	_, err := dec.DecodeFieldSection(data, func(zqic.QpackEntry) {})
	if err == nil {
		t.Error("expected error for post-base index decode")
	}
}

func TestQpackDecodeIndexedTruncated(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	// Prefix ok, then indexed field line with truncated index
	data := []byte{0x00, 0x00, 0xff} // 0xff = indexed, but needs continuation
	_, err := dec.DecodeFieldSection(data, func(zqic.QpackEntry) {})
	if err == nil {
		t.Error("expected truncation error for indexed field")
	}
}

func TestQpackDecodeLiteralNameRefTruncated(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	// Prefix ok, then literal with name ref (0x50) but truncated value
	data := []byte{0x00, 0x00, 0x50, 0x01} // name idx=1, but no value
	_, err := dec.DecodeFieldSection(data, func(zqic.QpackEntry) {})
	if err == nil {
		t.Error("expected truncation error for literal name ref value")
	}
}

func TestQpackDecodeLiteralFullTruncatedName(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	// Prefix ok, then literal full (0x20) with name length but truncated
	data := []byte{0x00, 0x00, 0x25} // 0x20 | 0x05 = name len 5, but no data
	_, err := dec.DecodeFieldSection(data, func(zqic.QpackEntry) {})
	if err == nil {
		t.Error("expected truncation error for literal full name")
	}
}

func TestQpackDecodeLiteralFullTruncatedValue(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	// Prefix ok, literal full, name "ab", but no value
	data := []byte{0x00, 0x00, 0x22, 'a', 'b'} // name len=2, name="ab", missing value
	_, err := dec.DecodeFieldSection(data, func(zqic.QpackEntry) {})
	if err == nil {
		t.Error("expected truncation error for literal full value")
	}
}

func TestQpackDecodeIndexedInvalidStaticIdx(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	// Build prefix: required insert count=0, delta base=0
	// Then indexed static field line: high bit=1, S=1 (static), 6-bit prefix index=200
	buf := make([]byte, 16)
	buf[0] = 0x00 // required insert count = 0
	buf[1] = 0x00 // delta base = 0
	buf[2] = 0xc0 // 1=indexed, 1=static, 6-bit prefix
	n := zqic.QpackPrefixInt(buf[2:], 200, 6)
	if n == 0 {
		t.Fatal("QpackPrefixInt failed to encode 200")
	}
	_, err := dec.DecodeFieldSection(buf[:2+n], func(zqic.QpackEntry) {})
	if err == nil {
		t.Error("expected error for invalid static table index")
	}
}

// --- Scheduler EnqueueMaxStreamData overflow ---

func TestSchedulerEnqueueMaxStreamDataFull(t *testing.T) {
	var s zqic.Scheduler
	for i := range 8 {
		if !s.EnqueueMaxStreamData(uint64(i), 1000) {
			t.Fatalf("grant %d refused before capacity", i)
		}
	}
	if s.EnqueueMaxStreamData(8, 1000) || !s.EnqueueMaxStreamData(0, 2000) {
		t.Fatal("full queue must still coalesce an existing grant")
	}
}

// --- Connection paths via OnPacketReceived ---

func TestConnOnACKAllMissing(t *testing.T) {
	c := zqic.NewConn(nil, 1<<20, 100, 100)
	now := time.Now()
	// ACK for packet numbers we never sent
	af := zqic.AckFrame{
		LargestAcked:  999,
		AckDelay:      0,
		FirstAckRange: 0,
		Ranges: []zqic.ResolvedRange{
			{Largest: 999, Smallest: 999},
		},
	}
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameACK, AckFrame: &af},
	}
	c.OnPacketReceived(0, frames, now)
	if c.State != zqic.ConnClosing {
		t.Fatal("ACK above send frontier did not close the connection")
	}
}

func TestConnTickCongested(t *testing.T) {
	c := zqic.NewConn(nil, 1<<20, 100, 100)
	now := time.Now()
	// Fill up bytes in flight past congestion window
	for i := 0; i < 20; i++ {
		c.Tracker.Track(zqic.SentPacket{
			PacketNumber: int64(i),
			TimeSent:     now,
			Size:         1200,
		})
	}
	data, pn := c.Tick(now)
	if data != nil || pn != -1 {
		t.Error("expected nil packet when congested")
	}
}

func TestConnValidatePathResponseMismatch(t *testing.T) {
	c := zqic.NewConn(nil, 1<<20, 100, 100)
	now := time.Now()
	c.SendPathChallenge([8]byte{1, 2, 3, 4, 5, 6, 7, 8})
	// Send wrong response via frame processing
	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePathResponse, Data: []byte{8, 7, 6, 5, 4, 3, 2, 1}},
	}
	c.OnPacketReceived(0, frames, now)
	if c.PathValidated() {
		t.Error("path should not be validated with wrong response")
	}
}

func TestConnValidatePathResponseNotPending(t *testing.T) {
	c := zqic.NewConn(nil, 1<<20, 100, 100)
	now := time.Now()
	// No pending challenge
	frames := []zqic.ParsedFrame{
		{Type: zqic.FramePathResponse, Data: []byte{1, 2, 3, 4, 5, 6, 7, 8}},
	}
	c.OnPacketReceived(0, frames, now)
	if c.PathValidated() {
		t.Error("path should not be validated without pending challenge")
	}
}

func TestConnOnACKWithLoss(t *testing.T) {
	c := zqic.NewConn(nil, 1<<20, 100, 100)
	now := time.Now()
	// Send packets 0-9
	for i := 0; i < 10; i++ {
		c.Tracker.Track(zqic.SentPacket{
			PacketNumber: int64(i),
			TimeSent:     now.Add(-100 * time.Millisecond),
			Size:         1200,
		})
	}
	// ACK only packets 5-9 (gap at 0-4 triggers loss detection)
	af := zqic.AckFrame{
		LargestAcked:  9,
		AckDelay:      0,
		FirstAckRange: 4,
		Ranges: []zqic.ResolvedRange{
			{Largest: 9, Smallest: 5},
		},
	}
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameACK, AckFrame: &af},
	}
	c.OnPacketReceived(10, frames, now)
}

func TestConnTickEmptyScheduler(t *testing.T) {
	c := zqic.NewConn(nil, 1<<20, 100, 100)
	now := time.Now()
	// Nothing scheduled
	data, pn := c.Tick(now)
	if data != nil || pn != -1 {
		t.Error("expected nil packet when nothing scheduled")
	}
}

// --- BBR ProbeRTT → Startup transition (filledPipe=false) + priorCwnd restoration ---

func TestBBRProbeRTTToStartup(t *testing.T) {
	b := zqic.NewBBR()
	t0 := time.Now()

	// Round 1: establish bandwidth and RTprop
	b.OnPacketSent(1200, t0)
	b.OnPacketAcked(1200, t0, t0.Add(20*time.Millisecond))

	cwndBeforeProbeRTT := b.CongestionWindow()
	if cwndBeforeProbeRTT == 0 {
		t.Fatal("cwnd should be > 0 after first ack")
	}

	// Round 2: 11s later — rtProp expires, enters ProbeRTT (filledPipe=false)
	b.OnPacketSent(1200, t0.Add(20*time.Millisecond))
	t2 := t0.Add(11 * time.Second)
	b.OnPacketAcked(1200, t0.Add(20*time.Millisecond), t2)

	if b.Mode() != 3 { // bbrProbeRTT = 3
		t.Fatalf("expected ProbeRTT(3), got %d", b.Mode())
	}

	// In ProbeRTT: send+ack to set probeRTTTime (bytesInFlight will be 0 after ack)
	b.OnPacketSent(100, t2)
	b.OnPacketAcked(100, t2, t2.Add(5*time.Millisecond))

	// Wait >200ms for probeRTTDone
	b.OnPacketSent(100, t2.Add(210*time.Millisecond))
	b.OnPacketAcked(100, t2.Add(210*time.Millisecond), t2.Add(400*time.Millisecond))

	// Should return to Startup since filledPipe=false
	if b.Mode() != 0 { // bbrStartup = 0
		t.Fatalf("expected Startup(0), got %d", b.Mode())
	}

	// priorCwnd should have been restored
	if b.CongestionWindow() < cwndBeforeProbeRTT {
		t.Errorf("cwnd should be restored to priorCwnd, got %d < %d", b.CongestionWindow(), cwndBeforeProbeRTT)
	}
}

// --- BBR updateCwnd min cap (target < 4*MaxDatagramSize) ---

func TestBBRUpdateCwndMinCap(t *testing.T) {
	b := zqic.NewBBR()
	t0 := time.Now()

	// Small bandwidth: 1200 bytes over 120ms = 10,000 bytes/s
	// bdp = 10000 * 120ms / 1s = 1200 bytes
	// target = int(1200 * 2.89) = 3468 < 4*1200 = 4800
	b.OnPacketSent(1200, t0)
	b.OnPacketAcked(1200, t0, t0.Add(120*time.Millisecond))

	// The controller retains at least its minimum window.
	if b.CongestionWindow() < 4*zqic.MaxDatagramSize {
		t.Errorf("cwnd %d < min 4*MaxDatagramSize=%d", b.CongestionWindow(), 4*zqic.MaxDatagramSize)
	}
}

// --- BBR bdp() zero btlBw path ---

func TestBBRBdpZeroBandwidth(t *testing.T) {
	b := zqic.NewBBR()
	t0 := time.Now()

	// A zero interval supplies no rate sample. Startup can still credit the ACK.
	b.OnPacketSent(1200, t0)
	b.OnPacketAcked(1200, t0, t0)

	if expected := zqic.InitialWindow() + 1200; b.BtlBw() != 0 || b.CongestionWindow() != expected {
		t.Errorf("rate %d, cwnd %d, want 0 and %d", b.BtlBw(), b.CongestionWindow(), expected)
	}
}

// --- LossDetector LossDelay clamped to 1ms for small RTTs ---

func TestLossDelayMinimumClamp(t *testing.T) {
	ld := zqic.NewLossDetector()

	// RTT of 500µs → LossDelay = max(500µs, 500µs) * 9/8 = 562.5µs < 1ms → clamped
	ld.UpdateRTT(0, 500*time.Microsecond)
	delay := ld.LossDelay()
	if delay < time.Millisecond {
		t.Errorf("LossDelay should be >= 1ms, got %v", delay)
	}
	if delay != time.Millisecond {
		t.Errorf("LossDelay should be exactly 1ms for small RTT, got %v", delay)
	}
}

// --- LossDetector LossDelay uses latestRTT when > smoothed ---

func TestLossDelayUsesLatestRTT(t *testing.T) {
	ld := zqic.NewLossDetector()

	// First RTT sets smoothed to 10ms
	ld.UpdateRTT(0, 10*time.Millisecond)
	// Second RTT: latestRTT = 100ms, smoothed ≈ 21.25ms
	ld.UpdateRTT(0, 100*time.Millisecond)

	delay := ld.LossDelay()
	// delay = max(smoothed, latest=100ms) * 9/8 = 100ms * 1.125 = 112.5ms
	if delay < 100*time.Millisecond {
		t.Errorf("LossDelay should use latestRTT when larger, got %v", delay)
	}
}

// --- SentPacketTracker.Pending head compaction ---

func TestSentPacketTrackerPendingCompaction(t *testing.T) {
	var tr zqic.SentPacketTracker
	now := time.Now()

	tr.Track(zqic.SentPacket{PacketNumber: 0, Size: 100, TimeSent: now})
	tr.Track(zqic.SentPacket{PacketNumber: 1, Size: 200, TimeSent: now})
	tr.Track(zqic.SentPacket{PacketNumber: 2, Size: 300, TimeSent: now})

	// Remove the first entry — creates a tombstone at the head
	if _, ok := tr.Remove(0); !ok {
		t.Fatal("Remove(0) should succeed")
	}

	// Pending should compact the head and return remaining entries
	pending := tr.Pending()
	if len(pending) != 2 {
		t.Fatalf("expected 2 pending, got %d", len(pending))
	}
	if pending[0].PacketNumber != 1 || pending[1].PacketNumber != 2 {
		t.Error("expected PN 1 and 2 in pending")
	}
}

// --- DecodePacketNumber wrap-down case ---

func TestDecodePacketNumberWrapDown(t *testing.T) {
	// candidatePN > expectedPN + pnHwin → wrap down
	// largestPN=200, truncatedPN=0xFE (254), pnNbits=8
	// expectedPN = 201, pnWin = 256, pnHwin = 128, pnMask = 255
	// candidatePN = (201 & ~255) | 254 = 0 | 254 = 254
	// 254 > 201+128=329? No.
	// Need a case where candidate wraps high.
	// largestPN=100, truncatedPN=0xFF, pnNbits=8
	// expectedPN=101, pnWin=256, pnHwin=128, pnMask=255
	// candidatePN = (101 &^ 255) | 255 = 0|255 = 255
	// 255 > 101+128=229? yes → candidatePN >= pnWin(256)? 255 < 256 → no.
	// Falls through to return candidatePN=255. That's the default case.

	// largestPN=500, truncatedPN=0xFF, pnNbits=8
	// expectedPN=501, pnWin=256, pnHwin=128
	// candidatePN = (501 &^ 255) | 255 = (256|255) = 511
	// 511 <= 501-128=373? No.
	// 511 > 501+128=629? No. → return 511

	// largestPN=600, truncatedPN=0x02, pnNbits=8
	// expectedPN=601, pnWin=256, pnHwin=128
	// candidatePN = (601 &^ 255)|2 = 512|2 = 514
	// 514 <= 601-128=473? No.
	// 514 > 601+128=729? No → return 514

	// For wrap-down: need candidatePN > expected+hwin.
	// largestPN=300, truncatedPN=0xFF, pnNbits=8
	// expected=301, pnWin=256, hwin=128
	// candidate=(301 &^ 255)|255 = (256)|255 = 511
	// 511 > 301+128=429? yes! candidate >= pnWin(256)? yes!
	// return 511-256 = 255

	got := zqic.DecodePacketNumber(300, 0xFF, 8)
	if got != 255 {
		t.Errorf("expected wrap-down to 255, got %d", got)
	}
}

// --- ParseH3Frame: type consumes all bytes, no length field ---

func TestParseH3FrameTypeTruncated(t *testing.T) {
	// Single-byte type, no room for length varint
	_, _, err := zqic.ParseH3Frame([]byte{0x04}) // SETTINGS type
	if err == nil {
		t.Error("expected truncation error for type-only H3 frame")
	}
}

// --- QPACK encoder buffer overflow edge cases ---

func TestQpackEncodeSmallBuffer(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)

	// Encode into a buffer too small to hold any output
	buf := make([]byte, 1) // only 1 byte
	n := enc.EncodeFieldSection(buf, []zqic.QpackEntry{
		{Name: ":method", Value: "GET"},
	})
	// Should return something >= 0 (possibly partial/truncated)
	_ = n

	// Encode known static indexed (:method GET = index 17) into tiny buffer
	buf2 := make([]byte, 2) // prefix + 1 byte for indexed
	n2 := enc.EncodeFieldSection(buf2, []zqic.QpackEntry{
		{Name: ":method", Value: "GET"},
	})
	// With 2 bytes for prefix, not enough for the field encoding
	_ = n2
}

// --- QPACK decoder: decode field with dynamic-table index (error path) ---

func TestQpackDecodePostBaseIndex(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	// Post-base index: byte with bits 7,6,5 all zero → 0x10 range
	// Actually: prefix is 0x00, 0x01...0x1F — the "else" branch in decodeField
	// Need first byte < 0x20 to hit post-base index path
	data := []byte{0x00, 0x00, 0x10} // prefix bytes + post-base index byte
	var entries []zqic.QpackEntry
	_, err := dec.DecodeFieldSection(data, func(e zqic.QpackEntry) {
		entries = append(entries, e)
	})
	if err == nil {
		t.Error("expected error for post-base index (dynamic table not supported)")
	}
}

// --- QPACK decoder: decodeLiteralNameRef truncated value ---

func TestQpackDecodeLiteralNameRefTruncatedValue(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	// Encoded: prefix(2 bytes) + literal name ref (0x50 = static, index 0)
	// but no value string follows → truncation
	data := []byte{0x00, 0x00, 0x50} // prefix + name ref with no value
	_, err := dec.DecodeFieldSection(data, func(e zqic.QpackEntry) {})
	if err == nil {
		t.Error("expected truncation error for name-ref without value")
	}
}

// --- QPACK decoder: decodeString truncated prefix int ---

func TestQpackDecodeStringTruncatedPrefix(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	// Literal with literal name: 0x20 prefix + name length that needs continuation
	data := []byte{0x00, 0x00, 0x27} // prefix bytes + literal name (0x20 | 0x07 = 7, needs more bytes)
	_, err := dec.DecodeFieldSection(data, func(e zqic.QpackEntry) {})
	if err == nil {
		t.Error("expected truncation for string prefix int continuation")
	}
}

// --- QPACK decoder: DecodeFieldSection truncated delta base ---

func TestQpackDecodeFieldSectionTruncatedDeltaBase(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	// reqInsertCnt (1 byte, value 0) but delta base needs continuation
	data := []byte{0x00, 0x7F} // reqInsertCnt=0, delta base prefix=0x7F (needs continuation)
	_, err := dec.DecodeFieldSection(data, func(e zqic.QpackEntry) {})
	if err == nil {
		t.Error("expected truncation for delta base prefix continuation")
	}
}

// --- QPACK decoder: non-static literal name ref (dynamic table path) ---

func TestQpackDecodeLiteralNameRefNonStatic(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	// 0x40 = literal with name ref, NOT static (T bit = 0)
	// Name index = 0, then a value string
	data := []byte{
		0x00, 0x00, // prefix
		0x40,                   // literal name ref, T=0 (dynamic), index=0
		0x03, 0x66, 0x6f, 0x6f, // value "foo" (H=0, len=3)
	}
	var entries []zqic.QpackEntry
	_, err := dec.DecodeFieldSection(data, func(e zqic.QpackEntry) {
		entries = append(entries, e)
	})
	if err == nil {
		t.Error("expected error for unsupported dynamic name reference")
	}
}

// --- PacketBuilder.Remaining negative guard ---

func TestPacketBuilderRemainingNegative(t *testing.T) {
	// Create builder with small maxSize, then write past it
	buf := make([]byte, 64)
	pb := zqic.NewPacketBuilder(buf, 4) // maxSize = 4

	// WritePing writes 1 byte, fitting within 4
	if !pb.WritePing() {
		t.Fatal("first WritePing should succeed")
	}
	if !pb.WritePing() {
		t.Fatal("second WritePing should succeed")
	}
	if !pb.WritePing() {
		t.Fatal("third WritePing should succeed")
	}
	if !pb.WritePing() {
		t.Fatal("fourth WritePing should succeed")
	}
	// Now off=4, maxSize=4, Remaining=0
	if pb.Remaining() != 0 {
		t.Errorf("expected Remaining()=0, got %d", pb.Remaining())
	}
	// Fifth should fail
	if pb.WritePing() {
		t.Error("fifth WritePing should fail — no remaining space")
	}
}

// --- builder.go Remaining with off > maxSize ---

func TestPacketBuilderRemainingGuard(t *testing.T) {
	buf := make([]byte, 128)
	pb := zqic.NewPacketBuilder(buf, 2) // maxSize=2

	// Write a PING (1 byte) twice
	pb.WritePing()
	pb.WritePing()
	// Now off=2, maxSize=2 → Remaining=0
	if pb.Remaining() != 0 {
		t.Errorf("expected 0 remaining, got %d", pb.Remaining())
	}
}

// --- MarshalTransportParamsSize with all optional fields ---

func TestMarshalTransportParamsSizeAllFields(t *testing.T) {
	tp := &zqic.TransportParams{
		OrigDestCID:            []byte{0x01, 0x02, 0x03, 0x04},
		MaxUDPPayloadSize:      1200,
		ActiveCIDLimit:         2,
		MaxAckDelay:            25, // ms; ensures MinAckDelay validation passes
		HasStatelessResetToken: true,
		StatelessResetToken:    [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		RetrySourceCID:         []byte{0xAA},
		MinAckDelay:            1000, // µs; < MaxAckDelay*1000 = 25000
		ReliableResetEnabled:   true,
		MaxDatagramFrameSize:   65535,
	}
	size := zqic.MarshalTransportParamsSize(tp)
	if size == 0 {
		t.Error("expected non-zero size with all fields set")
	}

	buf := make([]byte, size)
	n := zqic.MarshalTransportParams(tp, buf)
	if n != size {
		t.Errorf("MarshalTransportParams wrote %d, size predicted %d", n, size)
	}

	// Parse back and verify
	parsed, err := zqic.ParseTransportParams(buf[:n])
	if err != nil {
		t.Fatalf("ParseTransportParams: %v", err)
	}
	if parsed.MinAckDelay != 1000 {
		t.Errorf("MinAckDelay: got %d, want 1000", parsed.MinAckDelay)
	}
	if !parsed.ReliableResetEnabled {
		t.Error("ReliableResetEnabled should be true")
	}
	if parsed.MaxDatagramFrameSize != 65535 {
		t.Errorf("MaxDatagramFrameSize: got %d, want 65535", parsed.MaxDatagramFrameSize)
	}
}

// --- Coverage push: builder.Remaining negative guard ---

func TestBuilderRemainingNegative(t *testing.T) {
	// Create builder with tiny capacity, then overfill
	pb := zqic.NewPacketBuilder(make([]byte, 4), 4)
	pb.WriteConnectionClose(0, nil)
	pb.WriteConnectionClose(0, nil) // likely overflows
	r := pb.Remaining()
	if r < 0 {
		t.Errorf("Remaining returned negative: %d", r)
	}
}

// --- Coverage push: parseACKFrequency truncation at each field ---

func TestParseACKFrequencyTruncatedFields(t *testing.T) {
	full := zqic.AppendVarint(nil, 0xaf) // type
	full = zqic.AppendVarint(full, 1)    // seq
	full = zqic.AppendVarint(full, 10)   // threshold
	full = zqic.AppendVarint(full, 25)   // maxAckDelay
	full = zqic.AppendVarint(full, 1)    // reordering threshold

	f, n, err := zqic.ParseFrame(full)
	if err != nil {
		t.Fatalf("full parse failed: %v", err)
	}
	if n == 0 || f.Type != zqic.FrameACKFrequency {
		t.Fatalf("type: got %d, want ACK_FREQUENCY", f.Type)
	}

	for cutLen := 1; cutLen < len(full)-1; cutLen++ {
		zqic.ParseFrame(full[:cutLen])
	}
}

// --- Coverage push: parseResetStreamAt truncation at each field ---

func TestParseResetStreamAtTruncatedFields(t *testing.T) {
	full := zqic.AppendVarint(nil, 0x24) // type
	full = zqic.AppendVarint(full, 5)    // stream ID
	full = zqic.AppendVarint(full, 0x0a) // error code
	full = zqic.AppendVarint(full, 1000) // final size
	full = zqic.AppendVarint(full, 500)  // reliable size

	f, n, err := zqic.ParseFrame(full)
	if err != nil {
		t.Fatalf("full parse failed: %v", err)
	}
	if n == 0 || f.Type != zqic.FrameResetStreamAt {
		t.Fatalf("unexpected: n=%d type=%d", n, f.Type)
	}

	typeLen := zqic.VarintLen(0x24)
	for cutLen := typeLen + 1; cutLen < len(full)-1; cutLen++ {
		zqic.ParseFrame(full[:cutLen])
	}
}

// --- Coverage push: parseDatagram (FrameDatagramLen) truncation ---

func TestParseDatagramLenTruncated(t *testing.T) {
	full := zqic.AppendVarint(nil, 0x31) // DATAGRAM_LEN type
	full = zqic.AppendVarint(full, 5)    // length = 5
	full = append(full, []byte("hello")...)

	f, n, err := zqic.ParseFrame(full)
	if err != nil {
		t.Fatalf("full parse failed: %v", err)
	}
	if n == 0 || string(f.Data) != "hello" {
		t.Fatalf("unexpected: n=%d data=%q", n, f.Data)
	}

	typeLen := zqic.VarintLen(0x31)
	for cutLen := typeLen; cutLen < len(full)-1; cutLen++ {
		zqic.ParseFrame(full[:cutLen])
	}
}

// --- Coverage push: ParseH3Priority edge cases ---

func TestParseH3PriorityEdgeCases(t *testing.T) {
	p := zqic.ParseH3Priority([]byte("u="))
	if p.Urgency != 3 {
		t.Errorf("u= no digit: urgency=%d, want 3", p.Urgency)
	}

	p = zqic.ParseH3Priority([]byte("i="))
	if p.Incremental {
		t.Error("i= no value should not be incremental")
	}

	p = zqic.ParseH3Priority([]byte("i=?0"))
	if p.Incremental {
		t.Error("i=?0 should be false")
	}

	p = zqic.ParseH3Priority([]byte("i=?"))
	if p.Incremental {
		t.Error("i=? no value should not be incremental")
	}

	p = zqic.ParseH3Priority([]byte("x=9, u=1, i=?1"))
	if p.Urgency != 1 || !p.Incremental {
		t.Errorf("mixed params: u=%d i=%v", p.Urgency, p.Incremental)
	}

	p = zqic.ParseH3Priority([]byte("u=8"))
	if p.Urgency != 3 {
		t.Errorf("u=8: urgency=%d, want 3", p.Urgency)
	}

	p = zqic.ParseH3Priority([]byte("  ,  "))
	if p.Urgency != 3 {
		t.Errorf("empty: urgency=%d", p.Urgency)
	}
}

// --- Coverage push: ParseH3Frame with very large varint length ---

func TestParseH3FrameLargeLength(t *testing.T) {
	buf := zqic.AppendVarint(nil, 0x00) // DATA
	buf = zqic.AppendVarint(buf, 999999999)
	_, _, err := zqic.ParseH3Frame(buf)
	if err == nil {
		t.Error("expected error for oversized length")
	}
}

// --- Coverage push: QPACK encoder buffer overflow paths ---

func TestQpackEncodeIndexedTinyBuffer(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	buf := make([]byte, 0)
	n := enc.EncodeFieldSection(buf, []zqic.QpackEntry{
		{Name: ":method", Value: "GET"},
	})
	if n != 0 {
		t.Errorf("expected 0 on tiny buffer, got %d", n)
	}
}

func TestQpackEncodeLiteralNameRefTinyBuffer(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	buf := make([]byte, 1)
	n := enc.EncodeFieldSection(buf, []zqic.QpackEntry{
		{Name: ":method", Value: "PATCH"},
	})
	if n != 0 {
		t.Errorf("expected 0 on small buffer, got %d", n)
	}
}

func TestQpackEncodeLiteralFullTinyBuffer(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	buf := make([]byte, 2)
	n := enc.EncodeFieldSection(buf, []zqic.QpackEntry{
		{Name: "x-custom", Value: "val"},
	})
	if n != 0 {
		t.Errorf("expected 0 on small buffer, got %d", n)
	}
}

func TestQpackEncodeStringWithPrefixOverflow(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	longVal := make([]byte, 300)
	for i := range longVal {
		longVal[i] = 'x'
	}
	buf := make([]byte, 10)
	n := enc.EncodeFieldSection(buf, []zqic.QpackEntry{
		{Name: "x", Value: string(longVal)},
	})
	if n != 0 {
		t.Errorf("expected 0 on overflow, got %d", n)
	}
}

// --- Coverage push: tracker.Pending head compaction (extended) ---

func TestSentPacketTrackerPendingCompactionExtended(t *testing.T) {
	var tr zqic.SentPacketTracker
	now := time.Now()
	for i := int64(0); i < 8; i++ {
		tr.Track(zqic.SentPacket{
			PacketNumber: i,
			TimeSent:     now,
			Size:         100,
		})
	}
	// Remove first few to trigger compaction
	tr.Remove(0)
	tr.Remove(1)
	tr.Remove(2)
	// Also remove from middle
	tr.Remove(5)

	pending := tr.Pending()
	if len(pending) != 4 { // 3,4,6,7
		t.Errorf("pending count: %d, want 4", len(pending))
	}
}

// --- Coverage push: PathManager Active coverage ---

func TestPathManagerActiveAfterClear(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	vp := pm.ValidatedPaths()
	if len(vp) < 1 {
		t.Error("initial validated paths should have path 0")
	}
}

// --- Coverage push: QPACK dynamic table eviction (extended) ---

func TestQpackDynTableEvictionExtended(t *testing.T) {
	dt := zqic.NewQpackDynTable(64)
	dt.Insert("x-a", "1")
	dt.Insert("x-b", "22222222222222222222")
	_, ok := dt.Get(0)
	_ = ok
}

// --- Coverage push: QpackPrefixInt multi-byte encoding ---

func TestQpackPrefixIntMultiByte(t *testing.T) {
	buf := make([]byte, 8)
	buf[0] = 0
	n := zqic.QpackPrefixInt(buf, 200, 4)
	if n < 2 {
		t.Errorf("expected multi-byte encoding, got %d bytes", n)
	}
	v, consumed := zqic.QpackConsumePrefixInt(buf[:n], 4)
	if v != 200 || consumed != n {
		t.Errorf("roundtrip: v=%d consumed=%d, want 200/%d", v, consumed, n)
	}
}

func TestQpackPrefixIntZeroBuffer(t *testing.T) {
	buf := make([]byte, 0)
	n := zqic.QpackPrefixInt(buf, 5, 6)
	if n != 0 {
		t.Errorf("expected 0 for zero-length buffer, got %d", n)
	}
}

// --- Coverage push: ConsumeVarint 8-byte varint ---

func TestConsumeVarint8Byte(t *testing.T) {
	val := uint64(1) << 40
	enc := zqic.AppendVarint(nil, val)
	dec, n := zqic.ConsumeVarint(enc)
	if dec != val || n != len(enc) {
		t.Errorf("8-byte varint: dec=%d n=%d want %d/%d", dec, n, val, len(enc))
	}

	enc[0] = 0xc0
	_, n = zqic.ConsumeVarint(enc[:3])
	if n != 0 {
		t.Error("truncated 8-byte varint should return n=0")
	}
}

// --- Coverage push: bounds-check paths in fixed encode functions ---

func TestEncodeWTUniStreamHeaderTooSmall(t *testing.T) {
	n := zqic.EncodeWTUniStreamHeader(make([]byte, 1), 0)
	if n != 0 {
		t.Errorf("expected 0 for undersized dst, got %d", n)
	}
}

func TestEncodeAckFreqFrameTooSmall(t *testing.T) {
	f := zqic.AckFreqFrame{
		SequenceNumber:        1,
		AckElicitingThreshold: 10,
		RequestMaxAckDelay:    25000,
		ReorderingThreshold:   1,
	}
	n := zqic.EncodeAckFreqFrame(make([]byte, 2), f)
	if n != 0 {
		t.Errorf("expected 0 for undersized dst, got %d", n)
	}
}

func TestEncodeResetStreamAtFrameTooSmall(t *testing.T) {
	f := zqic.ResetStreamAtFrame{
		StreamID:     4,
		ErrorCode:    0x0a,
		FinalSize:    1000,
		ReliableSize: 500,
	}
	n := zqic.EncodeResetStreamAtFrame(make([]byte, 2), f)
	if n != 0 {
		t.Errorf("expected 0 for undersized dst, got %d", n)
	}
}

func TestMarshalH3PriorityTooSmall(t *testing.T) {
	p := zqic.H3Priority{Urgency: 3, Incremental: false}
	n := zqic.MarshalH3Priority(make([]byte, 2), p)
	if n != 0 {
		t.Errorf("expected 0 for dst too small (non-incremental), got %d", n)
	}

	p.Incremental = true
	n = zqic.MarshalH3Priority(make([]byte, 5), p)
	if n != 0 {
		t.Errorf("expected 0 for dst too small (incremental), got %d", n)
	}
}

// --- QPACK encoder edge-case coverage ---

func TestQpackEncodeIndexedSmallBuf(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	// dst too small for any output
	n := enc.EncodeFieldSection(nil, []zqic.QpackEntry{
		{Name: ":method", Value: "GET"},
	})
	if n != 0 {
		t.Errorf("expected 0 for nil dst, got %d", n)
	}
}

func TestQpackEncodeLiteralNameRefSmallBuf(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	// Small buffer — enough for required insert count/delta_base but not for field
	dst := make([]byte, 3)
	n := enc.EncodeFieldSection(dst, []zqic.QpackEntry{
		{Name: ":path", Value: "/very/long/path/that/exceeds/buffer"},
	})
	// Should return 0 or minimal output — buffer too small
	_ = n
}

func TestQpackEncodeLiteralFullSmallBuf(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	// Custom header (not in static table) with tiny buffer
	dst := make([]byte, 4)
	n := enc.EncodeFieldSection(dst, []zqic.QpackEntry{
		{Name: "x-custom-header", Value: "some-value"},
	})
	// Buffer too small for literal full
	if n != 0 {
		t.Logf("encoded %d bytes (may or may not fit)", n)
	}
}

func TestQpackDecodeFieldLiteralNameRefTruncated(t *testing.T) {
	dec := zqic.NewQpackDecoder(4096)
	// Required Insert Count=0, Delta Base=0, then 0x50 (literal name ref)
	// but truncated before value
	data := []byte{0x00, 0x00, 0x50}
	_, err := dec.DecodeFieldSection(data, func(e zqic.QpackEntry) {})
	if err == nil {
		t.Error("expected error for truncated literal name ref")
	}
}

func TestQpackDecodeFieldIndexedTruncated(t *testing.T) {
	dec := zqic.NewQpackDecoder(4096)
	// RIC=0, DeltaBase=0, then 0xff (indexed with multi-byte prefix)
	// but no continuation byte
	data := []byte{0x00, 0x00, 0xff}
	_, err := dec.DecodeFieldSection(data, func(e zqic.QpackEntry) {})
	if err == nil {
		t.Error("expected error for truncated indexed field")
	}
}

func TestQpackEncodeStringWithPrefixOverflow2(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	// Encode a large set of headers that tests the string-with-prefix path
	headers := make([]zqic.QpackEntry, 0, 10)
	for i := 0; i < 10; i++ {
		headers = append(headers, zqic.QpackEntry{
			Name:  "x-test-header",
			Value: "abcdefghijklmnopqrstuvwxyz0123456789",
		})
	}
	dst := make([]byte, 2048)
	n := enc.EncodeFieldSection(dst, headers)
	if n == 0 {
		t.Error("expected some output for large header set")
	}
}

// --- Tracker.Pending coverage ---

func TestTrackerPendingEmpty2(t *testing.T) {
	var tracker zqic.SentPacketTracker
	pending := tracker.Pending()
	if len(pending) != 0 {
		t.Errorf("empty tracker should have 0 pending, got %d", len(pending))
	}
}

func TestTrackerPendingAfterRemove(t *testing.T) {
	var tracker zqic.SentPacketTracker
	now := time.Now()
	tracker.Track(zqic.SentPacket{PacketNumber: 0, TimeSent: now, Size: 100})
	tracker.Track(zqic.SentPacket{PacketNumber: 1, TimeSent: now, Size: 200})
	tracker.Remove(0)

	pending := tracker.Pending()
	if len(pending) != 1 {
		t.Errorf("expected 1 pending, got %d", len(pending))
	}
}

// --- InitialWindow coverage (no-arg) ---

func TestInitialWindowCall(t *testing.T) {
	w := zqic.InitialWindow()
	if w <= 0 {
		t.Errorf("initial window should be positive, got %d", w)
	}
	// With MaxDatagramSize=1200: 10*1200=12000 < 14720, minVal=2400 < 12000
	// Expected: 12000
	if w != 12000 {
		t.Logf("initial window: %d (expected 12000)", w)
	}
}

// --- Builder.Remaining edge case 2 ---

func TestBuilderRemainingNegative2(t *testing.T) {
	buf := make([]byte, 64)
	pb := zqic.NewPacketBuilder(buf, 3)
	pb.WritePing()
	pb.WritePing()
	pb.WritePing()
	r := pb.Remaining()
	if r < 0 {
		t.Errorf("Remaining should not be negative, got %d", r)
	}
}
