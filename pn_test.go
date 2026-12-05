// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"

	"code.hybscloud.com/zqic"
)

// --- PNState tests ---

func TestPNStateNewInit(t *testing.T) {
	s := zqic.NewPNState()
	if s.LargestRecv != -1 || s.LargestSent != 0 || s.LargestAcked != -1 {
		t.Fatalf("initial state wrong: %+v", s)
	}
}

func TestPNStateNextSend(t *testing.T) {
	s := zqic.NewPNState()
	for i := int64(0); i < 5; i++ {
		pn := s.NextSend()
		if pn != i {
			t.Fatalf("pn=%d want=%d", pn, i)
		}
	}
}

func TestPNStateRecordRecv(t *testing.T) {
	s := zqic.NewPNState()
	if !s.RecordRecv(3) {
		t.Fatal("first receive should be accepted")
	}
	if !s.RecordRecv(1) {
		t.Fatal("out-of-order new receive should be accepted")
	}
	if !s.RecordRecv(5) {
		t.Fatal("larger receive should be accepted")
	}
	if s.LargestRecv != 5 {
		t.Fatalf("largest_recv=%d", s.LargestRecv)
	}
}

func TestPNStateRecordRecvRejectsDuplicate(t *testing.T) {
	s := zqic.NewPNState()
	if !s.RecordRecv(3) {
		t.Fatal("first receive should be accepted")
	}
	if s.RecordRecv(3) {
		t.Fatal("duplicate receive should be rejected")
	}
	if !s.RecordRecv(1) {
		t.Fatal("out-of-order new receive should be accepted")
	}
	if s.RecordRecv(1) {
		t.Fatal("out-of-order duplicate receive should be rejected")
	}
	if s.LargestRecv != 3 {
		t.Fatalf("largest_recv=%d", s.LargestRecv)
	}
}

func TestPNStateRecordRecvRejectsDuplicateAfterMerge(t *testing.T) {
	s := zqic.NewPNState()
	if !s.RecordRecv(3) || !s.RecordRecv(1) || !s.RecordRecv(2) {
		t.Fatal("range merge inputs should be accepted")
	}
	if s.RecordRecv(2) {
		t.Fatal("merged duplicate receive should be rejected")
	}
	if s.RecordRecv(3) {
		t.Fatal("merged upper duplicate receive should be rejected")
	}
}

func TestPNStateRecordAck(t *testing.T) {
	s := zqic.NewPNState()
	s.RecordAck(2)
	s.RecordAck(7)
	s.RecordAck(4)
	if s.LargestAcked != 7 {
		t.Fatalf("largest_acked=%d", s.LargestAcked)
	}
}

// --- DecodePacketNumber tests (RFC 9000 §A.3) ---

func TestDecodePacketNumber(t *testing.T) {
	cases := []struct {
		largest   int64
		truncated int64
		nbits     uint8
		want      int64
	}{
		{0xa82f30ea, 0x9b32, 16, 0xa82f9b32},
		{100, 50, 8, 50},
		{100, 200, 8, 200},
		{256, 2, 8, 258},
	}
	for _, tc := range cases {
		got := zqic.DecodePacketNumber(tc.largest, tc.truncated, tc.nbits)
		if got != tc.want {
			t.Fatalf("DecodePN(%d, %d, %d) = %d, want %d",
				tc.largest, tc.truncated, tc.nbits, got, tc.want)
		}
	}
}

// --- EncodePacketNumberLen tests ---

func TestEncodePacketNumberLen(t *testing.T) {
	cases := []struct {
		pn    int64
		acked int64
		want  uint8
	}{
		{10, 9, 1},   // diff=1
		{200, 50, 2}, // diff=150
		{100000, 0, 3},
		{0x1000000, 0, 4},
	}
	for _, tc := range cases {
		got := zqic.EncodePacketNumberLen(tc.pn, tc.acked)
		if got != tc.want {
			t.Fatalf("EncodePNLen(%d, %d) = %d, want %d",
				tc.pn, tc.acked, got, tc.want)
		}
	}
}

// --- AckFrame round-trip tests ---

func TestAckFrameRoundTrip(t *testing.T) {
	af := zqic.AckFrame{
		LargestAcked:  100,
		AckDelay:      25,
		FirstAckRange: 5,
		Ranges: []zqic.ResolvedRange{
			{Largest: 100, Smallest: 95},
		},
	}

	var buf [64]byte
	n := zqic.EncodeAckFrame(buf[:], af)
	if n == 0 {
		t.Fatal("encode returned 0")
	}

	// Parse back (skip type byte)
	got, err := zqic.ParseAckFrame(buf[1:n], false)
	if err != nil {
		t.Fatal(err)
	}
	if got.LargestAcked != 100 || got.AckDelay != 25 || got.FirstAckRange != 5 {
		t.Fatalf("parsed: %+v", got)
	}
	if got.NumRanges() != 1 || got.Range(0).Largest != 100 || got.Range(0).Smallest != 95 {
		t.Fatalf("ranges: %+v", got.RangesView())
	}
}

func TestAckFrameMultipleRanges(t *testing.T) {
	af := zqic.AckFrame{
		LargestAcked:  50,
		AckDelay:      10,
		FirstAckRange: 5,
		Ranges: []zqic.ResolvedRange{
			{Largest: 50, Smallest: 45},
			{Largest: 40, Smallest: 38},
		},
	}

	var buf [128]byte
	n := zqic.EncodeAckFrame(buf[:], af)

	got, err := zqic.ParseAckFrame(buf[1:n], false)
	if err != nil {
		t.Fatal(err)
	}
	if got.NumRanges() != 2 {
		t.Fatalf("ranges=%d", got.NumRanges())
	}
	if got.Range(1).Largest != 40 || got.Range(1).Smallest != 38 {
		t.Fatalf("range[1]: %+v", got.Range(1))
	}
}

func TestAckFrameWithECN(t *testing.T) {
	af := zqic.AckFrame{
		LargestAcked:  10,
		AckDelay:      5,
		FirstAckRange: 2,
		Ranges: []zqic.ResolvedRange{
			{Largest: 10, Smallest: 8},
		},
		ECNCounts: &zqic.ECNCounts{ECT0: 3, ECT1: 1, ECNCE: 0},
	}

	var buf [128]byte
	n := zqic.EncodeAckFrame(buf[:], af)

	got, err := zqic.ParseAckFrame(buf[1:n], true)
	if err != nil {
		t.Fatal(err)
	}
	if !got.HasECN {
		t.Fatal("ECN counts missing")
	}
	if got.ECN.ECT0 != 3 || got.ECN.ECT1 != 1 || got.ECN.ECNCE != 0 {
		t.Fatalf("ECN: %+v", got.ECN)
	}
}

func TestAckFrameTruncated(t *testing.T) {
	_, err := zqic.ParseAckFrame([]byte{}, false)
	if err == nil {
		t.Fatal("expected error for empty ACK data")
	}
}

func TestAckFrameInvalidRangeGap(t *testing.T) {
	// Create an ACK with overlapping ranges (prev.Smallest <= r.Largest + 1)
	af := zqic.AckFrame{
		LargestAcked:  20,
		AckDelay:      0,
		FirstAckRange: 5,
		Ranges: []zqic.ResolvedRange{
			{Largest: 20, Smallest: 15},
			{Largest: 16, Smallest: 10}, // overlaps: 15 < 16 + 2
		},
	}
	buf := make([]byte, 256)
	n := zqic.EncodeAckFrame(buf, af)
	if n != 0 {
		t.Fatal("expected 0 for overlapping ACK ranges")
	}
}

func TestQpackConsumePrefixIntOverflow(t *testing.T) {
	// Craft input with many continuation bytes to trigger shift overflow
	data := make([]byte, 20)
	data[0] = 0x1f // prefix 5: all bits set (value = 31, triggers multi-byte)
	for i := 1; i < 19; i++ {
		data[i] = 0xff // continuation: 0x80 set
	}
	data[19] = 0x01 // final byte
	val, n := zqic.QpackConsumePrefixInt(data, 5)
	// Should return 0,0 due to overflow protection (shift > 56)
	if n != 0 {
		t.Fatalf("expected overflow protection, got val=%d n=%d", val, n)
	}
}
