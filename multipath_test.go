// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"

	"code.hybscloud.com/zqic"
)

// --- PATH_ABANDON ---

func TestPathAbandonRoundtrip(t *testing.T) {
	f := zqic.PathAbandonFrame{PathID: 3, ErrorCode: 0x100}
	size := zqic.PathAbandonFrameSize(f)
	buf := make([]byte, size)
	n := zqic.EncodePathAbandonFrame(buf, f)
	if n != size {
		t.Fatalf("encode: %d, want %d", n, size)
	}

	// Skip frame type varint
	_, tlen := zqic.ConsumeVarint(buf)
	parsed, pn := zqic.ParsePathAbandonFrame(buf[tlen:])
	if pn == 0 {
		t.Fatal("parse returned 0")
	}
	if parsed.PathID != 3 {
		t.Errorf("PathID: %d", parsed.PathID)
	}
	if parsed.ErrorCode != 0x100 {
		t.Errorf("ErrorCode: %d", parsed.ErrorCode)
	}
}

func TestPathAbandonTruncated(t *testing.T) {
	// Only path ID, no error code
	data := zqic.AppendVarint(nil, 5)
	_, n := zqic.ParsePathAbandonFrame(data[:0])
	if n != 0 {
		t.Error("empty should return 0")
	}

	// Truncated after path ID
	_, n = zqic.ParsePathAbandonFrame(data)
	if n != 0 {
		t.Error("truncated error code should return 0")
	}
}

func TestPathAbandonEncodeTooSmall(t *testing.T) {
	f := zqic.PathAbandonFrame{PathID: 1, ErrorCode: 0}
	n := zqic.EncodePathAbandonFrame(make([]byte, 1), f)
	if n != 0 {
		t.Errorf("expected 0, got %d", n)
	}
}

func TestPathAbandonInvalidVarint(t *testing.T) {
	f := zqic.PathAbandonFrame{PathID: zqic.MaxVarint + 1}
	if size := zqic.PathAbandonFrameSize(f); size != -1 {
		t.Fatalf("size=%d want -1", size)
	}
	if n := zqic.EncodePathAbandonFrame(make([]byte, 64), f); n != 0 {
		t.Fatalf("encoded=%d want 0", n)
	}
}

// --- PATH_STATUS ---

func TestPathStatusAvailableRoundtrip(t *testing.T) {
	f := zqic.PathStatusFrame{PathID: 2, PathStatusSeq: 7, Available: true}
	size := zqic.PathStatusFrameSize(f)
	buf := make([]byte, size)
	n := zqic.EncodePathStatusFrame(buf, f)
	if n != size {
		t.Fatalf("encode: %d, want %d", n, size)
	}

	_, tlen := zqic.ConsumeVarint(buf)
	parsed, pn := zqic.ParsePathStatusFrame(buf[tlen:], true)
	if pn == 0 {
		t.Fatal("parse returned 0")
	}
	if parsed.PathID != 2 || parsed.PathStatusSeq != 7 || !parsed.Available {
		t.Errorf("parsed: %+v", parsed)
	}
}

func TestPathStatusBackupRoundtrip(t *testing.T) {
	f := zqic.PathStatusFrame{PathID: 1, PathStatusSeq: 3, Available: false}
	size := zqic.PathStatusFrameSize(f)
	buf := make([]byte, size)
	n := zqic.EncodePathStatusFrame(buf, f)
	if n != size {
		t.Fatalf("encode: %d, want %d", n, size)
	}

	_, tlen := zqic.ConsumeVarint(buf)
	parsed, pn := zqic.ParsePathStatusFrame(buf[tlen:], false)
	if pn == 0 {
		t.Fatal("parse returned 0")
	}
	if parsed.PathID != 1 || parsed.PathStatusSeq != 3 || parsed.Available {
		t.Errorf("parsed: %+v", parsed)
	}
}

func TestPathStatusTruncated(t *testing.T) {
	_, n := zqic.ParsePathStatusFrame(nil, true)
	if n != 0 {
		t.Error("nil should return 0")
	}
	data := zqic.AppendVarint(nil, 1) // only path ID
	_, n = zqic.ParsePathStatusFrame(data, false)
	if n != 0 {
		t.Error("truncated seq should return 0")
	}
}

func TestPathStatusEncodeTooSmall(t *testing.T) {
	f := zqic.PathStatusFrame{PathID: 0, PathStatusSeq: 0, Available: true}
	n := zqic.EncodePathStatusFrame(make([]byte, 1), f)
	if n != 0 {
		t.Errorf("expected 0, got %d", n)
	}
}

func TestPathStatusInvalidVarint(t *testing.T) {
	f := zqic.PathStatusFrame{PathStatusSeq: zqic.MaxVarint + 1, Available: true}
	if size := zqic.PathStatusFrameSize(f); size != -1 {
		t.Fatalf("size=%d want -1", size)
	}
	if n := zqic.EncodePathStatusFrame(make([]byte, 64), f); n != 0 {
		t.Fatalf("encoded=%d want 0", n)
	}
}

// --- MAX_PATH_ID ---

func TestMaxPathIDRoundtrip(t *testing.T) {
	f := zqic.MaxPathIDFrame{MaxPathID: 15}
	size := zqic.MaxPathIDFrameSize(f)
	buf := make([]byte, size)
	n := zqic.EncodeMaxPathIDFrame(buf, f)
	if n != size {
		t.Fatalf("encode: %d, want %d", n, size)
	}

	_, tlen := zqic.ConsumeVarint(buf)
	parsed, pn := zqic.ParseMaxPathIDFrame(buf[tlen:])
	if pn == 0 {
		t.Fatal("parse returned 0")
	}
	if parsed.MaxPathID != 15 {
		t.Errorf("MaxPathID: %d", parsed.MaxPathID)
	}
}

func TestMaxPathIDTruncated(t *testing.T) {
	_, n := zqic.ParseMaxPathIDFrame(nil)
	if n != 0 {
		t.Error("nil should return 0")
	}
}

func TestMaxPathIDEncodeTooSmall(t *testing.T) {
	f := zqic.MaxPathIDFrame{MaxPathID: 0}
	n := zqic.EncodeMaxPathIDFrame(make([]byte, 1), f)
	if n != 0 {
		t.Errorf("expected 0, got %d", n)
	}
}

func TestMaxPathIDInvalidVarint(t *testing.T) {
	f := zqic.MaxPathIDFrame{MaxPathID: zqic.MaxVarint + 1}
	if size := zqic.MaxPathIDFrameSize(f); size != -1 {
		t.Fatalf("size=%d want -1", size)
	}
	if n := zqic.EncodeMaxPathIDFrame(make([]byte, 64), f); n != 0 {
		t.Fatalf("encoded=%d want 0", n)
	}
}

// --- PATHS_BLOCKED ---

func TestPathsBlockedRoundtrip(t *testing.T) {
	f := zqic.PathsBlockedFrame{MaxPathID: 10}
	size := zqic.PathsBlockedFrameSize(f)
	buf := make([]byte, size)
	n := zqic.EncodePathsBlockedFrame(buf, f)
	if n != size {
		t.Fatalf("encode: %d, want %d", n, size)
	}

	_, tlen := zqic.ConsumeVarint(buf)
	parsed, pn := zqic.ParsePathsBlockedFrame(buf[tlen:])
	if pn == 0 {
		t.Fatal("parse returned 0")
	}
	if parsed.MaxPathID != 10 {
		t.Errorf("MaxPathID: %d", parsed.MaxPathID)
	}
}

func TestPathsBlockedTruncated(t *testing.T) {
	_, n := zqic.ParsePathsBlockedFrame(nil)
	if n != 0 {
		t.Error("nil should return 0")
	}
}

func TestPathsBlockedEncodeTooSmall(t *testing.T) {
	f := zqic.PathsBlockedFrame{MaxPathID: 0}
	n := zqic.EncodePathsBlockedFrame(make([]byte, 1), f)
	if n != 0 {
		t.Errorf("expected 0, got %d", n)
	}
}

func TestPathsBlockedInvalidVarint(t *testing.T) {
	f := zqic.PathsBlockedFrame{MaxPathID: zqic.MaxVarint + 1}
	if size := zqic.PathsBlockedFrameSize(f); size != -1 {
		t.Fatalf("size=%d want -1", size)
	}
	if n := zqic.EncodePathsBlockedFrame(make([]byte, 64), f); n != 0 {
		t.Fatalf("encoded=%d want 0", n)
	}
}

// --- Benchmarks ---

func BenchmarkEncodePathAbandon(b *testing.B) {
	f := zqic.PathAbandonFrame{PathID: 3, ErrorCode: 0x100}
	buf := make([]byte, 32)
	for i := 0; i < b.N; i++ {
		zqic.EncodePathAbandonFrame(buf, f)
	}
}

func BenchmarkParsePathAbandon(b *testing.B) {
	f := zqic.PathAbandonFrame{PathID: 3, ErrorCode: 0x100}
	buf := make([]byte, 32)
	n := zqic.EncodePathAbandonFrame(buf, f)
	_, tlen := zqic.ConsumeVarint(buf[:n])
	data := buf[tlen:n]
	for i := 0; i < b.N; i++ {
		zqic.ParsePathAbandonFrame(data)
	}
}

func BenchmarkEncodePathStatus(b *testing.B) {
	f := zqic.PathStatusFrame{PathID: 2, PathStatusSeq: 7, Available: true}
	buf := make([]byte, 32)
	for i := 0; i < b.N; i++ {
		zqic.EncodePathStatusFrame(buf, f)
	}
}

func BenchmarkEncodeMaxPathID(b *testing.B) {
	f := zqic.MaxPathIDFrame{MaxPathID: 15}
	buf := make([]byte, 32)
	for i := 0; i < b.N; i++ {
		zqic.EncodeMaxPathIDFrame(buf, f)
	}
}

// --- ParseFrame integration tests ---

func TestParseFramePathAbandon(t *testing.T) {
	f := zqic.PathAbandonFrame{PathID: 7, ErrorCode: 0x42}
	buf := make([]byte, zqic.PathAbandonFrameSize(f))
	zqic.EncodePathAbandonFrame(buf, f)

	parsed, n, err := zqic.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(buf) {
		t.Errorf("consumed %d, want %d", n, len(buf))
	}
	if parsed.Type != zqic.FramePathAbandon {
		t.Errorf("type: %v", parsed.Type)
	}
	if parsed.StreamID != 7 {
		t.Errorf("pathID (StreamID): %d", parsed.StreamID)
	}
	if parsed.ErrorCode != 0x42 {
		t.Errorf("errorCode: %d", parsed.ErrorCode)
	}
}

func TestParseFramePathStatusAvailable(t *testing.T) {
	f := zqic.PathStatusFrame{PathID: 2, PathStatusSeq: 10, Available: true}
	buf := make([]byte, zqic.PathStatusFrameSize(f))
	zqic.EncodePathStatusFrame(buf, f)

	parsed, n, err := zqic.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(buf) {
		t.Errorf("consumed %d, want %d", n, len(buf))
	}
	if parsed.Type != zqic.FramePathStatusAvailable {
		t.Errorf("type: %v", parsed.Type)
	}
	if parsed.StreamID != 2 {
		t.Errorf("pathID: %d", parsed.StreamID)
	}
	if parsed.Sequence != 10 {
		t.Errorf("seq: %d", parsed.Sequence)
	}
	if !parsed.Fin {
		t.Error("expected Fin=true for Available")
	}
}

func TestParseFramePathStatusBackup(t *testing.T) {
	f := zqic.PathStatusFrame{PathID: 1, PathStatusSeq: 5, Available: false}
	buf := make([]byte, zqic.PathStatusFrameSize(f))
	zqic.EncodePathStatusFrame(buf, f)

	parsed, _, err := zqic.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Type != zqic.FramePathStatusBackup {
		t.Errorf("type: %v", parsed.Type)
	}
	if parsed.Fin {
		t.Error("expected Fin=false for Backup")
	}
}

func TestParseFrameMaxPathID(t *testing.T) {
	f := zqic.MaxPathIDFrame{MaxPathID: 255}
	buf := make([]byte, zqic.MaxPathIDFrameSize(f))
	zqic.EncodeMaxPathIDFrame(buf, f)

	parsed, n, err := zqic.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(buf) {
		t.Errorf("consumed %d, want %d", n, len(buf))
	}
	if parsed.Type != zqic.FrameMaxPathID {
		t.Errorf("type: %v", parsed.Type)
	}
	if parsed.Length != 255 {
		t.Errorf("maxPathID (Length): %d", parsed.Length)
	}
}

func TestParseFramePathsBlocked(t *testing.T) {
	f := zqic.PathsBlockedFrame{MaxPathID: 3}
	buf := make([]byte, zqic.PathsBlockedFrameSize(f))
	zqic.EncodePathsBlockedFrame(buf, f)

	parsed, _, err := zqic.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Type != zqic.FramePathsBlocked {
		t.Errorf("type: %v", parsed.Type)
	}
	if parsed.Length != 3 {
		t.Errorf("maxPathID (Length): %d", parsed.Length)
	}
}

func TestParseFramePathACK(t *testing.T) {
	// Build a PATH_ACK frame: type varint (0x3e) + pathID varint + ACK body
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FramePathACK))
	buf = zqic.AppendVarint(buf, 2) // path ID = 2
	// ACK body: LargestAcked=100, AckDelay=5, AckRangeCount=0, FirstAckRange=10
	buf = zqic.AppendVarint(buf, 100) // largest acked
	buf = zqic.AppendVarint(buf, 5)   // ack delay
	buf = zqic.AppendVarint(buf, 0)   // range count
	buf = zqic.AppendVarint(buf, 10)  // first ack range

	parsed, n, err := zqic.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(buf) {
		t.Errorf("consumed %d, want %d", n, len(buf))
	}
	if parsed.Type != zqic.FramePathACK {
		t.Errorf("type: %v", parsed.Type)
	}
	if parsed.StreamID != 2 {
		t.Errorf("pathID: %d", parsed.StreamID)
	}
	if parsed.LargestAcked != 100 {
		t.Errorf("largestAcked: %d", parsed.LargestAcked)
	}
}

func TestParseFramePathACKTruncated(t *testing.T) {
	// Just the frame type + pathID, no ACK body
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FramePathACK))
	buf = zqic.AppendVarint(buf, 1)

	_, _, err := zqic.ParseFrame(buf)
	if err == nil {
		t.Error("expected error for truncated PATH_ACK")
	}
}

func TestParseFramePathAbandonTruncated(t *testing.T) {
	// Just the frame type, no body
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FramePathAbandon))

	_, _, err := zqic.ParseFrame(buf)
	if err == nil {
		t.Error("expected error for truncated PATH_ABANDON")
	}
}

func TestParseFramePathStatusTruncated(t *testing.T) {
	// Frame type + pathID but no seq
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FramePathStatusAvailable))
	buf = zqic.AppendVarint(buf, 1)

	_, _, err := zqic.ParseFrame(buf)
	if err == nil {
		t.Error("expected error for truncated PATH_STATUS")
	}
}

func TestParseFramePathACKECN(t *testing.T) {
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FramePathACKECN))
	buf = zqic.AppendVarint(buf, 5) // path ID = 5
	// ACK body: LargestAcked=200, AckDelay=3, RangeCount=0, FirstAckRange=50
	buf = zqic.AppendVarint(buf, 200)
	buf = zqic.AppendVarint(buf, 3)
	buf = zqic.AppendVarint(buf, 0)
	buf = zqic.AppendVarint(buf, 50)
	// ECN counts: ECT0=10, ECT1=20, ECNCE=30
	buf = zqic.AppendVarint(buf, 10)
	buf = zqic.AppendVarint(buf, 20)
	buf = zqic.AppendVarint(buf, 30)

	parsed, n, err := zqic.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(buf) {
		t.Errorf("consumed %d, want %d", n, len(buf))
	}
	if parsed.Type != zqic.FramePathACKECN {
		t.Errorf("type: %v", parsed.Type)
	}
	if parsed.StreamID != 5 {
		t.Errorf("pathID: %d", parsed.StreamID)
	}
	if parsed.LargestAcked != 200 {
		t.Errorf("largestAcked: %d", parsed.LargestAcked)
	}
	if parsed.ECT0 != 10 || parsed.ECT1 != 20 || parsed.ECNCE != 30 {
		t.Errorf("ECN: %d %d %d", parsed.ECT0, parsed.ECT1, parsed.ECNCE)
	}
}

func TestParseFramePathAbandonHalfTruncated(t *testing.T) {
	// Frame type + pathID but no error code
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FramePathAbandon))
	buf = zqic.AppendVarint(buf, 42) // pathID present

	_, _, err := zqic.ParseFrame(buf)
	if err == nil {
		t.Error("expected error: pathID present but no errorCode")
	}
}

func TestParseFramePathACKNoPathID(t *testing.T) {
	// Just the frame type, no pathID
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FramePathACK))

	_, _, err := zqic.ParseFrame(buf)
	if err == nil {
		t.Error("expected error: no pathID in PATH_ACK")
	}
}

func TestParseFramePathStatusNoPathID(t *testing.T) {
	// Just the frame type
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FramePathStatusBackup))

	_, _, err := zqic.ParseFrame(buf)
	if err == nil {
		t.Error("expected error: no pathID in PATH_STATUS_BACKUP")
	}
}
