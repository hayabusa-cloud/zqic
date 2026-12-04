// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"

	"code.hybscloud.com/zqic"
)

// --- ACK Frequency ---

func TestAckFreqFrameRoundTrip(t *testing.T) {
	f := zqic.AckFreqFrame{
		SequenceNumber:        42,
		AckElicitingThreshold: 10,
		RequestMaxAckDelay:    25000,
		ReorderingThreshold:   300,
	}
	buf := make([]byte, 64)
	n := zqic.EncodeAckFreqFrame(buf, f)
	if n == 0 {
		t.Fatal("encode failed")
	}

	// Skip the frame type varint to get payload
	_, tlen := zqic.ConsumeVarint(buf[:n])
	parsed, pn, err := zqic.ParseAckFreqFrame(buf[tlen:n])
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if pn != n-tlen {
		t.Errorf("consumed %d, want %d", pn, n-tlen)
	}
	if parsed.SequenceNumber != 42 {
		t.Errorf("seq = %d, want 42", parsed.SequenceNumber)
	}
	if parsed.AckElicitingThreshold != 10 {
		t.Errorf("threshold = %d, want 10", parsed.AckElicitingThreshold)
	}
	if parsed.RequestMaxAckDelay != 25000 {
		t.Errorf("delay = %d, want 25000", parsed.RequestMaxAckDelay)
	}
	if parsed.ReorderingThreshold != 300 {
		t.Errorf("reordering threshold = %d, want 300", parsed.ReorderingThreshold)
	}
}

func TestAckFreqFrameSize(t *testing.T) {
	f := zqic.AckFreqFrame{
		SequenceNumber:        1,
		AckElicitingThreshold: 2,
		RequestMaxAckDelay:    100,
		ReorderingThreshold:   0,
	}
	size := zqic.AckFreqFrameSize(f)
	buf := make([]byte, size)
	n := zqic.EncodeAckFreqFrame(buf, f)
	if n != size {
		t.Errorf("encoded %d bytes, AckFreqFrameSize returned %d", n, size)
	}
}

func TestParseAckFreqFrameTruncated(t *testing.T) {
	cases := []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"seq only", []byte{0x01}},
		{"seq+threshold", []byte{0x01, 0x02}},
		{"seq+threshold+delay", []byte{0x01, 0x02, 0x03}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := zqic.ParseAckFreqFrame(tc.data)
			if err == nil {
				t.Error("expected truncation error")
			}
		})
	}
}

func TestAckFreqFrameInvalidVarint(t *testing.T) {
	f := zqic.AckFreqFrame{SequenceNumber: zqic.MaxVarint + 1}
	if size := zqic.AckFreqFrameSize(f); size != -1 {
		t.Fatalf("size=%d want -1", size)
	}
	if n := zqic.EncodeAckFreqFrame(make([]byte, 64), f); n != 0 {
		t.Fatalf("encoded=%d want 0", n)
	}
}

// --- RESET_STREAM_AT ---

func TestResetStreamAtRoundTrip(t *testing.T) {
	f := zqic.ResetStreamAtFrame{
		StreamID:     4,
		ErrorCode:    0x0100,
		FinalSize:    50000,
		ReliableSize: 30000,
	}
	buf := make([]byte, 64)
	n := zqic.EncodeResetStreamAtFrame(buf, f)
	if n == 0 {
		t.Fatal("encode failed")
	}

	_, tlen := zqic.ConsumeVarint(buf[:n])
	parsed, pn, err := zqic.ParseResetStreamAtFrame(buf[tlen:n])
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if pn != n-tlen {
		t.Errorf("consumed %d, want %d", pn, n-tlen)
	}
	if parsed.StreamID != 4 {
		t.Errorf("streamID = %d, want 4", parsed.StreamID)
	}
	if parsed.ErrorCode != 0x0100 {
		t.Errorf("errorCode = %d, want 256", parsed.ErrorCode)
	}
	if parsed.FinalSize != 50000 {
		t.Errorf("finalSize = %d, want 50000", parsed.FinalSize)
	}
	if parsed.ReliableSize != 30000 {
		t.Errorf("reliableSize = %d, want 30000", parsed.ReliableSize)
	}
}

func TestResetStreamAtFrameSize(t *testing.T) {
	f := zqic.ResetStreamAtFrame{StreamID: 1, ErrorCode: 0, FinalSize: 100, ReliableSize: 50}
	size := zqic.ResetStreamAtFrameSize(f)
	buf := make([]byte, size)
	n := zqic.EncodeResetStreamAtFrame(buf, f)
	if n != size {
		t.Errorf("encoded %d bytes, size func returned %d", n, size)
	}
}

func TestResetStreamAtReliableTooLarge(t *testing.T) {
	data := make([]byte, 32)
	off := 0
	off += copy(data[off:], zqic.AppendVarint(nil, 4))   // streamID
	off += copy(data[off:], zqic.AppendVarint(nil, 0))   // errorCode
	off += copy(data[off:], zqic.AppendVarint(nil, 100)) // finalSize
	off += copy(data[off:], zqic.AppendVarint(nil, 200)) // reliableSize > finalSize
	_, _, err := zqic.ParseResetStreamAtFrame(data[:off])
	if err != zqic.ErrFrameEncoding {
		t.Errorf("err=%v, want ErrFrameEncoding", err)
	}
}

func TestParseResetStreamAtTruncated(t *testing.T) {
	cases := []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"sid only", []byte{0x04}},
		{"sid+ec", []byte{0x04, 0x00}},
		{"sid+ec+fs", []byte{0x04, 0x00, 0x40, 0x64}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := zqic.ParseResetStreamAtFrame(tc.data)
			if err == nil {
				t.Error("expected truncation error")
			}
		})
	}
}

func TestResetStreamAtFrameInvalidVarint(t *testing.T) {
	f := zqic.ResetStreamAtFrame{StreamID: zqic.MaxVarint + 1}
	if size := zqic.ResetStreamAtFrameSize(f); size != -1 {
		t.Fatalf("size=%d want -1", size)
	}
	if n := zqic.EncodeResetStreamAtFrame(make([]byte, 64), f); n != 0 {
		t.Fatalf("encoded=%d want 0", n)
	}
}

// --- ParseFrame extensions ---

func TestParseFrameACKFrequency(t *testing.T) {
	f := zqic.AckFreqFrame{
		SequenceNumber:        1,
		AckElicitingThreshold: 5,
		RequestMaxAckDelay:    1000,
		ReorderingThreshold:   7,
	}
	buf := make([]byte, 64)
	n := zqic.EncodeAckFreqFrame(buf, f)
	frame, consumed, err := zqic.ParseFrame(buf[:n])
	if err != nil {
		t.Fatalf("ParseFrame ACK_FREQUENCY failed: %v", err)
	}
	if consumed != n {
		t.Errorf("consumed = %d, want %d", consumed, n)
	}
	if frame.Type != zqic.FrameACKFrequency {
		t.Errorf("type = %d, want ACK_FREQUENCY", frame.Type)
	}
	if frame.Sequence != 1 {
		t.Errorf("sequence = %d, want 1", frame.Sequence)
	}
	if frame.ReorderingThreshold != 7 {
		t.Errorf("reordering threshold = %d, want 7", frame.ReorderingThreshold)
	}
}

func TestParseFrameImmediateACK(t *testing.T) {
	buf := zqic.AppendVarint(nil, uint64(zqic.FrameImmediateACK))
	frame, consumed, err := zqic.ParseFrame(buf)
	if err != nil {
		t.Fatalf("ParseFrame IMMEDIATE_ACK failed: %v", err)
	}
	if consumed != len(buf) {
		t.Errorf("consumed = %d, want %d", consumed, len(buf))
	}
	if frame.Type != zqic.FrameImmediateACK {
		t.Errorf("type = %d, want IMMEDIATE_ACK", frame.Type)
	}
}

func TestParseFrameResetStreamAt(t *testing.T) {
	f := zqic.ResetStreamAtFrame{StreamID: 8, ErrorCode: 1, FinalSize: 1000, ReliableSize: 500}
	buf := make([]byte, 64)
	n := zqic.EncodeResetStreamAtFrame(buf, f)
	frame, consumed, err := zqic.ParseFrame(buf[:n])
	if err != nil {
		t.Fatalf("ParseFrame RESET_STREAM_AT failed: %v", err)
	}
	if consumed != n {
		t.Errorf("consumed = %d, want %d", consumed, n)
	}
	if frame.Type != zqic.FrameResetStreamAt {
		t.Errorf("type = %d, want RESET_STREAM_AT", frame.Type)
	}
	if frame.StreamID != 8 {
		t.Errorf("streamID = %d, want 8", frame.StreamID)
	}
	if frame.Offset != 500 { // reliable size stored in Offset
		t.Errorf("reliableSize = %d, want 500", frame.Offset)
	}
}

func TestParseFrameResetStreamAtReliableTooLarge(t *testing.T) {
	var buf []byte
	buf = zqic.AppendVarint(buf, uint64(zqic.FrameResetStreamAt))
	buf = zqic.AppendVarint(buf, 4)
	buf = zqic.AppendVarint(buf, 0)
	buf = zqic.AppendVarint(buf, 100)
	buf = zqic.AppendVarint(buf, 200)

	_, _, err := zqic.ParseFrame(buf)
	if err != zqic.ErrFrameEncoding {
		t.Fatalf("err=%v, want ErrFrameEncoding", err)
	}
}

func TestParseFrameDatagram(t *testing.T) {
	buf := make([]byte, 32)
	buf[0] = byte(zqic.FrameDatagramLen)
	n := 1
	tmp := zqic.AppendVarint(nil, 5)
	copy(buf[n:], tmp)
	n += len(tmp)
	copy(buf[n:], []byte("hello"))
	n += 5
	frame, consumed, err := zqic.ParseFrame(buf[:n])
	if err != nil {
		t.Fatalf("ParseFrame DATAGRAM_LEN failed: %v", err)
	}
	if consumed != n {
		t.Errorf("consumed = %d, want %d", consumed, n)
	}
	if frame.Type != zqic.FrameDatagramLen {
		t.Errorf("type = %d, want DATAGRAM_LEN", frame.Type)
	}
	if string(frame.Data) != "hello" {
		t.Errorf("data = %q, want %q", frame.Data, "hello")
	}
}

func TestParseFrameDatagramNoLen(t *testing.T) {
	buf := make([]byte, 16)
	buf[0] = byte(zqic.FrameDatagram)
	copy(buf[1:], []byte("world"))
	frame, consumed, err := zqic.ParseFrame(buf[:6])
	if err != nil {
		t.Fatalf("ParseFrame DATAGRAM failed: %v", err)
	}
	if consumed != 6 {
		t.Errorf("consumed = %d, want 6", consumed)
	}
	if string(frame.Data) != "world" {
		t.Errorf("data = %q, want %q", frame.Data, "world")
	}
}

// --- Transport Params extensions ---

func TestTransportParamsMinAckDelay(t *testing.T) {
	tp := zqic.DefaultTransportParams()
	tp.MinAckDelay = 1000 // 1ms
	buf := make([]byte, zqic.MarshalTransportParamsSize(&tp))
	n := zqic.MarshalTransportParams(&tp, buf)
	parsed, err := zqic.ParseTransportParams(buf[:n])
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if parsed.MinAckDelay != 1000 {
		t.Errorf("MinAckDelay = %d, want 1000", parsed.MinAckDelay)
	}
}

func TestTransportParamsReliableReset(t *testing.T) {
	tp := zqic.DefaultTransportParams()
	tp.ReliableResetEnabled = true
	buf := make([]byte, zqic.MarshalTransportParamsSize(&tp))
	n := zqic.MarshalTransportParams(&tp, buf)
	parsed, err := zqic.ParseTransportParams(buf[:n])
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if !parsed.ReliableResetEnabled {
		t.Error("ReliableResetEnabled should be true")
	}
}

func TestTransportParamsMaxDatagramFrameSize(t *testing.T) {
	tp := zqic.DefaultTransportParams()
	tp.MaxDatagramFrameSize = 65535
	buf := make([]byte, zqic.MarshalTransportParamsSize(&tp))
	n := zqic.MarshalTransportParams(&tp, buf)
	parsed, err := zqic.ParseTransportParams(buf[:n])
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if parsed.MaxDatagramFrameSize != 65535 {
		t.Errorf("MaxDatagramFrameSize = %d, want 65535", parsed.MaxDatagramFrameSize)
	}
}

// --- Benchmarks ---

func BenchmarkEncodeAckFreqFrame(b *testing.B) {
	f := zqic.AckFreqFrame{
		SequenceNumber:        10,
		AckElicitingThreshold: 5,
		RequestMaxAckDelay:    25000,
		ReorderingThreshold:   1,
	}
	buf := make([]byte, 64)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		zqic.EncodeAckFreqFrame(buf, f)
	}
}

func BenchmarkEncodeResetStreamAtFrame(b *testing.B) {
	f := zqic.ResetStreamAtFrame{StreamID: 4, ErrorCode: 0, FinalSize: 10000, ReliableSize: 5000}
	buf := make([]byte, 64)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		zqic.EncodeResetStreamAtFrame(buf, f)
	}
}
