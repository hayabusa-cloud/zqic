// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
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

// --- PacketBuilder extensions ---

func TestPacketBuilderWriteACKFrequency(t *testing.T) {
	pb := zqic.NewPacketBuilder(make([]byte, 64), 64)
	f := zqic.AckFreqFrame{
		SequenceNumber:        1,
		AckElicitingThreshold: 10,
		RequestMaxAckDelay:    25000,
		ReorderingThreshold:   1,
	}
	if !pb.WriteACKFrequency(f) {
		t.Fatal("WriteACKFrequency failed")
	}
	if pb.Written() == 0 {
		t.Error("no bytes written")
	}
}

func TestPacketBuilderWriteACKFrequencyOverflow(t *testing.T) {
	pb := zqic.NewPacketBuilder(make([]byte, 64), 2)
	f := zqic.AckFreqFrame{SequenceNumber: 1, AckElicitingThreshold: 10, RequestMaxAckDelay: 25000}
	if pb.WriteACKFrequency(f) {
		t.Error("expected overflow failure")
	}
}

func TestPacketBuilderWriteImmediateACK(t *testing.T) {
	pb := zqic.NewPacketBuilder(make([]byte, 16), 16)
	if !pb.WriteImmediateACK() {
		t.Fatal("WriteImmediateACK failed")
	}
	if pb.Written() == 0 {
		t.Error("no bytes written")
	}
}

func TestPacketBuilderWriteImmediateACKOverflow(t *testing.T) {
	pb := zqic.NewPacketBuilder(make([]byte, 16), 0)
	if pb.WriteImmediateACK() {
		t.Error("expected overflow failure")
	}
}

func TestPacketBuilderWriteResetStreamAt(t *testing.T) {
	pb := zqic.NewPacketBuilder(make([]byte, 64), 64)
	f := zqic.ResetStreamAtFrame{StreamID: 4, ErrorCode: 0, FinalSize: 1000, ReliableSize: 500}
	if !pb.WriteResetStreamAt(f) {
		t.Fatal("WriteResetStreamAt failed")
	}
	if pb.Written() == 0 {
		t.Error("no bytes written")
	}
}

func TestPacketBuilderWriteResetStreamAtOverflow(t *testing.T) {
	pb := zqic.NewPacketBuilder(make([]byte, 64), 2)
	f := zqic.ResetStreamAtFrame{StreamID: 4, ErrorCode: 0, FinalSize: 1000, ReliableSize: 500}
	if pb.WriteResetStreamAt(f) {
		t.Error("expected overflow failure")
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

// --- H3 Priority ---

func TestH3PriorityDefault(t *testing.T) {
	p := zqic.DefaultH3Priority()
	if p.Urgency != 3 {
		t.Errorf("default urgency = %d, want 3", p.Urgency)
	}
	if p.Incremental {
		t.Error("default incremental should be false")
	}
}

func TestH3PriorityParse(t *testing.T) {
	cases := []struct {
		input string
		u     uint8
		i     bool
	}{
		{"u=0", 0, false},
		{"u=7, i=?1", 7, true},
		{"u=5, i=?0", 5, false},
		{"u=3", 3, false},
		{"i=?1, u=1", 1, true},
		{"u=5, i", 5, true},
		{"u=10, i;flag", 3, true},
		{"u=5, ext=\"value, u=0\"", 5, false},
		{"u=0007, i=?1;p=\"other, i=?0\"", 7, true},
		{"x=(1;a=2 \"u=2, i=?0\"), u=-0, i", 0, true},
		{"u=2, u=1.5, i, i=1", 3, false},
		{"u=2, i, unknown=:YQ==:, date=@-9, ds=%\"%e2%82%ac, i=?0\"", 2, true},
		{"u=5, x=(1", 3, false},
		{"i, u=1, x=\"bad", 3, false},
		{"i, x=:A:", 3, false},
		{"u=4, x=%\"%ff\"", 3, false},
		{"u=4, x=1234567890123456", 3, false},
		{"u=4, server=One/two:key; name=\"A\\\"B\\\\C\", i", 4, true},
		{"u=4, p=*", 4, false},
		{"u=4, i\t,\tx=:YQ:", 4, true},
		{"u=4, ", 3, false},
		{"u=4;=1", 3, false},
		{"u=4, p=:ab?c:", 3, false},
		{"u=4, p=:YQ", 3, false},
		{"u=4, p=\"bad\\q\"", 3, false},
		{"u=4, p=\"\n\"", 3, false},
		{"u=4, p=%\"%x0\"", 3, false},
		{"u=4, p=%\"%", 3, false},
		{"", 3, false},
	}
	for _, tc := range cases {
		p := zqic.ParseH3Priority([]byte(tc.input))
		if p.Urgency != tc.u || p.Incremental != tc.i {
			t.Errorf("ParseH3Priority(%q) = {%d, %v}, want {%d, %v}",
				tc.input, p.Urgency, p.Incremental, tc.u, tc.i)
		}
	}
}

func TestH3PriorityMarshalRoundTrip(t *testing.T) {
	p := zqic.H3Priority{Urgency: 5, Incremental: true}
	buf := make([]byte, 16)
	n := zqic.MarshalH3Priority(buf, p)
	parsed := zqic.ParseH3Priority(buf[:n])
	if parsed.Urgency != 5 || !parsed.Incremental {
		t.Errorf("round trip: got {%d, %v}, want {5, true}", parsed.Urgency, parsed.Incremental)
	}
}

func TestH3PriorityMarshalNoIncremental(t *testing.T) {
	p := zqic.H3Priority{Urgency: 2, Incremental: false}
	buf := make([]byte, 16)
	n := zqic.MarshalH3Priority(buf, p)
	if n != 3 { // "u=2"
		t.Errorf("non-incremental size = %d, want 3", n)
	}
}

func TestH3PriorityUpdateRoundTrip(t *testing.T) {
	f := zqic.H3PriorityUpdateFrame{
		ElementID: 4,
		Priority:  []byte("u=0, i=?1"),
	}
	buf := make([]byte, 64)
	n := zqic.EncodeH3PriorityUpdate(buf, zqic.H3FramePriorityUpdateRequest, f)
	if n == 0 {
		t.Fatal("encode failed")
	}

	// Parse as H3 frame first
	h3f, h3n, err := zqic.ParseH3Frame(buf[:n])
	if err != nil {
		t.Fatalf("ParseH3Frame failed: %v", err)
	}
	if h3n != n {
		t.Errorf("consumed %d, want %d", h3n, n)
	}
	if h3f.Type != zqic.H3FramePriorityUpdateRequest {
		t.Errorf("type = %d, want PRIORITY_UPDATE_REQUEST", h3f.Type)
	}

	// Parse payload
	parsed, err := zqic.ParseH3PriorityUpdate(h3f.Payload)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if parsed.ElementID != 4 {
		t.Errorf("elementID = %d, want 4", parsed.ElementID)
	}
	if string(parsed.Priority) != "u=0, i=?1" {
		t.Errorf("priority = %q, want %q", parsed.Priority, "u=0, i=?1")
	}
}

func TestH3PriorityUpdateInPlace(t *testing.T) {
	const field = "u=5, i=?1"
	for _, tc := range []struct {
		name   string
		typ    zqic.H3FrameType
		id     uint64
		offset int
		header string
	}{
		{"request", zqic.H3FramePriorityUpdateRequest, 4, 0, "\x80\x0f\x07\x00\x0a\x04"},
		{"push", zqic.H3FramePriorityUpdatePush, 64, 5, "\x80\x0f\x07\x01\x0b\x40\x40"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := tc.header + field
			buf := bytes.Repeat([]byte{0xa5}, len(want)+1)
			src := buf[tc.offset:]
			n := zqic.MarshalH3Priority(src, zqic.H3Priority{Urgency: 5, Incremental: true})
			if string(src[:n]) != field {
				t.Fatalf("marshaled field = %q", src[:n])
			}
			update := zqic.H3PriorityUpdateFrame{ElementID: tc.id, Priority: src[:n]}
			before := bytes.Clone(buf)
			if n := zqic.EncodeH3PriorityUpdate(buf[:len(want)-1], tc.typ, update); n != 0 || !bytes.Equal(buf, before) {
				t.Fatalf("short destination returned %d, buffer %x", n, buf)
			}
			n = zqic.EncodeH3PriorityUpdate(buf[:len(want)], tc.typ, update)
			if n != len(want) || string(buf[:n]) != want || buf[len(want)] != 0xa5 {
				t.Fatalf("encoded %d bytes: %x, want %x", n, buf, want)
			}
		})
	}
}

func TestH3PriorityUpdateBorrowedField(t *testing.T) {
	for _, field := range []string{"", "u=5, i"} {
		const settings = "\x04\x00"
		wire := []byte("\x40\x40" + field + settings)
		end := len(wire) - len(settings)
		update, err := zqic.ParseH3PriorityUpdate(wire[:end])
		if err != nil || update.ElementID != 64 || string(update.Priority) != field {
			t.Fatalf("decoded update = %+v, err %v", update, err)
		}
		if len(field) > 0 && &update.Priority[0] != &wire[2] {
			t.Fatal("field does not borrow its input")
		}
		extended := append(update.Priority, '!')
		if string(extended) != field+"!" || string(wire[end:]) != settings {
			t.Errorf("after append: field %q, next frame %x", extended, wire[end:])
		}
	}
}

func TestH3PriorityUpdateInvalidVarints(t *testing.T) {
	cases := []struct {
		name string
		ft   zqic.H3FrameType
		f    zqic.H3PriorityUpdateFrame
	}{
		{
			name: "frame type",
			ft:   zqic.H3FrameType(zqic.MaxVarint + 1),
			f: zqic.H3PriorityUpdateFrame{
				ElementID: 4,
				Priority:  []byte("u=0"),
			},
		},
		{
			name: "element id",
			ft:   zqic.H3FramePriorityUpdateRequest,
			f: zqic.H3PriorityUpdateFrame{
				ElementID: zqic.MaxVarint + 1,
				Priority:  []byte("u=0"),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := make([]byte, 64)
			fillH3TestBuffer(buf)
			n := h3EncodeNoPanic(t, func() int {
				return zqic.EncodeH3PriorityUpdate(buf, tc.ft, tc.f)
			})
			if n != 0 {
				t.Fatalf("encoded invalid PRIORITY_UPDATE: %d, want 0", n)
			}
			if buf[0] != 0xa5 {
				t.Fatalf("buffer mutated on invalid PRIORITY_UPDATE: %#x", buf[0])
			}
		})
	}
}

func TestH3PriorityUpdateTruncated(t *testing.T) {
	_, err := zqic.ParseH3PriorityUpdate(nil)
	if err == nil {
		t.Error("expected truncation error for nil payload")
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

func BenchmarkMarshalH3Priority(b *testing.B) {
	p := zqic.H3Priority{Urgency: 3, Incremental: true}
	buf := make([]byte, 16)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		zqic.MarshalH3Priority(buf, p)
	}
}

func BenchmarkParseH3Priority(b *testing.B) {
	data := []byte("u=3, i=?1")
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		zqic.ParseH3Priority(data)
	}
}
