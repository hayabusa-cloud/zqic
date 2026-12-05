// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

// --- Varint tests ---

func TestVarintRoundTrip(t *testing.T) {
	cases := []uint64{
		0, 1, 63, 64, 16383, 16384,
		1073741823, 1073741824,
		4611686018427387903, // MaxVarint
	}
	for _, v := range cases {
		b := zqic.AppendVarint(nil, v)
		got, n := zqic.ConsumeVarint(b)
		if n == 0 {
			t.Fatalf("ConsumeVarint failed for %d", v)
		}
		if got != v {
			t.Fatalf("round-trip %d → %d", v, got)
		}
	}
}

func TestVarintRFCVectors(t *testing.T) {
	// RFC 9000 §A.1 test vectors.
	cases := []struct {
		decoded uint64
		encoded []byte
	}{
		{37, []byte{0x25}},
		{15293, []byte{0x7b, 0xbd}},
		{494878333, []byte{0x9d, 0x7f, 0x3e, 0x7d}},
		{151288809941952652, []byte{0xc2, 0x19, 0x7c, 0x5e, 0xff, 0x14, 0xe8, 0x8c}},
	}
	for _, tc := range cases {
		got := zqic.AppendVarint(nil, tc.decoded)
		if !bytes.Equal(got, tc.encoded) {
			t.Fatalf("encode %d: got %x, want %x", tc.decoded, got, tc.encoded)
		}
		v, n := zqic.ConsumeVarint(tc.encoded)
		if n != len(tc.encoded) {
			t.Fatalf("decode %x: consumed %d, want %d", tc.encoded, n, len(tc.encoded))
		}
		if v != tc.decoded {
			t.Fatalf("decode %x: got %d, want %d", tc.encoded, v, tc.decoded)
		}
	}
}

func TestVarintLen(t *testing.T) {
	cases := []struct {
		val  uint64
		want int
	}{
		{0, 1}, {63, 1}, {64, 2}, {16383, 2},
		{16384, 4}, {1073741823, 4},
		{1073741824, 8}, {zqic.MaxVarint, 8},
		{zqic.MaxVarint + 1, -1},
	}
	for _, tc := range cases {
		got := zqic.VarintLen(tc.val)
		if got != tc.want {
			t.Fatalf("VarintLen(%d)=%d, want %d", tc.val, got, tc.want)
		}
	}
}

func TestConsumeVarintEmpty(t *testing.T) {
	v, n := zqic.ConsumeVarint(nil)
	if n != 0 || v != 0 {
		t.Fatal("expected (0,0) for empty input")
	}
}

func TestConsumeVarintTruncated(t *testing.T) {
	// 2-byte varint but only 1 byte provided
	_, n := zqic.ConsumeVarint([]byte{0x40})
	if n != 0 {
		t.Fatal("expected 0 consumed for truncated 2-byte varint")
	}

	// 4-byte varint, only 2 bytes
	_, n = zqic.ConsumeVarint([]byte{0x80, 0x00})
	if n != 0 {
		t.Fatal("expected 0 consumed for truncated 4-byte varint")
	}

	// 8-byte varint, only 4 bytes
	_, n = zqic.ConsumeVarint([]byte{0xc0, 0x00, 0x00, 0x00})
	if n != 0 {
		t.Fatal("expected 0 consumed for truncated 8-byte varint")
	}
}

func TestAppendVarintPanicsOutOfRange(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic")
		}
	}()
	zqic.AppendVarint(nil, zqic.MaxVarint+1)
}

// --- Frame tests ---

func TestParseFramePadding(t *testing.T) {
	f, n, err := zqic.ParseFrame([]byte{0x00})
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 || f.Type != zqic.FramePadding {
		t.Fatalf("type=%d consumed=%d", f.Type, n)
	}
}

func TestParseFramePing(t *testing.T) {
	f, n, err := zqic.ParseFrame([]byte{0x01})
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 || f.Type != zqic.FramePing {
		t.Fatalf("type=%d consumed=%d", f.Type, n)
	}
}

func TestParseFrameHandshakeDone(t *testing.T) {
	f, n, err := zqic.ParseFrame([]byte{0x1e})
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 || f.Type != zqic.FrameHandshakeDone {
		t.Fatalf("type=%d consumed=%d", f.Type, n)
	}
}

func TestParseFrameACK(t *testing.T) {
	// ACK: largest=10, delay=5, range_count=1, first_range=3, gap=1, range=2
	b := []byte{0x02}
	b = zqic.AppendVarint(b, 10) // largest
	b = zqic.AppendVarint(b, 5)  // delay
	b = zqic.AppendVarint(b, 1)  // range count
	b = zqic.AppendVarint(b, 3)  // first range
	b = zqic.AppendVarint(b, 1)  // gap
	b = zqic.AppendVarint(b, 2)  // range

	f, n, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(b) {
		t.Fatalf("consumed=%d want=%d", n, len(b))
	}
	if f.LargestAcked != 10 || f.AckDelay != 5 {
		t.Fatalf("largest=%d delay=%d", f.LargestAcked, f.AckDelay)
	}
	if f.NumAckRanges() != 2 {
		t.Fatalf("ranges=%d", f.NumAckRanges())
	}
	if f.AckRange(0).Range != 3 {
		t.Fatalf("first range=%d", f.AckRange(0).Range)
	}
	if f.AckRange(1).Gap != 1 || f.AckRange(1).Range != 2 {
		t.Fatalf("gap=%d range=%d", f.AckRange(1).Gap, f.AckRange(1).Range)
	}
}

func TestParseFrameACKECN(t *testing.T) {
	b := []byte{0x03}
	b = zqic.AppendVarint(b, 5)  // largest
	b = zqic.AppendVarint(b, 2)  // delay
	b = zqic.AppendVarint(b, 0)  // range count
	b = zqic.AppendVarint(b, 1)  // first range
	b = zqic.AppendVarint(b, 10) // ECT(0)
	b = zqic.AppendVarint(b, 20) // ECT(1)
	b = zqic.AppendVarint(b, 30) // ECN-CE

	f, _, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if f.Type != zqic.FrameACKECN {
		t.Fatalf("type=%d", f.Type)
	}
	if f.ECT0 != 10 || f.ECT1 != 20 || f.ECNCE != 30 {
		t.Fatalf("ECN: %d %d %d", f.ECT0, f.ECT1, f.ECNCE)
	}
}

func TestParseFrameResetStream(t *testing.T) {
	b := []byte{0x04}
	b = zqic.AppendVarint(b, 4)    // stream ID
	b = zqic.AppendVarint(b, 0x0a) // error code
	b = zqic.AppendVarint(b, 1000) // final size

	f, _, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if f.StreamID != 4 || f.ErrorCode != 0x0a || f.FinalSize != 1000 {
		t.Fatalf("stream=%d error=%d final=%d", f.StreamID, f.ErrorCode, f.FinalSize)
	}
}

func TestParseFrameStopSending(t *testing.T) {
	b := []byte{0x05}
	b = zqic.AppendVarint(b, 8)    // stream ID
	b = zqic.AppendVarint(b, 0x03) // error code

	f, _, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if f.StreamID != 8 || f.ErrorCode != 0x03 {
		t.Fatalf("stream=%d error=%d", f.StreamID, f.ErrorCode)
	}
}

func TestParseFrameCrypto(t *testing.T) {
	payload := []byte("crypto data")
	b := []byte{0x06}
	b = zqic.AppendVarint(b, 0)                    // offset
	b = zqic.AppendVarint(b, uint64(len(payload))) // length
	b = append(b, payload...)

	f, n, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(b) {
		t.Fatalf("consumed=%d", n)
	}
	if !bytes.Equal(f.Data, payload) {
		t.Fatalf("data=%q", f.Data)
	}
}

func TestParseFrameNewToken(t *testing.T) {
	token := []byte{0xde, 0xad, 0xbe, 0xef}
	b := []byte{0x07}
	b = zqic.AppendVarint(b, uint64(len(token)))
	b = append(b, token...)

	f, n, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(b) {
		t.Fatalf("consumed=%d", n)
	}
	if !bytes.Equal(f.Data, token) {
		t.Fatalf("token=%x", f.Data)
	}
}

func TestParseFrameStreamWithAll(t *testing.T) {
	// STREAM frame: FIN=1, LEN=1, OFF=1 → type 0x0f
	payload := []byte("stream data")
	b := []byte{0x0f}
	b = zqic.AppendVarint(b, 4)                    // stream ID
	b = zqic.AppendVarint(b, 100)                  // offset
	b = zqic.AppendVarint(b, uint64(len(payload))) // length
	b = append(b, payload...)

	f, n, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(b) {
		t.Fatalf("consumed=%d", n)
	}
	if f.StreamID != 4 || f.Offset != 100 || !f.Fin {
		t.Fatalf("stream=%d offset=%d fin=%v", f.StreamID, f.Offset, f.Fin)
	}
	if !bytes.Equal(f.Data, payload) {
		t.Fatalf("data=%q", f.Data)
	}
}

func TestParseFrameStreamNoLenNoOff(t *testing.T) {
	// Type 0x08: no offset, no length, no fin
	payload := []byte("rest of packet")
	b := []byte{0x08}
	b = zqic.AppendVarint(b, 0) // stream ID
	b = append(b, payload...)

	f, n, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(b) {
		t.Fatalf("consumed=%d, want=%d", n, len(b))
	}
	if !bytes.Equal(f.Data, payload) {
		t.Fatalf("data=%q", f.Data)
	}
}

func TestParseFrameMaxData(t *testing.T) {
	b := []byte{0x10}
	b = zqic.AppendVarint(b, 65536)

	f, _, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if f.Length != 65536 {
		t.Fatalf("max_data=%d", f.Length)
	}
}

func TestParseFrameMaxStreamData(t *testing.T) {
	b := []byte{0x11}
	b = zqic.AppendVarint(b, 4)    // stream ID
	b = zqic.AppendVarint(b, 8192) // max

	f, _, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if f.StreamID != 4 || f.Length != 8192 {
		t.Fatalf("stream=%d max=%d", f.StreamID, f.Length)
	}
}

func TestParseFrameMaxStreamsBidi(t *testing.T) {
	b := []byte{0x12}
	b = zqic.AppendVarint(b, 100)

	f, _, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if f.StreamID != 100 {
		t.Fatalf("max_streams=%d", f.StreamID)
	}
}

func TestParseFrameMaxStreamsUni(t *testing.T) {
	b := []byte{0x13}
	b = zqic.AppendVarint(b, 50)

	f, _, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if f.StreamID != 50 {
		t.Fatalf("max_streams=%d", f.StreamID)
	}
}

func TestParseFrameDataBlocked(t *testing.T) {
	b := []byte{0x14}
	b = zqic.AppendVarint(b, 4096)

	f, _, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if f.Length != 4096 {
		t.Fatalf("limit=%d", f.Length)
	}
}

func TestParseFrameStreamDataBlocked(t *testing.T) {
	b := []byte{0x15}
	b = zqic.AppendVarint(b, 8) // stream ID
	b = zqic.AppendVarint(b, 2048)

	f, _, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if f.StreamID != 8 || f.Length != 2048 {
		t.Fatalf("stream=%d limit=%d", f.StreamID, f.Length)
	}
}

func TestFrameParsedFrameProjection(t *testing.T) {
	parse := func(t *testing.T, b []byte) zqic.ParsedFrame {
		t.Helper()
		f, n, err := zqic.ParseFrame(b)
		if err != nil {
			t.Fatal(err)
		}
		if n != len(b) {
			t.Fatalf("consumed=%d, want=%d", n, len(b))
		}
		return f.ParsedFrame()
	}

	b := []byte{byte(zqic.FrameMaxData)}
	b = zqic.AppendVarint(b, 65536)
	if pf := parse(t, b); pf.MaxData != 65536 {
		t.Fatalf("MAX_DATA projected MaxData=%d", pf.MaxData)
	}

	b = []byte{byte(zqic.FrameMaxStreamData)}
	b = zqic.AppendVarint(b, 4)
	b = zqic.AppendVarint(b, 8192)
	if pf := parse(t, b); pf.StreamID != 4 || pf.MaxStreamData != 8192 {
		t.Fatalf("MAX_STREAM_DATA projected stream=%d max=%d", pf.StreamID, pf.MaxStreamData)
	}

	b = []byte{byte(zqic.FrameDataBlocked)}
	b = zqic.AppendVarint(b, 4096)
	if pf := parse(t, b); pf.MaxData != 4096 {
		t.Fatalf("DATA_BLOCKED projected MaxData=%d", pf.MaxData)
	}

	b = []byte{byte(zqic.FrameStreamDataBlocked)}
	b = zqic.AppendVarint(b, 8)
	b = zqic.AppendVarint(b, 2048)
	if pf := parse(t, b); pf.StreamID != 8 || pf.MaxData != 2048 {
		t.Fatalf("STREAM_DATA_BLOCKED projected stream=%d max=%d", pf.StreamID, pf.MaxData)
	}

	cid := []byte{0x01, 0x02, 0x03, 0x04}
	resetToken := [16]byte{1, 1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 1, 2, 3, 4}
	b = []byte{byte(zqic.FrameNewConnectionID)}
	b = zqic.AppendVarint(b, 3)
	b = zqic.AppendVarint(b, 1)
	b = append(b, byte(len(cid)))
	b = append(b, cid...)
	b = append(b, resetToken[:]...)
	if pf := parse(t, b); pf.Sequence != 3 || pf.RetirePrior != 1 || !bytes.Equal(pf.Data, cid) || pf.ResetToken != resetToken {
		t.Fatalf("NEW_CONNECTION_ID projected seq=%d retire=%d data=%x token=%x", pf.Sequence, pf.RetirePrior, pf.Data, pf.ResetToken)
	}

	challenge := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	b = []byte{byte(zqic.FramePathChallenge)}
	b = append(b, challenge...)
	if pf := parse(t, b); !bytes.Equal(pf.Data, challenge) {
		t.Fatalf("PATH_CHALLENGE projected data=%x", pf.Data)
	}

	reason := []byte("bad frame")
	b = []byte{byte(zqic.FrameConnectionClose)}
	b = zqic.AppendVarint(b, 0x07)
	b = zqic.AppendVarint(b, 0x06)
	b = zqic.AppendVarint(b, uint64(len(reason)))
	b = append(b, reason...)
	if pf := parse(t, b); pf.ErrorCode != 0x07 || !bytes.Equal(pf.Reason, reason) {
		t.Fatalf("CONNECTION_CLOSE projected error=%d reason=%q", pf.ErrorCode, pf.Reason)
	}

	ackFreq := zqic.AckFreqFrame{
		SequenceNumber:        9,
		AckElicitingThreshold: 4,
		RequestMaxAckDelay:    2000,
		ReorderingThreshold:   6,
	}
	b = make([]byte, zqic.AckFreqFrameSize(ackFreq))
	zqic.EncodeAckFreqFrame(b, ackFreq)
	if pf := parse(t, b); !pf.HasAckFreq || pf.AckFreqValue != ackFreq {
		t.Fatalf("ACK_FREQUENCY projected has=%v value=%+v", pf.HasAckFreq, pf.AckFreqValue)
	}

	b = []byte{byte(zqic.FrameACK)}
	b = zqic.AppendVarint(b, 10)
	b = zqic.AppendVarint(b, 5)
	b = zqic.AppendVarint(b, 0)
	b = zqic.AppendVarint(b, 3)
	pf := parse(t, b)
	if !pf.HasAckFrame || pf.AckFrameValue.LargestAcked != 10 || pf.AckFrameValue.NumRanges() != 1 {
		t.Fatalf("ACK projected has=%v value=%+v", pf.HasAckFrame, pf.AckFrameValue)
	}
}

func TestFrameParsedFrameInvalidACKProjectionError(t *testing.T) {
	b := []byte{byte(zqic.FrameACK)}
	b = zqic.AppendVarint(b, 10)
	b = zqic.AppendVarint(b, 0)
	b = zqic.AppendVarint(b, 0)
	b = zqic.AppendVarint(b, 11)
	f, _, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	pf, err := f.ParsedFrameChecked()
	if !errors.Is(err, zqic.ErrFrameEncoding) {
		t.Fatalf("ParsedFrameChecked err=%v, want ErrFrameEncoding", err)
	}
	if !errors.Is(pf.Err, zqic.ErrFrameEncoding) {
		t.Fatalf("ParsedFrameChecked pf.Err=%v, want ErrFrameEncoding", pf.Err)
	}
	if pf := f.ParsedFrame(); !errors.Is(pf.Err, zqic.ErrFrameEncoding) {
		t.Fatalf("ParsedFrame pf.Err=%v, want ErrFrameEncoding", pf.Err)
	}
}

func TestParsedFrameCheckedStreamOffsetLengthBeyondMaxVarint(t *testing.T) {
	f := zqic.Frame{
		Type:   zqic.FrameStream,
		Offset: zqic.MaxVarint,
		Data:   []byte{1},
	}
	pf, err := f.ParsedFrameChecked()
	if !errors.Is(err, zqic.ErrFrameEncoding) {
		t.Fatalf("ParsedFrameChecked err=%v, want ErrFrameEncoding", err)
	}
	if !errors.Is(pf.Err, zqic.ErrFrameEncoding) {
		t.Fatalf("ParsedFrameChecked pf.Err=%v, want ErrFrameEncoding", pf.Err)
	}
	if pf := f.ParsedFrame(); !errors.Is(pf.Err, zqic.ErrFrameEncoding) {
		t.Fatalf("ParsedFrame pf.Err=%v, want ErrFrameEncoding", pf.Err)
	}
}

func TestParseFrameStreamLimitAboveMaxStreamsLimit(t *testing.T) {
	for _, ft := range []zqic.FrameType{
		zqic.FrameMaxStreamsBidi,
		zqic.FrameMaxStreamsUni,
		zqic.FrameStreamsBlockedBidi,
		zqic.FrameStreamsBlockedUni,
	} {
		buf := zqic.AppendVarint([]byte{byte(ft)}, zqic.MaxStreamsLimit+1)
		_, _, err := zqic.ParseFrame(buf)
		if !errors.Is(err, zqic.ErrFrameEncoding) {
			t.Fatalf("ParseFrame(%#x) err=%v, want ErrFrameEncoding", ft, err)
		}
	}
}

func TestParsedFrameCheckedStreamLimitAboveMaxStreamsLimit(t *testing.T) {
	for _, ft := range []zqic.FrameType{
		zqic.FrameMaxStreamsBidi,
		zqic.FrameMaxStreamsUni,
		zqic.FrameStreamsBlockedBidi,
		zqic.FrameStreamsBlockedUni,
	} {
		f := zqic.Frame{Type: ft, StreamID: zqic.MaxStreamsLimit + 1}
		pf, err := f.ParsedFrameChecked()
		if !errors.Is(err, zqic.ErrFrameEncoding) {
			t.Fatalf("ParsedFrameChecked(%#x) err=%v, want ErrFrameEncoding", ft, err)
		}
		if !errors.Is(pf.Err, zqic.ErrFrameEncoding) {
			t.Fatalf("ParsedFrameChecked(%#x) pf.Err=%v, want ErrFrameEncoding", ft, pf.Err)
		}
	}
}

func TestConnOnPacketReceivedParsedFrameProjection(t *testing.T) {
	c := zqic.NewConn(nil, 1024, 10, 10)
	b := []byte{byte(zqic.FrameMaxData)}
	b = zqic.AppendVarint(b, 65536)
	f, _, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	c.OnPacketReceived(0, []zqic.ParsedFrame{f.ParsedFrame()}, time.Now())
	if got := c.FlowCtrl.MaxData(); got != 1024 {
		t.Fatalf("receive MaxData=%d, want 1024", got)
	}
	if got := c.SendFlowCtrl.MaxData(); got != 65536 {
		t.Fatalf("send MaxData=%d, want 65536", got)
	}
}

func TestConnOnPacketReceivedParsedInvalidACKCloses(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 1024, 10, 10)
	b := []byte{byte(zqic.FrameACK)}
	b = zqic.AppendVarint(b, 10)
	b = zqic.AppendVarint(b, 0)
	b = zqic.AppendVarint(b, 0)
	b = zqic.AppendVarint(b, 11)
	f, _, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	c.OnPacketReceived(0, []zqic.ParsedFrame{f.ParsedFrame()}, time.Now())
	if !h.connClosed || h.closeCode != uint64(zqic.FrameEncodingError) {
		t.Fatalf("close code=%d closed=%v, want FrameEncodingError", h.closeCode, h.connClosed)
	}
	if c.State != zqic.ConnClosing {
		t.Fatalf("state=%v, want ConnClosing", c.State)
	}
}

func TestConnMaxDataDoesNotRaiseReceiveCredit(t *testing.T) {
	h := &testHandler{}
	c := zqic.NewConn(h, 4, 10, 10)
	c.OnPacketReceived(0, []zqic.ParsedFrame{
		{Type: zqic.FrameMaxData, MaxData: 1 << 20},
	}, time.Now())
	c.OnPacketReceived(1, []zqic.ParsedFrame{{
		Type:     zqic.FrameStream,
		StreamID: 0,
		Offset:   0,
		Data:     []byte("12345"),
	}}, time.Now())
	if !h.connClosed || h.closeCode != uint64(zqic.FlowControlError) {
		t.Fatalf("close code=%d closed=%v, want FlowControlError", h.closeCode, h.connClosed)
	}
	if len(h.streamData) != 0 {
		t.Fatalf("delivered %q after receive credit violation", h.streamData)
	}
}

func TestConnSendStreamUsesMaxDataSendCredit(t *testing.T) {
	c := zqic.NewConn(nil, 4, 10, 10)
	c.SetPeerStreamDataLimits(0, 8, 0)
	if c.SendStream(1, 0, []byte("12345"), false) {
		t.Fatal("SendStream accepted data beyond peer connection credit")
	}
	c.OnPacketReceived(0, []zqic.ParsedFrame{
		{Type: zqic.FrameMaxData, MaxData: 8},
	}, time.Now())
	if !c.SendStream(1, 0, []byte("12345"), false) {
		t.Fatal("SendStream rejected after peer MAX_DATA raised send credit")
	}
}

func TestParseFrameStreamsBlockedBidi(t *testing.T) {
	b := []byte{0x16}
	b = zqic.AppendVarint(b, 10)

	f, _, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if f.StreamID != 10 {
		t.Fatalf("limit=%d", f.StreamID)
	}
}

func TestParseFrameStreamsBlockedUni(t *testing.T) {
	b := []byte{0x17}
	b = zqic.AppendVarint(b, 5)

	f, _, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if f.StreamID != 5 {
		t.Fatalf("limit=%d", f.StreamID)
	}
}

func TestParseFrameNewConnectionID(t *testing.T) {
	cid := []byte{0x01, 0x02, 0x03, 0x04}
	resetToken := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

	b := []byte{0x18}
	b = zqic.AppendVarint(b, 1) // sequence
	b = zqic.AppendVarint(b, 0) // retire prior
	b = append(b, byte(len(cid)))
	b = append(b, cid...)
	b = append(b, resetToken[:]...)

	f, n, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(b) {
		t.Fatalf("consumed=%d", n)
	}
	if f.Sequence != 1 || f.RetirePrior != 0 {
		t.Fatalf("seq=%d retire=%d", f.Sequence, f.RetirePrior)
	}
	if !bytes.Equal(f.ConnID, cid) {
		t.Fatalf("cid=%x", f.ConnID)
	}
	if f.ResetToken != resetToken {
		t.Fatalf("token=%x", f.ResetToken)
	}
}

func TestParseFrameRetireConnectionID(t *testing.T) {
	b := []byte{0x19}
	b = zqic.AppendVarint(b, 3) // sequence

	f, _, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if f.Sequence != 3 {
		t.Fatalf("seq=%d", f.Sequence)
	}
}

func TestParseFramePathChallenge(t *testing.T) {
	data := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	b := []byte{0x1a}
	b = append(b, data[:]...)

	f, n, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if n != 9 {
		t.Fatalf("consumed=%d", n)
	}
	if f.PathData != data {
		t.Fatalf("data=%x", f.PathData)
	}
}

func TestParseFramePathResponse(t *testing.T) {
	data := [8]byte{8, 7, 6, 5, 4, 3, 2, 1}
	b := []byte{0x1b}
	b = append(b, data[:]...)

	f, _, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if f.PathData != data {
		t.Fatalf("data=%x", f.PathData)
	}
}

func TestParseFrameConnectionClose(t *testing.T) {
	reason := []byte("bad frame")
	b := []byte{0x1c}
	b = zqic.AppendVarint(b, 0x07) // FRAME_ENCODING_ERROR
	b = zqic.AppendVarint(b, 0x06) // triggering frame type
	b = zqic.AppendVarint(b, uint64(len(reason)))
	b = append(b, reason...)

	f, n, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(b) {
		t.Fatalf("consumed=%d", n)
	}
	if f.ErrorCode != 0x07 || f.FrameTypeVal != 0x06 {
		t.Fatalf("error=%d frametype=%d", f.ErrorCode, f.FrameTypeVal)
	}
	if !bytes.Equal(f.ReasonPhrase, reason) {
		t.Fatalf("reason=%q", f.ReasonPhrase)
	}
}

func TestParseFrameApplicationClose(t *testing.T) {
	reason := []byte("done")
	b := []byte{0x1d}
	b = zqic.AppendVarint(b, 0x100) // app error
	b = zqic.AppendVarint(b, uint64(len(reason)))
	b = append(b, reason...)

	f, n, err := zqic.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(b) {
		t.Fatalf("consumed=%d", n)
	}
	if f.ErrorCode != 0x100 {
		t.Fatalf("error=%d", f.ErrorCode)
	}
	if !bytes.Equal(f.ReasonPhrase, reason) {
		t.Fatalf("reason=%q", f.ReasonPhrase)
	}
}

func TestParseFrameEmpty(t *testing.T) {
	_, _, err := zqic.ParseFrame(nil)
	if err == nil {
		t.Fatal("expected error for empty input")
	}
}

func TestParseFrameUnknownType(t *testing.T) {
	b := zqic.AppendVarint(nil, 0xff)
	_, _, err := zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error for unknown frame type")
	}
}

func TestFrameTypeIsStream(t *testing.T) {
	for ft := zqic.FrameType(0x08); ft <= 0x0f; ft++ {
		if !ft.IsStream() {
			t.Fatalf("0x%02x should be stream", ft)
		}
	}
	if zqic.FrameType(0x07).IsStream() {
		t.Fatal("0x07 should not be stream")
	}
	if zqic.FrameType(0x10).IsStream() {
		t.Fatal("0x10 should not be stream")
	}
}

func TestFrameTypeStreamFlags(t *testing.T) {
	// 0x08: base (no flags)
	fin, hasLen, hasOff := zqic.FrameType(0x08).StreamFlags()
	if fin || hasLen || hasOff {
		t.Fatal("0x08 should have no flags")
	}
	// 0x0f: all flags
	fin, hasLen, hasOff = zqic.FrameType(0x0f).StreamFlags()
	if !fin || !hasLen || !hasOff {
		t.Fatal("0x0f should have all flags")
	}
}

func TestParseFrameNewConnectionIDTooLong(t *testing.T) {
	b := []byte{0x18}
	b = zqic.AppendVarint(b, 1)
	b = zqic.AppendVarint(b, 0)
	b = append(b, 21) // CID length > 20
	b = append(b, make([]byte, 37)...)

	_, _, err := zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected CID length error")
	}
}

func TestParseFrameNewConnectionIDZeroLength(t *testing.T) {
	b := []byte{0x18}
	b = zqic.AppendVarint(b, 1)
	b = zqic.AppendVarint(b, 0)
	b = append(b, 0)
	b = append(b, make([]byte, 16)...)

	_, _, err := zqic.ParseFrame(b)
	if !errors.Is(err, zqic.ErrCIDLength) {
		t.Fatalf("err=%v, want ErrCIDLength", err)
	}
}

func TestParseFrameNewConnectionIDRetirePriorExceedsSequence(t *testing.T) {
	b := []byte{0x18}
	b = zqic.AppendVarint(b, 1)
	b = zqic.AppendVarint(b, 2)
	b = append(b, 1, 0x40)
	b = append(b, make([]byte, 16)...)

	_, _, err := zqic.ParseFrame(b)
	if !errors.Is(err, zqic.ErrFrameEncoding) {
		t.Fatalf("err=%v, want ErrFrameEncoding", err)
	}
}

func TestParseFrameStreamDataExceedsPacket(t *testing.T) {
	// STREAM with length=100 but only 5 bytes of data
	b := []byte{0x0a}           // STREAM + LEN
	b = zqic.AppendVarint(b, 0) // stream ID
	b = zqic.AppendVarint(b, 100)
	b = append(b, []byte("short")...)

	_, _, err := zqic.ParseFrame(b)
	if !errors.Is(err, iox.ErrWouldBlock) {
		t.Fatalf("err=%v want ErrWouldBlock", err)
	}
}

func TestParseFrameStreamOffsetLengthBeyondMaxVarint(t *testing.T) {
	b := []byte{0x0e}           // STREAM + OFF + LEN
	b = zqic.AppendVarint(b, 0) // stream ID
	b = zqic.AppendVarint(b, zqic.MaxVarint)
	b = zqic.AppendVarint(b, 1)
	b = append(b, 1)

	_, _, err := zqic.ParseFrame(b)
	if !errors.Is(err, zqic.ErrFrameEncoding) {
		t.Fatalf("err=%v want ErrFrameEncoding", err)
	}
}

// --- Packet header tests ---

func TestParseLongHeaderInitial(t *testing.T) {
	dcid := []byte{0x01, 0x02, 0x03, 0x04}
	scid := []byte{0x05, 0x06, 0x07, 0x08}

	b := []byte{0xc0}                     // long header, Initial, pn_len=1
	b = append(b, 0x00, 0x00, 0x00, 0x01) // version 1
	b = append(b, byte(len(dcid)))        // DCID len
	b = append(b, dcid...)                // DCID
	b = append(b, byte(len(scid)))        // SCID len
	b = append(b, scid...)                // SCID
	b = zqic.AppendVarint(b, 0)           // token length
	b = zqic.AppendVarint(b, 100)         // payload length
	b = append(b, 0x00)                   // packet number (placeholder)

	h, pos, err := zqic.ParseLongHeader(b)
	if err != nil {
		t.Fatal(err)
	}
	if h.Form != zqic.HeaderLong || h.Type != zqic.PacketInitial {
		t.Fatalf("form=%d type=%d", h.Form, h.Type)
	}
	if h.Version != 0x00000001 {
		t.Fatalf("version=%x", h.Version)
	}
	if !bytes.Equal(h.DCID, dcid) {
		t.Fatalf("dcid=%x", h.DCID)
	}
	if !bytes.Equal(h.SCID, scid) {
		t.Fatalf("scid=%x", h.SCID)
	}
	if h.PayloadLen != 100 {
		t.Fatalf("payload_len=%d", h.PayloadLen)
	}
	if pos != h.PacketNumOff {
		t.Fatalf("pos=%d pn_off=%d", pos, h.PacketNumOff)
	}
}

func TestParseLongHeaderHandshake(t *testing.T) {
	// Handshake packet type (0x02 in 2-bit field) → first byte: 0xe0 | pn_len
	b := []byte{0xe0}                     // long + Handshake + pn_len=1
	b = append(b, 0x00, 0x00, 0x00, 0x01) // version 1
	b = append(b, 0x04)                   // DCID len
	b = append(b, 0x01, 0x02, 0x03, 0x04)
	b = append(b, 0x04) // SCID len
	b = append(b, 0x05, 0x06, 0x07, 0x08)
	b = zqic.AppendVarint(b, 50) // payload length

	h, _, err := zqic.ParseLongHeader(b)
	if err != nil {
		t.Fatal(err)
	}
	if h.Type != zqic.PacketHandshake {
		t.Fatalf("type=%d", h.Type)
	}
}

func TestParseLongHeaderWithToken(t *testing.T) {
	token := []byte{0xaa, 0xbb, 0xcc}
	b := []byte{0xc0}
	b = append(b, 0x00, 0x00, 0x00, 0x01)
	b = append(b, 0x04, 0x01, 0x02, 0x03, 0x04)  // DCID
	b = append(b, 0x04, 0x05, 0x06, 0x07, 0x08)  // SCID
	b = zqic.AppendVarint(b, uint64(len(token))) // token length
	b = append(b, token...)
	b = zqic.AppendVarint(b, 100) // payload length

	h, _, err := zqic.ParseLongHeader(b)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(h.Token, token) {
		t.Fatalf("token=%x", h.Token)
	}
}

func TestParseLongHeaderTruncated(t *testing.T) {
	_, _, err := zqic.ParseLongHeader([]byte{0xc0, 0x00})
	if err == nil {
		t.Fatal("expected truncation error")
	}
}

func TestParseLongHeaderCIDTooLong(t *testing.T) {
	b := []byte{0xc0}
	b = append(b, 0x00, 0x00, 0x00, 0x01)
	b = append(b, 21) // DCID len > 20
	b = append(b, make([]byte, 21)...)

	_, _, err := zqic.ParseLongHeader(b)
	if err == nil {
		t.Fatal("expected CID length error")
	}
}

func TestParseShortHeader(t *testing.T) {
	dcid := []byte{0x01, 0x02, 0x03, 0x04}
	b := []byte{0x40} // short header, pn_len=1
	b = append(b, dcid...)
	b = append(b, 0x01) // packet number placeholder

	h, pos, err := zqic.ParseShortHeader(b, 4)
	if err != nil {
		t.Fatal(err)
	}
	if h.Form != zqic.HeaderShort || h.Type != zqic.PacketOneRTT {
		t.Fatalf("form=%d type=%d", h.Form, h.Type)
	}
	if !bytes.Equal(h.DCID, dcid) {
		t.Fatalf("dcid=%x", h.DCID)
	}
	if pos != 5 {
		t.Fatalf("pos=%d", pos)
	}
}

func TestParseShortHeaderTruncated(t *testing.T) {
	_, _, err := zqic.ParseShortHeader([]byte{0x40}, 4)
	if err == nil {
		t.Fatal("expected truncation error")
	}
}

func TestIsLongHeader(t *testing.T) {
	if !zqic.IsLongHeader(0xc0) {
		t.Fatal("0xc0 should be long header")
	}
	if zqic.IsLongHeader(0x40) {
		t.Fatal("0x40 should not be long header")
	}
}

func TestVersionConfig(t *testing.T) {
	v1 := zqic.VersionConfig1()
	if v1.Version != zqic.Version1 {
		t.Fatalf("v1 version=%#x", v1.Version)
	}
	// RFC 9001 §5.2: initial salt first byte is 0x38
	if v1.InitSalt[0] != 0x38 {
		t.Fatalf("v1 salt[0]=%#x", v1.InitSalt[0])
	}

	v2 := zqic.VersionConfig2()
	if v2.Version != zqic.Version2 {
		t.Fatalf("v2 version=%#x", v2.Version)
	}
	// RFC 9369 §3.1: initial salt first byte is 0x0d
	if v2.InitSalt[0] != 0x0d {
		t.Fatalf("v2 salt[0]=%#x", v2.InitSalt[0])
	}
	if v2.Version != 0x6b3343cf {
		t.Fatalf("v2 wire version=%#x want 0x6b3343cf", v2.Version)
	}
}

func TestVersionConfigFor(t *testing.T) {
	if vc, ok := zqic.VersionConfigFor(zqic.Version1); !ok || vc.Version != zqic.Version1 {
		t.Fatal("v1 lookup failed")
	}
	if vc, ok := zqic.VersionConfigFor(zqic.Version2); !ok || vc.Version != zqic.Version2 {
		t.Fatal("v2 lookup failed")
	}
	if _, ok := zqic.VersionConfigFor(0xdeadbeef); ok {
		t.Fatal("unknown version should not match")
	}
}
