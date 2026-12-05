// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"testing"

	"code.hybscloud.com/zqic"
)

func TestPacketBuilderBasic(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	if pb.Written() != 0 {
		t.Fatal("should start at 0")
	}
	if pb.Remaining() != 1200 {
		t.Fatalf("remaining=%d", pb.Remaining())
	}
}

func TestPacketBuilderOverlappingPayload(t *testing.T) {
	payload := []byte("payload")
	for _, tc := range []struct {
		name   string
		header []byte
		write  func(*zqic.PacketBuilder, []byte) bool
	}{
		{"crypto", []byte{0x06, 0x40, 0x40, 7}, func(b *zqic.PacketBuilder, p []byte) bool { return b.WriteCrypto(64, p) }},
		{"stream", []byte{0x0f, 0, 0x40, 0x40, 7}, func(b *zqic.PacketBuilder, p []byte) bool { return b.WriteStream(0, 64, p, true) }},
		{"close", []byte{0x1c, 0x40, 0x40, 0, 7}, func(b *zqic.PacketBuilder, p []byte) bool { return b.WriteConnectionClose(64, p) }},
		{"datagram", []byte{0x31, 7}, (*zqic.PacketBuilder).WriteDatagram},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := append([]byte{0x01}, tc.header...)
			want = append(want, payload...)
			buf := make([]byte, len(want))
			b := zqic.NewPacketBuilder(buf, len(buf))
			b.WritePing()
			copy(buf[1:], payload)
			if !tc.write(b, buf[1:1+len(payload)]) || !bytes.Equal(b.Bytes(), want) {
				t.Fatalf("packet %x, want %x", b.Bytes(), want)
			}
		})
	}
}

func TestPacketBuilderClampsMaxSizeToBackingBuffer(t *testing.T) {
	pb := zqic.NewPacketBuilder(make([]byte, 1), 1200)
	if pb.Remaining() != 1 {
		t.Fatalf("remaining=%d want 1", pb.Remaining())
	}
	if !pb.WritePing() {
		t.Fatal("write ping failed")
	}
	if pb.Remaining() != 0 {
		t.Fatalf("remaining=%d want 0", pb.Remaining())
	}
	assertBuilderWriteRejectedNoPanic(t, "WritePing exhausted", func() bool {
		return pb.WritePing()
	})

	zero := zqic.NewPacketBuilder(nil, 1200)
	if zero.Remaining() != 0 {
		t.Fatalf("zero remaining=%d want 0", zero.Remaining())
	}
	assertBuilderWriteRejectedNoPanic(t, "WritePing zero buffer", func() bool {
		return zero.WritePing()
	})
	assertBuilderWriteRejectedNoPanic(t, "WriteConnectionClose zero buffer", func() bool {
		return zero.WriteConnectionClose(0, nil)
	})
	assertBuilderWriteRejectedNoPanic(t, "WriteRetireConnectionID zero buffer", func() bool {
		return zero.WriteRetireConnectionID(7)
	})
	assertBuilderWriteRejectedNoPanic(t, "WriteMaxData zero buffer", func() bool {
		return zero.WriteMaxData(1)
	})

	tiny := zqic.NewPacketBuilder(make([]byte, 1), 1200)
	assertBuilderWriteRejectedNoPanic(t, "WritePathResponse tiny buffer", func() bool {
		return tiny.WritePathResponse([8]byte{})
	})
	if tiny.Written() != 0 {
		t.Fatalf("tiny written=%d want 0", tiny.Written())
	}
}

func assertBuilderWriteRejectedNoPanic(t *testing.T, name string, write func() bool) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("%s panicked: %v", name, r)
		}
	}()
	if write() {
		t.Fatalf("%s succeeded on undersized backing buffer", name)
	}
}

func TestPacketBuilderWritePing(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	if !pb.WritePing() {
		t.Fatal("write ping failed")
	}
	if pb.Written() != 1 {
		t.Fatalf("written=%d", pb.Written())
	}
	if pb.Bytes()[0] != 0x01 { // PING = 0x01
		t.Fatalf("type=%x", pb.Bytes()[0])
	}
}

func TestPacketBuilderWriteStream(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	data := []byte("hello QUIC")
	if !pb.WriteStream(4, 0, data, false) {
		t.Fatal("write stream failed")
	}
	if pb.Written() == 0 {
		t.Fatal("should have written bytes")
	}
}

func TestPacketBuilderWriteStreamFIN(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	if !pb.WriteStream(0, 0, []byte("end"), true) {
		t.Fatal("write stream FIN failed")
	}
	// Verify FIN flag is set in the first byte
	b := pb.Bytes()
	if b[0]&0x01 == 0 { // StreamFlagFin = 0x01
		t.Fatalf("FIN not set: %x", b[0])
	}
}

func TestPacketBuilderWriteCrypto(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	data := []byte("TLS handshake data")
	if !pb.WriteCrypto(0, data) {
		t.Fatal("write crypto failed")
	}
	if pb.Bytes()[0] != 0x06 { // CRYPTO = 0x06
		t.Fatalf("type=%x", pb.Bytes()[0])
	}
}

func TestPacketBuilderWriteACK(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	af := zqic.AckFrame{
		LargestAcked:  10,
		AckDelay:      5,
		FirstAckRange: 2,
		Ranges: []zqic.ResolvedRange{
			{Largest: 10, Smallest: 8},
		},
	}
	if !pb.WriteACK(af) {
		t.Fatal("write ACK failed")
	}
	if pb.Written() == 0 {
		t.Fatal("should have written ACK")
	}
}

func TestPacketBuilderWriteConnectionClose(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	if !pb.WriteConnectionClose(0, []byte("done")) {
		t.Fatal("write connection close failed")
	}
	if pb.Bytes()[0] != 0x1c { // CONNECTION_CLOSE = 0x1c
		t.Fatalf("type=%x", pb.Bytes()[0])
	}
}

func TestPacketBuilderWriteRetireConnectionID(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	if !pb.WriteRetireConnectionID(7) {
		t.Fatal("write RETIRE_CONNECTION_ID failed")
	}
	b := pb.Bytes()
	if len(b) != 2 {
		t.Fatalf("len=%d want 2", len(b))
	}
	if b[0] != byte(zqic.FrameRetireConnectionID) || b[1] != 7 {
		t.Fatalf("frame bytes=%x want 1907", b)
	}

	small := make([]byte, 1)
	pb2 := zqic.NewPacketBuilder(small, 1)
	if pb2.WriteRetireConnectionID(7) {
		t.Fatal("RETIRE_CONNECTION_ID should fail on small buffer")
	}
}

func TestPacketBuilderOverflow(t *testing.T) {
	buf := make([]byte, 10)
	pb := zqic.NewPacketBuilder(buf, 10)
	data := make([]byte, 100)
	if pb.WriteStream(0, 0, data, false) {
		t.Fatal("should fail on overflow")
	}
}

func TestPacketBuilderReset(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	pb.WritePing()
	pb.Reset()
	if pb.Written() != 0 {
		t.Fatal("reset should clear written")
	}
}

func TestPacketBuilderMultipleFrames(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	pb.WritePing()
	pb.WriteStream(0, 0, []byte("data"), false)
	pb.WriteCrypto(0, []byte("crypto"))

	if pb.Written() < 3 {
		t.Fatalf("written=%d too small for 3 frames", pb.Written())
	}
}

func TestPacketBuilderWriteMaxData(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	if !pb.WriteMaxData(1 << 20) {
		t.Fatal("write max_data failed")
	}
	if pb.Bytes()[0] != 0x10 { // MAX_DATA = 0x10
		t.Fatalf("type=%x", pb.Bytes()[0])
	}
	// Overflow case
	small := make([]byte, 1)
	pb2 := zqic.NewPacketBuilder(small, 1)
	if pb2.WriteMaxData(1 << 20) {
		t.Fatal("should fail on small buf")
	}
}

func TestPacketBuilderWriteMaxStreamData(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	if !pb.WriteMaxStreamData(4, 1<<16) {
		t.Fatal("write max_stream_data failed")
	}
	if pb.Bytes()[0] != 0x11 { // MAX_STREAM_DATA = 0x11
		t.Fatalf("type=%x", pb.Bytes()[0])
	}
	// Overflow case
	small := make([]byte, 2)
	pb2 := zqic.NewPacketBuilder(small, 2)
	if pb2.WriteMaxStreamData(4, 1<<16) {
		t.Fatal("should fail on small buf")
	}
}

func TestPacketBuilderWriteDatagram(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	data := []byte("datagram payload")
	if !pb.WriteDatagram(data) {
		t.Fatal("write datagram failed")
	}
	if pb.Written() == 0 {
		t.Fatal("should have written bytes")
	}
	// Overflow case
	small := make([]byte, 2)
	pb2 := zqic.NewPacketBuilder(small, 2)
	if pb2.WriteDatagram(make([]byte, 100)) {
		t.Fatal("should fail on small buf")
	}
}

func TestPacketBuilderWritePathResponse(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	challenge := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	if !pb.WritePathResponse(challenge) {
		t.Fatal("write path response failed")
	}
	if pb.Bytes()[0] != 0x1b { // PATH_RESPONSE = 0x1b
		t.Fatalf("type=%x", pb.Bytes()[0])
	}
	// Overflow case
	small := make([]byte, 5)
	pb2 := zqic.NewPacketBuilder(small, 5)
	if pb2.WritePathResponse(challenge) {
		t.Fatal("should fail on small buf")
	}
}

func TestPacketBuilderRemainingSmall(t *testing.T) {
	buf := make([]byte, 0)
	pb := zqic.NewPacketBuilder(buf, 0)
	if pb.Remaining() != 0 {
		t.Fatalf("remaining=%d", pb.Remaining())
	}
	if pb.WritePing() {
		t.Fatal("should fail on empty buf")
	}
}

func TestPacketBuilderWritePathAbandon(t *testing.T) {
	buf := make([]byte, 256)
	pb := zqic.NewPacketBuilder(buf, 256)
	f := zqic.PathAbandonFrame{PathID: 3, ErrorCode: 0x42}
	if !pb.WritePathAbandon(f) {
		t.Fatal("expected success")
	}
	if pb.Written() == 0 {
		t.Fatal("should advance offset")
	}
}

func TestPacketBuilderWritePathAbandonOverflow(t *testing.T) {
	buf := make([]byte, 4)
	pb := zqic.NewPacketBuilder(buf, 4)
	f := zqic.PathAbandonFrame{PathID: 3, ErrorCode: 0x42}
	if pb.WritePathAbandon(f) {
		t.Fatal("expected failure on small buffer")
	}
}

func TestPacketBuilderWritePathStatus(t *testing.T) {
	buf := make([]byte, 256)
	pb := zqic.NewPacketBuilder(buf, 256)
	f := zqic.PathStatusFrame{PathID: 1, PathStatusSeq: 5, Available: true}
	if !pb.WritePathStatus(f) {
		t.Fatal("expected success")
	}
	if pb.Written() == 0 {
		t.Fatal("should advance offset")
	}
}

func TestPacketBuilderWritePathStatusOverflow(t *testing.T) {
	buf := make([]byte, 2)
	pb := zqic.NewPacketBuilder(buf, 2)
	f := zqic.PathStatusFrame{PathID: 1, PathStatusSeq: 5, Available: true}
	if pb.WritePathStatus(f) {
		t.Fatal("expected failure on small buffer")
	}
}

func TestPacketBuilderWriteMaxPathID(t *testing.T) {
	buf := make([]byte, 256)
	pb := zqic.NewPacketBuilder(buf, 256)
	f := zqic.MaxPathIDFrame{MaxPathID: 10}
	if !pb.WriteMaxPathID(f) {
		t.Fatal("expected success")
	}
	if pb.Written() == 0 {
		t.Fatal("should advance offset")
	}
}

func TestPacketBuilderWriteMaxPathIDOverflow(t *testing.T) {
	buf := make([]byte, 2)
	pb := zqic.NewPacketBuilder(buf, 2)
	f := zqic.MaxPathIDFrame{MaxPathID: 0x3fffffffffffffff}
	if pb.WriteMaxPathID(f) {
		t.Fatal("expected failure on small buffer")
	}
}

func TestPacketBuilderWritePathsBlocked(t *testing.T) {
	buf := make([]byte, 256)
	pb := zqic.NewPacketBuilder(buf, 256)
	f := zqic.PathsBlockedFrame{MaxPathID: 7}
	if !pb.WritePathsBlocked(f) {
		t.Fatal("expected success")
	}
	if pb.Written() == 0 {
		t.Fatal("should advance offset")
	}
}

func TestPacketBuilderWritePathsBlockedOverflow(t *testing.T) {
	buf := make([]byte, 2)
	pb := zqic.NewPacketBuilder(buf, 2)
	f := zqic.PathsBlockedFrame{MaxPathID: 0x3fffffffffffffff}
	if pb.WritePathsBlocked(f) {
		t.Fatal("expected failure on small buffer")
	}
}

func TestPacketBuilderWriteConnectionCloseInvalidVarint(t *testing.T) {
	buf := make([]byte, 256)
	pb := zqic.NewPacketBuilder(buf, 256)
	// errCode exceeds 62-bit varint range — VarintLen returns -1
	if pb.WriteConnectionClose(1<<63, nil) {
		t.Fatal("expected failure for out-of-range errCode")
	}
}

func TestPacketBuilderWriteMaxDataInvalidVarint(t *testing.T) {
	buf := make([]byte, 256)
	pb := zqic.NewPacketBuilder(buf, 256)
	if pb.WriteMaxData(1 << 63) {
		t.Fatal("expected failure for out-of-range maxData")
	}
}

func TestPacketBuilderWriteMaxStreamDataInvalidVarint(t *testing.T) {
	buf := make([]byte, 256)
	pb := zqic.NewPacketBuilder(buf, 256)
	// streamID out of range
	if pb.WriteMaxStreamData(1<<63, 100) {
		t.Fatal("expected failure for out-of-range streamID")
	}
	// maxData out of range
	if pb.WriteMaxStreamData(1, 1<<63) {
		t.Fatal("expected failure for out-of-range maxData")
	}
}

func TestPacketBuilderWriteStreamInvalidVarint(t *testing.T) {
	buf := make([]byte, 256)

	pb := zqic.NewPacketBuilder(buf, 256)
	if pb.WriteStream(zqic.MaxVarint+1, 0, nil, false) {
		t.Fatal("expected failure for out-of-range streamID")
	}
	if pb.Written() != 0 {
		t.Fatalf("written=%d want 0", pb.Written())
	}

	pb.Reset()
	if pb.WriteStream(0, zqic.MaxVarint+1, nil, false) {
		t.Fatal("expected failure for out-of-range offset")
	}
	if pb.Written() != 0 {
		t.Fatalf("written=%d want 0", pb.Written())
	}

	pb.Reset()
	if pb.WriteStream(0, zqic.MaxVarint, []byte{1}, false) {
		t.Fatal("expected failure when offset plus length exceeds MaxVarint")
	}
	if pb.Written() != 0 {
		t.Fatalf("written=%d want 0", pb.Written())
	}
}

func TestPacketBuilderWriteCryptoInvalidVarint(t *testing.T) {
	buf := make([]byte, 256)
	pb := zqic.NewPacketBuilder(buf, 256)
	if pb.WriteCrypto(zqic.MaxVarint+1, nil) {
		t.Fatal("expected failure for out-of-range CRYPTO offset")
	}
	if pb.Written() != 0 {
		t.Fatalf("written=%d want 0", pb.Written())
	}

	pb.Reset()
	if pb.WriteCrypto(zqic.MaxVarint, []byte{1}) {
		t.Fatal("expected failure when CRYPTO offset plus length exceeds MaxVarint")
	}
	if pb.Written() != 0 {
		t.Fatalf("written=%d want 0", pb.Written())
	}
}

func TestPacketBuilderWriteExtensionInvalidVarint(t *testing.T) {
	buf := make([]byte, 256)
	pb := zqic.NewPacketBuilder(buf, 256)

	if pb.WriteACKFrequency(zqic.AckFreqFrame{SequenceNumber: zqic.MaxVarint + 1}) {
		t.Fatal("expected ACK_FREQUENCY failure for out-of-range sequence")
	}
	if pb.WriteResetStreamAt(zqic.ResetStreamAtFrame{StreamID: zqic.MaxVarint + 1}) {
		t.Fatal("expected RESET_STREAM_AT failure for out-of-range stream ID")
	}
	if pb.WritePathAbandon(zqic.PathAbandonFrame{PathID: zqic.MaxVarint + 1}) {
		t.Fatal("expected PATH_ABANDON failure for out-of-range path ID")
	}
	if pb.WritePathStatus(zqic.PathStatusFrame{PathStatusSeq: zqic.MaxVarint + 1}) {
		t.Fatal("expected PATH_STATUS failure for out-of-range sequence")
	}
	if pb.WriteMaxPathID(zqic.MaxPathIDFrame{MaxPathID: zqic.MaxVarint + 1}) {
		t.Fatal("expected MAX_PATH_ID failure for out-of-range max path ID")
	}
	if pb.WritePathsBlocked(zqic.PathsBlockedFrame{MaxPathID: zqic.MaxVarint + 1}) {
		t.Fatal("expected PATHS_BLOCKED failure for out-of-range max path ID")
	}
	if pb.Written() != 0 {
		t.Fatalf("written=%d want 0", pb.Written())
	}
}
