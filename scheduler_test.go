// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"

	"code.hybscloud.com/zqic"
)

func TestSchedulerPriorityOrder(t *testing.T) {
	var s zqic.Scheduler

	// Enqueue in reverse priority order
	s.EnqueueStream(4, 0, []byte("data"), false)
	s.EnqueuePing()
	s.EnqueueCrypto(0, []byte("handshake"))
	s.EnqueueACK(zqic.AckFrame{
		LargestAcked:  5,
		AckDelay:      1,
		FirstAckRange: 0,
		Ranges:        []zqic.ResolvedRange{{Largest: 5, Smallest: 5}},
	})

	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	n := s.BuildPacket(pb)
	if n != 4 {
		t.Fatalf("frames=%d want 4", n)
	}
	if pb.Written() == 0 {
		t.Fatal("expected written bytes")
	}

	// Verify ACK comes first (byte 0x02 = FrameACK)
	b := pb.Bytes()
	if b[0] != 0x02 {
		t.Fatalf("first frame type=%#x want 0x02 (ACK)", b[0])
	}
}

func TestSchedulerEmpty(t *testing.T) {
	var s zqic.Scheduler
	if s.Pending() {
		t.Fatal("empty scheduler should not be pending")
	}
	buf := make([]byte, 100)
	pb := zqic.NewPacketBuilder(buf, 100)
	n := s.BuildPacket(pb)
	if n != 0 {
		t.Fatalf("frames=%d want 0", n)
	}
}

func TestSchedulerPending(t *testing.T) {
	var s zqic.Scheduler
	s.EnqueuePing()
	if !s.Pending() {
		t.Fatal("should be pending")
	}
	buf := make([]byte, 100)
	pb := zqic.NewPacketBuilder(buf, 100)
	s.BuildPacket(pb)
	if s.Pending() {
		t.Fatal("should not be pending after build")
	}
}

func TestSchedulerRejectsInvalidACK(t *testing.T) {
	var s zqic.Scheduler
	s.EnqueueACK(invalidNegativeAckFrame())
	if s.Pending() {
		t.Fatal("invalid ACK should not remain pending")
	}
	buf := make([]byte, 64)
	pb := zqic.NewPacketBuilder(buf, 64)
	if n := s.BuildPacket(pb); n != 0 {
		t.Fatalf("frames=%d want 0", n)
	}
	if pb.Written() != 0 {
		t.Fatalf("written=%d want 0", pb.Written())
	}
}

func TestSchedulerReset(t *testing.T) {
	var s zqic.Scheduler
	s.EnqueuePing()
	s.EnqueueACK(zqic.AckFrame{})
	s.EnqueueStream(0, 0, []byte("x"), false)
	s.Reset()
	if s.Pending() {
		t.Fatal("should not be pending after reset")
	}
}

func TestSchedulerConnectionClose(t *testing.T) {
	var s zqic.Scheduler
	s.EnqueueConnectionClose(0x0a, []byte("bye"))
	if !s.Pending() {
		t.Fatal("should be pending")
	}
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	n := s.BuildPacket(pb)
	if n != 1 {
		t.Fatalf("frames=%d want 1", n)
	}
}

func TestSchedulerMaxData(t *testing.T) {
	var s zqic.Scheduler
	s.EnqueueMaxData(65536)
	if !s.Pending() {
		t.Fatal("should be pending")
	}
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	n := s.BuildPacket(pb)
	if n != 1 {
		t.Fatalf("frames=%d", n)
	}
	b := pb.Bytes()
	if b[0] != 0x10 { // FrameMaxData
		t.Fatalf("type=%#x want 0x10", b[0])
	}
}

func TestSchedulerMaxStreamData(t *testing.T) {
	var s zqic.Scheduler
	ok := s.EnqueueMaxStreamData(4, 32768)
	if !ok {
		t.Fatal("enqueue failed")
	}
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	n := s.BuildPacket(pb)
	if n != 1 {
		t.Fatalf("frames=%d", n)
	}
	b := pb.Bytes()
	if b[0] != 0x11 { // FrameMaxStreamData
		t.Fatalf("type=%#x want 0x11", b[0])
	}
}

func TestSchedulerOverflow(t *testing.T) {
	var s zqic.Scheduler
	// Fill crypto queue
	for i := 0; i < 4; i++ {
		if !s.EnqueueCrypto(uint64(i), []byte("x")) {
			t.Fatalf("enqueue crypto %d failed", i)
		}
	}
	if s.EnqueueCrypto(99, []byte("x")) {
		t.Fatal("should reject when crypto queue full")
	}

	// Fill stream queue
	for i := 0; i < 16; i++ {
		if !s.EnqueueStream(uint64(i), 0, []byte("x"), false) {
			t.Fatalf("enqueue stream %d failed", i)
		}
	}
	if s.EnqueueStream(99, 0, []byte("x"), false) {
		t.Fatal("should reject when stream queue full")
	}
}

func TestSchedulerRejectsInvalidVarint(t *testing.T) {
	var s zqic.Scheduler
	if s.EnqueueCrypto(zqic.MaxVarint, []byte{1}) {
		t.Fatal("expected CRYPTO enqueue rejection when offset plus length exceeds MaxVarint")
	}
	if s.EnqueueStream(zqic.MaxVarint+1, 0, nil, false) {
		t.Fatal("expected STREAM enqueue rejection for out-of-range stream ID")
	}
	if s.EnqueueStream(0, zqic.MaxVarint, []byte{1}, false) {
		t.Fatal("expected STREAM enqueue rejection when offset plus length exceeds MaxVarint")
	}
	if s.EnqueueResetStreamAt(zqic.MaxVarint+1, 0, 0, 0) {
		t.Fatal("expected RESET_STREAM_AT enqueue rejection for out-of-range stream ID")
	}
	if s.Pending() {
		t.Fatal("invalid enqueue attempts should not leave pending frames")
	}
}

func TestSchedulerDatagram(t *testing.T) {
	var s zqic.Scheduler
	ok := s.EnqueueDatagram([]byte("unreliable"))
	if !ok {
		t.Fatal("enqueue datagram failed")
	}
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
	if b[0] != 0x31 { // FrameDatagramLen
		t.Fatalf("type=%#x want 0x31", b[0])
	}
}

func TestSchedulerDatagramOverflow(t *testing.T) {
	var s zqic.Scheduler
	for i := 0; i < 8; i++ {
		if !s.EnqueueDatagram([]byte("x")) {
			t.Fatalf("enqueue datagram %d failed", i)
		}
	}
	if s.EnqueueDatagram([]byte("overflow")) {
		t.Fatal("should reject when datagram queue full")
	}
}

func TestSchedulerPreservesReliableWhenPacketFull(t *testing.T) {
	tests := []struct {
		name    string
		enqueue func(*zqic.Scheduler)
	}{
		{
			name: "crypto",
			enqueue: func(s *zqic.Scheduler) {
				s.EnqueueCrypto(0, []byte("handshake"))
			},
		},
		{
			name: "max_stream_data",
			enqueue: func(s *zqic.Scheduler) {
				s.EnqueueMaxStreamData(4, 32768)
			},
		},
		{
			name: "reset_stream_at",
			enqueue: func(s *zqic.Scheduler) {
				s.EnqueueResetStreamAt(4, 0x0101, 5000, 2500)
			},
		},
		{
			name: "retire_connection_id",
			enqueue: func(s *zqic.Scheduler) {
				s.EnqueueRetireConnectionID(4)
			},
		},
		{
			name: "stream",
			enqueue: func(s *zqic.Scheduler) {
				s.EnqueueStream(4, 0, []byte("stream-data"), false)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var s zqic.Scheduler
			tt.enqueue(&s)

			var tiny [1]byte
			tinyPB := zqic.NewPacketBuilder(tiny[:], len(tiny))
			if n := s.BuildPacket(tinyPB); n != 0 {
				t.Fatalf("tiny BuildPacket frames=%d want 0", n)
			}
			if !s.Pending() {
				t.Fatal("reliable item was dropped after full packet")
			}

			var buf [256]byte
			pb := zqic.NewPacketBuilder(buf[:], len(buf))
			if n := s.BuildPacket(pb); n != 1 {
				t.Fatalf("retry BuildPacket frames=%d want 1", n)
			}
			if s.Pending() {
				t.Fatal("reliable item remained pending after successful retry")
			}
		})
	}
}

func TestSchedulerFragmentsOversizedStream(t *testing.T) {
	var s zqic.Scheduler
	data := make([]byte, zqic.MaxDatagramSize*2+17)
	for i := range data {
		data[i] = byte(i)
	}
	if !s.EnqueueStream(4, 0, data, true) {
		t.Fatal("enqueue stream failed")
	}

	received := make([]byte, 0, len(data))
	offset := uint64(0)
	fin := false
	packets := 0
	for s.Pending() {
		var buf [zqic.MaxDatagramSize]byte
		pb := zqic.NewPacketBuilder(buf[:], len(buf))
		if n := s.BuildPacket(pb); n != 1 {
			t.Fatalf("BuildPacket frames=%d want 1", n)
		}
		f, consumed, err := zqic.ParseFrame(pb.Bytes())
		if err != nil {
			t.Fatalf("ParseFrame error: %v", err)
		}
		if consumed != len(pb.Bytes()) {
			t.Fatalf("consumed=%d want %d", consumed, len(pb.Bytes()))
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
		if fin && s.Pending() {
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

func TestSchedulerFragmentsOversizedCrypto(t *testing.T) {
	var s zqic.Scheduler
	data := make([]byte, zqic.MaxDatagramSize*2+17)
	for i := range data {
		data[i] = byte(i)
	}
	if !s.EnqueueCrypto(0, data) {
		t.Fatal("enqueue crypto failed")
	}

	received := make([]byte, 0, len(data))
	offset := uint64(0)
	packets := 0
	for s.Pending() {
		var buf [zqic.MaxDatagramSize]byte
		pb := zqic.NewPacketBuilder(buf[:], len(buf))
		if n := s.BuildPacket(pb); n != 1 {
			t.Fatalf("BuildPacket frames=%d want 1", n)
		}
		f, consumed, err := zqic.ParseFrame(pb.Bytes())
		if err != nil {
			t.Fatalf("ParseFrame error: %v", err)
		}
		if consumed != len(pb.Bytes()) {
			t.Fatalf("consumed=%d want %d", consumed, len(pb.Bytes()))
		}
		if f.Type != zqic.FrameCrypto {
			t.Fatalf("frame type=%#x, want CRYPTO", f.Type)
		}
		if f.Offset != offset {
			t.Fatalf("offset=%d want %d", f.Offset, offset)
		}
		if len(f.Data) == 0 {
			t.Fatal("empty crypto fragment")
		}
		received = append(received, f.Data...)
		offset += uint64(len(f.Data))
		packets++
	}
	if packets <= 1 {
		t.Fatalf("packets=%d want fragmentation", packets)
	}
	if string(received) != string(data) {
		t.Fatal("fragmented crypto payload mismatch")
	}
}

func BenchmarkSchedulerBuildPacketStreamFragment(b *testing.B) {
	data := make([]byte, zqic.MaxDatagramSize*2+17)
	var buf [zqic.MaxDatagramSize]byte
	pb := zqic.NewPacketBuilder(buf[:], len(buf))
	var s zqic.Scheduler

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Reset()
		pb.Reset()
		if !s.EnqueueStream(4, 0, data, true) {
			b.Fatal("enqueue stream failed")
		}
		if n := s.BuildPacket(pb); n != 1 {
			b.Fatalf("BuildPacket frames=%d want 1", n)
		}
	}
}

func BenchmarkSchedulerBuildPacketCryptoFragment(b *testing.B) {
	data := make([]byte, zqic.MaxDatagramSize*2+17)
	var buf [zqic.MaxDatagramSize]byte
	pb := zqic.NewPacketBuilder(buf[:], len(buf))
	var s zqic.Scheduler

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Reset()
		pb.Reset()
		if !s.EnqueueCrypto(0, data) {
			b.Fatal("enqueue crypto failed")
		}
		if n := s.BuildPacket(pb); n != 1 {
			b.Fatalf("BuildPacket frames=%d want 1", n)
		}
	}
}

func TestSchedulerRetireConnectionID(t *testing.T) {
	var s zqic.Scheduler
	if !s.EnqueueRetireConnectionID(7) {
		t.Fatal("enqueue RETIRE_CONNECTION_ID failed")
	}
	if !s.EnqueueRetireConnectionID(7) {
		t.Fatal("duplicate RETIRE_CONNECTION_ID enqueue failed")
	}
	if !s.Pending() {
		t.Fatal("RETIRE_CONNECTION_ID should be pending")
	}

	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	n := s.BuildPacket(pb)
	if n != 1 {
		t.Fatalf("frames=%d want 1", n)
	}
	b := pb.Bytes()
	if len(b) != 2 || b[0] != byte(zqic.FrameRetireConnectionID) || b[1] != 7 {
		t.Fatalf("frame bytes=%x want 1907", b)
	}
	if s.Pending() {
		t.Fatal("RETIRE_CONNECTION_ID remained pending after build")
	}
}

func TestSchedulerRetireConnectionIDOverflow(t *testing.T) {
	var s zqic.Scheduler
	for i := 0; i < 8; i++ {
		if !s.EnqueueRetireConnectionID(uint64(i)) {
			t.Fatalf("enqueue RETIRE_CONNECTION_ID %d failed", i)
		}
	}
	if s.EnqueueRetireConnectionID(8) {
		t.Fatal("should reject when RETIRE_CONNECTION_ID queue full")
	}
}

func TestSchedulerDropsDatagramWhenPacketFull(t *testing.T) {
	var s zqic.Scheduler
	if !s.EnqueueDatagram([]byte("unreliable datagram")) {
		t.Fatal("enqueue datagram failed")
	}
	var tiny [1]byte
	pb := zqic.NewPacketBuilder(tiny[:], len(tiny))
	if n := s.BuildPacket(pb); n != 0 {
		t.Fatalf("BuildPacket frames=%d want 0", n)
	}
	if s.Pending() {
		t.Fatal("datagram should remain best-effort on full packet")
	}
}

func TestSchedulerWriteDatagram(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	data := []byte("hello datagram")
	if !pb.WriteDatagram(data) {
		t.Fatal("write datagram failed")
	}
	b := pb.Bytes()
	if b[0] != 0x31 {
		t.Fatalf("type=%#x want 0x31", b[0])
	}
}

func TestSchedulerWriteMaxData(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	if !pb.WriteMaxData(65536) {
		t.Fatal("write MaxData failed")
	}
	if pb.Bytes()[0] != 0x10 {
		t.Fatalf("type=%#x", pb.Bytes()[0])
	}
}

func TestSchedulerWriteMaxStreamData(t *testing.T) {
	buf := make([]byte, 1200)
	pb := zqic.NewPacketBuilder(buf, 1200)
	if !pb.WriteMaxStreamData(4, 32768) {
		t.Fatal("write MaxStreamData failed")
	}
	if pb.Bytes()[0] != 0x11 {
		t.Fatalf("type=%#x", pb.Bytes()[0])
	}
}
