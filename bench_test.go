// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"strconv"
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func BenchmarkAppendVarint(b *testing.B) {
	buf := make([]byte, 0, 8)
	for b.Loop() {
		buf = zqic.AppendVarint(buf[:0], 0x3FFFFFFFFFFFFFFF)
	}
}

func BenchmarkConsumeVarint(b *testing.B) {
	buf := zqic.AppendVarint(nil, 0x3FFFFFFFFFFFFFFF)
	for b.Loop() {
		zqic.ConsumeVarint(buf)
	}
}

func BenchmarkParseFrame(b *testing.B) {
	// STREAM frame with FIN+LEN+OFF, 100-byte payload
	var buf [120]byte
	buf[0] = 0x0f // STREAM with all flags
	off := 1
	tmp := zqic.AppendVarint(nil, 4) // stream ID
	copy(buf[off:], tmp)
	off += len(tmp)
	tmp = zqic.AppendVarint(nil, 0) // offset
	copy(buf[off:], tmp)
	off += len(tmp)
	tmp = zqic.AppendVarint(nil, 100) // length
	copy(buf[off:], tmp)
	off += len(tmp)
	data := buf[:off+100]

	for b.Loop() {
		zqic.ParseFrame(data)
	}
}

func BenchmarkParseFrameACK(b *testing.B) {
	var buf [16]byte
	off := 0
	buf[off] = byte(zqic.FrameACK)
	off++
	tmp := zqic.AppendVarint(nil, 100)
	copy(buf[off:], tmp)
	off += len(tmp)
	tmp = zqic.AppendVarint(nil, 7)
	copy(buf[off:], tmp)
	off += len(tmp)
	tmp = zqic.AppendVarint(nil, 1)
	copy(buf[off:], tmp)
	off += len(tmp)
	tmp = zqic.AppendVarint(nil, 5)
	copy(buf[off:], tmp)
	off += len(tmp)
	tmp = zqic.AppendVarint(nil, 2)
	copy(buf[off:], tmp)
	off += len(tmp)
	tmp = zqic.AppendVarint(nil, 3)
	copy(buf[off:], tmp)
	off += len(tmp)
	data := buf[:off]

	for b.Loop() {
		f, _, err := zqic.ParseFrame(data)
		if err != nil || f.NumAckRanges() != 2 {
			b.Fatalf("frame=%+v err=%v", f, err)
		}
	}
}

func BenchmarkDecodePacketNumber(b *testing.B) {
	for b.Loop() {
		zqic.DecodePacketNumber(0xa82f30ea, 0x9b32, 16)
	}
}

func BenchmarkNewRenoOnPacketAcked(b *testing.B) {
	nr := zqic.NewNewReno()
	now := time.Now()
	for b.Loop() {
		nr.OnPacketSent(1200, now)
		nr.OnPacketAcked(1200, now, now)
	}
}

func BenchmarkLossDetectorDetectLoss(b *testing.B) {
	ld := zqic.NewLossDetector()
	ld.UpdateRTT(0, 100*time.Millisecond)
	now := time.Now()
	old := now.Add(-200 * time.Millisecond)
	sent := make([]zqic.SentPacket, 10)
	for i := range sent {
		sent[i] = zqic.SentPacket{
			PacketNumber: int64(i),
			TimeSent:     old,
			AckEliciting: true,
			Size:         1200,
		}
	}
	for b.Loop() {
		ld.DetectLoss(sent, 9, now)
	}
}

func BenchmarkSentPacketTrackerPending(b *testing.B) {
	var tr zqic.SentPacketTracker
	now := time.Now()
	for i := 0; i < 10; i++ {
		tr.Track(zqic.SentPacket{
			PacketNumber: int64(i),
			TimeSent:     now,
			AckEliciting: true,
			Size:         1200,
		})
	}
	for b.Loop() {
		pending := tr.Pending()
		if len(pending) != 10 {
			b.Fatalf("pending=%d want 10", len(pending))
		}
	}
}

func BenchmarkGapSetAdd(b *testing.B) {
	for b.Loop() {
		var gs zqic.GapSet
		gs.Add(0, 10)
		gs.Add(20, 30)
		gs.Add(10, 20)
	}
}

func BenchmarkRingBufferInsert(b *testing.B) {
	rb := zqic.NewRingBuffer(4096)
	data := make([]byte, 100)
	for b.Loop() {
		if err := rb.Insert(rb.ReadOffset(), data); err != nil {
			b.Fatal(err)
		}
		rb.Advance(uint64(len(data)))
	}
}

func BenchmarkCryptoReassembly(b *testing.B) {
	const width = 4096
	for _, gaps := range []int{0, 8, 16} {
		b.Run("gaps="+strconv.Itoa(gaps), func(b *testing.B) {
			cs := zqic.NewCryptoState(width)
			var chunk [128]byte
			var order []int
			for i := 1; i < 2*gaps; i += 2 {
				order = append(order, i)
			}
			for i := range width / len(chunk) {
				if i%2 == 0 || i >= 2*gaps {
					order = append(order, i)
				}
			}
			b.ReportAllocs()
			b.SetBytes(width)
			for b.Loop() {
				base := cs.ReadOffset()
				for _, i := range order {
					if err := cs.Write(base+uint64(i*len(chunk)), chunk[:]); err != nil {
						b.Fatal(err)
					}
				}
				if len(cs.Read()) != width {
					b.Fatal("incomplete CRYPTO window")
				}
			}
		})
	}
}

func BenchmarkStreamReassembly(b *testing.B) {
	for _, size := range []struct{ window, chunk int }{{1024, 32}, {4096, 128}, {65536, 1024}} {
		n, step := size.window, size.chunk
		data := make([]byte, n)
		for i := range data {
			data[i] = byte(i)
		}
		var ordered, reordered []int
		for i := 0; i < n; i += step {
			ordered = append(ordered, i)
		}
		// Leave alternating holes, then repair the leading one last.
		for i := step; i < n; i += 2 * step {
			reordered = append(reordered, i)
		}
		for i := n - 2*step; i >= 0; i -= 2 * step {
			reordered = append(reordered, i)
		}
		for _, tc := range []struct {
			name  string
			order []int
		}{
			{"ordered", ordered},
			{"one-gap", append([]int{n - step}, ordered[:len(ordered)-1]...)},
			{"reordered", reordered},
		} {
			b.Run(strconv.Itoa(n)+"/"+tc.name, func(b *testing.B) {
				r := zqic.NewStream(0, n).RecvRing
				if err := r.Insert(0, data[:37]); err != nil {
					b.Fatal(err)
				}
				r.Advance(37)
				b.SetBytes(int64(n))
				b.ReportAllocs()
				for b.Loop() {
					base := r.ReadOffset()
					for _, i := range tc.order {
						if err := r.Insert(base+uint64(i), data[i:i+step]); err != nil {
							b.Fatal(err)
						}
					}
					a, c := r.PeekVec()
					if len(a)+len(c) != n {
						b.Fatal(r.Available())
					}
					r.Advance(uint64(n))
				}
			})
		}
	}
}

// Replay a wrapped STREAM range while a reader holds the window open.
func BenchmarkStreamDuplicate(b *testing.B) {
	const window, size = 4096, 1152
	var data [size]byte
	for i := range data {
		data[i] = byte(i)
	}
	for _, gaps := range []int{0, 8, 16} {
		b.Run("gaps="+strconv.Itoa(gaps), func(b *testing.B) {
			r := zqic.NewStream(0, window).RecvRing
			base := uint64(window - size/2 - 2*gaps)
			if err := r.Insert(0, make([]byte, base)); err != nil {
				b.Fatal(err)
			}
			r.Advance(base)
			for i := range gaps {
				if err := r.Insert(base+uint64(2*i+1), data[:1]); err != nil {
					b.Fatal(err)
				}
			}
			offset := r.WriteOffset()
			if err := r.Insert(offset, data[:]); err != nil {
				b.Fatal(err)
			}
			b.SetBytes(size)
			b.ReportAllocs()
			for b.Loop() {
				if err := r.Insert(offset, data[:]); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// The final insertion spans both holes and bytes already received.
func BenchmarkStreamRepair(b *testing.B) {
	const n = 8192
	for _, step := range []int{1, 8, 64, 256} {
		b.Run(strconv.Itoa(step), func(b *testing.B) {
			r := zqic.NewStream(0, n).RecvRing
			data, other := make([]byte, n), make([]byte, n)
			for i := range data {
				data[i], other[i] = byte(i), ^byte(i)
			}
			b.SetBytes(n)
			b.ReportAllocs()
			for b.Loop() {
				data, other = other, data
				base := r.ReadOffset()
				for i := step; i < n; i += 2 * step {
					if err := r.Insert(base+uint64(i), data[i:i+step]); err != nil {
						b.Fatal(err)
					}
				}
				if err := r.Insert(base, data); err != nil || r.Available() != n {
					b.Fatal("repair", err)
				}
				r.Advance(n)
			}
		})
	}
}

func BenchmarkPausedSparsePrefix(b *testing.B) {
	for _, n := range []int{64, 4096} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			r := zqic.NewStream(0, 8192).RecvRing
			for i := range 12 {
				if err := r.Insert(uint64(n+2*i+1), []byte{1}); err != nil {
					b.Fatal(err)
				}
			}
			if err := r.Insert(0, make([]byte, n)); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				a, _ := r.PeekVec()
				if len(a) != n {
					b.Fatal(len(a))
				}
			}
		})
	}
}

func BenchmarkRingBufferNextMessageBatch(b *testing.B) {
	const capacity, frameSize = 16 << 10, 16
	batch := make([]byte, capacity)
	for i := 0; i < capacity; i += frameSize {
		batch[i+3] = frameSize - 4
		batch[i+4] = byte(i / frameSize)
	}
	for _, tc := range []struct {
		name      string
		start     int
		reordered bool
	}{
		{"aligned", 0, false},
		{"wrapped", capacity/2 + 6, false},
		{"reordered", capacity/2 + 6, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			rb := zqic.NewStream(0, capacity).RecvRing
			if err := rb.Insert(0, batch[:tc.start]); err != nil {
				b.Fatal(err)
			}
			rb.Advance(uint64(tc.start))
			b.SetBytes(capacity)
			b.ReportAllocs()
			for b.Loop() {
				off := rb.ReadOffset()
				if tc.reordered {
					for i := 1; i < 32; i += 2 {
						if err := rb.Insert(off+uint64(i), batch[i:i+1]); err != nil {
							b.Fatal(err)
						}
					}
				}
				if err := rb.Insert(off, batch); err != nil {
					b.Fatal(err)
				}
				for i := 0; i < capacity/frameSize; i++ {
					msg, err := rb.NextMessage()
					if err != nil || len(msg) != frameSize-4 || msg[0] != byte(i) {
						b.Fatalf("message %d = %x, err=%v", i, msg, err)
					}
				}
			}
		})
	}
}

func BenchmarkRingBufferPeekVecWrap(b *testing.B) {
	rb := zqic.NewRingBuffer(8)
	if err := rb.Insert(0, []byte("abcdef")); err != nil {
		b.Fatal(err)
	}
	rb.Advance(6)
	if err := rb.Insert(6, []byte("ghijkl")); err != nil {
		b.Fatal(err)
	}

	for b.Loop() {
		first, second := rb.PeekVec()
		if len(first)+len(second) != 6 {
			b.Fatalf("peek=%d", len(first)+len(second))
		}
	}
}

func BenchmarkConnReceivePing(b *testing.B) {
	for _, tc := range []struct {
		name string
		step int64
	}{{"ordered", 1}, {"gaps", 2}} {
		b.Run(tc.name, func(b *testing.B) {
			c := zqic.NewConn(nil, 4096, 4, 4)
			c.AckMgr = zqic.NewAckManager()
			ping := []zqic.ParsedFrame{{Type: zqic.FramePing}}
			now := time.Unix(1, 0)
			var pn int64
			b.ReportAllocs()
			for b.Loop() {
				c.OnPacketReceived(pn, ping, now)
				if c.AckMgr.ShouldACK(now) {
					c.AckMgr.ACKSent(now)
				}
				pn += tc.step
			}
		})
	}
}

func BenchmarkConnScheduleACK(b *testing.B) {
	c := zqic.NewConn(nil, 65536, 100, 100)
	for b.Loop() {
		c.ScheduleACK(1, 0)
	}
}
