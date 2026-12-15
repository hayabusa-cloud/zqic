// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"errors"
	"math/bits"
	"strconv"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func TestGapSetAddAndRemove(t *testing.T) {
	var g zqic.GapSet
	if err := g.Add(0, 10); err != nil {
		t.Fatal(err)
	}
	if g.Len() != 1 {
		t.Fatalf("len=%d", g.Len())
	}
	gap := g.Get(0)
	if gap.Start != 0 || gap.End != 10 {
		t.Fatalf("gap=[%d,%d)", gap.Start, gap.End)
	}

	g.Remove(0, 10)
	if g.Len() != 0 {
		t.Fatalf("len=%d after remove", g.Len())
	}
}

func TestGapSetMergeAdjacent(t *testing.T) {
	var g zqic.GapSet
	g.Add(0, 5)
	g.Add(5, 10)
	if g.Len() != 1 {
		t.Fatalf("len=%d, expected merged", g.Len())
	}
	gap := g.Get(0)
	if gap.Start != 0 || gap.End != 10 {
		t.Fatalf("gap=[%d,%d)", gap.Start, gap.End)
	}
}

func TestGapSetMergeOverlapping(t *testing.T) {
	var g zqic.GapSet
	g.Add(0, 5)
	g.Add(3, 10)
	if g.Len() != 1 {
		t.Fatalf("len=%d", g.Len())
	}
}

func TestGapSetRemoveSplit(t *testing.T) {
	var g zqic.GapSet
	g.Add(0, 20)
	g.Remove(5, 10)
	if g.Len() != 2 {
		t.Fatalf("len=%d", g.Len())
	}
	if g.Get(0).Start != 0 || g.Get(0).End != 5 {
		t.Fatalf("gap0=[%d,%d)", g.Get(0).Start, g.Get(0).End)
	}
	if g.Get(1).Start != 10 || g.Get(1).End != 20 {
		t.Fatalf("gap1=[%d,%d)", g.Get(1).Start, g.Get(1).End)
	}
}

func TestGapSetRemoveFromLeft(t *testing.T) {
	var g zqic.GapSet
	g.Add(5, 15)
	g.Remove(3, 10)
	if g.Len() != 1 {
		t.Fatalf("len=%d", g.Len())
	}
	if g.Get(0).Start != 10 || g.Get(0).End != 15 {
		t.Fatalf("gap=[%d,%d)", g.Get(0).Start, g.Get(0).End)
	}
}

func TestGapSetRemoveFromRight(t *testing.T) {
	var g zqic.GapSet
	g.Add(5, 15)
	g.Remove(10, 20)
	if g.Len() != 1 {
		t.Fatalf("len=%d", g.Len())
	}
	if g.Get(0).Start != 5 || g.Get(0).End != 10 {
		t.Fatalf("gap=[%d,%d)", g.Get(0).Start, g.Get(0).End)
	}
}

func TestGapSetOverflow(t *testing.T) {
	var g zqic.GapSet
	for i := 0; i < 8; i++ {
		off := uint64(i * 10)
		if err := g.Add(off, off+5); err != nil {
			t.Fatalf("gap %d: %v", i, err)
		}
	}
	if g.Len() != 8 {
		t.Fatalf("len=%d", g.Len())
	}
	err := g.Add(100, 105)
	if err == nil {
		t.Fatal("expected overflow error")
	}
}

func TestGapSetAddEmpty(t *testing.T) {
	var g zqic.GapSet
	err := g.Add(5, 5)
	if err != nil {
		t.Fatal(err)
	}
	if g.Len() != 0 {
		t.Fatal("empty range should not add gap")
	}
}

func TestGapSetRemoveEmpty(t *testing.T) {
	var g zqic.GapSet
	g.Add(0, 10)
	g.Remove(5, 5)
	if g.Len() != 1 {
		t.Fatal("empty remove should be no-op")
	}
}

func TestGapSetRemoveNoOverlap(t *testing.T) {
	var g zqic.GapSet
	g.Add(10, 20)
	g.Remove(0, 5)
	if g.Len() != 1 {
		t.Fatal("non-overlapping remove should be no-op")
	}
}

func TestGapSetReset(t *testing.T) {
	var g zqic.GapSet
	g.Add(0, 10)
	g.Add(20, 30)
	g.Reset()
	if g.Len() != 0 {
		t.Fatal("reset should clear all gaps")
	}
}

func TestGapSetContiguousFrom(t *testing.T) {
	var g zqic.GapSet
	g.Add(5, 10) // gap at [5,10)

	// From 0, contiguous up to gap start
	end := g.ContiguousFrom(0, 100)
	if end != 5 {
		t.Fatalf("contiguous from 0 = %d, want 5", end)
	}

	// From 5 (inside gap)
	end = g.ContiguousFrom(5, 100)
	if end != 5 {
		t.Fatalf("contiguous from 5 = %d, want 5", end)
	}

	// From 10 (after gap)
	end = g.ContiguousFrom(10, 100)
	if end != 100 {
		t.Fatalf("contiguous from 10 = %d, want 100", end)
	}
}

// --- RingBuffer tests ---

func TestRingBufferInOrder(t *testing.T) {
	rb := zqic.NewRingBuffer(64)
	if err := rb.Insert(0, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	data := rb.Peek()
	if string(data) != "hello" {
		t.Fatalf("peek=%q", data)
	}
	rb.Advance(5)
	if rb.Available() != 0 {
		t.Fatalf("available=%d", rb.Available())
	}
}

func TestRingBufferOutOfOrder(t *testing.T) {
	rb := zqic.NewRingBuffer(64)

	// Insert at offset 5 first (creates gap [0,5))
	if err := rb.Insert(5, []byte("world")); err != nil {
		t.Fatal(err)
	}
	if rb.Available() != 0 {
		t.Fatalf("should have no contiguous data, available=%d", rb.Available())
	}

	// Fill the gap
	if err := rb.Insert(0, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	data := rb.Peek()
	if string(data) != "helloworld" {
		t.Fatalf("peek=%q", data)
	}
}

func TestRingBufferDuplicateSameBytes(t *testing.T) {
	rb := zqic.NewRingBuffer(64)
	if err := rb.Insert(0, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := rb.Insert(0, []byte("hello")); err != nil {
		t.Fatalf("same-byte duplicate should be idempotent: %v", err)
	}
	if got := string(rb.Peek()); got != "hello" {
		t.Fatalf("peek=%q", got)
	}
}

func TestRingBufferOverlapConflict(t *testing.T) {
	rb := zqic.NewRingBuffer(64)
	if err := rb.Insert(0, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := rb.Insert(1, []byte("A")); !errors.Is(err, zqic.ErrOverlap) {
		t.Fatalf("expected ErrOverlap, got %v", err)
	}
	if got := string(rb.Peek()); got != "hello" {
		t.Fatalf("conflicting overlap changed data to %q", got)
	}
	if err := rb.Insert(7, []byte("z")); err != nil {
		t.Fatal(err)
	}
	if err := rb.Insert(4, []byte("Xab")); err != zqic.ErrOverlap {
		t.Fatal("conflict before gap", err)
	}
	if got := string(rb.Peek()); got != "hello" {
		t.Fatalf("rejected insert filled the gap: %q", got)
	}
	if err := rb.Insert(4, []byte("ocd")); err != nil || string(rb.Peek()) != "hellocdz" {
		t.Fatal("repair after conflict", err)
	}
}

func TestRingBufferOutOfWindow(t *testing.T) {
	rb := zqic.NewRingBuffer(16)
	for _, offset := range []uint64{20, ^uint64(0)} {
		if err := rb.Insert(offset, []byte("too far")); err != zqic.ErrOutOfWindow {
			t.Fatalf("offset %d: %v", offset, err)
		}
	}
}

func TestRingBufferEmptyInsert(t *testing.T) {
	rb := zqic.NewRingBuffer(16)
	if err := rb.Insert(0, nil); err != nil {
		t.Fatal(err)
	}
	if rb.Available() != 0 {
		t.Fatal("empty insert should produce no data")
	}
}

func TestRingBufferWrapAround(t *testing.T) {
	rb := zqic.NewRingBuffer(8)

	// Fill and consume most of the buffer
	rb.Insert(0, []byte("abcde"))
	rb.Advance(5)

	// Now insert wrapping around
	rb.Insert(5, []byte("fghijk"))
	data := rb.Peek()
	if string(data) != "fghijk" {
		t.Fatalf("peek=%q", data)
	}
}

func TestRingBufferNextMessage(t *testing.T) {
	rb := zqic.NewRingBuffer(64)
	// Length-prefixed message: 4-byte BE length + payload
	msg := []byte("test message")
	framed := make([]byte, 4+len(msg))
	framed[0] = 0
	framed[1] = 0
	framed[2] = 0
	framed[3] = byte(len(msg))
	copy(framed[4:], msg)

	rb.Insert(0, framed)
	result, err := rb.NextMessage()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(result, msg) {
		t.Fatalf("message=%q", result)
	}
}

func TestRingBufferNextMessageIncomplete(t *testing.T) {
	rb := zqic.NewRingBuffer(64)
	if err := rb.Insert(0, []byte{0, 0, 0, 10}); err != nil {
		t.Fatal(err)
	}
	if msg, err := rb.NextMessage(); msg != nil || err != iox.ErrWouldBlock || rb.ReadOffset() != 0 {
		t.Fatalf("message=%q, err=%v, offset=%d", msg, err, rb.ReadOffset())
	}
}

func TestRingBufferNextMessageTooShort(t *testing.T) {
	rb := zqic.NewRingBuffer(64)
	if err := rb.Insert(0, []byte{0, 0}); err != nil {
		t.Fatal(err)
	}
	if msg, err := rb.NextMessage(); msg != nil || err != iox.ErrWouldBlock || rb.ReadOffset() != 0 {
		t.Fatalf("message=%q, err=%v, offset=%d", msg, err, rb.ReadOffset())
	}
}

func TestRingBufferNextMessageOversize(t *testing.T) {
	for _, prefix := range [][]byte{{0, 0, 0, 61}, {0xff, 0xff, 0xff, 0xff}} {
		rb := zqic.NewRingBuffer(64)
		if err := rb.Insert(0, prefix); err != nil {
			t.Fatal(err)
		}
		if msg, err := rb.NextMessage(); msg != nil || err != zqic.ErrFrameTruncated || rb.ReadOffset() != 0 {
			t.Fatalf("prefix=%x: message=%q, err=%v, offset=%d", prefix, msg, err, rb.ReadOffset())
		}
	}
}

func TestRingBufferNextMessageBorrow(t *testing.T) {
	batch := []byte("\x00\x00\x00\x04abcd\x00\x00\x00\x04wxyz")
	for start := range len(batch) {
		rb := zqic.NewRingBuffer(len(batch))
		if err := rb.Insert(0, batch[:start]); err != nil {
			t.Fatal(err)
		}
		rb.Advance(uint64(start))
		if err := rb.Insert(rb.ReadOffset(), batch); err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"abcd", "wxyz"} {
			first, second := rb.PeekVec()
			var direct *byte
			switch {
			case len(first) >= 4+len(want):
				direct = &first[4]
			case len(first) <= 4:
				direct = &second[4-len(first)]
			}
			msg, err := rb.NextMessage()
			if err != nil || string(msg) != want {
				t.Fatalf("start=%d: message=%q, err=%v, want %q", start, msg, err, want)
			}
			if direct != nil && &msg[0] != direct {
				t.Errorf("start=%d: copied contiguous payload %q", start, want)
			}
			if cap(msg) != len(msg) {
				t.Errorf("start=%d: payload %q exposes %d bytes of capacity", start, want, cap(msg))
			}
		}
		if rb.ReadOffset() != uint64(start+len(batch)) {
			t.Fatalf("start=%d: offset=%d", start, rb.ReadOffset())
		}
	}
}

func TestRingBufferNextMessageReordered(t *testing.T) {
	const start = 61
	batch := []byte("\x00\x00\x00\x18abcdefghijklmnopqrstuvwx\x00\x00\x00\x00")
	for _, gap := range []int{2, 16} {
		rb := zqic.NewStream(0, 64).RecvRing
		if err := rb.Insert(0, make([]byte, start)); err != nil {
			t.Fatal(err)
		}
		rb.Advance(start)
		// Alternate bytes first to exceed the stream ring's inline gap table.
		for i := 1; i < len(batch); i += 2 {
			if err := rb.Insert(start+uint64(i), batch[i:i+1]); err != nil {
				t.Fatal(err)
			}
		}
		if err := rb.Insert(start, batch[:gap]); err != nil {
			t.Fatal(err)
		}
		if err := rb.Insert(start+uint64(gap+1), batch[gap+1:]); err != nil {
			t.Fatal(err)
		}
		if msg, err := rb.NextMessage(); msg != nil || err != iox.ErrWouldBlock || rb.ReadOffset() != start {
			t.Fatalf("gap=%d: message=%q, err=%v, offset=%d", gap, msg, err, rb.ReadOffset())
		}
		if err := rb.Insert(start+uint64(gap), batch[gap:gap+1]); err != nil {
			t.Fatal(err)
		}
		if msg, err := rb.NextMessage(); err != nil || !bytes.Equal(msg, batch[4:28]) || rb.ReadOffset() != start+28 {
			t.Fatalf("gap=%d: message=%q, err=%v, offset=%d", gap, msg, err, rb.ReadOffset())
		}
		if msg, err := rb.NextMessage(); err != nil || msg == nil || len(msg) != 0 || rb.ReadOffset() != uint64(start+len(batch)) {
			t.Fatalf("gap=%d: empty message=%#v, err=%v, offset=%d", gap, msg, err, rb.ReadOffset())
		}
	}
}

func TestRingBufferReadWriteOffsets(t *testing.T) {
	rb := zqic.NewRingBuffer(32)
	rb.Insert(0, []byte("data"))
	if rb.ReadOffset() != 0 {
		t.Fatalf("read_off=%d", rb.ReadOffset())
	}
	if rb.WriteOffset() != 4 {
		t.Fatalf("write_off=%d", rb.WriteOffset())
	}
	rb.Advance(4)
	if rb.ReadOffset() != 4 {
		t.Fatalf("read_off after advance=%d", rb.ReadOffset())
	}
}

func TestRingBufferPanicNonPowerOfTwo(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic")
		}
	}()
	zqic.NewRingBuffer(10)
}

func TestRingBufferPanicZero(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic")
		}
	}()
	zqic.NewRingBuffer(0)
}

func TestGapSetAtCapacity(t *testing.T) {
	// Three resident bytes and three missing bytes per pair. Either
	// adding an isolated gap or splitting one can require a ninth pair.
	var full zqic.GapSet
	var mask uint64
	for i := uint64(0); i < 48; i += 6 {
		if err := full.Add(i+3, i+6); err != nil {
			t.Fatal(err)
		}
		mask |= 7 << (i + 3)
	}
	for lo := range uint64(50) {
		for hi := lo; hi <= 50; hi++ {
			span := uint64(1)<<hi - uint64(1)<<lo
			for _, add := range []bool{false, true} {
				g := full
				var err error
				var want uint64
				if add {
					err, want = g.Add(lo, hi), mask|span
				} else {
					err, want = g.Remove(lo, hi), mask&^span
				}
				count := bits.OnesCount64(want &^ (want << 1))
				if count > 8 {
					if err != zqic.ErrGapOverflow || g != full {
						t.Fatalf("add=%t [%d,%d) overflow: err=%v, changed=%t", add, lo, hi, err, g != full)
					}
					continue
				}
				if err != nil || g.Len() != count {
					t.Fatalf("add=%t [%d,%d): %d gaps, %v, want %d", add, lo, hi, g.Len(), err, count)
				}
				for i := range uint64(51) {
					next := i + uint64(bits.TrailingZeros64(want>>i))
					if g.Contains(i) != (next == i) || g.ContiguousFrom(i, 51) != min(next, 51) {
						t.Fatalf("add=%t [%d,%d): offset %d, want mask %b", add, lo, hi, i, want)
					}
				}
			}
		}
	}
}

func TestRingBufferGapSplitOverflowDoesNotExposeMissingSuffix(t *testing.T) {
	rb := zqic.NewRingBuffer(256)
	for i := 0; i < 8; i++ {
		off := uint64(10 + i*20)
		if err := rb.Insert(off, []byte{byte(i)}); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	if err := rb.Insert(2, []byte("xxx")); !errors.Is(err, zqic.ErrGapOverflow) {
		t.Fatalf("expected ErrGapOverflow, got %v", err)
	}
	if got := rb.Available(); got != 0 {
		t.Fatalf("available after failed insert = %d, want 0", got)
	}
	if err := rb.Insert(0, []byte("ab")); err != nil {
		t.Fatalf("prefix insert: %v", err)
	}
	if got := rb.Available(); got != 2 {
		t.Fatalf("available after prefix insert = %d, want 2", got)
	}
	if got := string(rb.Peek()); got != "ab" {
		t.Fatalf("peek=%q, want %q", got, "ab")
	}
}

// Keep a flat history at absolute offsets, including every prior ring turn.
func TestStreamReassemblyAcrossTurns(t *testing.T) {
	for _, n := range []int{32, 64, 128, 256, 1024, 2048, 4096} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			r := zqic.NewStream(0, n).RecvRing
			data := make([]byte, n+16*(n+5))
			for i := range data {
				data[i] = byte(i + i/n)
			}
			seen := make([]bool, len(data))
			read, high := 0, 0
			check := func() {
				t.Helper()
				end := read
				for end < high && seen[end] {
					end++
				}
				a, b := r.PeekVec()
				want := data[read:end]
				if r.ReadOffset() != uint64(read) || r.WriteOffset() != uint64(high) ||
					r.Available() != len(want) || !bytes.Equal(r.Peek(), want) ||
					len(a)+len(b) != len(want) || !bytes.Equal(a, want[:len(a)]) || !bytes.Equal(b, want[len(a):]) {
					t.Fatalf("read %d..%d of %d, want %d..%d of %d", r.ReadOffset(), r.ReadOffset()+uint64(r.Available()), r.WriteOffset(), read, end, high)
				}
			}
			put := func(lo, hi int) {
				t.Helper()
				if err := r.Insert(uint64(lo), data[lo:hi]); err != nil {
					t.Fatalf("insert [%d,%d) at %d: %v", lo, hi, read, err)
				}
				for i := lo; i < hi; i++ {
					seen[i] = true
				}
				high = max(high, hi)
				check()
			}
			take := func(count int) {
				t.Helper()
				r.Advance(uint64(count))
				read += count
				check()
			}
			put(0, n-11)
			take(n - 11)
			for turn := range 16 {
				base := read
				for i := 3; i <= 17; i += 2 {
					put(base+i, base+i+1)
				}
				// The ninth gap alternates between a split and a jump.
				if turn%2 == 0 {
					put(base+1, base+2)
				}
				put(base+n-1, base+n)
				if turn%4 < 2 {
					// Leave the leading gaps open while replaying a resident
					// suffix, then repair several holes with that same suffix.
					put(base+18, base+n)
					put(base+18, base+n)
					put(base+9, base+n)
				}
				put(base, base+5)
				take(5)
				// A matching prefix followed by one new byte.
				put(base+n-1, base+n+1)
				put(base+n+4, base+n+5)
				// A conflict in the last slot must leave all earlier holes open.
				bad := bytes.Clone(data[read:high])
				bad[len(bad)-1] ^= 1
				if err := r.Insert(uint64(read), bad); err != zqic.ErrOverlap {
					t.Fatal("late conflict", err)
				}
				check()
				put(read+1, high-1)
				put(read, high)
				put(read, high)
				take(n)
			}
		})
	}
}

func TestStreamReassemblyAllocs(t *testing.T) {
	for _, n := range []int{1024, 2048} {
		r := zqic.NewStream(0, n).RecvRing
		data := make([]byte, n-3)
		if allocs := testing.AllocsPerRun(100, func() {
			base := r.ReadOffset()
			for i := 1; i < len(data); i += 2 {
				if err := r.Insert(base+uint64(i), data[i:i+1]); err != nil {
					t.Fatal(err)
				}
			}
			if err := r.Insert(base, data); err != nil || r.Available() != len(data) {
				t.Fatal("repair", err)
			}
			r.Advance(uint64(len(data)))
		}); allocs != 0 {
			t.Fatalf("window %d: reassembly allocated %v times per turn", n, allocs)
		}
	}
}

func TestGapSetMergeMultiple(t *testing.T) {
	var g zqic.GapSet
	g.Add(0, 5)
	g.Add(10, 15)
	g.Add(20, 25)
	// Add a gap that merges all three
	g.Add(0, 25)
	if g.Len() != 1 {
		t.Fatalf("len=%d, expected 1 after merge", g.Len())
	}
	if g.Get(0).Start != 0 || g.Get(0).End != 25 {
		t.Fatalf("gap=[%d,%d)", g.Get(0).Start, g.Get(0).End)
	}
}
