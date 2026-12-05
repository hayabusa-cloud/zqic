// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"errors"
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
}

func TestRingBufferOutOfWindow(t *testing.T) {
	rb := zqic.NewRingBuffer(16)
	err := rb.Insert(20, []byte("too far"))
	if err == nil {
		t.Fatal("expected out of window error")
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

func TestGapSetRemoveSplitAtMaxGaps(t *testing.T) {
	var g zqic.GapSet
	// Fill to capacity
	for i := 0; i < 8; i++ {
		off := uint64(i * 20)
		g.Add(off, off+10)
	}
	if err := g.Remove(2, 5); !errors.Is(err, zqic.ErrGapOverflow) {
		t.Fatalf("expected ErrGapOverflow, got %v", err)
	}
	if g.Len() != 8 {
		t.Fatalf("len=%d, want 8", g.Len())
	}
	if gap := g.Get(0); gap.Start != 0 || gap.End != 10 {
		t.Fatalf("gap0=[%d,%d), want [0,10)", gap.Start, gap.End)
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
