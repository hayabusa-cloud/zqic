// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"encoding/binary"
	"slices"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

// The lowest range includes packet zero. Vary both widths across the inline boundary.
func peerRanges(count int) []zqic.ResolvedRange {
	ranges := make([]zqic.ResolvedRange, count)
	var lo int64
	for i := count - 1; i >= 0; i-- {
		hi := lo + int64(i%5)
		if i%11 == 0 {
			hi += 64
		}
		ranges[i] = zqic.ResolvedRange{Smallest: lo, Largest: hi}
		lo = hi + 2 + int64(i%73)
	}
	return ranges
}

func peerACKBytes(ft zqic.FrameType, path uint64, ranges []zqic.ResolvedRange) []byte {
	b := zqic.AppendVarint(nil, uint64(ft))
	if ft == zqic.FramePathACK || ft == zqic.FramePathACKECN {
		b = zqic.AppendVarint(b, path)
	}
	b = zqic.AppendVarint(b, uint64(ranges[0].Largest))
	b = zqic.AppendVarint(b, 7)
	b = zqic.AppendVarint(b, uint64(len(ranges)-1))
	for i, r := range ranges {
		if i > 0 {
			b = zqic.AppendVarint(b, uint64(ranges[i-1].Smallest-r.Largest-2))
		}
		b = zqic.AppendVarint(b, uint64(r.Largest-r.Smallest))
	}
	if ft == zqic.FrameACKECN || ft == zqic.FramePathACKECN {
		b = append(b, 3, 4, 5)
	}
	return b
}

func TestPeerACKRangeErrors(t *testing.T) {
	wire := peerACKBytes(zqic.FrameACKECN, 0, peerRanges(65))
	for i := 1; i < len(wire); i++ {
		if _, n, err := zqic.ParseFrame(wire[:i]); n != 0 || err != iox.ErrWouldBlock {
			t.Fatalf("frame prefix of %d bytes consumed %d, error %v", i, n, err)
		}
		if _, err := zqic.ParseAckFrame(wire[1:i], true); err != zqic.ErrFrameTruncated {
			t.Fatalf("ACK payload prefix of %d bytes: %v", i-1, err)
		}
	}
	impossible := []byte{byte(zqic.FrameACK), 0, 0}
	impossible = zqic.AppendVarint(impossible, zqic.MaxVarint)
	impossible = append(impossible, 0)
	if _, n, err := zqic.ParseFrame(impossible); n != 0 || err != iox.ErrWouldBlock {
		t.Fatal("count exceeds remaining input", n, err)
	}
	if _, err := zqic.ParseAckFrame(impossible[1:], false); err != zqic.ErrFrameTruncated {
		t.Fatal("count exceeds remaining ACK body", err)
	}
	invalid := peerACKBytes(zqic.FrameACK, 0, peerRanges(33))
	invalid[len(invalid)-1]++ // the last range now extends below packet zero
	f, _, err := zqic.ParseFrame(invalid)
	if err != nil {
		t.Fatal("structural parse", err)
	}
	if pf, err := f.ParsedFrameChecked(); err != zqic.ErrFrameEncoding || pf.HasAckFrame || pf.Err != err {
		t.Fatal("invalid final range projected", err)
	}
	if _, err := zqic.ParseAckFrame(f.Data, false); err != zqic.ErrFrameEncoding {
		t.Fatal("invalid final range resolved", err)
	}
}

func TestPeerACKFourByteRangeCount(t *testing.T) {
	const count = 1<<14 + 1
	ranges := make([]zqic.ResolvedRange, count)
	for i := range ranges {
		pn := int64(2 * (count - i - 1))
		ranges[i] = zqic.ResolvedRange{Smallest: pn, Largest: pn}
	}
	wire := peerACKBytes(zqic.FrameACK, 0, ranges)
	f, n, err := zqic.ParseFrame(wire)
	if err != nil || n != len(wire) || f.NumAckRanges() != count {
		t.Fatal("four-byte range count", n, err)
	}
	storage := make([]zqic.ResolvedRange, count)
	pf, err := f.ParsedFrameWithAckStorage(storage[:0])
	view := pf.AckFrameValue.RangesView()
	if err != nil || !slices.Equal(view, ranges) || &view[0] != &storage[0] {
		t.Fatal("large ACK projection", err)
	}
}

func TestPeerACKWideInlinePrefix(t *testing.T) {
	b := []byte{byte(zqic.FramePathACKECN), 1}
	wide := func(v uint64) { b = binary.BigEndian.AppendUint64(b, 3<<62|v) }
	for _, v := range []uint64{86, 7, 32, 0} {
		wide(v)
	}
	for range 31 {
		wide(0)
		wide(0)
	}
	for _, v := range []uint64{17, 5, 3, 4, 5} {
		wide(v)
	}
	f, n, err := zqic.ParseFrame(b)
	if err != nil || n != len(b) || f.AckRange(32) != (zqic.AckRange{Gap: 17, Range: 5}) {
		t.Fatal("pair after 528-byte ACK prefix", n, err)
	}
	af, err := f.ParsedFrameChecked()
	if err != nil || af.AckFrameValue.Range(32) != (zqic.ResolvedRange{Smallest: 0, Largest: 5}) ||
		af.AckFrameValue.ECN != (zqic.ECNCounts{ECT0: 3, ECT1: 4, ECNCE: 5}) {
		t.Fatal("resolved final interval or ECN", err)
	}
}

func TestPeerACKCallerRanges(t *testing.T) {
	raw := make([]zqic.AckRange, 33)
	f := zqic.Frame{Type: zqic.FrameACKECN, LargestAcked: zqic.MaxVarint, AckRanges: raw}
	raw[1].Gap = zqic.MaxVarint - 64
	for _, count := range []int{0, len(raw)} {
		f.AckRangeCount = count
		pf, err := f.ParsedFrameChecked()
		if err != nil || pf.AckFrameValue.Range(32) != (zqic.ResolvedRange{}) {
			t.Fatal("valid 62-bit gap", count, err)
		}
	}
	storage := peerRanges(len(raw))
	want := slices.Clone(storage)
	for _, change := range []func(*zqic.Frame){
		func(f *zqic.Frame) { f.ECT1 = zqic.MaxVarint + 1 },
		func(f *zqic.Frame) { f.LargestAcked = zqic.MaxVarint + 1 },
		func(f *zqic.Frame) { f.AckRanges[1].Gap++ },
	} {
		invalid := f
		invalid.AckRanges = slices.Clone(raw)
		change(&invalid)
		pf, err := invalid.ParsedFrameWithAckStorage(storage)
		if err != zqic.ErrFrameEncoding || pf.HasAckFrame || !slices.Equal(storage, want) {
			t.Fatal("invalid caller range or field affected the destination", err)
		}
	}
}

func TestPeerACKStorage(t *testing.T) {
	for _, count := range []int{32, 33, 513} {
		want := peerRanges(count)
		wire := peerACKBytes(zqic.FrameACKECN, 0, want)
		scratch := make([]zqic.ResolvedRange, count+1)
		sentinel := zqic.ResolvedRange{Largest: -1}
		scratch[0], scratch[count] = sentinel, sentinel
		allocs := testing.AllocsPerRun(1000, func() {
			f, n, err := zqic.ParseFrame(wire)
			if err != nil || n != len(wire) {
				t.Fatal("parse", n, err)
			}
			pf, err := f.ParsedFrameWithAckStorage(scratch[:0])
			if err != nil || !pf.HasAckFrame || !slices.Equal(pf.AckFrameValue.RangesView(), want) {
				t.Fatal("projection", err)
			}
			view := pf.AckFrameValue.RangesView()
			if cap(view) != count || (&view[0] == &scratch[0]) != (count > 32) {
				t.Fatalf("%d-range storage", count)
			}
		})
		if allocs != 0 || (count == 32 && scratch[0] != sentinel) || scratch[count] != sentinel {
			t.Fatalf("%d ranges: %g allocations or changed scratch bounds", count, allocs)
		}
		if count > 32 {
			f, _, _ := zqic.ParseFrame(wire)
			short := scratch[: count-1 : count-1]
			clear(short)
			pf, err := f.ParsedFrameWithAckStorage(short)
			if err != nil || !slices.Equal(pf.AckFrameValue.RangesView(), want) || short[0] != (zqic.ResolvedRange{}) {
				t.Fatal("short scratch did not yield independently owned ranges", err)
			}
		}
	}

	ranges := peerRanges(65)
	wire := peerACKBytes(zqic.FrameACK, 0, ranges)
	wire[len(wire)-1]++
	f, _, _ := zqic.ParseFrame(wire)
	storage := slices.Clone(ranges)
	if pf, err := f.ParsedFrameWithAckStorage(storage); err != zqic.ErrFrameEncoding || pf.HasAckFrame || !slices.Equal(storage, ranges) {
		t.Fatal("a failed projection published or overwrote ranges", err)
	}
}
