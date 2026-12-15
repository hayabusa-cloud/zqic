// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"bytes"
	"encoding/binary"
	"math/bits"

	"code.hybscloud.com/iox"
)

// RingBuffer is a per-stream non-blocking ring buffer with offset-based
// out-of-order insertion and gap tracking. Its power-of-two window
// determines the mask. A flight can limit storage to a known final size.
type RingBuffer struct {
	buf     []byte
	scratch []byte // only for rings that expose single-slice reads
	mask    uint64
	readOff uint64 // stream offset of the read cursor
	highOff uint64 // one past the highest offset ever written
	gaps    GapSet
	// STREAM and CRYPTO receivers spill the gap table into a bitmap.
	// Received slots and slots outside [readOff, highOff) are clear.
	// A fixed window can omit whole words known to stay clear.
	holes       []uint64 // external bitmap when the gap table is too small
	inlineWords uint8    // bitmap words that reuse gaps.bounds while sparse
	sparse      bool
	sparseEnd   uint64 // first missing offset while sparse
}

// NewRingBuffer creates a standalone ring with room for eight gaps.
// Insert returns ErrGapOverflow if a jump or split needs another gap.
// NewRingBuffer panics if capacity is not a positive power of two.
func NewRingBuffer(capacity int) *RingBuffer {
	r := new(RingBuffer)
	r.reserve(capacity, true)
	return r
}

func (r *RingBuffer) reserve(capacity int, singleSlice bool) {
	if capacity <= 0 || capacity&(capacity-1) != 0 {
		panic("zqic: ring buffer capacity must be a power of two")
	}
	r.buf = make([]byte, capacity)
	if singleSlice {
		r.scratch = make([]byte, capacity)
	}
	r.mask = uint64(capacity - 1)
}

func newReceiveRing(capacity int) *RingBuffer {
	r := new(RingBuffer)
	r.reserveReceive(capacity, true)
	return r
}

// Reserve a fresh receiver's payload and gap storage together, before
// the peer can send any bytes.
func (r *RingBuffer) reserveReceive(capacity int, singleSlice bool) {
	r.reserve(capacity, singleSlice)
	r.reserveHoles(uint64(capacity))
}

// A final size within the initial grant precludes wrap. Keep the original
// mask so consumed bytes still map to their slots during overlap checks.
func (r *RingBuffer) reserveFinal(end, offset uint64) {
	r.buf = make([]byte, end)
	r.reserveFixedHoles(end, offset)
}

// Only positions before the first known suffix can be missing. Even
// without a suffix, a gap needs a received byte after it, so the last
// position in a nonwrapping window can never be a gap.
func (r *RingBuffer) reserveFixedHoles(end, offset uint64) {
	if end != 0 {
		r.reserveHoles(min(offset, end-1))
	}
}

// Intervals and bits never need to be resident at the same time.
func (r *RingBuffer) reserveHoles(positions uint64) {
	words := (positions + 63) / 64
	if words <= uint64(len(r.gaps.bounds)) {
		r.inlineWords = uint8(words)
	} else {
		r.holes = make([]uint64, words)
	}
}

func (r *RingBuffer) bitmap() []uint64 {
	if r.inlineWords != 0 {
		return r.gaps.bounds[:r.inlineWords]
	}
	return r.holes
}

// Insert writes data at the given stream offset into the ring buffer.
// Handles out-of-order delivery by tracking gaps. Returns an error if
// the offset is outside the current receive window.
func (r *RingBuffer) Insert(offset uint64, data []byte) error {
	if len(data) == 0 {
		return nil
	}

	end := offset + uint64(len(data))
	if end < offset {
		return ErrOutOfWindow
	}

	// Check window bounds.
	windowEnd := r.readOff + uint64(len(r.buf))
	if offset < r.readOff || end > windowEnd {
		return ErrOutOfWindow
	}

	if offset < r.highOff {
		lo, hi, ok := r.checkOverlap(offset, data[:min(end, r.highOff)-offset], false)
		if !ok {
			return ErrOverlap
		}
		// Extend the repair through any new tail. A matching duplicate
		// needs neither a payload copy nor a coverage update.
		if end > r.highOff {
			hi = end
		}
		if lo == hi {
			return nil
		}
		data = data[lo-offset : hi-offset]
		offset, end = lo, hi
	}

	if err := r.recordRange(offset, end); err != nil {
		return err
	}
	start := offset & r.mask
	n := copy(r.buf[start:], data)
	copy(r.buf, data[n:])
	return nil
}

// checkOverlap compares the requested turn's resident bytes. For the current
// turn it also bounds all holes in one interval, or returns [end,end) if
// there are none. The previous turn still owns the slots under those holes.
func (r *RingBuffer) checkOverlap(offset uint64, data []byte, previous bool) (first, last uint64, ok bool) {
	if r.sparse {
		return r.checkSparseOverlap(offset, data, previous)
	}
	end := offset + uint64(len(data))
	first, last = end, end
	for i := range r.gaps.Len() {
		g := r.gaps.Get(i)
		if g.Start >= end {
			break
		}
		if g.End <= offset {
			continue
		}
		lo, hi := max(offset, g.Start), min(end, g.End)
		if previous {
			if !r.equalAt(lo, data[lo-offset:hi-offset]) {
				return 0, 0, false
			}
		} else {
			if lo > offset && !r.equalAt(offset, data[:lo-offset]) {
				return 0, 0, false
			}
			first, last = min(first, lo), hi
		}
		data = data[hi-offset:]
		offset = hi
	}
	return first, last, previous || len(data) == 0 || r.equalAt(offset, data)
}

func (r *RingBuffer) equalAt(offset uint64, data []byte) bool {
	a, b := r.spans(offset, len(data))
	return bytes.Equal(a, data[:len(a)]) && bytes.Equal(b, data[len(a):])
}

// Check one physical word at a time, even for alternating single-byte gaps.
func (r *RingBuffer) checkSparseOverlap(start uint64, data []byte, previous bool) (first, last uint64, ok bool) {
	words := r.bitmap()
	end := start + uint64(len(data))
	first, last = end, end
	for start < end {
		i, shift, n := r.wordSpan(start, end)
		if i >= uint64(len(words)) {
			// The rest is resident, including the whole original FIN suffix.
			return first, last, previous || r.equalAt(start, data)
		}
		all := uint64(1)<<n - 1
		holes := (words[i] >> shift) & all
		resident := holes
		if !previous {
			if holes != 0 {
				first = min(first, start+uint64(bits.TrailingZeros64(holes)))
				last = start + uint64(bits.Len64(holes))
			}
			resident ^= all
		}
		pos := start & r.mask
		if resident == all {
			if !bytes.Equal(r.buf[pos:pos+n], data[:n]) {
				return 0, 0, false
			}
		} else {
			for resident != 0 {
				bit := uint64(bits.TrailingZeros64(resident))
				if r.buf[pos+bit] != data[bit] {
					return 0, 0, false
				}
				resident &= resident - 1
			}
		}
		data = data[n:]
		start += n
	}
	return first, last, true
}

// Record a nonempty range inside the backed window. A locally stopped
// stream uses the same coverage after releasing its payload storage.
func (r *RingBuffer) recordRange(offset, end uint64) error {
	if offset == r.highOff {
		r.highOff = end
		return nil
	}
	if !r.sparse {
		var err error
		if offset > r.highOff {
			err = r.gaps.Add(r.highOff, offset)
		} else {
			err = r.gaps.Remove(offset, end)
		}
		if err == nil {
			r.highOff = max(r.highOff, end)
			return nil
		}
		if r.holes == nil && r.inlineWords == 0 {
			return err
		}
		r.spillGaps()
	}
	if offset > r.highOff {
		r.setHoles(r.highOff, offset, true)
	} else {
		r.setHoles(max(offset, r.sparseEnd), min(end, r.highOff), false)
	}
	r.highOff = max(r.highOff, end)
	if offset <= r.sparseEnd && r.sparseEnd < end {
		r.sparseEnd = r.firstHole(end)
		r.sparse = r.sparseEnd < r.highOff
	}
	return nil
}

// Overflow leaves the eight intervals intact. Save them on the stack
// only when their own words will hold the bitmap.
func (r *RingBuffer) spillGaps() {
	gaps := &r.gaps
	if r.inlineWords != 0 {
		saved := r.gaps
		gaps = &saved
		clear(r.gaps.bounds[:r.inlineWords])
	}
	for i := range gaps.Len() {
		g := gaps.Get(i)
		r.setHoles(g.Start, g.End, true)
	}
	r.sparseEnd = gaps.Get(0).Start
	r.gaps.Reset()
	r.sparse = true
}

// wordSpan stops at both a word boundary and the wrap of a sub-word ring.
func (r *RingBuffer) wordSpan(start, end uint64) (index, shift, n uint64) {
	i := start & r.mask
	return i / 64, i % 64, min(end-start, min(r.mask+1, 64)-i%64)
}

func (r *RingBuffer) setHoles(start, end uint64, missing bool) {
	words := r.bitmap()
	for start < end {
		i, shift, n := r.wordSpan(start, end)
		mask := (uint64(1)<<n - 1) << shift
		if missing {
			words[i] |= mask
		} else {
			if i >= uint64(len(words)) {
				return // A stopped reader can clear through the fixed suffix.
			}
			words[i] &^= mask
		}
		start += n
	}
}

func (r *RingBuffer) firstHole(start uint64) uint64 {
	words := r.bitmap()
	for start < r.highOff {
		i, shift, n := r.wordSpan(start, r.highOff)
		if i >= uint64(len(words)) {
			break
		}
		if bit := uint64(bits.TrailingZeros64(words[i] >> shift)); bit < n {
			return start + bit
		}
		start += n
	}
	return r.highOff
}

func (r *RingBuffer) contiguousEnd() uint64 {
	if r.sparse {
		return r.sparseEnd
	}
	if r.gaps.Len() > 0 {
		return r.gaps.Get(0).Start
	}
	return r.highOff
}

func (r *RingBuffer) acceptedPrefixConflicts(offset uint64, data []byte) bool {
	// Project by the ring period even when the final size limits storage.
	width := r.mask + 1
	lo := max(offset, r.readOff-min(r.readOff, width))
	hi := min(offset+uint64(len(data)), r.readOff)
	if lo >= hi {
		return false
	}
	data = data[lo-offset : hi-offset]

	// Project into the current window. Beyond highOff no slot has been reused.
	next := lo + width
	if next >= r.highOff {
		return !r.equalAt(next, data)
	}
	n := min(r.highOff-next, uint64(len(data)))
	_, _, ok := r.checkOverlap(next, data[:n], true)
	return !ok || n < uint64(len(data)) && !r.equalAt(next+n, data[n:])
}

// Peek returns contiguous readable data from the read cursor.
// The returned slice is valid until the next Peek, NextMessage, Insert, or Advance.
func (r *RingBuffer) Peek() []byte {
	n := r.Available()
	if n == 0 {
		return nil
	}
	return r.bytesAt(r.readOff, n)
}

// PeekVec returns contiguous readable data as one or two physical slices.
// The returned slices are valid until the next Insert, Advance, or successful NextMessage.
func (r *RingBuffer) PeekVec() (first, second []byte) {
	if r.buf == nil {
		return nil, nil
	}
	n := r.Available()
	if n == 0 {
		return nil, nil
	}
	return r.spans(r.readOff, n)
}

func (r *RingBuffer) spans(off uint64, n int) (first, second []byte) {
	tail := r.buf[off&r.mask:]
	if n <= len(tail) {
		return tail[:n:n], nil
	}
	head := n - len(tail)
	return tail, r.buf[:head:head]
}

// bytesAt returns one view of a range already known to be readable.
func (r *RingBuffer) bytesAt(off uint64, n int) []byte {
	first, second := r.spans(off, n)
	if len(second) == 0 {
		return first
	}
	out := r.scratch[:n:n]
	copy(out, first)
	copy(out[len(first):], second)
	return out
}

// Advance moves the read cursor forward by n consumed bytes.
// The caller must take at most Available bytes.
func (r *RingBuffer) Advance(n uint64) {
	r.readOff += n
}

// Available returns the number of contiguous readable bytes.
func (r *RingBuffer) Available() int {
	if r.buf == nil {
		return 0
	}
	return int(r.contiguousEnd() - r.readOff)
}

// ReadOffset returns the current read cursor position (stream offset).
func (r *RingBuffer) ReadOffset() uint64 {
	return r.readOff
}

// WriteOffset returns the highest offset written.
func (r *RingBuffer) WriteOffset() uint64 {
	return r.highOff
}

// NextMessage consumes one message with a four-byte big-endian payload length.
// An incomplete message returns iox.ErrWouldBlock. A length that cannot fit in
// the ring returns ErrFrameTruncated. Both errors leave the read cursor in place.
// The returned read-only payload borrows the ring directly when contiguous and
// the ring's scratch when it wraps. Its capacity equals its length. Consume or
// copy it before the next Peek, NextMessage, Insert, or Advance.
func (r *RingBuffer) NextMessage() ([]byte, error) {
	available := r.Available()
	if available < 4 {
		return nil, iox.ErrWouldBlock
	}

	n := uint64(binary.BigEndian.Uint32(r.bytesAt(r.readOff, 4)))
	if n > uint64(len(r.buf)-4) {
		return nil, ErrFrameTruncated
	}
	payload := r.readOff + 4
	if n > uint64(available-4) {
		return nil, iox.ErrWouldBlock
	}

	msg := r.bytesAt(payload, int(n))
	r.Advance(4 + n)
	return msg[:len(msg):len(msg)], nil
}
