// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"encoding/binary"

	"code.hybscloud.com/iox"
)

// RingBuffer is a per-stream non-blocking ring buffer with offset-based
// out-of-order insertion and gap tracking. Buffer size must be a
// power of two for bitwise masking.
type RingBuffer struct {
	buf     []byte
	scratch []byte
	mask    uint64
	readOff uint64 // stream offset of the read cursor
	highOff uint64 // one past the highest offset ever written
	gaps    GapSet
	// Stream rings provision one bit per byte for reorderings that exceed the
	// inline gap table. In-order traffic stays on the compact gap path.
	presence  []uint64
	sparse    bool
	sparseEnd uint64 // first missing offset in the bitmap, or highOff
}

// NewRingBuffer creates a ring buffer with the given power-of-two
// capacity. It panics if capacity is not a power of two.
func NewRingBuffer(capacity int) *RingBuffer {
	if capacity <= 0 || capacity&(capacity-1) != 0 {
		panic("zqic: ring buffer capacity must be a power of two")
	}
	return &RingBuffer{
		buf:     make([]byte, capacity),
		scratch: make([]byte, capacity),
		mask:    uint64(capacity - 1),
	}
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

	for i, b := range data {
		off := offset + uint64(i)
		if off < r.highOff && r.present(off) && r.buf[off&r.mask] != b {
			return ErrOverlap
		}
	}

	if err := r.recordRange(offset, end); err != nil {
		return err
	}
	start := offset & r.mask
	n := copy(r.buf[start:], data)
	copy(r.buf, data[n:])
	return nil
}

// Record a nonempty range inside the backed window. A locally stopped
// stream uses the same coverage after dropping both payload buffers.
func (r *RingBuffer) recordRange(offset, end uint64) error {
	// Track gaps: if this insert is after the current highOff,
	// there's a gap between highOff and offset.
	if !r.sparse {
		gaps := r.gaps
		var err error
		if offset > r.highOff {
			err = gaps.Add(r.highOff, offset)
		}
		if err == nil {
			err = gaps.Remove(offset, end)
		}
		if err == nil {
			r.gaps = gaps
		} else {
			if r.presence == nil {
				return err
			}
			for pos := r.readOff; pos < r.highOff; pos++ {
				if !r.gaps.Contains(pos) {
					r.markPresent(pos)
				}
			}
			r.sparseEnd = r.gaps.ContiguousFrom(r.readOff, r.highOff)
			r.sparse = true
		}
	}
	if r.sparse {
		for pos := offset; pos < end; pos++ {
			r.markPresent(pos)
		}
	}

	// Advance highOff if this extends the written frontier.
	if end > r.highOff {
		r.highOff = end
	}
	if r.sparse && offset <= r.sparseEnd && r.sparseEnd < end {
		r.sparseEnd = end
		for r.sparseEnd < r.highOff && r.present(r.sparseEnd) {
			r.sparseEnd++
		}
	}

	return nil
}

func (r *RingBuffer) markPresent(off uint64) {
	i := off & r.mask
	r.presence[i/64] |= uint64(1) << (i % 64)
}

func (r *RingBuffer) present(off uint64) bool {
	if !r.sparse {
		return !r.gaps.Contains(off)
	}
	i := off & r.mask
	return r.presence[i/64]&(uint64(1)<<(i%64)) != 0
}

func (r *RingBuffer) contiguousEnd(start, limit uint64) uint64 {
	if !r.sparse {
		return r.gaps.ContiguousFrom(start, limit)
	}
	if start <= r.sparseEnd {
		return min(r.sparseEnd, limit)
	}
	for start < limit && r.present(start) {
		start++
	}
	return start
}

func (r *RingBuffer) acceptedPrefixConflicts(offset uint64, data []byte) bool {
	if len(data) == 0 || offset >= r.readOff {
		return false
	}
	limit := r.readOff - offset
	if dataLen := uint64(len(data)); limit > dataLen {
		limit = dataLen
	}
	for i := 0; uint64(i) < limit; i++ {
		off := offset + uint64(i)
		if r.acceptedOffsetRetained(off) && r.buf[off&r.mask] != data[i] {
			return true
		}
	}
	return false
}

func (r *RingBuffer) acceptedOffsetRetained(off uint64) bool {
	if off >= r.readOff {
		return false
	}
	capacity := uint64(len(r.buf))
	next := off + capacity
	if next < off || next < r.readOff {
		return false
	}
	if next < r.highOff && r.present(next) {
		return false
	}
	return true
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

// Advance moves the read cursor forward by n bytes. The caller must
// have consumed the data returned by Peek before calling Advance.
func (r *RingBuffer) Advance(n uint64) {
	if r.sparse {
		for off := r.readOff; off < r.readOff+n; off++ {
			i := off & r.mask
			r.presence[i/64] &^= uint64(1) << (i % 64)
		}
		if r.readOff+n == r.highOff {
			r.sparse = false
			r.gaps.Reset()
		}
	}
	r.readOff += n
}

// Available returns the number of contiguous readable bytes.
func (r *RingBuffer) Available() int {
	if r.buf == nil {
		return 0
	}
	contiguous := r.contiguousEnd(r.readOff, r.highOff)
	return int(contiguous - r.readOff)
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
	if r.buf == nil || !r.hasBytes(r.readOff, 4) {
		return nil, iox.ErrWouldBlock
	}

	n := uint64(binary.BigEndian.Uint32(r.bytesAt(r.readOff, 4)))
	if n > uint64(len(r.buf)-4) {
		return nil, ErrFrameTruncated
	}
	payload := r.readOff + 4
	if !r.hasBytes(payload, n) {
		return nil, iox.ErrWouldBlock
	}

	msg := r.bytesAt(payload, int(n))
	r.Advance(4 + n)
	return msg[:len(msg):len(msg)], nil
}

// hasBytes checks a range beginning at or before the written frontier.
func (r *RingBuffer) hasBytes(off, n uint64) bool {
	if n > r.highOff-off {
		return false
	}
	if !r.sparse && r.gaps.Len() == 0 {
		return true
	}
	return r.contiguousEnd(off, off+n) == off+n
}
