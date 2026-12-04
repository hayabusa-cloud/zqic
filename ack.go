// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"
	"sort"
)

// AckFrame represents an ACK with disjoint packet number ranges in descending
// order, as specified by RFC 9000 §19.3. Callers can supply ranges in Ranges
// with RangeCount left at zero. RangesView covers either storage form.
type AckFrame struct {
	LargestAcked  int64
	AckDelay      int64
	FirstAckRange int64
	Ranges        []ResolvedRange
	RangeCount    int
	ECNCounts     *ECNCounts
	ECN           ECNCounts
	HasECN        bool

	ranges [maxLocalACKRanges]ResolvedRange
}

// ResolvedRange is a contiguous range of acknowledged packet numbers.
type ResolvedRange struct {
	Largest  int64
	Smallest int64
}

// ECNCounts holds ECN feedback per RFC 9000 §19.3.2.
type ECNCounts struct {
	ECT0  uint64
	ECT1  uint64
	ECNCE uint64
}

// NumRanges returns the number of resolved ACK ranges.
func (af *AckFrame) NumRanges() int {
	return len(af.RangesView())
}

// Range returns the i-th resolved ACK range. The caller must pass a valid index.
func (af *AckFrame) Range(i int) ResolvedRange {
	return af.RangesView()[i]
}

// RangesView returns the resolved ACK ranges without allocating.
func (af *AckFrame) RangesView() []ResolvedRange {
	n := af.RangeCount
	switch {
	case n <= 0:
		return af.Ranges
	case n <= len(af.ranges):
		return af.ranges[:n:n]
	case n <= len(af.Ranges):
		return af.Ranges[:n:n]
	}
	return nil
}

func (af *AckFrame) setRange(i int, r ResolvedRange) {
	af.ranges[i] = r
	if i+1 > af.RangeCount {
		af.RangeCount = i + 1
	}
}

func (af *AckFrame) hasECN() bool {
	return af.HasECN || af.ECNCounts != nil
}

func (af *AckFrame) ecnCounts() ECNCounts {
	if af.ECNCounts != nil {
		return *af.ECNCounts
	}
	return af.ECN
}

func (af *AckFrame) setECN(c ECNCounts) {
	af.ECN = c
	af.HasECN = true
}

// ParseAckFrame resolves an ACK payload after its type and any Path ID.
// The result owns its ranges and can outlive data. Frame.Data contains the
// appropriate payload for each ACK frame type.
func ParseAckFrame(data []byte, ecn bool) (AckFrame, error) {
	ft := FrameACK
	if ecn {
		ft = FrameACKECN
	}
	f, _, err := parseACK(data, 0, ft)
	if err != nil {
		return AckFrame{}, ErrFrameTruncated
	}
	return f.parsedACKFrame(nil)
}

// AckFrameSize returns the encoded size of an ACK frame in bytes.
func AckFrameSize(af AckFrame) int {
	ranges := af.RangesView()
	if len(ranges) == 0 {
		return 0
	}

	first := ranges[0]
	if !ackRangeValid(first) || first.Largest != af.LargestAcked {
		return 0
	}
	size := 1 // type byte
	if !ackFrameAddSize(&size, ackSignedVarintLen(af.LargestAcked)) ||
		!ackFrameAddSize(&size, ackSignedVarintLen(af.AckDelay)) ||
		!ackFrameAddSize(&size, VarintLen(uint64(len(ranges)-1))) ||
		!ackFrameAddSize(&size, ackSignedVarintLen(first.Largest-first.Smallest)) {
		return 0
	}

	prev := first
	for _, r := range ranges[1:] {
		if !ackRangeValid(r) || prev.Smallest < 2 || r.Largest > prev.Smallest-2 {
			return 0
		}
		if !ackFrameAddSize(&size, ackSignedVarintLen(prev.Smallest-r.Largest-2)) ||
			!ackFrameAddSize(&size, ackSignedVarintLen(r.Largest-r.Smallest)) {
			return 0
		}
		prev = r
	}

	if (&af).hasECN() {
		ecn := (&af).ecnCounts()
		if !ackFrameAddSize(&size, VarintLen(ecn.ECT0)) ||
			!ackFrameAddSize(&size, VarintLen(ecn.ECT1)) ||
			!ackFrameAddSize(&size, VarintLen(ecn.ECNCE)) {
			return 0
		}
	}

	return size
}

// EncodeAckFrame encodes an ACK frame into buf. Returns the number of
// bytes written.
func EncodeAckFrame(buf []byte, af AckFrame) int {
	size := AckFrameSize(af)
	if size <= 0 || len(buf) < size {
		return 0
	}

	off := 0
	ranges := af.RangesView()
	if (&af).hasECN() {
		buf[off] = byte(FrameACKECN)
	} else {
		buf[off] = byte(FrameACK)
	}
	off++

	off += appendVarintAt(buf[off:], uint64(af.LargestAcked))
	off += appendVarintAt(buf[off:], uint64(af.AckDelay))
	off += appendVarintAt(buf[off:], uint64(len(ranges)-1))
	first := ranges[0]
	off += appendVarintAt(buf[off:], uint64(first.Largest-first.Smallest))

	prev := first
	for _, r := range ranges[1:] {
		gap := uint64(prev.Smallest - r.Largest - 2)
		off += appendVarintAt(buf[off:], gap)
		off += appendVarintAt(buf[off:], uint64(r.Largest-r.Smallest))
		prev = r
	}

	if (&af).hasECN() {
		ecn := (&af).ecnCounts()
		off += appendVarintAt(buf[off:], ecn.ECT0)
		off += appendVarintAt(buf[off:], ecn.ECT1)
		off += appendVarintAt(buf[off:], ecn.ECNCE)
	}

	return off
}

func ackSignedVarintLen(v int64) int {
	if v < 0 {
		return -1
	}
	return VarintLen(uint64(v))
}

func ackRangeValid(r ResolvedRange) bool {
	return r.Smallest >= 0 &&
		r.Largest >= r.Smallest &&
		uint64(r.Largest) <= MaxVarint
}

func ackFrameAddSize(size *int, n int) bool {
	if n < 0 || n > math.MaxInt-*size {
		return false
	}
	*size += n
	return true
}

// AckContains reports whether pn falls within any resolved range of af.
func AckContains(af *AckFrame, pn int64) bool {
	ranges := af.RangesView()
	if af.RangeCount > len(af.ranges) {
		// Resolved peer ranges descend, so recovery can query each sent packet
		// without scanning the entire report.
		i := sort.Search(len(ranges), func(i int) bool { return ranges[i].Smallest <= pn })
		return i < len(ranges) && pn <= ranges[i].Largest
	}
	for _, r := range ranges {
		if pn >= r.Smallest && pn <= r.Largest {
			return true
		}
	}
	return false
}

// appendVarintAt writes a varint starting at buf[0] and returns the
// number of bytes written.
func appendVarintAt(buf []byte, v uint64) int {
	switch {
	case v <= 63:
		buf[0] = byte(v)
		return 1
	case v <= 16383:
		x := uint16(v) | 0x4000
		buf[0] = byte(x >> 8)
		buf[1] = byte(x)
		return 2
	case v <= 1073741823:
		x := uint32(v) | 0x80000000
		buf[0] = byte(x >> 24)
		buf[1] = byte(x >> 16)
		buf[2] = byte(x >> 8)
		buf[3] = byte(x)
		return 4
	default:
		x := v | 0xc000000000000000
		buf[0] = byte(x >> 56)
		buf[1] = byte(x >> 48)
		buf[2] = byte(x >> 40)
		buf[3] = byte(x >> 32)
		buf[4] = byte(x >> 24)
		buf[5] = byte(x >> 16)
		buf[6] = byte(x >> 8)
		buf[7] = byte(x)
		return 8
	}
}
