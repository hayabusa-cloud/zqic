// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "errors"

// Gap tracking errors.
var (
	ErrGapOverflow = errors.New("zqic: gap set overflow, force ACK")
	ErrOutOfWindow = errors.New("zqic: offset outside receive window")
	ErrOverlap     = errors.New("zqic: duplicate or overlapping data")
)

// maxGaps is the maximum number of gaps tracked inline. If more gaps
// accumulate, ErrGapOverflow is returned to trigger an ACK.
const maxGaps = 8

// Gap represents a range of missing bytes [Start, End).
type Gap struct {
	Start, End uint64
}

// GapSet is a stack-allocated sorted interval tracker for out-of-order
// stream data. It tracks up to maxGaps non-overlapping gaps.
type GapSet struct {
	gaps [maxGaps]Gap
	len  int
}

// Reset clears all tracked gaps.
func (g *GapSet) Reset() {
	g.len = 0
}

// Len returns the number of tracked gaps.
func (g *GapSet) Len() int {
	return g.len
}

// Get returns the i-th gap (unchecked bounds for performance).
func (g *GapSet) Get(i int) Gap {
	return g.gaps[i]
}

// Contains reports whether off is inside a tracked missing-byte interval.
func (g *GapSet) Contains(off uint64) bool {
	for i := 0; i < g.len; i++ {
		gap := g.gaps[i]
		if off < gap.Start {
			return false
		}
		if off < gap.End {
			return true
		}
	}
	return false
}

// Add inserts a gap [start, end) into the set, maintaining sorted
// non-overlapping order. Merges adjacent or overlapping gaps.
func (g *GapSet) Add(start, end uint64) error {
	if start >= end {
		return nil
	}

	// Find insertion point.
	insertAt := 0
	for insertAt < g.len && g.gaps[insertAt].End < start {
		insertAt++
	}

	// Merge with overlapping/adjacent gaps.
	mergeStart := start
	mergeEnd := end
	mergeFrom := insertAt

	for mergeFrom < g.len && g.gaps[mergeFrom].Start <= end {
		if g.gaps[mergeFrom].Start < mergeStart {
			mergeStart = g.gaps[mergeFrom].Start
		}
		if g.gaps[mergeFrom].End > mergeEnd {
			mergeEnd = g.gaps[mergeFrom].End
		}
		mergeFrom++
	}

	// Number of gaps being replaced.
	removed := mergeFrom - insertAt

	if removed == 0 {
		// Pure insertion.
		if g.len >= maxGaps {
			return ErrGapOverflow
		}
		copy(g.gaps[insertAt+1:], g.gaps[insertAt:g.len])
		g.gaps[insertAt] = Gap{mergeStart, mergeEnd}
		g.len++
		return nil
	}

	// Replace [insertAt..mergeFrom) with the merged gap.
	g.gaps[insertAt] = Gap{mergeStart, mergeEnd}
	if removed > 1 {
		copy(g.gaps[insertAt+1:], g.gaps[mergeFrom:g.len])
		g.len -= removed - 1
	}
	return nil
}

// Remove marks bytes [start, end) as received, splitting or shrinking
// existing gaps. It returns ErrGapOverflow when a full gap set cannot
// represent a required split.
func (g *GapSet) Remove(start, end uint64) error {
	if start >= end {
		return nil
	}

	next := *g
	if err := next.remove(start, end); err != nil {
		return err
	}
	*g = next
	return nil
}

func (g *GapSet) remove(start, end uint64) error {
	if start >= end {
		return nil
	}

	i := 0
	for i < g.len {
		gap := g.gaps[i]

		if gap.End <= start || gap.Start >= end {
			i++
			continue
		}

		if start <= gap.Start && end >= gap.End {
			// Entire gap covered — remove it.
			copy(g.gaps[i:], g.gaps[i+1:g.len])
			g.len--
			continue
		}

		if start <= gap.Start {
			// Trim from left.
			g.gaps[i].Start = end
			i++
			continue
		}

		if end >= gap.End {
			// Trim from right.
			g.gaps[i].End = start
			i++
			continue
		}

		// Split: received data is in the middle of a gap.
		if g.len >= maxGaps {
			return ErrGapOverflow
		}
		copy(g.gaps[i+2:], g.gaps[i+1:g.len])
		g.gaps[i+1] = Gap{end, gap.End}
		g.gaps[i].End = start
		g.len++
		i += 2
	}

	return nil
}

// ContiguousFrom returns the first contiguous run starting at off.
// Returns off if there is a gap at that offset.
func (g *GapSet) ContiguousFrom(off, maxOff uint64) uint64 {
	for i := 0; i < g.len; i++ {
		if g.gaps[i].Start <= off && g.gaps[i].End > off {
			return off
		}
		if g.gaps[i].Start > off {
			if g.gaps[i].Start < maxOff {
				return g.gaps[i].Start
			}
			return maxOff
		}
	}
	return maxOff
}
