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

const maxGaps = 8

// Gap represents a range of missing bytes [Start, End).
type Gap struct {
	Start, End uint64
}

// GapSet tracks up to eight disjoint gaps in offset order.
// Its zero value is empty.
type GapSet struct {
	// Each boundary toggles membership. Even indices start gaps.
	bounds [2 * maxGaps]uint64
	n      int
}

// Reset clears all tracked gaps.
func (g *GapSet) Reset() { g.n = 0 }

// Len returns the number of tracked gaps.
func (g *GapSet) Len() int { return g.n / 2 }

// Get returns the i-th gap for 0 <= i < g.Len().
func (g *GapSet) Get(i int) Gap {
	return Gap{g.bounds[2*i], g.bounds[2*i+1]}
}

// rank counts the boundaries at or before off.
func (g *GapSet) rank(off uint64) int {
	i := 0
	for i < g.n && g.bounds[i] <= off {
		i++
	}
	return i
}

// Contains reports whether off is inside a gap.
func (g *GapSet) Contains(off uint64) bool { return g.rank(off)&1 != 0 }

// ContiguousFrom returns the end of the readable run from off, capped at
// maxOff. It returns off when that position is inside a gap.
func (g *GapSet) ContiguousFrom(off, maxOff uint64) uint64 {
	i := g.rank(off)
	if i&1 != 0 {
		return off
	}
	if i == g.n {
		return maxOff
	}
	return min(g.bounds[i], maxOff)
}

// Add marks [start, end) as missing, merging adjacent gaps. It returns
// ErrGapOverflow without changing the set if the new gap cannot fit.
func (g *GapSet) Add(start, end uint64) error {
	return g.assign(start, end, 1)
}

// Remove marks [start, end) as received. It returns ErrGapOverflow
// without changing the set if a split cannot fit.
func (g *GapSet) Remove(start, end uint64) error {
	return g.assign(start, end, 0)
}

// Set the boundary count's parity on [start, end). Odd means missing.
func (g *GapSet) assign(start, end uint64, parity int) error {
	if start >= end {
		return nil
	}
	// A forward jump in the ring always starts past the last gap.
	if g.n == 0 || g.bounds[g.n-1] < start {
		if parity == 0 {
			return nil
		}
		if g.n == len(g.bounds) {
			return ErrGapOverflow
		}
		g.bounds[g.n], g.bounds[g.n+1] = start, end
		g.n += 2
		return nil
	}
	// Discard the boundaries in [start, end], including both endpoints.
	// Restore each endpoint only if the state outside differs from the
	// new state inside. This also merges touching intervals.
	i := 0
	for i < g.n && g.bounds[i] < start {
		i++
	}
	j := i
	for j < g.n && g.bounds[j] <= end {
		j++
	}
	left, right := i&1 != parity, j&1 != parity
	k := i
	if left {
		k++
	}
	if right {
		k++
	}
	n := g.n - j + k
	if n > len(g.bounds) {
		return ErrGapOverflow
	}
	if j != k && j < g.n {
		copy(g.bounds[k:], g.bounds[j:g.n])
	}
	if left {
		g.bounds[i] = start
	}
	if right {
		g.bounds[k-1] = end
	}
	g.n = n
	return nil
}
