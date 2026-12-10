// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "math/bits"

// A slotSet holds an ordered subset of the endpoint's physical slots.
// A leaf bit names a member. Each higher bit names a nonempty child word.
// Up to 64 slots fit in the root alone. The owner serializes all updates.
type slotSet struct {
	root   uint64
	levels [][]uint64 // leaf first, root held separately
}

func newSlotSet(capacity int, full bool) slotSet {
	var s slotSet
	for capacity > 64 {
		words := make([]uint64, 1+(capacity-1)/64)
		if full {
			for i := range words {
				words[i] = ^uint64(0)
			}
			if tail := capacity % 64; tail != 0 {
				words[len(words)-1] = (uint64(1) << tail) - 1
			}
		}
		s.levels = append(s.levels, words)
		capacity = len(words)
	}
	if full {
		s.root = ^uint64(0) >> (64 - capacity)
	}
	return s
}

// takeFirst removes the lowest member of a nonempty set.
func (s *slotSet) takeFirst() int {
	slot := firstInBlock(s.levels, bits.TrailingZeros64(s.root))
	// The descent chose the lowest set bit in every visited word.
	word := slot
	for _, level := range s.levels {
		word >>= 6
		level[word] &= level[word] - 1
		if level[word] != 0 {
			return slot
		}
	}
	s.root &= s.root - 1
	return slot
}

// put adds a slot and marks each previously empty block on its path.
func (s *slotSet) put(slot int) {
	for _, level := range s.levels {
		i := slot >> 6
		previous := level[i]
		level[i] = previous | uint64(1)<<(slot&63)
		if previous != 0 {
			return
		}
		slot = i
	}
	s.root |= uint64(1) << slot
}

// remove reports whether the slot was present. A parent bit clears when
// the last member leaves its child.
func (s *slotSet) remove(slot int) bool {
	for _, level := range s.levels {
		i, bit := slot>>6, uint64(1)<<(slot&63)
		word := level[i]
		if word&bit == 0 {
			return false
		}
		level[i] = word &^ bit
		if level[i] != 0 {
			return true
		}
		slot = i
	}
	bit := uint64(1) << slot
	present := s.root&bit != 0
	s.root &^= bit
	return present
}

// end returns one past the greatest member, or zero for an empty set.
func (s *slotSet) end() int {
	end := bits.Len64(s.root)
	if end == 0 {
		return 0
	}
	for i := len(s.levels) - 1; i >= 0; i-- {
		base := end - 1
		end = 64*base + bits.Len64(s.levels[i][base])
	}
	return end
}

// firstFrom finds the lowest member at or after start. The caller knows
// that at least one such member exists.
func (s *slotSet) firstFrom(start int) int {
	mask := ^uint64(0) << (start & 63)
	for i, words := range s.levels {
		if suffix := words[start>>6] & mask; suffix != 0 {
			return firstInBlock(s.levels[:i], (start&^63)+bits.TrailingZeros64(suffix))
		}
		// This child has no remaining member. Look strictly to its right.
		start >>= 6
		mask = ^uint64(1) << (start & 63)
	}
	return firstInBlock(s.levels, bits.TrailingZeros64(s.root&mask))
}

// firstInBlock descends from a marked block through its lowest marked
// child at each level.
func firstInBlock(levels [][]uint64, block int) int {
	for i := len(levels) - 1; i >= 0; i-- {
		block = 64*block + bits.TrailingZeros64(levels[i][block])
	}
	return block
}
