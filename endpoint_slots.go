// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "math/bits"

// slotVacancies indexes reusable endpoint slots. A leaf bit names a slot.
// Each higher bit names a nonempty word in the level below. Up to 64 slots
// fit in the root alone. The urex owner serializes all updates.
type slotVacancies struct {
	root   uint64
	levels [][]uint64 // leaf first, root held separately
}

func newSlotVacancies(capacity int) slotVacancies {
	var v slotVacancies
	for {
		last := ^uint64(0)
		if tail := capacity % 64; tail != 0 {
			last = (uint64(1) << tail) - 1
		}
		if capacity <= 64 {
			v.root = last
			return v
		}
		words := make([]uint64, 1+(capacity-1)/64)
		for i := range words[:len(words)-1] {
			words[i] = ^uint64(0)
		}
		words[len(words)-1] = last
		v.levels = append(v.levels, words)
		capacity = len(words)
	}
}

// takeFirst removes the lowest reusable slot from a nonempty root.
func (v *slotVacancies) takeFirst() int {
	slot := bits.TrailingZeros64(v.root)
	for i := len(v.levels) - 1; i >= 0; i-- {
		slot = 64*slot + bits.TrailingZeros64(v.levels[i][slot])
	}
	// The descent chose the lowest set bit in every visited word.
	word := slot
	for _, level := range v.levels {
		word >>= 6
		level[word] &= level[word] - 1
		if level[word] != 0 {
			return slot
		}
	}
	v.root &= v.root - 1
	return slot
}

// put returns a slot and marks each previously empty block on its path.
func (v *slotVacancies) put(slot int) {
	for _, level := range v.levels {
		i := slot >> 6
		previous := level[i]
		level[i] = previous | uint64(1)<<(slot&63)
		if previous != 0 {
			return
		}
		slot = i
	}
	v.root |= uint64(1) << slot
}
