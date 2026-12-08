// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"cmp"
	"math"
	"math/bits"
	"time"
)

type oliaHistory struct {
	previous, current uint64
	recoveryStart     time.Time
	hadLoss           bool
}

func (h *oliaHistory) acknowledge(bytes int) {
	if bytes > 0 {
		h.current += min(uint64(bytes), math.MaxUint64-h.current)
	}
}

func (h *oliaHistory) lose(sent, now time.Time) {
	if !h.hadLoss || sent.After(h.recoveryStart) {
		h.previous, h.current = h.current, 0
		h.recoveryStart, h.hadLoss = now, true
	}
}

// OLIAAdjustment returns the signed OLIA coefficient for pathID among the
// currently validated, available paths. Call it on the connection owner.
// It reads the windows and the packet bytes settled by ACKs in each path's
// current and previous loss intervals. Each count saturates at math.MaxUint64.
// Every eligible path needs a positive window. Equal windows give zero,
// including on a single path. Unequal windows also require a positive
// smoothed RTT on every eligible path. An ineligible ID or a missing
// measurement returns (0, false). The query leaves send allowances unchanged.
//
// The coefficient is alpha_r in [draft-khalili-mptcp-congestion-control-05 §3].
//
// [draft-khalili-mptcp-congestion-control-05 §3]: https://datatracker.ietf.org/doc/html/draft-khalili-mptcp-congestion-control-05#section-3
func (pm *PathManager) OLIAAdjustment(pathID uint64) (float64, bool) {
	best := pm.bestOLIAPath()
	var paths, bestCount, maxWindow, maxCount, bestAtMax int
	var targetWindow int
	var targetBest bool
	for _, p := range pm.paths {
		if !p.validatedAndAvailable() {
			continue
		}
		if p.cc == nil {
			return 0, false
		}
		window := p.cc.CongestionWindow()
		if window <= 0 {
			return 0, false
		}
		paths++
		isBest := best != nil && p.compareOLIAScore(best) == 0
		if isBest {
			bestCount++
		}
		if window > maxWindow {
			maxWindow, maxCount, bestAtMax = window, 0, 0
		}
		if window == maxWindow {
			maxCount++
			if isBest {
				bestAtMax++
			}
		}
		if p.PathID == pathID {
			targetWindow, targetBest = window, isBest
		}
	}
	if targetWindow == 0 {
		return 0, false
	}
	if maxCount == paths {
		return 0, true
	}
	if best == nil {
		return 0, false
	}
	// A collected path has a best score and a window below the maximum.
	collected := bestCount - bestAtMax
	switch {
	case collected == 0:
		return 0, true
	case targetWindow == maxWindow:
		return -1 / (float64(paths) * float64(maxCount)), true
	case targetBest:
		return 1 / (float64(paths) * float64(collected)), true
	default:
		return 0, true
	}
}

func (pm *PathManager) bestOLIAPath() *Path {
	var best *Path
	for _, p := range pm.paths {
		if !p.validatedAndAvailable() {
			continue
		}
		if p.SmoothedRTT() <= 0 {
			return nil
		}
		if best == nil || p.compareOLIAScore(best) > 0 {
			best = p
		}
	}
	return best
}

// Compare interval² / RTT by cross multiplication. Both RTTs are positive.
func (p *Path) compareOLIAScore(q *Path) int {
	a := max(p.olia.previous, p.olia.current)
	b := max(q.olia.previous, q.olia.current)
	rttA, rttB := p.SmoothedRTT(), q.SmoothedRTT()
	if rttA == rttB {
		return cmp.Compare(a, b)
	}
	ah, am, al := oliaScoreProduct(a, uint64(rttB))
	bh, bm, bl := oliaScoreProduct(b, uint64(rttA))
	return cmp.Or(cmp.Compare(ah, bh), cmp.Compare(am, bm), cmp.Compare(al, bl))
}

// Return all three words of bytes² × rtt, most significant first.
func oliaScoreProduct(bytes, rtt uint64) (uint64, uint64, uint64) {
	hi, lo := bits.Mul64(bytes, bytes)
	carry, low := bits.Mul64(lo, rtt)
	high, middle := bits.Mul64(hi, rtt)
	middle, carry = bits.Add64(middle, carry, 0)
	return high + carry, middle, low
}
