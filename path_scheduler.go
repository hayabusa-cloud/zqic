// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "time"

// PathScheduler chooses a validated, available path for a connection owner.
// SelectPath returns nil if the candidates contain no eligible path.
type PathScheduler interface {
	SelectPath(paths []*Path) *Path
}

// MinRTTScheduler prefers the smallest measured round-trip time.
type MinRTTScheduler struct{}

// SelectPath prefers a positive smoothed RTT over an unmeasured path.
// Equal RTTs, including two unmeasured paths, are ordered by path ID.
func (MinRTTScheduler) SelectPath(paths []*Path) *Path {
	var best *Path
	var bestRTT time.Duration
	for _, p := range paths {
		if !p.validatedAndAvailable() {
			continue
		}
		rtt := max(p.SmoothedRTT(), 0)
		if best == nil || (rtt == bestRTT && p.PathID < best.PathID) ||
			(rtt > 0 && (bestRTT == 0 || rtt < bestRTT)) {
			best, bestRTT = p, rtt
		}
	}
	return best
}

// RoundRobinScheduler visits eligible paths in ascending path ID order.
// Keep one scheduler per connection. Its zero value starts at the lowest ID.
type RoundRobinScheduler struct {
	nextID uint64
}

// SelectPath continues after the previous choice, including when the owner
// reorders or removes paths. An empty eligible set preserves the next turn.
func (s *RoundRobinScheduler) SelectPath(paths []*Path) *Path {
	var best *Path
	var nearest uint64
	for _, p := range paths {
		if !p.validatedAndAvailable() {
			continue
		}
		// Unsigned distance orders IDs from nextID upward, then from zero.
		distance := p.PathID - s.nextID
		if best == nil || distance < nearest {
			best, nearest = p, distance
		}
	}
	if best != nil {
		s.nextID = best.PathID + 1
	}
	return best
}
