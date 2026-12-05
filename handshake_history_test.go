// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "testing"

func TestHandshakeSkippedRanges(t *testing.T) {
	var holes skippedNumbers
	var skipped [260]bool
	for _, pn := range []int64{1, 63, 64, 66, 127, 192, 259} {
		holes.add(pn)
		skipped[pn] = true
	}
	for lo := range skipped {
		contains := false
		for hi := lo; hi < len(skipped); hi++ {
			contains = contains || skipped[hi]
			if holes.overlaps(int64(lo), int64(hi)) != contains {
				t.Fatalf("skipped number in [%d,%d] = %t", lo, hi, contains)
			}
		}
	}
}
