// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"
	"testing"
)

// Frame sizes increase strictly with payload length. Check both sides of
// the cut, including budgets skipped when the length field grows.
func TestFramePayloadFit(t *testing.T) {
	check := func(fit func(int, int) int, size func(int) int) {
		t.Helper()
		rooms := []int{math.MinInt, 0, math.MaxInt}
		for _, n := range []int{0, 63, 64, 1<<14 - 1, 1 << 14, 1<<30 - 1, 1 << 30} {
			if price := size(n); price >= 0 {
				rooms = append(rooms, price-1, price, price+1)
			}
		}
		for _, room := range rooms {
			fits := func(n int) bool {
				price := size(n)
				return price >= 0 && price <= room
			}
			for _, limit := range []int{0, 1, 63, 64, MaxDatagramSize, math.MaxInt} {
				n := fit(limit, room)
				if n < 0 || n > limit || n > 0 && !fits(n) || n < limit && fits(n+1) {
					t.Fatalf("limit=%d room=%d got %d", limit, room, n)
				}
			}
		}
	}
	for _, off := range []uint64{0, 63, 64, 1 << 14, 1 << 30, MaxVarint - 63, MaxVarint, MaxVarint + 1} {
		check(func(n, room int) int { return cryptoPayloadFit(off, n, room) },
			func(n int) int { return CryptoFrameSize(off, n) })
		for _, id := range []uint64{0, 64, 1 << 14, MaxVarint, MaxVarint + 1} {
			check(func(n, room int) int { return streamPayloadFit(id, off, n, room) },
				func(n int) int { return streamFrameSize(id, off, n) })
		}
	}
}
