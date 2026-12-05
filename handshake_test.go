// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"

	"code.hybscloud.com/zqic"
)

func TestAmplificationCreditAcrossWordBoundary(t *testing.T) {
	const top = ^uint64(0)
	var a zqic.AmplificationLimiter
	a.RecordReceived(top/3 + 1)
	a.RecordSent(top)
	if !a.CanSend(3) || a.CanSend(4) {
		t.Fatal("three bytes remain across the carry")
	}
	a.RecordSent(4)
	if a.CanSend(0) {
		t.Fatal("one byte overdrawn")
	}
	a.RecordReceived(top)
	a.RecordSent(top)
	a.RecordSent(top)
	if !a.CanSend(top-1) || a.CanSend(top) {
		t.Fatal("cumulative counts wrapped")
	}
}
