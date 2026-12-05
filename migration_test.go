// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"

	"code.hybscloud.com/zqic"
)

func TestAmplificationLimiterBasic(t *testing.T) {
	var a zqic.AmplificationLimiter
	a.RecordReceived(100)
	if !a.CanSend(300) {
		t.Fatal("should allow 3x received")
	}
	if a.CanSend(301) {
		t.Fatal("should block >3x received")
	}
	a.RecordSent(200)
	if !a.CanSend(100) {
		t.Fatal("should allow up to remaining budget")
	}
	if a.CanSend(101) {
		t.Fatal("should block beyond budget")
	}
}

func TestAmplificationLimiterValidated(t *testing.T) {
	var a zqic.AmplificationLimiter
	a.RecordReceived(10)
	a.Validate()
	if !a.IsValidated() {
		t.Fatal("should be validated")
	}
	if !a.CanSend(1_000_000) {
		t.Fatal("validated address should allow unlimited sending")
	}
}

func TestAmplificationLimiterReset(t *testing.T) {
	var a zqic.AmplificationLimiter
	a.RecordReceived(100)
	a.RecordSent(200)
	a.Validate()
	a.Reset()
	if a.IsValidated() {
		t.Fatal("should not be validated after reset")
	}
	if a.CanSend(1) {
		t.Fatal("zero received should block all sending")
	}
}

func TestAmplificationLimiterZeroReceived(t *testing.T) {
	var a zqic.AmplificationLimiter
	if a.CanSend(1) {
		t.Fatal("zero received should not allow any sending")
	}
	if !a.CanSend(0) {
		t.Fatal("sending 0 bytes should always succeed")
	}
}

func TestAmplificationLimiterOverflowReceived(t *testing.T) {
	// When received > maxUint64/3, the 3*received computation would
	// overflow. CanSend must still work safely.
	var a zqic.AmplificationLimiter
	a.RecordReceived(^uint64(0) / 3)
	if !a.CanSend(1) {
		t.Fatal("should allow at boundary")
	}
	a.RecordReceived(1) // push past maxUint64/3
	// The budget now covers one maximum-size debit.
	if !a.CanSend(^uint64(0)) {
		t.Fatal("maximum debit should fit after the carry")
	}
}

func TestAmplificationLimiterOverflowSent(t *testing.T) {
	// sent already exceeds limit — CanSend must return false
	var a zqic.AmplificationLimiter
	a.RecordReceived(100) // limit = 300
	a.RecordSent(300)
	if a.CanSend(1) {
		t.Fatal("should block: sent==limit")
	}
	a.RecordSent(1) // sent = 301 > 300
	if a.CanSend(0) {
		t.Fatal("should block: sent>limit")
	}
}
