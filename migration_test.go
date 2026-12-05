// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"
	"time"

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

func TestMigrationControllerNew(t *testing.T) {
	mc := zqic.NewMigrationController()
	if mc.State != zqic.MigrationIdle {
		t.Fatal("should start idle")
	}
	if mc.IsProbing() {
		t.Fatal("should not be probing")
	}
	if mc.IsValidated() {
		t.Fatal("should not be validated")
	}
}

func TestMigrationControllerProbe(t *testing.T) {
	mc := zqic.NewMigrationController()
	now := time.Now()
	challenge := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	pto := 100 * time.Millisecond

	mc.BeginProbe(challenge, pto, now)
	if mc.State != zqic.MigrationProbing {
		t.Fatalf("expected probing, got %d", mc.State)
	}
	if !mc.IsProbing() {
		t.Fatal("should be probing")
	}
}

func TestMigrationControllerValidation(t *testing.T) {
	mc := zqic.NewMigrationController()
	now := time.Now()
	challenge := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	pto := 100 * time.Millisecond

	mc.BeginProbe(challenge, pto, now)

	// wrong response
	wrong := [8]byte{8, 7, 6, 5, 4, 3, 2, 1}
	if mc.OnPathResponse(wrong) {
		t.Fatal("should reject wrong response")
	}

	// correct response
	if !mc.OnPathResponse(challenge) {
		t.Fatal("should accept correct response")
	}
	if !mc.IsValidated() {
		t.Fatal("should be validated")
	}
	if !mc.Amp.IsValidated() {
		t.Fatal("amplification limit should be lifted")
	}
}

func TestMigrationControllerTimeout(t *testing.T) {
	start := time.Unix(10, 37)
	const longSeconds = 4_000_000_000
	for _, tc := range []struct {
		name     string
		start    time.Time
		pto      time.Duration
		deadline time.Time
	}{
		{"ordinary", start, 100 * time.Millisecond, start.Add(300 * time.Millisecond)},
		{"beyond one duration", start, longSeconds * time.Second, time.Unix(10+3*longSeconds, 37)},
		{"zero time and period", time.Time{}, 0, time.Time{}},
		{"negative period", start, -time.Second, start},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mc := zqic.NewMigrationController()
			challenge := [8]byte{1}
			mc.BeginProbe(challenge, tc.pto, tc.start)
			if tc.pto > 0 && mc.CheckTimeout(tc.start) {
				t.Fatal("probe expired as it started")
			}
			if mc.CheckTimeout(tc.deadline.Add(-time.Nanosecond)) {
				t.Fatal("probe expired before its deadline")
			}
			if !mc.CheckTimeout(tc.deadline) || mc.State != zqic.MigrationIdle {
				t.Fatal("probe still active at its deadline")
			}
			if mc.CheckTimeout(tc.deadline.Add(time.Nanosecond)) || mc.OnPathResponse(challenge) || mc.Amp.IsValidated() {
				t.Fatal("expired probe fired again or validated the address")
			}
		})
	}
}

func TestMigrationControllerReplacesProbe(t *testing.T) {
	mc := zqic.NewMigrationController()
	start := time.Unix(1, 0)
	first, second := [8]byte{1}, [8]byte{2}
	mc.BeginProbe(first, time.Second, start)
	mc.Amp.RecordReceived(8)
	mc.BeginProbe(second, time.Second, start.Add(time.Second))
	if mc.Amp.CanSend(1) || mc.CheckTimeout(start.Add(3*time.Second)) || mc.OnPathResponse(first) {
		t.Fatal("replacement kept the previous credit, deadline or challenge")
	}
	if !mc.OnPathResponse(second) || !mc.Amp.IsValidated() || mc.CheckTimeout(start.Add(4*time.Second)) {
		t.Fatal("replacement validation did not retire its deadline")
	}
}

func TestMigrationControllerTimeoutNotProbing(t *testing.T) {
	mc := zqic.NewMigrationController()
	if mc.CheckTimeout(time.Now()) {
		t.Fatal("should not timeout when not probing")
	}
}

func TestMigrationControllerPathChallengeLimiting(t *testing.T) {
	for _, tc := range []struct {
		name string
		mc   *zqic.MigrationController
	}{{"zero value", new(zqic.MigrationController)}, {"constructor", zqic.NewMigrationController()}} {
		t.Run(tc.name, func(t *testing.T) {
			mc := tc.mc
			for i := range 4 {
				if !mc.OnPathChallenge() {
					t.Fatalf("refused peer challenge %d with a response slot free", i+1)
				}
			}
			if mc.OnPathChallenge() {
				t.Fatal("admitted a fifth pending response")
			}
			start := time.Unix(1, 0)
			mc.BeginProbe([8]byte{1}, time.Second, start)
			if !mc.CheckTimeout(start.Add(4*time.Second)) || mc.OnPathChallenge() {
				t.Fatal("abandoning the local probe released a peer response slot")
			}
			mc.ResponseSent()
			if !mc.OnPathChallenge() || mc.OnPathChallenge() {
				t.Fatal("sending one response should make exactly one slot available")
			}
		})
	}
}

func TestMigrationControllerResponseSentUnderflow(t *testing.T) {
	mc := zqic.NewMigrationController()
	mc.ResponseSent() // should not panic or go negative
	mc.ResponseSent()
	// verify it still works
	if !mc.OnPathChallenge() {
		t.Fatal("should accept challenge when queue empty")
	}
}

func TestMigrationControllerComplete(t *testing.T) {
	mc := zqic.NewMigrationController()
	now := time.Now()
	challenge := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	mc.BeginProbe(challenge, 100*time.Millisecond, now)
	mc.OnPathResponse(challenge)

	mc.Complete()
	if mc.State != zqic.MigrationIdle {
		t.Fatal("should be idle after complete")
	}
}

func TestMigrationControllerOnPathResponseNotProbing(t *testing.T) {
	mc := zqic.NewMigrationController()
	resp := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	if mc.OnPathResponse(resp) {
		t.Fatal("should reject response when not probing")
	}
}

func TestMigrationControllerAmplificationDuringProbe(t *testing.T) {
	mc := zqic.NewMigrationController()
	now := time.Now()
	challenge := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	mc.BeginProbe(challenge, 100*time.Millisecond, now)

	// during probe, amp limiter should be reset (0 received)
	if mc.Amp.CanSend(1) {
		t.Fatal("should be blocked with zero received")
	}

	// simulate receiving data from new address
	mc.Amp.RecordReceived(100)
	if !mc.Amp.CanSend(300) {
		t.Fatal("should allow 3x received")
	}
	mc.Amp.RecordSent(300)
	if mc.Amp.CanSend(1) {
		t.Fatal("should block at budget")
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
