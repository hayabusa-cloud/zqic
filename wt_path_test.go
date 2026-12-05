// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

// --- Path state machine ---

func TestPathValidationSuccess(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(1, cc)

	if p.IsValidated() {
		t.Error("new path should not be validated")
	}

	challenge := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	now := time.Now()
	p.InitiateValidation(challenge, now)

	if p.State != zqic.PathValidating {
		t.Fatalf("state after InitiateValidation: %d", p.State)
	}

	// Wrong response
	wrong := [8]byte{0, 0, 0, 0, 0, 0, 0, 0}
	if p.OnPathResponse(wrong, now.Add(10*time.Millisecond)) {
		t.Error("wrong challenge data should fail")
	}

	// Correct response
	if !p.OnPathResponse(challenge, now.Add(20*time.Millisecond)) {
		t.Fatal("correct challenge should validate")
	}

	if !p.IsValidated() {
		t.Error("path should be validated")
	}
	if p.SmoothedRTT() != 20*time.Millisecond {
		t.Errorf("smoothed RTT: %v", p.SmoothedRTT())
	}
}

func TestPathValidationTimeout(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(2, cc)

	challenge := [8]byte{0xAA}
	now := time.Now()
	p.InitiateValidation(challenge, now)

	// Not timed out yet
	if p.CheckTimeout(now.Add(100*time.Millisecond), time.Second) {
		t.Error("should not timeout after 100ms with 1s PTO")
	}

	// Timed out (3× initial PTO = 3s)
	if !p.CheckTimeout(now.Add(4*time.Second), time.Second) {
		t.Error("should timeout after 4s with 1s PTO")
	}

	if !p.IsFailed() {
		t.Error("path should be failed after timeout")
	}
}

func TestPathValidationTimeoutWithRTT(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(3, cc)

	// First validate to establish RTT
	c1 := [8]byte{1}
	now := time.Now()
	p.InitiateValidation(c1, now)
	p.OnPathResponse(c1, now.Add(50*time.Millisecond))

	// Re-validate with known RTT
	c2 := [8]byte{2}
	p.InitiateValidation(c2, now.Add(100*time.Millisecond))

	// Timeout should be 3 × 50ms = 150ms
	if p.CheckTimeout(now.Add(200*time.Millisecond), time.Second) {
		t.Error("should not timeout at 100ms with 50ms RTT (need 250ms)")
	}

	if !p.CheckTimeout(now.Add(400*time.Millisecond), time.Second) {
		t.Error("should timeout at 300ms with 50ms RTT")
	}
}

func TestPathValidationDeadline(t *testing.T) {
	const longSeconds = 4_000_000_000
	start := time.Unix(10, 37)
	for _, tc := range []struct {
		name     string
		start    time.Time
		fallback time.Duration
		measured time.Duration
		deadline time.Time
	}{
		{"initial PTO", start, time.Second, 0, start.Add(3 * time.Second)},
		{"measured RTT", start, time.Second, 50 * time.Millisecond, start.Add(150 * time.Millisecond)},
		{"long initial PTO", start, longSeconds * time.Second, 0, time.Unix(10+3*longSeconds, 37)},
		{"long measured RTT", start, time.Second, longSeconds * time.Second, time.Unix(10+3*longSeconds, 37)},
		{"zero time and period", time.Time{}, 0, 0, time.Time{}},
		{"negative fallback", start, -time.Second, 0, start},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := zqic.NewPath(1, zqic.NewNewReno())
			if tc.measured > 0 {
				first := [8]byte{1}
				p.InitiateValidation(first, tc.start.Add(-tc.measured))
				if !p.OnPathResponse(first, tc.start) {
					t.Fatal("first challenge failed")
				}
			}
			challenge := [8]byte{2}
			p.InitiateValidation(challenge, tc.start)
			if tc.start.Before(tc.deadline) && p.CheckTimeout(tc.start, tc.fallback) {
				t.Fatal("path failed as validation started")
			}
			if p.CheckTimeout(tc.deadline.Add(-time.Nanosecond), tc.fallback) {
				t.Fatal("path failed before the deadline")
			}
			if !p.CheckTimeout(tc.deadline, tc.fallback) || !p.IsFailed() {
				t.Fatal("path still validating at its deadline")
			}
			if p.CheckTimeout(tc.deadline, tc.fallback) || p.OnPathResponse(challenge, tc.deadline) {
				t.Fatal("failed challenge expired twice or validated the path")
			}
		})
	}
}

func TestPathAbandon(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(4, cc)
	p.SetStandby()
	if p.Status != zqic.PathStandby {
		t.Error("expected standby status")
	}

	p.Abandon()
	if p.Status != zqic.PathAbandoned || !p.IsFailed() {
		t.Error("abandoned path should be failed")
	}
}

func TestPathSetAvailable(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(5, cc)
	p.SetStandby()
	p.SetAvailable()
	if p.Status != zqic.PathAvailable {
		t.Errorf("expected available, got %d", p.Status)
	}
}

func TestPathAccessors(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(6, cc)
	if p.CC() == nil {
		t.Error("CC() should not be nil")
	}
	if p.Loss() == nil {
		t.Error("Loss() should not be nil")
	}
	if p.PNState() == nil {
		t.Error("PNState() should not be nil")
	}
	if p.MinRTT() != 0 {
		t.Errorf("initial MinRTT should be 0, got %v", p.MinRTT())
	}
}

func TestPathResponseNotValidating(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(7, cc)
	data := [8]byte{1}
	if p.OnPathResponse(data, time.Now()) {
		t.Error("OnPathResponse should fail when not validating")
	}
}

func TestPathCheckTimeoutNotValidating(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(8, cc)
	if p.CheckTimeout(time.Now(), time.Second) {
		t.Error("CheckTimeout should return false when not validating")
	}
}

// --- PathManager ---

func TestPathManagerBasic(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	if pm.Len() != 1 {
		t.Fatalf("initial path count: %d", pm.Len())
	}

	active := pm.Active()
	if active == nil || active.PathID != 0 {
		t.Error("active path should be path 0")
	}
	if !active.IsValidated() {
		t.Error("initial path should be validated")
	}
}

func TestPathManagerAddRemove(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())

	// Add path 1
	p1 := pm.Add(1, zqic.NewNewReno())
	if p1 == nil {
		t.Fatal("Add(1) failed")
	}
	if pm.Len() != 2 {
		t.Errorf("path count: %d", pm.Len())
	}

	// Duplicate
	if pm.Add(1, zqic.NewNewReno()) != nil {
		t.Error("duplicate Add should return nil")
	}

	// Get
	if pm.Get(1) != p1 {
		t.Error("Get(1) should return p1")
	}
	if pm.Get(99) != nil {
		t.Error("Get(99) should return nil")
	}

	// Cannot remove active path
	if pm.Remove(0) {
		t.Error("should not remove active path")
	}

	// Remove non-active
	if !pm.Remove(1) {
		t.Error("Remove(1) should succeed")
	}
	if pm.Len() != 1 {
		t.Errorf("path count after remove: %d", pm.Len())
	}

	// Remove nonexistent
	if pm.Remove(99) {
		t.Error("Remove(99) should fail")
	}
}

func TestPathManagerSwitchActive(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	p1 := pm.Add(1, zqic.NewNewReno())

	// Cannot switch to unvalidated path
	if pm.SwitchActive(1) {
		t.Error("should not switch to unvalidated path")
	}

	// Validate p1
	challenge := [8]byte{0xBB}
	now := time.Now()
	p1.InitiateValidation(challenge, now)
	p1.OnPathResponse(challenge, now.Add(10*time.Millisecond))

	// Now switch
	if !pm.SwitchActive(1) {
		t.Fatal("SwitchActive(1) should succeed after validation")
	}
	if pm.Active().PathID != 1 {
		t.Errorf("active path: %d", pm.Active().PathID)
	}

	// Cannot switch to nonexistent
	if pm.SwitchActive(99) {
		t.Error("should not switch to nonexistent path")
	}
}

func TestPathManagerValidatedPaths(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	p1 := pm.Add(1, zqic.NewNewReno())
	pm.Add(2, zqic.NewNewReno()) // unvalidated

	// Validate p1
	c := [8]byte{1}
	now := time.Now()
	p1.InitiateValidation(c, now)
	p1.OnPathResponse(c, now.Add(5*time.Millisecond))

	validated := pm.ValidatedPaths()
	if len(validated) != 2 { // path 0 (initial) + path 1
		t.Errorf("validated paths: %d, want 2", len(validated))
	}
}

func TestPathManagerValidatedPathsSkipStandby(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	p1 := pm.Add(1, zqic.NewNewReno())
	c := [8]byte{1}
	now := time.Now()
	p1.InitiateValidation(c, now)
	p1.OnPathResponse(c, now.Add(5*time.Millisecond))
	p1.SetStandby()

	validated := pm.ValidatedPaths()
	if len(validated) != 1 { // only path 0 (standby paths excluded)
		t.Errorf("validated available paths: %d, want 1", len(validated))
	}
}

// --- Path.PNState and Path.OnACK ---

func TestPathPNState(t *testing.T) {
	p := zqic.NewPath(1, zqic.NewNewReno())
	pn := p.PNState()
	if pn == nil {
		t.Fatal("PNState returned nil")
	}
	pn.RecordRecv(0)
	pn.RecordRecv(1)
	pn.RecordRecv(3)
}

func TestPathOnACKMultipleRanges(t *testing.T) {
	p := zqic.NewPath(1, zqic.NewNewReno())
	now := time.Now()
	af := &zqic.AckFrame{
		LargestAcked: 10,
		Ranges: []zqic.ResolvedRange{
			{Smallest: 5, Largest: 10},
			{Smallest: 0, Largest: 2},
		},
	}
	p.OnACK(af, now) // Should not panic
}

func TestPathManagerActiveNonZero(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	p1 := pm.Add(1, zqic.NewNewReno())
	now := time.Now()
	c := [8]byte{1}
	p1.InitiateValidation(c, now)
	p1.OnPathResponse(c, now.Add(10*time.Millisecond))
	pm.SwitchActive(1)

	active := pm.Active()
	if active == nil || active.PathID != 1 {
		t.Errorf("expected active path 1, got %v", active)
	}
}
