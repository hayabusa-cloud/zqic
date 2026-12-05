// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func TestInitialWindow(t *testing.T) {
	iw := zqic.InitialWindow()
	// min(10*1200, 14720) = 12000 < 14720 → 12000; max(2*1200, 12000) = 12000
	if iw != 12000 {
		t.Fatalf("initial_window=%d want 12000", iw)
	}
}

func TestNewRenoSlowStart(t *testing.T) {
	nr := zqic.NewNewReno()
	if !nr.InSlowStart() {
		t.Fatal("should start in slow start")
	}
	if nr.InRecovery() {
		t.Fatal("should not be in recovery")
	}
	initialCwnd := nr.CongestionWindow()

	now := time.Now()
	nr.OnPacketSent(1200, now)
	nr.OnPacketAcked(1200, now, now)
	if got := nr.CongestionWindow(); got != initialCwnd {
		t.Fatalf("application-limited window = %d, want %d", got, initialCwnd)
	}
	for range initialCwnd / 1200 {
		nr.OnPacketSent(1200, now)
	}
	for range initialCwnd / 1200 {
		nr.OnPacketAcked(1200, now, now.Add(time.Millisecond))
	}
	if got := nr.CongestionWindow(); got != 2*initialCwnd {
		t.Fatalf("full flight window = %d, want %d", got, 2*initialCwnd)
	}
}

func TestNewRenoCongestionAvoidance(t *testing.T) {
	nr := zqic.NewNewReno()
	now := time.Now()

	// Force out of slow start by setting loss
	nr.OnPacketSent(6000, now)
	nr.OnPacketLost(6000, now)
	nr.ExitRecovery()

	now = now.Add(time.Millisecond)
	cwnd := nr.CongestionWindow()
	const size = 4
	for range cwnd / size {
		nr.OnPacketSent(size, now)
	}
	for range cwnd/size - 1 {
		nr.OnPacketAcked(size, now, now.Add(time.Millisecond))
	}
	if got := nr.CongestionWindow(); got != cwnd {
		t.Fatalf("partial window of ACKs grew cwnd to %d", got)
	}
	nr.OnPacketAcked(size, now, now.Add(time.Millisecond))
	if got := nr.CongestionWindow(); got != cwnd+zqic.MaxDatagramSize {
		t.Fatalf("full window of small ACKs grew cwnd to %d", got)
	}
}

func TestNewRenoLossRecovery(t *testing.T) {
	nr := zqic.NewNewReno()
	now := time.Now()

	initialCwnd := nr.CongestionWindow()
	nr.OnPacketSent(1200, now)
	nr.OnPacketLost(1200, now)

	if !nr.InRecovery() {
		t.Fatal("should be in recovery")
	}

	// ssthresh = cwnd/2, cwnd = ssthresh
	expectedSsthresh := initialCwnd / 2
	if nr.CongestionWindow() != expectedSsthresh {
		t.Fatalf("cwnd=%d want=%d", nr.CongestionWindow(), expectedSsthresh)
	}
}

func TestNewRenoMinimumWindow(t *testing.T) {
	nr := zqic.NewNewReno()
	now := time.Now()

	// Repeatedly lose to shrink cwnd
	for i := 0; i < 20; i++ {
		nr.ExitRecovery()
		nr.OnPacketSent(1200, now)
		nr.OnPacketLost(1200, now)
	}

	if nr.CongestionWindow() < zqic.MinimumWindow {
		t.Fatalf("cwnd=%d below minimum=%d", nr.CongestionWindow(), zqic.MinimumWindow)
	}
}

func TestNewRenoNoGrowthInRecovery(t *testing.T) {
	nr := zqic.NewNewReno()
	now := time.Now()

	nr.OnPacketSent(1200, now)
	nr.OnPacketLost(1200, now)
	cwnd := nr.CongestionWindow()

	nr.OnPacketSent(1200, now)
	nr.OnPacketAcked(1200, now, now)

	if nr.CongestionWindow() != cwnd {
		t.Fatalf("cwnd should not grow in recovery: %d != %d", nr.CongestionWindow(), cwnd)
	}
}

func TestNewRenoBytesInFlight(t *testing.T) {
	nr := zqic.NewNewReno()
	now := time.Now()

	nr.OnPacketSent(1200, now)
	nr.OnPacketSent(1200, now)
	if nr.BytesInFlight() != 2400 {
		t.Fatalf("bif=%d", nr.BytesInFlight())
	}

	nr.OnPacketAcked(1200, now, now)
	if nr.BytesInFlight() != 1200 {
		t.Fatalf("bif=%d", nr.BytesInFlight())
	}
}

func TestNewRenoBytesInFlightFloor(t *testing.T) {
	nr := zqic.NewNewReno()
	now := time.Now()

	// ACK more than sent — should floor at 0
	nr.OnPacketAcked(5000, now, now)
	if nr.BytesInFlight() != 0 {
		t.Fatalf("bif=%d should be 0", nr.BytesInFlight())
	}
}

func TestNewRenoAutoExitRecovery(t *testing.T) {
	nr := zqic.NewNewReno()
	t0 := time.Now()

	nr.OnPacketSent(1200, t0)
	nr.OnPacketLost(1200, t0)
	if !nr.InRecovery() {
		t.Fatal("should be in recovery")
	}

	// Packet sent AFTER recovery start → acking it exits recovery
	t1 := t0.Add(10 * time.Millisecond)
	nr.OnPacketSent(1200, t1)
	cwnd := nr.CongestionWindow()
	nr.OnPacketAcked(1200, t1, t1)

	if nr.InRecovery() {
		t.Fatal("should have auto-exited recovery")
	}
	if nr.CongestionWindow() != cwnd {
		t.Fatal("sparse traffic grew the window after exiting recovery")
	}
}

func TestNewRenoExitRecovery(t *testing.T) {
	nr := zqic.NewNewReno()
	now := time.Now()

	nr.OnPacketSent(1200, now)
	nr.OnPacketLost(1200, now)
	nr.ExitRecovery()
	if nr.InRecovery() {
		t.Fatal("should have exited recovery")
	}
}

func TestNewRenoOnRTTUpdateNoOp(t *testing.T) {
	nr := zqic.NewNewReno()
	nr.OnRTTUpdate(100*time.Millisecond, 50*time.Millisecond)
	// Just ensure no panic
}

func TestNewRenoLossFloor(t *testing.T) {
	nr := zqic.NewNewReno()
	now := time.Now()

	// Loss without send — should floor at 0
	nr.OnPacketLost(5000, now)
	if nr.BytesInFlight() != 0 {
		t.Fatalf("bif=%d should be 0", nr.BytesInFlight())
	}
}

// Verify CongestionController interface compliance
var _ zqic.CongestionController = (*zqic.NewReno)(nil)

func TestNewRenoOnRTTUpdate(t *testing.T) {
	nr := zqic.NewNewReno()
	// OnRTTUpdate is a no-op; verify it doesn't panic
	nr.OnRTTUpdate(20*time.Millisecond, 5*time.Millisecond)
	if nr.CongestionWindow() != zqic.InitialWindow() {
		t.Fatal("OnRTTUpdate should not change cwnd")
	}
}
