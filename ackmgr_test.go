// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func TestAckManagerDefaults(t *testing.T) {
	am := zqic.NewAckManager()
	if am.Threshold() != 1 {
		t.Fatalf("expected threshold 1, got %d", am.Threshold())
	}
	if am.MaxAckDelay() != 25*time.Millisecond {
		t.Fatalf("expected 25ms, got %v", am.MaxAckDelay())
	}
	if am.Pending() != 0 {
		t.Fatalf("expected 0 pending, got %d", am.Pending())
	}
}

func TestAckManagerShouldACKThreshold(t *testing.T) {
	am := zqic.NewAckManager()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	// First packet: not enough. Threshold 1 means ACK after more than 1.
	am.OnPacketReceived(0, true, now)
	if am.ShouldACK(now) {
		t.Fatal("should not ACK after 1 packet (threshold=1)")
	}

	// Second packet: threshold exceeded
	am.OnPacketReceived(1, true, now)
	if !am.ShouldACK(now) {
		t.Fatal("should ACK after 2 packets")
	}

	// After sending ACK, counter resets
	am.ACKSent(now)
	if am.ShouldACK(now) {
		t.Fatal("should not ACK after reset")
	}
}

func TestAckManagerNonAckEliciting(t *testing.T) {
	am := zqic.NewAckManager()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	am.OnPacketReceived(0, false, now)
	am.OnPacketReceived(1, false, now)
	if am.ShouldACK(now) {
		t.Fatal("should not ACK for non-ack-eliciting packets")
	}
}

func TestAckManagerImmediateACK(t *testing.T) {
	am := zqic.NewAckManager()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	am.OnPacketReceived(0, true, now)
	am.OnImmediateACK()
	if !am.ShouldACK(now) {
		t.Fatal("should ACK on IMMEDIATE_ACK")
	}

	am.ACKSent(now)
	if am.ShouldACK(now) {
		t.Fatal("IMMEDIATE_ACK should clear after ACKSent")
	}
}

func TestAckManagerMaxAckDelay(t *testing.T) {
	am := zqic.NewAckManager()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	// First packet at t=0; no prior ACK sent
	am.OnPacketReceived(0, true, now)
	// Epoch started at t=0; delay is measured from epoch start
	if am.ShouldACK(now.Add(10 * time.Millisecond)) {
		t.Fatal("should not ACK before MaxAckDelay")
	}

	// After 25ms from epoch start → should ACK
	if !am.ShouldACK(now.Add(26 * time.Millisecond)) {
		t.Fatal("should ACK after MaxAckDelay from epoch start")
	}
}

func TestAckManagerReordering(t *testing.T) {
	am := zqic.NewAckManager()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	// Enable reordering-aware ACK
	f := zqic.AckFreqFrame{
		SequenceNumber:        0,
		AckElicitingThreshold: 10,        // high threshold
		RequestMaxAckDelay:    1_000_000, // 1 second
		ReorderingThreshold:   1,
	}
	if !am.OnAckFrequency(f) {
		t.Fatal("should accept ACK_FREQUENCY")
	}

	// In-order packets
	am.OnPacketReceived(0, true, now)
	am.OnPacketReceived(1, true, now)
	if am.ShouldACK(now) {
		t.Fatal("should not ACK for in-order (threshold=10)")
	}

	// Out-of-order (gap) triggers immediate ACK
	am.OnPacketReceived(5, true, now)
	am.OnPacketReceived(3, true, now) // gap!
	if !am.ShouldACK(now) {
		t.Fatal("should ACK on reordering when enabled")
	}
}

func TestAckManagerOnAckFrequencyStale(t *testing.T) {
	am := zqic.NewAckManager()

	f1 := zqic.AckFreqFrame{SequenceNumber: 5, AckElicitingThreshold: 4}
	if !am.OnAckFrequency(f1) {
		t.Fatal("should accept first frame")
	}

	// Stale sequence
	f2 := zqic.AckFreqFrame{SequenceNumber: 3, AckElicitingThreshold: 8}
	if am.OnAckFrequency(f2) {
		t.Fatal("should reject stale sequence")
	}
	if am.Threshold() != 4 {
		t.Fatalf("threshold should remain 4, got %d", am.Threshold())
	}
}

func TestAckManagerOnAckFrequencyZeroThreshold(t *testing.T) {
	am := zqic.NewAckManager()
	f := zqic.AckFreqFrame{SequenceNumber: 0, AckElicitingThreshold: 0}
	am.OnAckFrequency(f)
	if am.Threshold() != 0 {
		t.Fatalf("zero threshold should remain exact, got %d", am.Threshold())
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	am.OnPacketReceived(0, true, now)
	if !am.ShouldACK(now) {
		t.Fatal("zero threshold should ACK the first ack-eliciting packet")
	}
}

func TestAckManagerAckFrameCoversReceivedRange(t *testing.T) {
	am := zqic.NewAckManager()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	am.OnPacketReceived(0, true, now)
	am.OnPacketReceived(1, true, now)

	af := am.AckFrame(0)
	if af.NumRanges() != 1 {
		t.Fatalf("ranges=%d", af.NumRanges())
	}
	r := af.Range(0)
	if r.Smallest != 0 || r.Largest != 1 {
		t.Fatalf("range=%+v", r)
	}
}

func TestAckManagerDuplicatePacketNumberDoesNotReopenEpoch(t *testing.T) {
	am := zqic.NewAckManager()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	am.OnPacketReceived(0, true, now)
	am.OnPacketReceived(1, true, now)
	if !am.ShouldACK(now) {
		t.Fatal("should ACK after two new ack-eliciting packets")
	}

	am.ACKSent(now)
	am.OnPacketReceived(0, true, now.Add(time.Second))
	if got := am.Pending(); got != 0 {
		t.Fatalf("duplicate packet reopened ACK epoch: pending=%d", got)
	}
	if am.ShouldACK(now.Add(time.Second + 26*time.Millisecond)) {
		t.Fatal("duplicate packet should not trigger max ACK delay")
	}
}

func TestAckManagerBuildAckFrequency(t *testing.T) {
	am := zqic.NewAckManager()
	f := am.BuildAckFrequency(5, 50*time.Millisecond, true)
	if f.SequenceNumber != 0 {
		t.Fatalf("expected seq 0, got %d", f.SequenceNumber)
	}
	if f.AckElicitingThreshold != 5 {
		t.Fatal("wrong threshold")
	}
	if f.RequestMaxAckDelay != 50000 {
		t.Fatalf("expected 50000µs, got %d", f.RequestMaxAckDelay)
	}
	if f.ReorderingThreshold != 1 {
		t.Fatalf("expected reordering threshold 1, got %d", f.ReorderingThreshold)
	}

	// Second build increments sequence
	f2 := am.BuildAckFrequency(3, 25*time.Millisecond, false)
	if f2.SequenceNumber != 1 {
		t.Fatalf("expected seq 1, got %d", f2.SequenceNumber)
	}
}

func TestAckManagerShouldACKNoPackets(t *testing.T) {
	am := zqic.NewAckManager()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if am.ShouldACK(now) {
		t.Fatal("should not ACK with no packets received")
	}
}
