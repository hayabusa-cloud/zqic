// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func BenchmarkNewRenoOnPacketAcked(b *testing.B) {
	nr := zqic.NewNewReno()
	now := time.Now()
	for b.Loop() {
		nr.OnPacketSent(1200, now)
		nr.OnPacketAcked(1200, now, now)
	}
}

func BenchmarkLossDetectorDetectLoss(b *testing.B) {
	ld := zqic.NewLossDetector()
	ld.UpdateRTT(0, 100*time.Millisecond)
	now := time.Now()
	old := now.Add(-200 * time.Millisecond)
	sent := make([]zqic.SentPacket, 10)
	for i := range sent {
		sent[i] = zqic.SentPacket{
			PacketNumber: int64(i),
			TimeSent:     old,
			AckEliciting: true,
			Size:         1200,
		}
	}
	for b.Loop() {
		ld.DetectLoss(sent, 9, now)
	}
}

func BenchmarkSentPacketTrackerPending(b *testing.B) {
	var tr zqic.SentPacketTracker
	now := time.Now()
	for i := 0; i < 10; i++ {
		tr.Track(zqic.SentPacket{
			PacketNumber: int64(i),
			TimeSent:     now,
			AckEliciting: true,
			Size:         1200,
		})
	}
	for b.Loop() {
		pending := tr.Pending()
		if len(pending) != 10 {
			b.Fatalf("pending=%d want 10", len(pending))
		}
	}
}
