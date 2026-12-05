// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

// --- ConnID tests ---

func TestConnIDBasic(t *testing.T) {
	cid, err := zqic.NewConnID([]byte{1, 2, 3, 4})
	if err != nil {
		t.Fatal(err)
	}
	if cid.Len() != 4 {
		t.Fatalf("len=%d", cid.Len())
	}
	b := cid.Bytes()
	if b[0] != 1 || b[3] != 4 {
		t.Fatalf("bytes=%v", b)
	}
}

func TestConnIDTooLong(t *testing.T) {
	_, err := zqic.NewConnID(make([]byte, 21))
	if err == nil {
		t.Fatal("expected error for CID > 20 bytes")
	}
}

func TestConnIDEmpty(t *testing.T) {
	cid, err := zqic.NewConnID(nil)
	if err != nil {
		t.Fatal(err)
	}
	if cid.Len() != 0 {
		t.Fatalf("len=%d", cid.Len())
	}
}

func TestConnIDEqual(t *testing.T) {
	a, _ := zqic.NewConnID([]byte{1, 2, 3})
	b, _ := zqic.NewConnID([]byte{1, 2, 3})
	c, _ := zqic.NewConnID([]byte{1, 2, 4})
	d, _ := zqic.NewConnID([]byte{1, 2})

	if !a.Equal(b) {
		t.Fatal("a should equal b")
	}
	if a.Equal(c) {
		t.Fatal("a should not equal c")
	}
	if a.Equal(d) {
		t.Fatal("a should not equal d (different length)")
	}
}

func TestTrackerTrackAndPending(t *testing.T) {
	var tr zqic.SentPacketTracker
	now := time.Now()
	for i := int64(0); i < 5; i++ {
		tr.Track(zqic.SentPacket{PacketNumber: i, TimeSent: now, AckEliciting: true, Size: 100})
	}
	if tr.Len() != 5 {
		t.Fatalf("len=%d", tr.Len())
	}
	pending := tr.Pending()
	if len(pending) != 5 {
		t.Fatalf("pending=%d", len(pending))
	}
}

func TestTrackerRemoveHead(t *testing.T) {
	var tr zqic.SentPacketTracker
	now := time.Now()
	tr.Track(zqic.SentPacket{PacketNumber: 0, TimeSent: now, AckEliciting: true, Size: 100})
	tr.Track(zqic.SentPacket{PacketNumber: 1, TimeSent: now, AckEliciting: true, Size: 200})

	sp, ok := tr.Remove(0)
	if !ok || sp.Size != 100 {
		t.Fatalf("remove failed: ok=%v sp=%+v", ok, sp)
	}
	if tr.Len() != 1 {
		t.Fatalf("len=%d", tr.Len())
	}
}

func TestTrackerRemoveMiddle(t *testing.T) {
	var tr zqic.SentPacketTracker
	now := time.Now()
	for i := int64(0); i < 3; i++ {
		tr.Track(zqic.SentPacket{PacketNumber: i, TimeSent: now, AckEliciting: true, Size: 100})
	}
	_, ok := tr.Remove(1)
	if !ok {
		t.Fatal("remove middle failed")
	}
	pending := tr.Pending()
	if len(pending) != 2 {
		t.Fatalf("pending=%d", len(pending))
	}
}

func TestTrackerRemoveNotFound(t *testing.T) {
	var tr zqic.SentPacketTracker
	_, ok := tr.Remove(99)
	if ok {
		t.Fatal("should not find nonexistent packet")
	}
}

func TestTrackerOldestSentTime(t *testing.T) {
	var tr zqic.SentPacketTracker
	if !tr.OldestSentTime().IsZero() {
		t.Fatal("empty tracker should return zero time")
	}
	t0 := time.Now()
	tr.Track(zqic.SentPacket{PacketNumber: 0, TimeSent: t0, AckEliciting: true, Size: 100})
	tr.Track(zqic.SentPacket{PacketNumber: 1, TimeSent: t0.Add(time.Second), AckEliciting: true, Size: 100})
	if !tr.OldestSentTime().Equal(t0) {
		t.Fatal("oldest should be t0")
	}
}

func TestTrackerFull(t *testing.T) {
	var tr zqic.SentPacketTracker
	now := time.Now()
	for i := 0; i < 256; i++ {
		ok := tr.Track(zqic.SentPacket{PacketNumber: int64(i), TimeSent: now, AckEliciting: true, Size: 100})
		if !ok {
			t.Fatalf("track %d failed", i)
		}
	}
	ok := tr.Track(zqic.SentPacket{PacketNumber: 256, TimeSent: now, AckEliciting: true, Size: 100})
	if ok {
		t.Fatal("should fail when full")
	}
}
