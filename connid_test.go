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

// --- ConnIDSet tests ---

func TestConnIDSetAddFind(t *testing.T) {
	var s zqic.ConnIDSet
	cid, _ := zqic.NewConnID([]byte{0xAA, 0xBB})
	seq, err := s.Add(cid)
	if err != nil {
		t.Fatal(err)
	}
	if seq != 0 {
		t.Fatalf("seq=%d", seq)
	}
	if s.Active() != 1 {
		t.Fatalf("active=%d", s.Active())
	}

	found, ok := s.Find(0)
	if !ok || !found.Equal(cid) {
		t.Fatal("not found")
	}
}

func TestConnIDSetRetire(t *testing.T) {
	var s zqic.ConnIDSet
	cid, _ := zqic.NewConnID([]byte{1})
	s.Add(cid)
	if !s.Retire(0) {
		t.Fatal("retire failed")
	}
	if s.Active() != 0 {
		t.Fatalf("active=%d", s.Active())
	}
	_, ok := s.Find(0)
	if ok {
		t.Fatal("should not find retired CID")
	}
}

func TestConnIDSetRetireNotFound(t *testing.T) {
	var s zqic.ConnIDSet
	if s.Retire(99) {
		t.Fatal("should fail for nonexistent seq")
	}
}

func TestConnIDSetOverflow(t *testing.T) {
	var s zqic.ConnIDSet
	for i := 0; i < 8; i++ {
		cid, _ := zqic.NewConnID([]byte{byte(i)})
		_, err := s.Add(cid)
		if err != nil {
			t.Fatalf("add %d failed: %v", i, err)
		}
	}
	cid, _ := zqic.NewConnID([]byte{0xFF})
	_, err := s.Add(cid)
	if err == nil {
		t.Fatal("expected overflow error")
	}
}

func TestConnIDSetCompact(t *testing.T) {
	var s zqic.ConnIDSet
	for i := 0; i < 4; i++ {
		cid, _ := zqic.NewConnID([]byte{byte(i)})
		s.Add(cid)
	}
	s.Retire(0)
	s.Retire(2)
	s.Compact()
	if s.Active() != 2 {
		t.Fatalf("active=%d after compact", s.Active())
	}
}

func TestConnIDSetAddAfterRetirePriorToUsesFrontier(t *testing.T) {
	var s zqic.ConnIDSet
	s.RetirePriorTo(4)

	cid, _ := zqic.NewConnID([]byte{0x44})
	seq, err := s.Add(cid)
	if err != nil {
		t.Fatal(err)
	}
	if seq != 4 {
		t.Fatalf("seq=%d, want 4", seq)
	}
	if _, ok := s.Find(0); ok {
		t.Fatal("found CID below retired frontier")
	}
	if found, ok := s.Find(4); !ok || !found.Equal(cid) {
		t.Fatal("CID not found at retired frontier")
	}
}

// --- SentPacketTracker tests ---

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

// --- CIDGenerator tests ---

func TestRandomCIDGenerator(t *testing.T) {
	counter := byte(0)
	gen := zqic.NewRandomCIDGenerator(8, func(b []byte) {
		for i := range b {
			b[i] = counter
			counter++
		}
	})

	if gen.CIDLength() != 8 {
		t.Fatalf("length=%d, want 8", gen.CIDLength())
	}

	cid, err := gen.GenerateCID(0)
	if err != nil {
		t.Fatalf("GenerateCID error: %v", err)
	}
	if cid.Len() != 8 {
		t.Fatalf("cid len=%d, want 8", cid.Len())
	}
	b := cid.Bytes()
	for i := 0; i < 8; i++ {
		if b[i] != byte(i) {
			t.Fatalf("b[%d]=%d, want %d", i, b[i], i)
		}
	}
}

func TestRandomCIDGeneratorCustomLength(t *testing.T) {
	gen := zqic.NewRandomCIDGenerator(4, func(b []byte) {
		for i := range b {
			b[i] = 0xff
		}
	})

	cid, err := gen.GenerateCID(16)
	if err != nil {
		t.Fatalf("GenerateCID error: %v", err)
	}
	if cid.Len() != 16 {
		t.Fatalf("cid len=%d, want 16", cid.Len())
	}
}

func TestRandomCIDGeneratorTooLong(t *testing.T) {
	gen := zqic.NewRandomCIDGenerator(8, func(b []byte) {})
	_, err := gen.GenerateCID(21)
	if err == nil {
		t.Fatal("should reject length > 20")
	}
}

func TestRandomCIDGeneratorClampLength(t *testing.T) {
	gen := zqic.NewRandomCIDGenerator(25, func(b []byte) {})
	if gen.CIDLength() != 20 {
		t.Fatalf("length=%d, should clamp to 20", gen.CIDLength())
	}

	gen2 := zqic.NewRandomCIDGenerator(-1, func(b []byte) {})
	if gen2.CIDLength() != 0 {
		t.Fatalf("length=%d, should clamp to 0", gen2.CIDLength())
	}
}

func TestCIDGeneratorInterface(t *testing.T) {
	var g zqic.CIDGenerator = zqic.NewRandomCIDGenerator(8, func(b []byte) {
		b[0] = 0x42
	})
	cid, err := g.GenerateCID(0)
	if err != nil {
		t.Fatal(err)
	}
	if cid.Bytes()[0] != 0x42 {
		t.Fatal("expected 0x42 in first byte")
	}
}

// --- QUIC-LB CID Generator tests ---

func TestLBCIDGeneratorBasic(t *testing.T) {
	serverID := []byte{0x01, 0x02, 0x03, 0x04}
	gen := zqic.NewLBCIDGenerator(0, serverID, 10, nil, func(b []byte) {
		for i := range b {
			b[i] = 0xff
		}
	})
	if gen == nil {
		t.Fatal("NewLBCIDGenerator returned nil")
	}
	if gen.CIDLength() != 10 {
		t.Fatalf("length=%d, want 10", gen.CIDLength())
	}

	cid, err := gen.GenerateCID(0)
	if err != nil {
		t.Fatal(err)
	}
	if cid.Len() != 10 {
		t.Fatalf("cid len=%d, want 10", cid.Len())
	}

	b := cid.Bytes()
	// First octet: configID=0 (bits 7-6 = 00), cidLen-1=9 (bits 5-0)
	if b[0] != 0x09 {
		t.Fatalf("first octet=0x%02x, want 0x09", b[0])
	}
	// Server ID at offset 1-4 (no XOR)
	if b[1] != 0x01 || b[2] != 0x02 || b[3] != 0x03 || b[4] != 0x04 {
		t.Fatalf("serverID mismatch: %x", b[1:5])
	}
	// Nonce bytes 5-9 should be 0xff
	for i := 5; i < 10; i++ {
		if b[i] != 0xff {
			t.Fatalf("nonce[%d]=0x%02x, want 0xff", i, b[i])
		}
	}
}

func TestLBCIDGeneratorWithXOR(t *testing.T) {
	serverID := []byte{0xAB, 0xCD}
	xorKey := []byte{0xFF, 0xFF}
	gen := zqic.NewLBCIDGenerator(1, serverID, 8, xorKey, func(b []byte) {})
	if gen == nil {
		t.Fatal("nil")
	}

	cid, _ := gen.GenerateCID(0)
	b := cid.Bytes()
	// First octet: configID=1 (01 << 6 = 0x40), cidLen-1=7
	if b[0] != 0x47 {
		t.Fatalf("first octet=0x%02x, want 0x47", b[0])
	}
	// Server ID XORed with 0xFF: 0xAB^0xFF=0x54, 0xCD^0xFF=0x32
	if b[1] != 0x54 || b[2] != 0x32 {
		t.Fatalf("XORed serverID: %02x %02x, want 54 32", b[1], b[2])
	}

	// Extract should recover original
	sid := zqic.LBExtractServerID(cid, 2, xorKey)
	if sid[0] != 0xAB || sid[1] != 0xCD {
		t.Fatalf("extracted serverID: %x, want ABCD", sid)
	}
}

func TestLBCIDGeneratorConfigIDClamp(t *testing.T) {
	gen := zqic.NewLBCIDGenerator(5, []byte{0x01}, 4, nil, func(b []byte) {})
	if gen == nil {
		t.Fatal("nil")
	}
	cid, _ := gen.GenerateCID(0)
	// configID clamped to 2 → 10 << 6 = 0x80, cidLen-1=3
	if cid.Bytes()[0] != 0x83 {
		t.Fatalf("first octet=0x%02x, want 0x83", cid.Bytes()[0])
	}
}

func TestLBCIDGeneratorInvalidServerID(t *testing.T) {
	// Empty server ID
	gen := zqic.NewLBCIDGenerator(0, nil, 8, nil, func(b []byte) {})
	if gen != nil {
		t.Fatal("should return nil for empty serverID")
	}

	// Server ID too long (19 bytes)
	gen = zqic.NewLBCIDGenerator(0, make([]byte, 19), 20, nil, func(b []byte) {})
	if gen != nil {
		t.Fatal("should return nil for serverID > 18")
	}
}

func TestLBCIDGeneratorMinLength(t *testing.T) {
	serverID := []byte{0x01, 0x02, 0x03}
	// cidLen too small → clamped to 1+3=4
	gen := zqic.NewLBCIDGenerator(0, serverID, 2, nil, func(b []byte) {})
	if gen.CIDLength() != 4 {
		t.Fatalf("length=%d, want 4 (minLen)", gen.CIDLength())
	}
}

func TestLBCIDGeneratorImplementsInterface(t *testing.T) {
	serverID := []byte{0x01}
	var g zqic.CIDGenerator = zqic.NewLBCIDGenerator(0, serverID, 4, nil, func(b []byte) {})
	cid, err := g.GenerateCID(0)
	if err != nil {
		t.Fatal(err)
	}
	if cid.Len() != 4 {
		t.Fatalf("cid len=%d, want 4", cid.Len())
	}
}

func TestLBExtractServerIDTooShort(t *testing.T) {
	cid, _ := zqic.NewConnID([]byte{0x01, 0x02})
	sid := zqic.LBExtractServerID(cid, 4, nil)
	if sid != nil {
		t.Fatal("should return nil for too-short CID")
	}
}

func TestLBExtractServerIDNoXOR(t *testing.T) {
	serverID := []byte{0xDE, 0xAD}
	gen := zqic.NewLBCIDGenerator(0, serverID, 6, nil, func(b []byte) {})
	cid, _ := gen.GenerateCID(0)

	sid := zqic.LBExtractServerID(cid, 2, nil)
	if sid[0] != 0xDE || sid[1] != 0xAD {
		t.Fatalf("extracted %x, want DEAD", sid)
	}
}

func TestLBCIDGeneratorXORKeyWrongLength(t *testing.T) {
	serverID := []byte{0x01, 0x02}
	// XOR key wrong length → should be ignored (nil'd)
	gen := zqic.NewLBCIDGenerator(0, serverID, 6, []byte{0xFF}, func(b []byte) {})
	cid, _ := gen.GenerateCID(0)
	b := cid.Bytes()
	// No XOR applied: serverID should be plaintext
	if b[1] != 0x01 || b[2] != 0x02 {
		t.Fatalf("serverID should be plaintext: %02x %02x", b[1], b[2])
	}
}
