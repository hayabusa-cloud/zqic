// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"

	"code.hybscloud.com/zqic"
)

func TestCIDRotatorBasic(t *testing.T) {
	var local, remote zqic.ConnIDSet

	cid0, _ := zqic.NewConnID([]byte{0x01, 0x02})
	cid1, _ := zqic.NewConnID([]byte{0x03, 0x04})
	cid2, _ := zqic.NewConnID([]byte{0x05, 0x06})

	remote.Add(cid0) // seq 0
	remote.Add(cid1) // seq 1
	remote.Add(cid2) // seq 2

	r := zqic.NewCIDRotator(&local, &remote)

	if r.CurrentSeq() != 0 {
		t.Fatalf("expected seq 0, got %d", r.CurrentSeq())
	}

	// Rotate to next CID
	newCID, ok := r.Rotate()
	if !ok {
		t.Fatal("expected rotation success")
	}
	if !newCID.Equal(cid1) {
		t.Fatalf("expected cid1, got %v", newCID.Bytes())
	}
	if r.CurrentSeq() != 1 {
		t.Fatalf("expected seq 1, got %d", r.CurrentSeq())
	}

	// Old CID should be retired
	if remote.Active() != 2 {
		t.Fatalf("expected 2 active after retirement, got %d", remote.Active())
	}
}

func TestCIDRotatorSecondRotation(t *testing.T) {
	var local, remote zqic.ConnIDSet

	cid0, _ := zqic.NewConnID([]byte{0x01})
	cid1, _ := zqic.NewConnID([]byte{0x02})
	cid2, _ := zqic.NewConnID([]byte{0x03})

	remote.Add(cid0)
	remote.Add(cid1)
	remote.Add(cid2)

	r := zqic.NewCIDRotator(&local, &remote)

	// First rotation: 0 → 1
	r.Rotate()

	// Second rotation: 1 → 2
	newCID, ok := r.Rotate()
	if !ok {
		t.Fatal("expected second rotation success")
	}
	if !newCID.Equal(cid2) {
		t.Fatalf("expected cid2, got %v", newCID.Bytes())
	}
}

func TestCIDRotatorNoCIDAvailable(t *testing.T) {
	var local, remote zqic.ConnIDSet

	cid0, _ := zqic.NewConnID([]byte{0x01})
	remote.Add(cid0) // only one CID

	r := zqic.NewCIDRotator(&local, &remote)

	// Try to rotate with no other CID available
	_, ok := r.Rotate()
	if ok {
		t.Fatal("should fail when no other CID available")
	}
}

func TestCIDRotatorMarkRetired(t *testing.T) {
	var local, remote zqic.ConnIDSet
	r := zqic.NewCIDRotator(&local, &remote)

	if r.NeedsRotation() {
		t.Fatal("should not need rotation initially")
	}

	r.MarkRetired()
	if !r.NeedsRotation() {
		t.Fatal("should need rotation after mark")
	}

	// Rotation clears the flag
	cid0, _ := zqic.NewConnID([]byte{0x01})
	cid1, _ := zqic.NewConnID([]byte{0x02})
	remote.Add(cid0)
	remote.Add(cid1)

	r.SetActiveSeq(0)
	r.Rotate()
	if r.NeedsRotation() {
		t.Fatal("rotation should clear flag")
	}
}

func TestCIDRotatorSetActiveSeq(t *testing.T) {
	var local, remote zqic.ConnIDSet
	r := zqic.NewCIDRotator(&local, &remote)
	r.SetActiveSeq(5)
	if r.CurrentSeq() != 5 {
		t.Fatalf("expected seq 5, got %d", r.CurrentSeq())
	}
}

func TestCIDRotatorWrapAround(t *testing.T) {
	var local, remote zqic.ConnIDSet

	// Add CIDs: seq 0, 1, 2
	cid0, _ := zqic.NewConnID([]byte{0x01})
	cid1, _ := zqic.NewConnID([]byte{0x02})
	cid2, _ := zqic.NewConnID([]byte{0x03})

	remote.Add(cid0) // seq 0
	remote.Add(cid1) // seq 1
	remote.Add(cid2) // seq 2

	r := zqic.NewCIDRotator(&local, &remote)

	// Rotate 0→1
	r.Rotate()
	// Rotate 1→2
	r.Rotate()
	// Now activeSeq=2, forward search (3..9) finds nothing.
	// Wrap-around should find seq 0... but seq 0 was retired.
	// So this should fail.
	_, ok := r.Rotate()
	if ok {
		t.Fatal("should fail: all other CIDs retired")
	}
}

func TestCIDRotatorWrapAroundSuccess(t *testing.T) {
	var local, remote zqic.ConnIDSet

	// Add 4 CIDs
	cid0, _ := zqic.NewConnID([]byte{0x01})
	cid1, _ := zqic.NewConnID([]byte{0x02})
	cid2, _ := zqic.NewConnID([]byte{0x03})
	cid3, _ := zqic.NewConnID([]byte{0x04})

	remote.Add(cid0) // seq 0
	remote.Add(cid1) // seq 1
	remote.Add(cid2) // seq 2
	remote.Add(cid3) // seq 3

	r := zqic.NewCIDRotator(&local, &remote)

	// Set active to seq 2 (simulating we started mid-range)
	r.SetActiveSeq(2)

	// Forward search: seq 3 exists → rotate to it
	newCID, ok := r.Rotate()
	if !ok {
		t.Fatal("should find seq 3")
	}
	if !newCID.Equal(cid3) {
		t.Fatalf("expected cid3")
	}

	// Now activeSeq=3, forward search (4..10) finds nothing.
	// Wrap-around: seq 0 was not retired (only seq 2 was), so find seq 0.
	newCID, ok = r.Rotate()
	if !ok {
		t.Fatal("wrap-around should find seq 0")
	}
	if !newCID.Equal(cid0) {
		t.Fatalf("expected cid0 from wrap-around")
	}
}

func TestCIDRotatorActiveSeqZeroNoWrap(t *testing.T) {
	// When activeSeq is 0, wrap-around branch (oldSeq > 0) is skipped
	var local, remote zqic.ConnIDSet

	cid0, _ := zqic.NewConnID([]byte{0x01})
	remote.Add(cid0) // only seq 0

	r := zqic.NewCIDRotator(&local, &remote)
	// activeSeq = 0, forward search fails, wrap skipped because oldSeq == 0
	_, ok := r.Rotate()
	if ok {
		t.Fatal("should fail with only 1 CID")
	}
}

func TestCIDRotatorFailedRotationClearsFlag(t *testing.T) {
	var local, remote zqic.ConnIDSet
	cid0, _ := zqic.NewConnID([]byte{0xaa, 0xbb, 0xcc, 0xdd})
	remote.Add(cid0) // only seq 0

	r := zqic.NewCIDRotator(&local, &remote)
	r.MarkRetired()
	if !r.NeedsRotation() {
		t.Fatal("should need rotation after MarkRetired")
	}
	// Rotate fails because only 1 CID exists
	_, ok := r.Rotate()
	if ok {
		t.Fatal("should fail with only 1 CID")
	}
	// After failed rotation, flag must be cleared to prevent DoS loop
	if r.NeedsRotation() {
		t.Fatal("NeedsRotation must be false after failed Rotate — DoS vector")
	}
}
