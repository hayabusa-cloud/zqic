// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"

	"code.hybscloud.com/zqic"
)

func TestQpackStaticTableSize(t *testing.T) {
	// RFC 9204 Appendix A: exactly 99 entries (0–98)
	for i := 0; i < 99; i++ {
		e, ok := zqic.QpackStaticGet(i)
		if !ok {
			t.Fatalf("entry %d missing", i)
		}
		if e.Name == "" {
			t.Fatalf("entry %d has empty name", i)
		}
		if got, ok := zqic.QpackStaticLookup(e.Name, e.Value); !ok || got != i {
			t.Fatalf("entry %d resolved to %d", i, got)
		}
	}
	if _, ok := zqic.QpackStaticGet(99); ok {
		t.Fatal("index 99 should be out of range")
	}
	if _, ok := zqic.QpackStaticGet(-1); ok {
		t.Fatal("index -1 should be out of range")
	}
}

func TestQpackStaticTableWellKnown(t *testing.T) {
	tests := []struct {
		idx   int
		name  string
		value string
	}{
		{0, ":authority", ""},
		{1, ":path", "/"},
		{17, ":method", "GET"},
		{20, ":method", "POST"},
		{23, ":scheme", "https"},
		{25, ":status", "200"},
		{46, "content-type", "application/json"},
		{98, "x-frame-options", "sameorigin"},
	}
	for _, tt := range tests {
		e, ok := zqic.QpackStaticGet(tt.idx)
		if !ok {
			t.Fatalf("index %d not found", tt.idx)
		}
		if e.Name != tt.name || e.Value != tt.value {
			t.Fatalf("index %d: got %q=%q want %q=%q", tt.idx, e.Name, e.Value, tt.name, tt.value)
		}
	}
}

func TestQpackStaticLookup(t *testing.T) {
	idx, ok := zqic.QpackStaticLookup(":method", "GET")
	if !ok || idx != 17 {
		t.Fatalf("got (%d, %v) want (17, true)", idx, ok)
	}

	idx, ok = zqic.QpackStaticLookup(":status", "200")
	if !ok || idx != 25 {
		t.Fatalf("got (%d, %v) want (25, true)", idx, ok)
	}

	_, ok = zqic.QpackStaticLookup("nonexistent", "value")
	if ok {
		t.Fatal("should not find nonexistent entry")
	}
}

func TestQpackStaticLookupName(t *testing.T) {
	idx, ok := zqic.QpackStaticLookupName(":method")
	if !ok {
		t.Fatal("should find :method")
	}
	// First :method entry is at index 15 (CONNECT)
	if idx != 15 {
		t.Fatalf("first :method at %d want 15", idx)
	}

	_, ok = zqic.QpackStaticLookupName("x-nonexistent")
	if ok {
		t.Fatal("should not find x-nonexistent")
	}
}

func TestQpackDynTableInsertGet(t *testing.T) {
	dt := zqic.NewQpackDynTable(4096)

	ok := dt.Insert("custom-key", "custom-value")
	if !ok {
		t.Fatal("insert failed")
	}
	if dt.Count() != 1 {
		t.Fatalf("count=%d", dt.Count())
	}
	if dt.InsertCount() != 1 {
		t.Fatalf("insertCount=%d", dt.InsertCount())
	}

	e, ok := dt.Get(0) // absolute index 0
	if !ok {
		t.Fatal("get failed")
	}
	if e.Name != "custom-key" || e.Value != "custom-value" {
		t.Fatalf("got %q=%q", e.Name, e.Value)
	}
}

func TestQpackDynTableEviction(t *testing.T) {
	// Each entry: len(name) + len(value) + 32
	// "ab" + "cd" = 2 + 2 + 32 = 36 bytes
	dt := zqic.NewQpackDynTable(72) // room for exactly 2 entries

	dt.Insert("ab", "cd")
	dt.Insert("ef", "gh")
	if dt.Count() != 2 {
		t.Fatalf("count=%d want 2", dt.Count())
	}

	// Third insert should evict oldest
	dt.Insert("ij", "kl")
	if dt.Count() != 2 {
		t.Fatalf("count=%d want 2 after eviction", dt.Count())
	}

	// Absolute index 0 should be evicted
	_, ok := dt.Get(0)
	if ok {
		t.Fatal("abs 0 should be evicted")
	}

	// Absolute index 1 and 2 should be live
	e, ok := dt.Get(1)
	if !ok || e.Name != "ef" {
		t.Fatalf("abs 1: got %v %q", ok, e.Name)
	}
	e, ok = dt.Get(2)
	if !ok || e.Name != "ij" {
		t.Fatalf("abs 2: got %v %q", ok, e.Name)
	}
}

func TestQpackDynTableTooLarge(t *testing.T) {
	dt := zqic.NewQpackDynTable(32) // barely any room
	// Entry size: 10 + 10 + 32 = 52 > 32
	ok := dt.Insert("0123456789", "0123456789")
	if ok {
		t.Fatal("insert should fail for oversized entry")
	}
}

func TestQpackDynTableSetCapacity(t *testing.T) {
	dt := zqic.NewQpackDynTable(4096)
	dt.Insert("key1", "val1")
	dt.Insert("key2", "val2")
	if dt.Count() != 2 {
		t.Fatalf("count=%d", dt.Count())
	}

	// Reduce capacity to force eviction
	dt.SetCapacity(40) // room for 1 entry (4+4+32=40)
	if dt.Count() != 1 {
		t.Fatalf("count=%d after shrink", dt.Count())
	}
}

func TestQpackDynTableGrow(t *testing.T) {
	// 200 bytes capacity → slots = 200/32 = 6
	// Each entry "k"+"v"+32 = 34 bytes → fits ~5 entries
	// But we need to test ring grow by having a large capacity with few initial slots
	dt := zqic.NewQpackDynTable(200)
	// 200/32 = 6 slots initially. Insert entries that fit but exceed ring slots
	for i := 0; i < 5; i++ {
		if !dt.Insert("k", "v") {
			t.Fatalf("insert %d failed", i)
		}
	}
	if dt.Count() != 5 {
		t.Fatalf("count=%d want 5", dt.Count())
	}
	if dt.Size() == 0 {
		t.Fatal("size should be non-zero")
	}
	if dt.Capacity() != 200 {
		t.Fatalf("cap=%d want 200", dt.Capacity())
	}
}

func TestQpackPrefixIntSmall(t *testing.T) {
	var buf [1]byte
	buf[0] = 0 // clear high bits
	n := zqic.QpackPrefixInt(buf[:], 10, 5)
	if n != 1 || buf[0] != 10 {
		t.Fatalf("n=%d buf=%x", n, buf[0])
	}
	v, cn := zqic.QpackConsumePrefixInt(buf[:], 5)
	if v != 10 || cn != 1 {
		t.Fatalf("v=%d cn=%d", v, cn)
	}
}

func TestQpackPrefixIntMultibyte(t *testing.T) {
	var buf [8]byte
	n := zqic.QpackPrefixInt(buf[:], 1337, 5)
	if n == 0 {
		t.Fatal("encode failed")
	}
	v, cn := zqic.QpackConsumePrefixInt(buf[:n], 5)
	if v != 1337 || cn != n {
		t.Fatalf("roundtrip: v=%d cn=%d want 1337/%d", v, cn, n)
	}
}

func TestQpackPrefixIntBoundary(t *testing.T) {
	// Value exactly at prefix boundary (2^prefix - 1)
	for prefix := 1; prefix <= 8; prefix++ {
		boundary := (1 << prefix) - 1
		var buf [8]byte
		n := zqic.QpackPrefixInt(buf[:], boundary, prefix)
		v, cn := zqic.QpackConsumePrefixInt(buf[:n], prefix)
		if v != boundary || cn != n {
			t.Fatalf("prefix=%d boundary=%d: v=%d cn=%d n=%d", prefix, boundary, v, cn, n)
		}
	}
}

func TestQpackPrefixIntEdge(t *testing.T) {
	// Empty buffer
	n := zqic.QpackPrefixInt(nil, 1, 5)
	if n != 0 {
		t.Fatalf("expected 0 for nil buf, got %d", n)
	}
	v, cn := zqic.QpackConsumePrefixInt(nil, 5)
	if v != 0 || cn != 0 {
		t.Fatalf("expected 0,0 for nil, got %d,%d", v, cn)
	}

	// Invalid prefix
	var buf [8]byte
	n = zqic.QpackPrefixInt(buf[:], 1, 0)
	if n != 0 {
		t.Fatalf("expected 0 for prefix 0")
	}
	n = zqic.QpackPrefixInt(buf[:], 1, 9)
	if n != 0 {
		t.Fatalf("expected 0 for prefix 9")
	}
}

func TestQpackPrefixIntHighBits(t *testing.T) {
	// Verify high bits are preserved
	var buf [8]byte
	buf[0] = 0xc0 // set top 2 bits
	n := zqic.QpackPrefixInt(buf[:], 5, 6)
	if n != 1 {
		t.Fatalf("n=%d", n)
	}
	if buf[0] != 0xc5 { // 0xc0 | 5
		t.Fatalf("buf[0]=%x want 0xc5", buf[0])
	}
}

func TestQpackPrefixIntReplacesLowBits(t *testing.T) {
	var buf [8]byte
	buf[0] = 0xdf // high two bits set, low prefix bits stale
	n := zqic.QpackPrefixInt(buf[:], 5, 6)
	if n != 1 {
		t.Fatalf("n=%d", n)
	}
	if buf[0] != 0xc5 {
		t.Fatalf("buf[0]=%x want 0xc5", buf[0])
	}
	v, cn := zqic.QpackConsumePrefixInt(buf[:n], 6)
	if v != 5 || cn != 1 {
		t.Fatalf("v=%d cn=%d want 5/1", v, cn)
	}
}

func TestQpackConsumePrefixIntTruncated(t *testing.T) {
	// Encode a multi-byte value, then truncate
	var buf [8]byte
	n := zqic.QpackPrefixInt(buf[:], 1337, 5)
	if n < 2 {
		t.Fatalf("expected multi-byte, got n=%d", n)
	}
	// Truncate to just the first byte
	_, cn := zqic.QpackConsumePrefixInt(buf[:1], 5)
	if cn != 0 {
		t.Fatalf("truncated should return 0, got %d", cn)
	}
}

func BenchmarkQpackStaticLookup(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		zqic.QpackStaticLookup(":method", "GET")
	}
}

func BenchmarkQpackStaticLookupName(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		zqic.QpackStaticLookupName(":method")
	}
}

func BenchmarkQpackPrefixInt(b *testing.B) {
	var buf [8]byte
	b.ReportAllocs()
	for b.Loop() {
		buf[0] = 0
		zqic.QpackPrefixInt(buf[:], 1337, 5)
	}
}

func BenchmarkQpackDynTableInsert(b *testing.B) {
	dt := zqic.NewQpackDynTable(1 << 20)
	b.ReportAllocs()
	for b.Loop() {
		dt.Insert("content-type", "application/json")
	}
}
