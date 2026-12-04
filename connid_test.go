// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"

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
