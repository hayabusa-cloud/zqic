// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"math"
	"testing"

	"code.hybscloud.com/zqic"
)

func TestCryptoStateWriteRead(t *testing.T) {
	cs := zqic.NewCryptoState(256)
	data := []byte("ClientHello...")
	if err := cs.Write(0, data); err != nil {
		t.Fatal(err)
	}
	got := cs.Read()
	if string(got) != string(data) {
		t.Fatalf("got=%q", got)
	}
	if cs.ReadOffset() != uint64(len(data)) {
		t.Fatalf("offset=%d", cs.ReadOffset())
	}
}

func TestCryptoStateOutOfOrder(t *testing.T) {
	cs := zqic.NewCryptoState(256)

	// Write at offset 5 first (gap at 0-4)
	if err := cs.Write(5, []byte("world")); err != nil {
		t.Fatal(err)
	}
	got := cs.Read()
	if got != nil {
		t.Fatal("should not have data with gap")
	}

	// Fill the gap
	if err := cs.Write(0, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	got = cs.Read()
	if string(got) != "helloworld" {
		t.Fatalf("got=%q", got)
	}
}

func TestCryptoStateEmpty(t *testing.T) {
	cs := zqic.NewCryptoState(256)
	if cs.Read() != nil {
		t.Fatal("empty should return nil")
	}
	if cs.ReadOffset() != 0 {
		t.Fatal("offset should be 0")
	}
}

func TestEncodeCryptoFrame(t *testing.T) {
	data := []byte("test data")
	size := zqic.CryptoFrameSize(100, len(data))
	buf := make([]byte, size)
	n := zqic.EncodeCryptoFrame(buf, 100, data)
	if n != size {
		t.Fatalf("n=%d size=%d", n, size)
	}
	// First byte should be CRYPTO frame type (0x06)
	if buf[0] != 0x06 {
		t.Fatalf("type=%x", buf[0])
	}
}

func TestCryptoFrameSize(t *testing.T) {
	// 1 (type) + 1 (offset varint for 0) + 1 (length varint for 5) + 5 = 8
	size := zqic.CryptoFrameSize(0, 5)
	if size != 8 {
		t.Fatalf("size=%d want 8", size)
	}
}

func TestCryptoFrameSizeLimit(t *testing.T) {
	// Type and offset zero take one byte each. The length takes eight.
	const header = 10
	limit := int(min(uint64(math.MaxInt-header), uint64(zqic.MaxVarint)))
	if got := zqic.CryptoFrameSize(0, limit); got != limit+header {
		t.Fatalf("largest payload %d gives size %d, want %d", limit, got, limit+header)
	}
	if got := zqic.CryptoFrameSize(0, limit+1); got != -1 {
		t.Fatalf("oversize payload %d gives size %d, want -1", limit+1, got)
	}
}

func TestEncodeCryptoFrameInvalidVarint(t *testing.T) {
	var buf [32]byte
	if size := zqic.CryptoFrameSize(zqic.MaxVarint+1, 0); size != -1 {
		t.Fatalf("size=%d want -1", size)
	}
	if n := zqic.EncodeCryptoFrame(buf[:], zqic.MaxVarint+1, nil); n != 0 {
		t.Fatalf("encoded=%d want 0", n)
	}
	if size := zqic.CryptoFrameSize(zqic.MaxVarint, 1); size != -1 {
		t.Fatalf("size=%d want -1", size)
	}
	if n := zqic.EncodeCryptoFrame(buf[:], zqic.MaxVarint, []byte{1}); n != 0 {
		t.Fatalf("encoded=%d want 0", n)
	}
}
