// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"math"
	"testing"
	"time"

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

func TestCryptoReceiveWindow(t *testing.T) {
	const width = 4096
	var data [width]byte
	for i := range data {
		data[i] = byte(i*31 + i/256)
	}
	now := time.Unix(1, 0)
	for _, level := range []string{"Initial", "Handshake", "Application"} {
		t.Run(level, func(t *testing.T) {
			var receive func(int64, []byte, time.Time) error
			var read func() []byte
			if level == "Application" {
				f := appFlight(t, zqic.ClientRole, appParams(), appParams(), nil)
				receive, read = f.Receive, f.ReadCrypto
			} else {
				client, _ := handshakePeers(t, width)
				space := zqic.PNSpaceInitial
				if level == "Handshake" {
					space = zqic.PNSpaceHandshake
				}
				receive = func(pn int64, b []byte, at time.Time) error {
					return client.f.Receive(space, pn, b, at)
				}
				read = func() []byte { return client.f.ReadCrypto(space) }
			}

			// Fill the window in alternating 128-byte chunks. The last
			// fragment reaches the window edge before the first arrives.
			var pn int64
			for _, first := range []int{128, 0} {
				for i := first; i < width; i += 256 {
					frame := cryptoAt(uint64(i), string(data[i:i+128]))
					if err := receive(pn, frame, now); err != nil {
						t.Fatalf("offset %d: %v", i, err)
					}
					clear(frame)
					pn++
					var want []byte
					if first == 0 {
						want = data[i : i+256]
					}
					if got := read(); !bytes.Equal(got, want) || read() != nil {
						t.Fatalf("offset %d: read %d bytes, want %d once", i, len(got), len(want))
					}
				}
			}
		})
	}
}

func TestCryptoStateSparseWrap(t *testing.T) {
	const width = 128
	data := make([]byte, width)
	for i := range data {
		data[i] = byte(i)
	}
	cs := zqic.NewCryptoState(width)
	if err := cs.Write(0, data[:width-6]); err != nil || !bytes.Equal(cs.Read(), data[:width-6]) {
		t.Fatal("position cursor", err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		base := cs.ReadOffset()
		// Split the first of eight gaps, then repair across the wrap.
		for _, i := range [...]uint64{3, 5, 7, 9, 11, 13, 15, 17, 1} {
			if err := cs.Write(base+i, data[i:i+1]); err != nil {
				t.Fatal("split", i, err)
			}
		}
		if err := cs.Write(base, data[1:3]); err != zqic.ErrOverlap || cs.Read() != nil {
			t.Fatal("conflict filled a hole", err)
		}
		if err := cs.Write(base+width, data[:1]); err != zqic.ErrOutOfWindow {
			t.Fatal("past window", err)
		}
		if err := cs.Write(base, data); err != nil || !bytes.Equal(cs.Read(), data) || cs.ReadOffset() != base+width {
			t.Fatal("wrapped repair", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("sparse window: %g allocations", allocs)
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
