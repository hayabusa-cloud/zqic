// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"

	"code.hybscloud.com/zqic"
)

var (
	allocSinkFrame  zqic.Frame
	allocSinkBytes  []byte
	allocSinkBytes2 []byte
	allocSinkInt    int
)

func testACKFrameBytes() []byte {
	buf := make([]byte, 0, 16)
	buf = append(buf, byte(zqic.FrameACK))
	buf = zqic.AppendVarint(buf, 100)
	buf = zqic.AppendVarint(buf, 7)
	buf = zqic.AppendVarint(buf, 1)
	buf = zqic.AppendVarint(buf, 5)
	buf = zqic.AppendVarint(buf, 2)
	buf = zqic.AppendVarint(buf, 3)
	return buf
}

func TestParseFrameACKAllocs(t *testing.T) {
	data := testACKFrameBytes()
	allocs := testing.AllocsPerRun(1000, func() {
		f, _, err := zqic.ParseFrame(data)
		if err != nil {
			panic(err)
		}
		allocSinkFrame = f
	})
	if allocs != 0 {
		t.Fatalf("ParseFrame ACK allocs=%v, want 0", allocs)
	}
}

func TestEncodeAckFrameAllocs(t *testing.T) {
	af := zqic.AckFrame{
		LargestAcked:  100,
		AckDelay:      7,
		FirstAckRange: 5,
		Ranges: []zqic.ResolvedRange{
			{Largest: 100, Smallest: 95},
			{Largest: 90, Smallest: 87},
		},
	}
	var buf [32]byte
	allocs := testing.AllocsPerRun(1000, func() {
		n := zqic.EncodeAckFrame(buf[:], af)
		if n == 0 {
			panic("ack encode failed")
		}
		allocSinkInt = zqic.AckFrameSize(af)
		allocSinkBytes = buf[:n]
	})
	if allocs != 0 {
		t.Fatalf("EncodeAckFrame allocs=%v, want 0", allocs)
	}
}
