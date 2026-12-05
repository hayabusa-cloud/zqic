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

func TestConnScheduleACKAllocs(t *testing.T) {
	c := zqic.NewConn(nil, 65536, 100, 100)
	allocs := testing.AllocsPerRun(1000, func() {
		c.ScheduleACK(1, 0)
	})
	if allocs != 0 {
		t.Fatalf("ScheduleACK allocs=%v, want 0", allocs)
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

func TestRingBufferWrapPeekAllocs(t *testing.T) {
	rb := zqic.NewRingBuffer(8)
	if err := rb.Insert(0, []byte("abcdef")); err != nil {
		t.Fatal(err)
	}
	rb.Advance(6)
	if err := rb.Insert(6, []byte("ghijkl")); err != nil {
		t.Fatal(err)
	}

	allocs := testing.AllocsPerRun(1000, func() {
		data := rb.Peek()
		if len(data) != 6 {
			panic("bad peek length")
		}
		allocSinkBytes = data
	})
	if allocs != 0 {
		t.Fatalf("RingBuffer.Peek wrap allocs=%v, want 0", allocs)
	}

	allocs = testing.AllocsPerRun(1000, func() {
		first, second := rb.PeekVec()
		if len(first)+len(second) != 6 {
			panic("bad peekvec length")
		}
		allocSinkBytes = first
		allocSinkBytes2 = second
	})
	if allocs != 0 {
		t.Fatalf("RingBuffer.PeekVec wrap allocs=%v, want 0", allocs)
	}
}

func TestRingBufferNextMessageAllocs(t *testing.T) {
	rb := zqic.NewRingBuffer(16)
	frame := []byte{0, 0, 0, 3, 'a', 'b', 'c'}
	// Each seven-byte frame starts at a different position in the ring.
	allocs := testing.AllocsPerRun(1000, func() {
		if err := rb.Insert(rb.ReadOffset(), frame); err != nil {
			t.Fatal(err)
		}
		msg, err := rb.NextMessage()
		if err != nil || len(msg) != 3 {
			t.Fatalf("message=%q, err=%v", msg, err)
		}
		allocSinkBytes = msg
	})
	if allocs != 0 {
		t.Fatalf("RingBuffer.NextMessage allocs=%v, want 0", allocs)
	}
}

func TestH3EncodeAllocs(t *testing.T) {
	payload := []byte("hello")
	buf := make([]byte, 64)
	allocs := testing.AllocsPerRun(1000, func() {
		n := zqic.EncodeH3Frame(buf, zqic.H3FrameHeaders, payload)
		if n == 0 {
			panic("h3 frame encode failed")
		}
		allocSinkBytes = buf[:n]
	})
	if allocs != 0 {
		t.Fatalf("EncodeH3Frame allocs=%v, want 0", allocs)
	}

	settings := zqic.H3Settings{
		QpackMaxTableCapacity: 4096,
		MaxFieldSectionSize:   65536,
		QpackBlockedStreams:   100,
		EnableWebTransport:    true,
		H3Datagram:            true,
	}
	allocs = testing.AllocsPerRun(1000, func() {
		n := zqic.MarshalH3Settings(buf, settings)
		if n == 0 {
			panic("h3 settings encode failed")
		}
		allocSinkBytes = buf[:n]
	})
	if allocs != 0 {
		t.Fatalf("MarshalH3Settings allocs=%v, want 0", allocs)
	}

	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	allocs = testing.AllocsPerRun(1000, func() {
		n := h.EncodeGoaway(buf, 4)
		if n == 0 {
			panic("h3 goaway encode failed")
		}
		allocSinkInt = n
	})
	if allocs != 0 {
		t.Fatalf("EncodeGoaway allocs=%v, want 0", allocs)
	}
}

func TestH3ProcessRequestStreamFrameAllocs(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	streamID := uint64(zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamBidi, 0))
	if code := h.ProcessResponseHeaders(streamID, 200); code != 0 {
		t.Fatalf("headers error=%#x", code)
	}

	allocs := testing.AllocsPerRun(1000, func() {
		code := h.ProcessRequestStreamFrame(streamID, zqic.H3Frame{Type: zqic.H3FrameData})
		if code != 0 {
			panic("h3 request stream data failed")
		}
		allocSinkInt = int(code)
	})
	if allocs != 0 {
		t.Fatalf("ProcessRequestStreamFrame allocs=%v, want 0", allocs)
	}
}
