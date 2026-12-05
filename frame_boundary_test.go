// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func TestFrameBorrowedFields(t *testing.T) {
	for _, tc := range []struct {
		name     string
		typ      zqic.FrameType
		prefix   []byte
		field    []byte
		suffix   []byte
		terminal bool
	}{
		{"ack", zqic.FrameACK, nil, []byte{1, 0, 0, 0}, nil, false},
		{"ack-ecn", zqic.FrameACKECN, nil, []byte{1, 0, 0, 0, 1, 0, 0}, nil, false},
		{"path-ack", zqic.FramePathACK, []byte{3}, []byte{1, 0, 0, 0}, nil, false},
		{"crypto", zqic.FrameCrypto, []byte{0, 1}, []byte("c"), nil, false},
		{"token", zqic.FrameNewToken, []byte{1}, []byte("t"), nil, false},
		{"stream", zqic.FrameStream | zqic.StreamFlagLen, []byte{0, 1}, []byte("s"), nil, false},
		{"empty-stream", zqic.FrameStream | zqic.StreamFlagLen, []byte{0, 0}, nil, nil, false},
		{"terminal-stream", zqic.FrameStream, []byte{0}, []byte("s"), nil, true},
		{"cid", zqic.FrameNewConnectionID, []byte{1, 0, 2}, []byte("id"), bytes.Repeat([]byte{3}, 16), false},
		{"challenge", zqic.FramePathChallenge, nil, []byte("12345678"), nil, false},
		{"response", zqic.FramePathResponse, nil, []byte("87654321"), nil, false},
		{"close", zqic.FrameConnectionClose, []byte{0, 0, 1}, []byte("c"), nil, false},
		{"application-close", zqic.FrameApplicationClose, []byte{0, 1}, []byte("a"), nil, false},
		{"datagram", zqic.FrameDatagramLen, []byte{0x40, 1}, []byte("d"), nil, false},
		{"terminal-datagram", zqic.FrameDatagram, nil, []byte("d"), nil, true},
		{"observed-v4", zqic.FrameObservedAddressIPv4, []byte{1}, make([]byte, 6), nil, false},
		{"observed-v6", zqic.FrameObservedAddressIPv6, []byte{1}, make([]byte, 18), nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := zqic.AppendVarint(nil, uint64(tc.typ))
			wire = append(wire, tc.prefix...)
			start := len(wire)
			wire = append(wire, tc.field...)
			wire = append(wire, tc.suffix...)
			frameEnd := len(wire)
			wire = append(wire, byte(zqic.FramePing))
			input := wire
			if tc.terminal {
				input = wire[:frameEnd] // next byte is outside the packet, in the same storage
			}
			f, n, err := zqic.ParseFrame(input)
			if err != nil || n != frameEnd || f.Type != tc.typ {
				t.Fatalf("ParseFrame consumed %d, type %x, error %v", n, f.Type, err)
			}
			pf, err := f.ParsedFrameChecked()
			if err != nil {
				t.Fatal(err)
			}
			raw, projected := f.Data, pf.Data
			switch tc.typ {
			case zqic.FrameNewConnectionID:
				raw = f.ConnID
			case zqic.FrameConnectionClose, zqic.FrameApplicationClose:
				raw, projected = f.ReasonPhrase, pf.Reason
			}
			for _, view := range [][]byte{raw, projected} {
				if !bytes.Equal(view, tc.field) || cap(view) != len(tc.field) {
					t.Fatalf("borrowed %x with capacity %d, want %x with capacity %d", view, cap(view), tc.field, len(tc.field))
				}
				if len(view) > 0 && &view[0] != &wire[start] {
					t.Fatal("field does not borrow its wire bytes")
				}
				following := wire[start+len(view)]
				_ = append(view, ^following)
				if wire[start+len(view)] != following {
					t.Fatal("append changed the following byte")
				}
			}
			next, m, err := zqic.ParseFrame(wire[n:])
			if err != nil || m != 1 || next.Type != zqic.FramePing {
				t.Fatalf("next frame consumed %d, type %x, error %v", m, next.Type, err)
			}
		})
	}
}

func TestFrameTypeWidthConsumesPadding(t *testing.T) {
	for _, typ := range [][]byte{{0}, {0x40, 0}, {0x80, 0, 0, 0}, {0xc0, 0, 0, 0, 0, 0, 0, 0}} {
		wire := append(typ, byte(zqic.FramePing))
		for i := range len(typ) {
			if _, n, err := zqic.ParseFrame(wire[:i]); n != 0 || err != iox.ErrWouldBlock {
				t.Fatalf("type prefix %x consumed %d, error %v", wire[:i], n, err)
			}
		}
		f, n, err := zqic.ParseFrame(wire)
		if err != nil || f.Type != zqic.FramePadding || n != len(typ) {
			t.Fatalf("type %x consumed %d, frame %x, error %v", typ, n, f.Type, err)
		}
		next, m, err := zqic.ParseFrame(wire[n:])
		if err != nil || m != 1 || next.Type != zqic.FramePing {
			t.Fatalf("next frame consumed %d, type %x, error %v", m, next.Type, err)
		}
	}
}

func TestFrameDeclaredLengthFitsInput(t *testing.T) {
	for _, prefix := range [][]byte{
		{byte(zqic.FrameCrypto), 0}, {byte(zqic.FrameNewToken)},
		{byte(zqic.FrameStream | zqic.StreamFlagLen), 0}, {byte(zqic.FrameDatagramLen)},
		{byte(zqic.FrameConnectionClose), 0, 0}, {byte(zqic.FrameApplicationClose), 0},
	} {
		for _, length := range []uint64{1, 64, 1 << 32, zqic.MaxVarint} {
			input := zqic.AppendVarint(prefix, length)
			if _, n, err := zqic.ParseFrame(input); err != iox.ErrWouldBlock || n != 0 {
				t.Fatalf("frame %x length %d consumed %d, error %v", prefix[0], length, n, err)
			}
		}
	}
}

func TestH3FrameBorrowedPayload(t *testing.T) {
	for _, payload := range []string{"", "h3"} {
		wire := []byte{0x40, 0, 0x40, byte(len(payload))} // DATA type and length in two bytes each
		wire = append(wire, payload...)
		frameEnd := len(wire)
		wire = append(wire, byte(zqic.H3FrameHeaders), 0)
		for i := range frameEnd {
			if _, n, err := zqic.ParseH3Frame(wire[:i]); n != 0 || err != zqic.ErrFrameTruncated {
				t.Fatalf("prefix of %d bytes consumed %d, error %v", i, n, err)
			}
		}
		f, n, err := zqic.ParseH3Frame(wire)
		if err != nil || n != frameEnd || f.Type != zqic.H3FrameData || f.Length != uint64(len(payload)) ||
			string(f.Payload) != payload || cap(f.Payload) != len(payload) {
			t.Fatalf("DATA consumed %d, payload %q with capacity %d, error %v", n, f.Payload, cap(f.Payload), err)
		}
		if len(payload) > 0 && &f.Payload[0] != &wire[4] {
			t.Fatal("DATA does not borrow its wire payload")
		}
		grown := append(f.Payload, 0xff)
		next, m, err := zqic.ParseH3Frame(wire[n:])
		if grown[len(payload)] != 0xff || err != nil || m != 2 || next.Type != zqic.H3FrameHeaders {
			t.Fatalf("following HEADERS consumed %d, type %x, error %v", m, next.Type, err)
		}
	}
}

type frameBorrowHandler struct {
	testHandler
	check func([]byte)
}

func (h *frameBorrowHandler) OnDatagram(_ *zqic.ConnState, data []byte) {
	h.check(data)
}

func (h *frameBorrowHandler) OnConnectionClose(_ *zqic.ConnState, _ uint64, reason []byte) {
	h.check(reason)
}

func TestFrameBorrowAcrossCallbacks(t *testing.T) {
	storage := []byte("dc!")
	calls := 0
	h := &frameBorrowHandler{check: func(data []byte) {
		t.Helper()
		if calls >= 2 || len(data) != 1 || cap(data) != 1 || &data[0] != &storage[calls] {
			t.Fatalf("callback %d received %q with capacity %d", calls, data, cap(data))
		}
		_ = append(data, '?')
		calls++
	}}
	c := datagramConn(t, h, 8, 0)
	frames := []zqic.ParsedFrame{
		{Type: zqic.FrameDatagramLen, Data: storage[:1]},
		{Type: zqic.FrameConnectionClose, Reason: storage[1:2]},
	}
	c.OnPacketReceived(0, frames, time.Unix(1, 0))
	if calls != 2 || string(storage) != "dc!" {
		t.Fatalf("received %d callbacks, storage %q", calls, storage)
	}
}
