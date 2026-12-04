// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"crypto/tls"
	"encoding/binary"
	"testing"

	"code.hybscloud.com/zqic"
)

func TestParseProtectedPacketCoalesced(t *testing.T) {
	keys := func(secret byte) *zqic.PacketKeys {
		t.Helper()
		k, err := zqic.NewPacketKeys(bytes.Repeat([]byte{secret}, 32), tls.TLS_AES_128_GCM_SHA256)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	seal := func(k *zqic.PacketKeys, header []byte) []byte {
		t.Helper()
		packet := make([]byte, len(header)+4, len(header)+20)
		copy(packet, header)
		packet[len(header)+1] = 0x01 // PING followed by two PADDING frames
		wire, err := k.Seal(packet, len(header), 7)
		if err != nil {
			t.Fatal(err)
		}
		return wire
	}
	handshake := seal(keys(1), []byte{0xe0, 0, 0, 0, 1, 1, 'd', 0, 20})
	oneRTT := seal(keys(2), []byte{0x40, 'd'})
	datagram := append(bytes.Clone(handshake), oneRTT...)
	before := bytes.Clone(datagram)
	dst := make([]byte, len(datagram))
	reader := keys(2) // only the 1-RTT key is available

	h, first, err := zqic.ParseProtectedPacket(datagram, 1)
	if err != nil || h.Type != zqic.PacketHandshake || !bytes.Equal(first, handshake) || cap(first) != len(first) {
		t.Fatalf("first packet = %x, header = %+v, err = %v", first, h, err)
	}
	if _, _, err := reader.OpenTo(dst, first, h.PacketNumOff, -1); err != zqic.ErrPacketProtection {
		t.Fatalf("first packet opened with the 1-RTT key: %v", err)
	}
	h, last, err := zqic.ParseProtectedPacket(datagram[len(first):], 1)
	if err != nil || h.Type != zqic.PacketOneRTT || !bytes.Equal(last, oneRTT) || cap(last) != len(last) || cap(h.DCID) != 1 {
		t.Fatalf("last packet = %x, header = %+v, err = %v", last, h, err)
	}
	payload, pn, err := reader.OpenTo(dst, last, h.PacketNumOff, -1)
	if err != nil || pn != 7 || !bytes.Equal(payload, []byte{1, 0, 0}) || !bytes.Equal(datagram, before) {
		t.Fatalf("last packet opened as pn=%d payload=%x, err=%v", pn, payload, err)
	}
}

func TestParseProtectedPacketLongHeaders(t *testing.T) {
	for _, tc := range []struct {
		version uint32
		first   byte
		kind    zqic.PacketType
	}{
		{zqic.Version1, 0xc3, zqic.PacketInitial}, {zqic.Version1, 0xd3, zqic.PacketZeroRTT}, {zqic.Version1, 0xe3, zqic.PacketHandshake},
		{zqic.Version2, 0xd3, zqic.PacketInitial}, {zqic.Version2, 0xe3, zqic.PacketZeroRTT}, {zqic.Version2, 0xf3, zqic.PacketHandshake},
	} {
		b := binary.BigEndian.AppendUint32([]byte{tc.first}, tc.version)
		b = append(b, 1, 'd', 1, 's')
		if tc.kind == zqic.PacketInitial {
			b = append(b, 2, 't', 'k')
		}
		b = zqic.AppendVarint(b, 64)
		off := len(b)
		if _, n, err := zqic.ParseLongHeader(b); err != nil || n != off {
			t.Fatalf("header-only version %x type %d: n=%d err=%v", tc.version, tc.kind, n, err)
		}
		if _, wire, err := zqic.ParseProtectedPacket(b, 0); wire != nil || err != zqic.ErrPacketTruncated {
			t.Fatalf("incomplete packet: %x, %v", wire, err)
		}
		b = append(b, make([]byte, 64)...)
		b = append(b, 0x40)
		h, wire, err := zqic.ParseProtectedPacket(b, -1) // the short CID length is irrelevant here
		if err != nil || h.Version != tc.version || h.Type != tc.kind || h.PacketNumOff != off || h.PayloadLen != 64 || len(wire) != off+64 {
			t.Fatalf("version %x type %d: header=%+v len=%d err=%v", tc.version, tc.kind, h, len(wire), err)
		}
		if &wire[0] != &b[0] || cap(wire) != len(wire) || cap(h.DCID) != 1 || cap(h.SCID) != 1 || cap(h.Token) != len(h.Token) {
			t.Fatalf("packet or header field extends beyond its borrow: %+v", h)
		}
		if tc.kind == zqic.PacketInitial && (string(h.Token) != "tk" || &h.Token[0] != &b[10]) {
			t.Fatalf("initial token = %x", h.Token)
		}
	}
}

func TestParseProtectedPacketBoundaries(t *testing.T) {
	header := []byte{0xe3, 0, 0, 0, 1, 0, 0}
	for _, length := range []byte{0, 1, 19} {
		wire := append(bytes.Clone(header), length)
		wire = append(wire, make([]byte, int(length))...)
		datagram := append(bytes.Clone(wire), 0x40)
		h, first, err := zqic.ParseProtectedPacket(datagram, 0)
		if err != nil || h.PayloadLen != uint64(length) || !bytes.Equal(first, wire) || len(first) == 0 {
			t.Fatalf("declared length %d: packet=%x err=%v", length, first, err)
		}
		if _, last, err := zqic.ParseProtectedPacket(datagram[len(first):], 0); err != nil || !bytes.Equal(last, []byte{0x40}) {
			t.Fatalf("lost next boundary after length %d: %x, %v", length, last, err)
		}
	}
	for _, tc := range []struct {
		wire   []byte
		cidLen int
		want   error
	}{
		{nil, 0, zqic.ErrPacketTruncated}, {[]byte{0x40}, 1, zqic.ErrPacketTruncated},
		{[]byte{0x40}, -1, zqic.ErrCIDLength}, {[]byte{0x40}, 21, zqic.ErrCIDLength},
		{append(bytes.Clone(header), 0x40), 0, zqic.ErrPacketTruncated},
		{zqic.AppendVarint(bytes.Clone(header), zqic.MaxVarint), 0, zqic.ErrPacketTruncated},
		{[]byte{0xe0, 0, 0, 0, 1, 21, 0}, 0, zqic.ErrCIDLength},
		{[]byte{0xf0, 0, 0, 0, 1, 0, 0}, 0, zqic.ErrPacketHeader},
		{[]byte{0xc0, 0x6b, 0x33, 0x43, 0xcf, 0, 0}, 0, zqic.ErrPacketHeader},
		{[]byte{0x80, 0, 0, 0, 0, 0, 0}, 0, zqic.ErrPacketVersion},
		{[]byte{0xc0, 0, 0, 0, 3, 0, 0}, 0, zqic.ErrPacketVersion},
	} {
		if h, wire, err := zqic.ParseProtectedPacket(tc.wire, tc.cidLen); err != tc.want || wire != nil || h.DCID != nil || h.Token != nil {
			t.Fatalf("%x with CID length %d: wire=%x header=%+v err=%v", tc.wire, tc.cidLen, wire, h, err)
		}
	}
}

func TestParseProtectedPacketAllocs(t *testing.T) {
	datagram := append([]byte{0xe0, 0, 0, 0, 1, 0, 0, 20}, make([]byte, 20)...)
	datagram = append(datagram, 0x40, 'd')
	datagram = append(datagram, make([]byte, 20)...)
	n := testing.AllocsPerRun(1000, func() {
		for rest := datagram; len(rest) > 0; {
			h, packet, err := zqic.ParseProtectedPacket(rest, 1)
			if err != nil {
				t.Fatal(err)
			}
			allocSinkBytes, allocSinkBytes2 = packet, h.DCID
			rest = rest[len(packet):]
		}
	})
	if n != 0 {
		t.Fatalf("parsing two coalesced packets allocated %v times", n)
	}
}
