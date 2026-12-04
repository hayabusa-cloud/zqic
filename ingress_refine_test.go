// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"code.hybscloud.com/zqic"
)

func TestTransportParameterAckDelayUnits(t *testing.T) {
	for _, exponent := range []uint64{0, 3, 20} {
		for _, maxDelay := range []uint64{0, 25, (1 << 14) - 1} {
			for _, minDelay := range []uint64{0, maxDelay * 1000, maxDelay*1000 + 1} {
				t.Run(fmt.Sprintf("exponent=%d/max=%d/min=%d", exponent, maxDelay, minDelay), func(t *testing.T) {
					wire := transportField(zqic.ParamMaxAckDelay, zqic.AppendVarint(nil, maxDelay))
					wire = append(wire, transportField(zqic.ParamAckDelayExponent, zqic.AppendVarint(nil, exponent))...)
					wire = append(wire, transportField(zqic.ParamMinAckDelay, zqic.AppendVarint(nil, minDelay))...)
					_, err := zqic.ParseTransportParams(wire)
					if minDelay <= maxDelay*1000 {
						if err != nil {
							t.Fatal(err)
						}
					} else if err != zqic.ErrTransportParam {
						t.Fatalf("out-of-range delay accepted: %v", err)
					}
				})
			}
		}
	}
}

func TestTransportParameterZeroAckDelayPresence(t *testing.T) {
	field := transportField(zqic.ParamMinAckDelay, []byte{0})
	for _, present := range []bool{false, true} {
		var wire []byte
		if present {
			wire = field
		}
		params, err := zqic.ParseTransportParams(wire)
		if err != nil {
			t.Fatal(err)
		}
		out := make([]byte, zqic.MarshalTransportParamsSize(&params))
		if n := zqic.MarshalTransportParams(&params, out); n != len(out) {
			t.Fatalf("size=%d written=%d", len(out), n)
		}
		if bytes.Contains(out, field) != present {
			t.Fatalf("zero min_ack_delay presence changed: present=%v wire=%x", present, out)
		}
	}
}

func TestPacketHeaderRejectsOtherLayouts(t *testing.T) {
	for _, tc := range []struct {
		name    string
		first   byte
		version uint32
		want    error
	}{
		{"short", 0x40, zqic.Version1, zqic.ErrPacketHeader},
		{"retry_v1", 0xf0, zqic.Version1, zqic.ErrPacketHeader},
		{"retry_v2", 0xc0, zqic.Version2, zqic.ErrPacketHeader},
		{"version_negotiation", 0xc0, 0, zqic.ErrPacketVersion},
		{"unknown_version", 0xc0, 0x1a2a3a4a, zqic.ErrPacketVersion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := binary.BigEndian.AppendUint32([]byte{tc.first}, tc.version)
			wire = append(wire, 0, 0) // empty CIDs
			wire = append(wire, make([]byte, 32)...)
			if _, _, err := zqic.ParseLongHeader(wire); err != tc.want {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
	if _, _, err := zqic.ParseShortHeader([]byte{0xc0}, 0); err != zqic.ErrPacketHeader {
		t.Fatalf("long header accepted as short: %v", err)
	}
}

func TestPacketHeaderProtectedLayouts(t *testing.T) {
	for _, version := range []uint32{zqic.Version1, zqic.Version2} {
		for _, typ := range []zqic.PacketType{zqic.PacketInitial, zqic.PacketZeroRTT, zqic.PacketHandshake} {
			wire := binary.BigEndian.AppendUint32([]byte{0xc0 | zqic.UnmapPacketType(typ, version)<<4}, version)
			wire = append(wire, 0, 0)
			if typ == zqic.PacketInitial {
				wire = append(wire, 0)
			}
			wire = append(wire, 32)
			h, off, err := zqic.ParseLongHeader(wire)
			if err != nil || h.Type != typ || h.Version != version || off != len(wire) || h.PayloadLen != 32 {
				t.Fatalf("version=%x type=%d header=%+v off=%d err=%v", version, typ, h, off, err)
			}
		}
	}
}

func TestPacketHeaderIngressAllocations(t *testing.T) {
	long := []byte{0xc0, 0, 0, 0, 1, 0, 0, 0, 32}
	short := []byte{0x40, 1, 2, 3, 4}
	if n := testing.AllocsPerRun(100, func() {
		if _, _, err := zqic.ParseLongHeader(long); err != nil {
			panic(err)
		}
		if _, _, err := zqic.ParseShortHeader(short, 4); err != nil {
			panic(err)
		}
	}); n != 0 {
		t.Fatalf("header parsing allocates: %v", n)
	}
}
