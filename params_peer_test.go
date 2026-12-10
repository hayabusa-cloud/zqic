// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"encoding/hex"
	"testing"

	"code.hybscloud.com/zqic"
)

func peerPreferredParams(t *testing.T, source string, token [16]byte) zqic.TransportParams {
	t.Helper()
	p := appParams()
	p.InitialSourceCID, p.OrigDestCID = []byte(source), []byte("original")
	p.HasStatelessResetToken, p.StatelessResetToken = true, [16]byte{0xab}
	wire := make([]byte, zqic.MarshalTransportParamsSize(&p))
	zqic.MarshalTransportParams(&p, wire)
	// 192.0.2.1:443, no IPv6 address, two-byte CID, and a reset token.
	var preferred [43]byte
	copy(preferred[:6], []byte{192, 0, 2, 1, 1, 187})
	preferred[24] = 2
	copy(preferred[25:27], "pa")
	copy(preferred[27:], token[:])
	wire = append(wire, transportField(zqic.ParamPreferredAddress, preferred[:])...)
	peer, err := zqic.ParseTransportParams(wire)
	if err != nil {
		t.Fatal(err)
	}
	clear(wire) // The TLS event buffer can be reused as soon as parsing returns.
	return peer
}

func TestTransportParametersPreferredAddressSource(t *testing.T) {
	for _, tc := range []struct {
		source string
		token  [16]byte
		want   error
	}{
		{"", [16]byte{}, zqic.ErrTransportParam},
		{"pa", [16]byte{}, zqic.ErrTransportParam},
		{"sv", [16]byte{0xab}, zqic.ErrTransportParam},
		{"sv", [16]byte{}, nil},
	} {
		p := peerPreferredParams(t, tc.source, tc.token)
		if err := p.ValidatePeer(zqic.ServerRole, []byte(tc.source), []byte("original"), nil); err != tc.want {
			t.Errorf("server source ID %q, preferred token %x: got %v, want %v", tc.source, tc.token, err, tc.want)
		}
	}
	p := zqic.DefaultTransportParams()
	if cid, ok := p.PreferredAddressCID(); ok || cid.Len() != 0 {
		t.Fatalf("absent preferred address returned %v, %t", cid, ok)
	}
}

func TestTransportParametersPreferredAddressRoundTrip(t *testing.T) {
	const v4 = "c000020701bb"
	const v6 = "20010db8000000000000000000000011ce11"
	const noV4 = "000000000000"
	const noV6 = "000000000000000000000000000000000000"
	const token = "000102030405060708090a0b0c0d0e0f"
	for _, tc := range []struct{ name, value string }{
		{"absent", ""},
		{"IPv4", v4 + noV6 + "01ad" + token},
		{"IPv6", noV4 + v6 + "080102030405060708" + token},
		{"both", v4 + v6 + "080102030405060708" + token},
		{"longest CID", v4 + v6 + "14000102030405060708090a0b0c0d0e0f10111213" + token},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, err := hex.DecodeString(tc.value)
			if err != nil {
				t.Fatal(err)
			}
			var wire []byte
			if len(want) != 0 {
				wire = transportField(zqic.ParamPreferredAddress, want)
			}
			params, err := zqic.ParseTransportParams(wire)
			if err != nil {
				t.Fatal(err)
			}
			clear(wire)
			params.MaxIdleTimeout = 123
			base := zqic.DefaultTransportParams()
			base.MaxIdleTimeout = params.MaxIdleTimeout
			size := zqic.MarshalTransportParamsSize(&base) + len(wire)
			if got := zqic.MarshalTransportParamsSize(&params); got != size {
				t.Fatalf("encoded size = %d, want %d", got, size)
			}
			fill := bytes.Repeat([]byte{0x5a}, size)
			dst := bytes.Clone(fill)
			if n := zqic.MarshalTransportParams(&params, dst[:size-1]); n != 0 || !bytes.Equal(dst, fill) {
				t.Fatal("short destination was modified")
			}
			if n := zqic.MarshalTransportParams(&params, dst); n != size {
				t.Fatalf("wrote %d bytes, want %d", n, size)
			}
			got, err := zqic.ParseTransportParams(dst)
			if err != nil || got.MaxIdleTimeout != params.MaxIdleTimeout {
				t.Fatal("reparsing encoded parameters", got.MaxIdleTimeout, err)
			}
			var preferred []byte
			for len(dst) != 0 {
				id, i := zqic.ConsumeVarint(dst)
				length, j := zqic.ConsumeVarint(dst[i:])
				dst = dst[i+j:]
				if id == uint64(zqic.ParamPreferredAddress) {
					preferred = dst[:length]
				}
				dst = dst[length:]
			}
			if !bytes.Equal(preferred, want) {
				t.Fatalf("preferred_address = %x, want %x", preferred, want)
			}
		})
	}
}

func TestTransportParametersPeerIdentity(t *testing.T) {
	scid, odcid, retry := []byte("source"), []byte("original"), []byte("retry")
	client := transportField(zqic.ParamInitialSourceCID, scid)
	server := append(transportField(zqic.ParamOrigDestCID, odcid), client...)
	withRetry := append(transportField(zqic.ParamRetrySourceCID, retry), server...)
	for _, tc := range []struct {
		name                    string
		wire                    []byte
		role                    zqic.Role
		source, original, retry []byte
		valid                   bool
	}{
		{"client", client, zqic.ClientRole, scid, nil, nil, true},
		{"server", server, zqic.ServerRole, scid, odcid, nil, true},
		{"server_retry", withRetry, zqic.ServerRole, scid, odcid, retry, true},
		{"missing_source", nil, zqic.ClientRole, nil, nil, nil, false},
		{"empty_source", []byte{15, 0}, zqic.ClientRole, nil, nil, nil, true},
		{"missing_original", client, zqic.ServerRole, scid, odcid, nil, false},
		{"wrong_source", client, zqic.ClientRole, []byte("different"), nil, nil, false},
		{"wrong_original", server, zqic.ServerRole, scid, retry, nil, false},
		{"missing_retry", server, zqic.ServerRole, scid, odcid, retry, false},
		{"unexpected_retry", withRetry, zqic.ServerRole, scid, odcid, nil, false},
		{"wrong_retry", withRetry, zqic.ServerRole, scid, odcid, scid, false},
		{"invalid_role", client, zqic.Role(2), scid, nil, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := zqic.ParseTransportParams(tc.wire)
			if err != nil {
				t.Fatal(err)
			}
			err = p.ValidatePeer(tc.role, tc.source, tc.original, tc.retry)
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%v err=%v", tc.valid, err)
			}
		})
	}
}

func TestTransportParametersClientRejectsServerOnly(t *testing.T) {
	preferred := make([]byte, 42)
	preferred[24] = 1
	for _, field := range [][]byte{
		transportField(zqic.ParamOrigDestCID, nil),
		transportField(zqic.ParamRetrySourceCID, nil),
		transportField(zqic.ParamStatelessResetToken, make([]byte, 16)),
		transportField(zqic.ParamPreferredAddress, preferred),
	} {
		p, err := zqic.ParseTransportParams(append(field, 15, 0))
		if err != nil {
			t.Fatal(err)
		}
		if p.ValidatePeer(zqic.ClientRole, nil, nil, nil) != zqic.ErrTransportParam {
			t.Fatalf("server-only parameter accepted: %x", field)
		}
	}
}

func TestTransportParametersVersionInformationRoles(t *testing.T) {
	for _, versions := range [][]uint32{nil, {zqic.Version2}, {zqic.Version2, zqic.Version1}} {
		for _, role := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
			p := zqic.DefaultTransportParams()
			p.InitialSourceCID = []byte{}
			if role == zqic.ServerRole {
				p.OrigDestCID = []byte{}
			}
			p.ChosenVersion, p.CompatibleVersions = zqic.Version1, versions
			b := make([]byte, zqic.MarshalTransportParamsSize(&p))
			n := zqic.MarshalTransportParams(&p, b)
			parsed, err := zqic.ParseTransportParams(b[:n])
			if err != nil || parsed.ChosenVersion != zqic.Version1 {
				t.Fatalf("parse: %v", err)
			}
			err = parsed.ValidatePeer(role, nil, nil, nil)
			valid := role == zqic.ServerRole || len(versions) == 2
			if (err == nil) != valid {
				t.Fatalf("role=%d versions=%v: %v", role, versions, err)
			}
		}
	}
}

func FuzzPacketIngress(f *testing.F) {
	f.Add([]byte{0xc0, 0, 0, 0, 1, 0, 0, 0, 0})
	f.Add([]byte{0xe0, 0, 0, 0, 1, 0, 0, 1, 0, 0x40, 'd'})
	f.Add([]byte{15, 0, 0, 0})
	f.Add([]byte{1, 8, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 65535 {
			return
		}
		_, _, _ = zqic.ParseLongHeader(data)
		for rest := data; len(rest) > 0; {
			h, packet, err := zqic.ParseProtectedPacket(rest, 1)
			if err != nil {
				if packet != nil {
					t.Fatal("a framing error returned packet bytes")
				}
				break
			}
			if len(packet) == 0 || len(packet) > len(rest) || &packet[0] != &rest[0] || cap(packet) != len(packet) {
				t.Fatal("packet must borrow a nonempty, bounded prefix")
			}
			if h.Form == zqic.HeaderShort && len(packet) != len(rest) ||
				h.Form == zqic.HeaderLong && uint64(len(packet)-h.PacketNumOff) != h.PayloadLen {
				t.Fatal("packet extent disagrees with the wire header")
			}
			rest = rest[len(packet):]
		}
		if p, err := zqic.ParseTransportParams(data); err == nil {
			_ = p.ValidatePeer(zqic.ClientRole, nil, nil, nil)
			_ = p.ValidatePeer(zqic.ServerRole, nil, nil, nil)
		}
	})
}

func FuzzPacketProtection(f *testing.F) {
	key, _, err := zqic.InitialPacketKeys([]byte("12345678"))
	if err != nil {
		f.Fatal(err)
	}
	f.Add([]byte{0x40}, uint8(1), int64(-1))
	f.Add(make([]byte, 64), uint8(3), int64(1))
	f.Fuzz(func(t *testing.T, data []byte, offset uint8, largest int64) {
		if len(data) > 65535 {
			return
		}
		_, _, _ = key.Open(data, int(offset), largest)
	})
}
