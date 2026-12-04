// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"

	"code.hybscloud.com/zqic"
)

func transportField(id zqic.TransportParamID, val []byte) []byte {
	b := zqic.AppendVarint(nil, uint64(id))
	b = zqic.AppendVarint(b, uint64(len(val)))
	return append(b, val...)
}

func TestTransportParameterIngressRejectsMalformedValues(t *testing.T) {
	for _, tc := range []struct {
		name  string
		id    zqic.TransportParamID
		value []byte
	}{
		{"empty_integer", zqic.ParamInitialMaxData, nil},
		{"truncated_integer", zqic.ParamInitialMaxData, []byte{0x40}},
		{"trailing_integer", zqic.ParamInitialMaxData, []byte{0, 0}},
		{"short_reset_token", zqic.ParamStatelessResetToken, make([]byte, 15)},
		{"long_reset_token", zqic.ParamStatelessResetToken, make([]byte, 17)},
		{"long_cid", zqic.ParamInitialSourceCID, make([]byte, 21)},
		{"nonempty_flag", zqic.ParamDisableActiveMigration, []byte{0}},
		{"short_preferred_address", zqic.ParamPreferredAddress, make([]byte, 24)},
		{"empty_preferred_cid", zqic.ParamPreferredAddress, make([]byte, 41)},
		{"short_version", zqic.ParamVersionInformation, []byte{0, 0, 1}},
		{"partial_version", zqic.ParamVersionInformation, []byte{0, 0, 0, 1, 0, 0, 0, 1, 0}},
		{"zero_chosen_version", zqic.ParamVersionInformation, []byte{0, 0, 0, 0, 0, 0, 0, 1}},
		{"zero_other_version", zqic.ParamVersionInformation, []byte{0, 0, 0, 1, 0, 0, 0, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := zqic.ParseTransportParams(transportField(tc.id, tc.value)); err != zqic.ErrTransportParam {
				t.Fatalf("got %v, want parameter error", err)
			}
		})
	}
}

func TestTransportParameterIngressDuplicate(t *testing.T) {
	for _, id := range []zqic.TransportParamID{zqic.ParamInitialMaxData, zqic.ParamMinAckDelay} {
		field := transportField(id, []byte{0})
		if _, err := zqic.ParseTransportParams(append(field, field...)); err != zqic.ErrTransportParam {
			t.Fatalf("duplicate %x accepted: %v", id, err)
		}
	}
}

func TestTransportParameterEmptyCIDPresence(t *testing.T) {
	params, err := zqic.ParseTransportParams([]byte{0, 0, 15, 0, 16, 0})
	if err != nil {
		t.Fatal(err)
	}
	if params.OrigDestCID == nil || params.InitialSourceCID == nil || params.RetrySourceCID == nil {
		t.Fatal("empty-present CIDs collapsed into absence")
	}
	b := make([]byte, zqic.MarshalTransportParamsSize(&params))
	n := zqic.MarshalTransportParams(&params, b)
	reparsed, err := zqic.ParseTransportParams(b[:n])
	if err != nil || reparsed.OrigDestCID == nil || reparsed.InitialSourceCID == nil || reparsed.RetrySourceCID == nil {
		t.Fatalf("empty CID presence lost during marshal: %v", err)
	}
}

func TestPacketIngressLengthBounds(t *testing.T) {
	for _, length := range []uint64{1 << 31, 1 << 32, zqic.MaxVarint} {
		p := zqic.AppendVarint([]byte{0xc0, 0, 0, 0, 1, 0, 0}, length)
		p = append(p, 0)
		if _, _, err := zqic.ParseLongHeader(p); err != zqic.ErrPacketTruncated {
			t.Fatalf("token length %d: %v", length, err)
		}
		p = zqic.AppendVarint([]byte{0}, length)
		if _, err := zqic.ParseTransportParams(p); err != zqic.ErrFrameTruncated {
			t.Fatalf("parameter length %d: %v", length, err)
		}
	}
	for _, n := range []int{-1, 21, int(^uint(0) >> 1)} {
		if _, _, err := zqic.ParseShortHeader([]byte{0x40}, n); err != zqic.ErrCIDLength {
			t.Fatalf("CID length %d: %v", n, err)
		}
	}
	if pn := zqic.DecodePacketNumber(zqic.MaxVarint, 0, 8); pn != 1<<62 { // Caller rejects the exhausted space.
		t.Fatalf("unexpected exhausted decode %d", pn)
	}
	if pn := zqic.DecodePacketNumber(zqic.MaxVarint-100, 0, 8); pn >= 1<<62 {
		t.Fatalf("out-of-range candidate: %d", pn)
	}
}
