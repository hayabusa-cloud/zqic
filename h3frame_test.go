// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"math"
	"testing"

	"code.hybscloud.com/zqic"
)

func h3EncodeNoPanic(t *testing.T, fn func() int) (n int) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("unexpected panic: %v", r)
		}
	}()
	return fn()
}

func fillH3TestBuffer(buf []byte) {
	for i := range buf {
		buf[i] = 0xa5
	}
}

func TestParseH3FrameData(t *testing.T) {
	payload := []byte("hello")
	buf := make([]byte, 64)
	n := zqic.EncodeH3Frame(buf, zqic.H3FrameData, payload)
	if n == 0 {
		t.Fatal("encode failed")
	}

	f, consumed, err := zqic.ParseH3Frame(buf[:n])
	if err != nil {
		t.Fatal(err)
	}
	if consumed != n {
		t.Fatalf("consumed=%d want %d", consumed, n)
	}
	if f.Type != zqic.H3FrameData {
		t.Fatalf("type=%d want DATA", f.Type)
	}
	if string(f.Payload) != "hello" {
		t.Fatalf("payload=%q", f.Payload)
	}
}

func TestParseH3FrameHeaders(t *testing.T) {
	// Simulated QPACK-encoded header block
	payload := []byte{0x00, 0x00, 0xc0 | 17} // prefix + :method GET
	buf := make([]byte, 64)
	n := zqic.EncodeH3Frame(buf, zqic.H3FrameHeaders, payload)

	f, consumed, err := zqic.ParseH3Frame(buf[:n])
	if err != nil {
		t.Fatal(err)
	}
	if consumed != n {
		t.Fatalf("consumed=%d", consumed)
	}
	if f.Type != zqic.H3FrameHeaders {
		t.Fatalf("type=%d want HEADERS", f.Type)
	}
	if len(f.Payload) != 3 {
		t.Fatalf("payload len=%d", len(f.Payload))
	}
}

func TestParseH3FrameGoaway(t *testing.T) {
	var payload [8]byte
	tmp := zqic.AppendVarint(payload[:0], 100)
	buf := make([]byte, 64)
	n := zqic.EncodeH3Frame(buf, zqic.H3FrameGoaway, tmp)

	f, _, err := zqic.ParseH3Frame(buf[:n])
	if err != nil {
		t.Fatal(err)
	}
	if f.Type != zqic.H3FrameGoaway {
		t.Fatalf("type=%d want GOAWAY", f.Type)
	}
	id, rn := zqic.ConsumeVarint(f.Payload)
	if rn == 0 {
		t.Fatal("varint truncated")
	}
	if id != 100 {
		t.Fatalf("goaway id=%d want 100", id)
	}
}

func TestParseH3FrameTruncated(t *testing.T) {
	_, _, err := zqic.ParseH3Frame(nil)
	if err == nil {
		t.Fatal("expected error")
	}

	// Type present but no length
	_, _, err = zqic.ParseH3Frame([]byte{0x00})
	if err == nil {
		t.Fatal("expected error for missing length")
	}

	// Type + length present but payload truncated
	_, _, err = zqic.ParseH3Frame([]byte{0x00, 0x05, 0x01})
	if err == nil {
		t.Fatal("expected error for truncated payload")
	}
}

func TestParseH3FrameEmpty(t *testing.T) {
	buf := make([]byte, 64)
	n := zqic.EncodeH3Frame(buf, zqic.H3FrameSettings, nil)
	if n == 0 {
		t.Fatal("encode failed")
	}

	f, consumed, err := zqic.ParseH3Frame(buf[:n])
	if err != nil {
		t.Fatal(err)
	}
	if consumed != n {
		t.Fatalf("consumed=%d", consumed)
	}
	if f.Type != zqic.H3FrameSettings {
		t.Fatalf("type=%d", f.Type)
	}
	if len(f.Payload) != 0 {
		t.Fatalf("payload len=%d", len(f.Payload))
	}
}

func TestH3FrameSize(t *testing.T) {
	for _, tc := range []struct {
		ft            zqic.H3FrameType
		payload, size int
	}{
		{0, 0, 2},
		{63, 63, 65},
		{64, 64, 68},
		{16383, 16383, 16387},
		{16384, 16384, 16392},
		{1 << 30, 5, 14},
	} {
		size := zqic.H3FrameSize(tc.ft, tc.payload)
		if size != tc.size {
			t.Fatalf("H3FrameSize(%d, %d) = %d, want %d", tc.ft, tc.payload, size, tc.size)
		}
		dst := bytes.Repeat([]byte{0xa5}, size)
		before := bytes.Clone(dst)
		payload := dst[:tc.payload]
		if n := zqic.EncodeH3Frame(dst[:size-1], tc.ft, payload); n != 0 || !bytes.Equal(dst, before) {
			t.Fatalf("short destination for type %d, payload %d", tc.ft, tc.payload)
		}
		if n := zqic.EncodeH3Frame(dst, tc.ft, payload); n != size {
			t.Fatalf("encoded %d bytes, want %d", n, size)
		}
	}
}

func TestH3FrameSizeLimits(t *testing.T) {
	const ft = zqic.H3FrameType(zqic.MaxVarint)
	const header = 16 // Both fields use eight-byte varints at this limit.
	limit := int(min(uint64(math.MaxInt-header), uint64(zqic.MaxVarint)))
	for _, tc := range []struct {
		ft            zqic.H3FrameType
		payload, want int
	}{
		{ft + 1, 0, -1}, {0, -1, -1},
		{ft, limit, limit + header}, {ft, limit + 1, -1},
	} {
		if got := zqic.H3FrameSize(tc.ft, tc.payload); got != tc.want {
			t.Errorf("H3FrameSize(%d, %d) = %d, want %d", tc.ft, tc.payload, got, tc.want)
		}
	}
}

func TestEncodeH3FrameOverlappingPayload(t *testing.T) {
	payload := bytes.Repeat([]byte("headers!"), 8)
	const frameType = zqic.H3FrameType(64)
	buf := make([]byte, 4+len(payload))
	copy(buf, payload)
	n := zqic.EncodeH3Frame(buf, frameType, buf[:len(payload)])
	frame, consumed, err := zqic.ParseH3Frame(buf)
	if n != len(buf) || consumed != n || err != nil || frame.Type != frameType || !bytes.Equal(frame.Payload, payload) {
		t.Fatalf("encoded %d bytes, decoded type %d, payload %q, consumed %d, err %v", n, frame.Type, frame.Payload, consumed, err)
	}
}

func TestEncodeH3FrameSmallBuf(t *testing.T) {
	n := zqic.EncodeH3Frame(nil, zqic.H3FrameData, []byte("x"))
	if n != 0 {
		t.Fatal("expected 0 for nil buf")
	}
	n = zqic.EncodeH3Frame(make([]byte, 2), zqic.H3FrameData, []byte("hello world"))
	if n != 0 {
		t.Fatal("expected 0 for small buf")
	}
}

func TestEncodeH3FrameInvalidType(t *testing.T) {
	buf := make([]byte, 16)
	fillH3TestBuffer(buf)
	n := h3EncodeNoPanic(t, func() int {
		return zqic.EncodeH3Frame(buf, zqic.H3FrameType(zqic.MaxVarint+1), nil)
	})
	if n != 0 {
		t.Fatalf("encoded invalid frame type: %d, want 0", n)
	}
	if buf[0] != 0xa5 {
		t.Fatalf("buffer mutated on invalid frame type: %#x", buf[0])
	}
}

func TestH3SettingsRoundTrip(t *testing.T) {
	s := zqic.H3Settings{
		QpackMaxTableCapacity: 4096,
		MaxFieldSectionSize:   65536,
		QpackBlockedStreams:   100,
		EnableWebTransport:    true,
		H3Datagram:            true,
	}

	buf := make([]byte, 256)
	n := zqic.MarshalH3Settings(buf, s)
	if n == 0 {
		t.Fatal("marshal failed")
	}

	got, err := zqic.ParseH3Settings(buf[:n])
	if err != nil {
		t.Fatal(err)
	}
	if got.QpackMaxTableCapacity != 4096 {
		t.Fatalf("qpack cap=%d", got.QpackMaxTableCapacity)
	}
	if got.MaxFieldSectionSize != 65536 {
		t.Fatalf("max field=%d", got.MaxFieldSectionSize)
	}
	if got.QpackBlockedStreams != 100 {
		t.Fatalf("blocked=%d", got.QpackBlockedStreams)
	}
	if !got.EnableWebTransport {
		t.Fatal("webtransport not enabled")
	}
	if !got.H3Datagram {
		t.Fatal("datagram not enabled")
	}
}

func TestH3SettingsDefaults(t *testing.T) {
	s := zqic.DefaultH3Settings()
	buf := make([]byte, 256)
	n := zqic.MarshalH3Settings(buf, s)

	// Only MaxFieldSectionSize is non-zero
	got, err := zqic.ParseH3Settings(buf[:n])
	if err != nil {
		t.Fatal(err)
	}
	if got.QpackMaxTableCapacity != 0 {
		t.Fatalf("default qpack cap=%d", got.QpackMaxTableCapacity)
	}
	if got.MaxFieldSectionSize != 16384 {
		t.Fatalf("default max field=%d", got.MaxFieldSectionSize)
	}
}

func TestH3SettingsUnknownIgnored(t *testing.T) {
	// Encode an unknown setting (0xFF) followed by a known one
	buf := make([]byte, 64)
	off := 0
	tmp := zqic.AppendVarint(buf[:0:64], 0xFF) // unknown id
	off = len(tmp)
	tmp = zqic.AppendVarint(buf[:off:64], 42) // unknown value
	off = len(tmp)
	tmp = zqic.AppendVarint(buf[:off:64], uint64(zqic.H3SettingMaxFieldSectionSize))
	off = len(tmp)
	tmp = zqic.AppendVarint(buf[:off:64], 8192)
	off = len(tmp)

	got, err := zqic.ParseH3Settings(buf[:off])
	if err != nil {
		t.Fatal(err)
	}
	if got.MaxFieldSectionSize != 8192 {
		t.Fatalf("after unknown: max field=%d", got.MaxFieldSectionSize)
	}
}

func TestH3SettingsTruncated(t *testing.T) {
	// ID present but value truncated
	buf := make([]byte, 1)
	buf[0] = 0x01 // QPACK_MAX_TABLE_CAPACITY
	_, err := zqic.ParseH3Settings(buf[:1])
	if err == nil {
		t.Fatal("expected error for truncated settings")
	}
}

func TestH3ReservedFrameTypes(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.H3Settings{})
	if got := h.ProcessControlFrame(zqic.H3Frame{Type: 0x21}); got != zqic.H3MissingSettings {
		t.Fatal("first control frame", got)
	}
	if got := h.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FrameSettings}); got != 0 {
		t.Fatal("SETTINGS", got)
	}
	for _, tc := range []struct {
		typ  zqic.H3FrameType
		want zqic.H3Error
	}{{0x02, zqic.H3FrameUnexpected}, {0x06, zqic.H3FrameUnexpected},
		{0x08, zqic.H3FrameUnexpected}, {0x09, zqic.H3FrameUnexpected}, {0x21, 0}} {
		f := zqic.H3Frame{Type: tc.typ}
		if control, request := h.ProcessControlFrame(f), h.ProcessRequestStreamFrame(0, f); control != tc.want || request != tc.want {
			t.Fatalf("type %#x: control %#x, request %#x, want %#x", tc.typ, control, request, tc.want)
		}
	}
}

func TestH3DatagramSettingDomain(t *testing.T) {
	for _, value := range []uint64{0, 1, 2, zqic.MaxVarint} {
		h := zqic.NewH3ConnState(zqic.H3Settings{})
		payload := zqic.AppendVarint(nil, uint64(zqic.H3SettingH3Datagram))
		payload = zqic.AppendVarint(payload, value)
		got := h.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FrameSettings, Payload: payload})
		if value > 1 {
			if got != zqic.H3SettingsError || h.RemoteSettings != (zqic.H3Settings{}) {
				t.Fatalf("value %d: result %#x, settings %+v", value, got, h.RemoteSettings)
			}
			if retry := h.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FrameSettings}); retry != 0 {
				t.Fatal("invalid settings marked as received", retry)
			}
		} else if got != 0 || h.RemoteSettings.H3Datagram != (value == 1) {
			t.Fatalf("value %d: result %#x, settings %+v", value, got, h.RemoteSettings)
		}
	}
}

func TestMarshalH3SettingsSmallBuffer(t *testing.T) {
	s := zqic.H3Settings{
		QpackMaxTableCapacity: 4096,
		MaxFieldSectionSize:   65536,
		QpackBlockedStreams:   100,
		EnableWebTransport:    true,
		H3Datagram:            true,
	}
	if n := zqic.MarshalH3Settings(make([]byte, 1), s); n != 0 {
		t.Fatalf("MarshalH3Settings tiny buffer wrote %d bytes, want 0", n)
	}

	var buf [64]byte
	n := zqic.MarshalH3Settings(buf[:], s)
	if n == 0 {
		t.Fatal("MarshalH3Settings failed with sufficient buffer")
	}
	got, err := zqic.ParseH3Settings(buf[:n])
	if err != nil {
		t.Fatal(err)
	}
	if got.QpackMaxTableCapacity != s.QpackMaxTableCapacity ||
		got.MaxFieldSectionSize != s.MaxFieldSectionSize ||
		got.QpackBlockedStreams != s.QpackBlockedStreams ||
		got.EnableWebTransport != s.EnableWebTransport ||
		got.H3Datagram != s.H3Datagram {
		t.Fatalf("settings roundtrip=%+v want %+v", got, s)
	}
}

func TestMarshalH3SettingsInvalidVarintValue(t *testing.T) {
	cases := []struct {
		name string
		s    zqic.H3Settings
	}{
		{
			name: "qpack max table capacity",
			s:    zqic.H3Settings{QpackMaxTableCapacity: zqic.MaxVarint + 1},
		},
		{
			name: "max field section size",
			s:    zqic.H3Settings{MaxFieldSectionSize: zqic.MaxVarint + 1},
		},
		{
			name: "qpack blocked streams",
			s:    zqic.H3Settings{QpackBlockedStreams: zqic.MaxVarint + 1},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := make([]byte, 32)
			fillH3TestBuffer(buf)
			n := h3EncodeNoPanic(t, func() int {
				return zqic.MarshalH3Settings(buf, tc.s)
			})
			if n != 0 {
				t.Fatalf("encoded invalid settings value: %d, want 0", n)
			}
			if buf[0] != 0xa5 {
				t.Fatalf("buffer mutated on invalid settings value: %#x", buf[0])
			}
		})
	}
}

func TestH3StreamTypes(t *testing.T) {
	if zqic.H3StreamControl != 0x00 {
		t.Fatal("control stream type")
	}
	if zqic.H3StreamPush != 0x01 {
		t.Fatal("push stream type")
	}
	if zqic.H3StreamQpackEnc != 0x02 {
		t.Fatal("qpack enc stream type")
	}
	if zqic.H3StreamQpackDec != 0x03 {
		t.Fatal("qpack dec stream type")
	}
	if zqic.H3StreamWebTransUni != 0x54 {
		t.Fatal("webtransport uni stream type")
	}
}

func TestH3ErrorCodes(t *testing.T) {
	cases := []struct {
		code H3Error
		want uint64
	}{
		{zqic.H3NoError, 0x100},
		{zqic.H3GeneralProtocolError, 0x101},
		{zqic.H3StreamCreationError, 0x103},
		{zqic.H3ClosedCriticalStream, 0x104},
		{zqic.H3FrameUnexpected, 0x105},
		{zqic.H3FrameError, 0x106},
		{zqic.H3SettingsError, 0x109},
		{zqic.H3MissingSettings, 0x10a},
		{zqic.H3MessageError, 0x10e},
		{zqic.H3ConnectError, 0x10f},
		{zqic.QpackDecompressionFailed, 0x200},
		{zqic.H3DatagramError, 0x33},
	}
	for _, tc := range cases {
		if uint64(tc.code) != tc.want {
			t.Errorf("H3Error %v = %#x want %#x", tc.code, uint64(tc.code), tc.want)
		}
	}
}

type H3Error = zqic.H3Error

func TestMultipathFrameTypes(t *testing.T) {
	if zqic.FramePathACK != 0x3e {
		t.Fatal("PATH_ACK type")
	}
	if zqic.FramePathACKECN != 0x3f {
		t.Fatal("PATH_ACK_ECN type")
	}
	if zqic.FramePathAbandon != 0x3e75 {
		t.Fatal("PATH_ABANDON type")
	}
	if zqic.FrameMaxPathID != 0x3e7a {
		t.Fatal("MAX_PATH_ID type")
	}
	if zqic.FramePathsBlocked != 0x3e7b {
		t.Fatal("PATHS_BLOCKED type")
	}
}

func BenchmarkParseH3Frame(b *testing.B) {
	payload := make([]byte, 100)
	buf := make([]byte, 128)
	n := zqic.EncodeH3Frame(buf, zqic.H3FrameData, payload)
	data := buf[:n]
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		zqic.ParseH3Frame(data)
	}
}

func BenchmarkEncodeH3Frame(b *testing.B) {
	payload := make([]byte, 100)
	buf := make([]byte, 128)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		zqic.EncodeH3Frame(buf, zqic.H3FrameData, payload)
	}
}

func BenchmarkMarshalH3Settings(b *testing.B) {
	s := zqic.H3Settings{
		QpackMaxTableCapacity: 4096,
		MaxFieldSectionSize:   65536,
		QpackBlockedStreams:   100,
		EnableWebTransport:    true,
		H3Datagram:            true,
	}
	buf := make([]byte, 256)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		zqic.MarshalH3Settings(buf, s)
	}
}

func BenchmarkParseH3Settings(b *testing.B) {
	s := zqic.H3Settings{
		QpackMaxTableCapacity: 4096,
		MaxFieldSectionSize:   65536,
		QpackBlockedStreams:   100,
		EnableWebTransport:    true,
		H3Datagram:            true,
	}
	buf := make([]byte, 256)
	n := zqic.MarshalH3Settings(buf, s)
	data := buf[:n]
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		zqic.ParseH3Settings(data)
	}
}
