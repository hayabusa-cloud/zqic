// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"strings"
	"testing"

	"code.hybscloud.com/zqic"
)

func TestQpackStaticBase(t *testing.T) {
	// Required Insert Count is zero. A set sign makes Base negative.
	for _, tc := range []struct {
		section []byte
		fields  int
		want    error
	}{
		{[]byte{0, 0x7f, 1, 0xd9}, 1, nil},
		{[]byte{0, 0x80, 0xd9}, 0, zqic.ErrFrameType},
		{[]byte{0, 0xff, 1, 0xd9}, 0, zqic.ErrFrameType},
		{[]byte{0, 0xff}, 0, zqic.ErrFrameTruncated},
	} {
		emitted := 0
		_, err := zqic.NewQpackDecoder(0).DecodeFieldSection(tc.section, func(zqic.QpackEntry) { emitted++ })
		if err != tc.want || emitted != tc.fields {
			t.Errorf("%x: emitted %d, err=%v, want %d, %v", tc.section, emitted, err, tc.fields, tc.want)
		}
	}

	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	headers := zqic.H3Frame{Type: zqic.H3FrameHeaders, Payload: []byte{0, 0x80, 0xd9}}
	if code := h.ProcessRequestFrame(headers); code != zqic.QpackDecompressionFailed {
		t.Errorf("negative Base: %#x", code)
	}
	if code := h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameData}); code != zqic.H3FrameUnexpected {
		t.Errorf("DATA after invalid HEADERS: %#x", code)
	}
}

func TestQpackCodecIndexed(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	dec := zqic.NewQpackDecoder(0)

	fields := []zqic.QpackEntry{
		{Name: ":method", Value: "GET"},
		{Name: ":scheme", Value: "https"},
		{Name: ":status", Value: "200"},
	}

	buf := make([]byte, 256)
	n := enc.EncodeFieldSection(buf, fields)
	if n == 0 {
		t.Fatal("encode failed")
	}

	var got []zqic.QpackEntry
	_, err := dec.DecodeFieldSection(buf[:n], func(e zqic.QpackEntry) {
		got = append(got, e)
	})
	if err != nil {
		t.Fatal(err)
	}

	if len(got) != 3 {
		t.Fatalf("decoded %d fields want 3", len(got))
	}
	for i, f := range fields {
		if got[i].Name != f.Name || got[i].Value != f.Value {
			t.Fatalf("field %d: got %q=%q want %q=%q", i, got[i].Name, got[i].Value, f.Name, f.Value)
		}
	}
}

func TestQpackCodecLiteralNameRef(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	dec := zqic.NewQpackDecoder(0)

	fields := []zqic.QpackEntry{
		{Name: ":path", Value: "/api/v1/users"},
		{Name: "content-type", Value: "application/grpc"},
	}

	buf := make([]byte, 256)
	n := enc.EncodeFieldSection(buf, fields)
	if n == 0 {
		t.Fatal("encode failed")
	}

	var got []zqic.QpackEntry
	_, err := dec.DecodeFieldSection(buf[:n], func(e zqic.QpackEntry) {
		got = append(got, e)
	})
	if err != nil {
		t.Fatal(err)
	}

	if len(got) != 2 {
		t.Fatalf("decoded %d fields want 2", len(got))
	}
	if got[0].Name != ":path" || got[0].Value != "/api/v1/users" {
		t.Fatalf("field 0: got %q=%q", got[0].Name, got[0].Value)
	}
	if got[1].Name != "content-type" || got[1].Value != "application/grpc" {
		t.Fatalf("field 1: got %q=%q", got[1].Name, got[1].Value)
	}
}

func TestQpackCodecLiteralNameRefPrefilledBuffer(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	dec := zqic.NewQpackDecoder(0)
	fields := []zqic.QpackEntry{
		{Name: ":path", Value: "/api/v1/users"},
		{Name: "content-type", Value: "application/grpc"},
	}

	buf := make([]byte, 256)
	for i := range buf {
		buf[i] = 0xff
	}
	n := enc.EncodeFieldSection(buf, fields)
	if n == 0 {
		t.Fatal("encode failed")
	}

	var got []zqic.QpackEntry
	_, err := dec.DecodeFieldSection(buf[:n], func(e zqic.QpackEntry) {
		got = append(got, e)
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(fields) {
		t.Fatalf("decoded %d fields want %d", len(got), len(fields))
	}
	for i, f := range fields {
		if got[i].Name != f.Name || got[i].Value != f.Value {
			t.Fatalf("field %d: got %q=%q want %q=%q", i, got[i].Name, got[i].Value, f.Name, f.Value)
		}
	}
}

func TestQpackCodecLiteralFull(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	dec := zqic.NewQpackDecoder(0)

	fields := []zqic.QpackEntry{
		{Name: "x-custom-header", Value: "custom-value"},
	}

	buf := make([]byte, 256)
	n := enc.EncodeFieldSection(buf, fields)
	if n == 0 {
		t.Fatal("encode failed")
	}

	var got []zqic.QpackEntry
	_, err := dec.DecodeFieldSection(buf[:n], func(e zqic.QpackEntry) {
		got = append(got, e)
	})
	if err != nil {
		t.Fatal(err)
	}

	if len(got) != 1 {
		t.Fatalf("decoded %d fields want 1", len(got))
	}
	if got[0].Name != "x-custom-header" || got[0].Value != "custom-value" {
		t.Fatalf("got %q=%q", got[0].Name, got[0].Value)
	}
}

func TestQpackCodecLiteralFullPrefilledBuffer(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	dec := zqic.NewQpackDecoder(0)
	fields := []zqic.QpackEntry{
		{Name: "x-custom-header", Value: "custom-value"},
	}

	buf := make([]byte, 256)
	for i := range buf {
		buf[i] = 0xff
	}
	n := enc.EncodeFieldSection(buf, fields)
	if n == 0 {
		t.Fatal("encode failed")
	}

	var got []zqic.QpackEntry
	_, err := dec.DecodeFieldSection(buf[:n], func(e zqic.QpackEntry) {
		got = append(got, e)
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(fields) {
		t.Fatalf("decoded %d fields want %d", len(got), len(fields))
	}
	for i, f := range fields {
		if got[i].Name != f.Name || got[i].Value != f.Value {
			t.Fatalf("field %d: got %q=%q want %q=%q", i, got[i].Name, got[i].Value, f.Name, f.Value)
		}
	}
}

func TestQpackCodecMixed(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	dec := zqic.NewQpackDecoder(0)

	fields := []zqic.QpackEntry{
		{Name: ":method", Value: "POST"},                  // indexed static
		{Name: ":path", Value: "/submit"},                 // name ref
		{Name: ":scheme", Value: "https"},                 // indexed static
		{Name: "x-request-id", Value: "abc"},              // literal full
		{Name: "content-type", Value: "application/json"}, // indexed static
	}

	buf := make([]byte, 512)
	n := enc.EncodeFieldSection(buf, fields)
	if n == 0 {
		t.Fatal("encode failed")
	}

	var got []zqic.QpackEntry
	_, err := dec.DecodeFieldSection(buf[:n], func(e zqic.QpackEntry) {
		got = append(got, e)
	})
	if err != nil {
		t.Fatal(err)
	}

	if len(got) != len(fields) {
		t.Fatalf("decoded %d fields want %d", len(got), len(fields))
	}
	for i, f := range fields {
		if got[i].Name != f.Name || got[i].Value != f.Value {
			t.Fatalf("field %d: got %q=%q want %q=%q", i, got[i].Name, got[i].Value, f.Name, f.Value)
		}
	}
}

func TestQpackCodecEmpty(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	dec := zqic.NewQpackDecoder(0)

	buf := make([]byte, 16)
	n := enc.EncodeFieldSection(buf, nil)
	if n != 2 {
		t.Fatalf("empty section should be 2 bytes (prefix), got %d", n)
	}

	var got []zqic.QpackEntry
	_, err := dec.DecodeFieldSection(buf[:n], func(e zqic.QpackEntry) {
		got = append(got, e)
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("decoded %d fields from empty section", len(got))
	}
}

func TestQpackCodecTruncated(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)

	// Too short for prefix
	_, err := dec.DecodeFieldSection([]byte{0x00}, func(zqic.QpackEntry) {})
	if err == nil {
		t.Fatal("expected error for 1-byte input")
	}
}

func TestQpackCodecRequiredInsertCountUnsupported(t *testing.T) {
	dec := zqic.NewQpackDecoder(0)
	_, err := dec.DecodeFieldSection([]byte{0x01, 0x00, 0xc1}, func(zqic.QpackEntry) {})
	if err == nil {
		t.Fatal("expected error for nonzero required insert count")
	}
}

func TestQpackCodecDecodeReuse(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	dec := zqic.NewQpackDecoder(0)

	fields := []zqic.QpackEntry{
		{Name: ":method", Value: "GET"},
		{Name: ":path", Value: "/api/v1"},
		{Name: "x-custom", Value: "val"},
	}

	buf := make([]byte, 256)
	n := enc.EncodeFieldSection(buf, fields)
	data := buf[:n]

	for round := range 3 {
		var got []zqic.QpackEntry
		_, err := dec.DecodeFieldSection(data, func(e zqic.QpackEntry) {
			got = append(got, e)
		})
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		if len(got) != 3 {
			t.Fatalf("round %d: %d fields want 3", round, len(got))
		}
		for i, f := range fields {
			if got[i].Name != f.Name || got[i].Value != f.Value {
				t.Fatalf("round %d field %d: got %q=%q want %q=%q", round, i, got[i].Name, got[i].Value, f.Name, f.Value)
			}
		}
	}
}

func TestQpackCodecSmallBuffer(t *testing.T) {
	enc := zqic.NewQpackEncoder(0)
	fields := []zqic.QpackEntry{
		{Name: ":status", Value: "200"},
		{Name: "x-frame-options", Value: "custom"},
		{Name: strings.Repeat("n", 135), Value: strings.Repeat("v", 255)},
	}
	var wire [512]byte
	n := enc.EncodeFieldSection(wire[:], fields)
	if n == 0 {
		t.Fatal("complete field section refused")
	}
	dst := bytes.Repeat([]byte{0xa5}, n+1)
	before := bytes.Clone(dst)
	for size := range n {
		if enc.EncodeFieldSection(dst[:size], fields) != 0 || !bytes.Equal(dst, before) {
			t.Fatalf("short write at size %d", size)
		}
	}
	if got := enc.EncodeFieldSection(dst[:n], fields); got != n || !bytes.Equal(dst[:n], wire[:n]) || dst[n] != 0xa5 {
		t.Fatal("exact-size retry")
	}
}

func BenchmarkQpackEncodeFieldSection(b *testing.B) {
	enc := zqic.NewQpackEncoder(0)
	fields := []zqic.QpackEntry{
		{Name: ":method", Value: "GET"},
		{Name: ":path", Value: "/"},
		{Name: ":scheme", Value: "https"},
		{Name: ":status", Value: "200"},
		{Name: "content-type", Value: "application/json"},
	}
	buf := make([]byte, 256)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		enc.EncodeFieldSection(buf, fields)
	}
}

func BenchmarkQpackDecodeFieldSection(b *testing.B) {
	enc := zqic.NewQpackEncoder(0)
	fields := []zqic.QpackEntry{
		{Name: ":method", Value: "GET"},
		{Name: ":path", Value: "/"},
		{Name: ":scheme", Value: "https"},
		{Name: ":status", Value: "200"},
		{Name: "content-type", Value: "application/json"},
	}
	buf := make([]byte, 256)
	n := enc.EncodeFieldSection(buf, fields)
	data := buf[:n]
	dec := zqic.NewQpackDecoder(0)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		dec.DecodeFieldSection(data, func(zqic.QpackEntry) {})
	}
}
