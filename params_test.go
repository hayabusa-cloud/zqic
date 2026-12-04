// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"

	"code.hybscloud.com/zqic"
)

func TestTransportParamsRoundTrip(t *testing.T) {
	tp := zqic.TransportParams{
		MaxIdleTimeout:          30000,
		MaxUDPPayloadSize:       1472,
		InitialMaxData:          65536,
		InitialMaxStreamDataBL:  32768,
		InitialMaxStreamDataBR:  32768,
		InitialMaxStreamDataUni: 32768,
		InitialMaxStreamsBidi:   100,
		InitialMaxStreamsUni:    100,
		AckDelayExponent:        3,
		MaxAckDelay:             25,
		ActiveCIDLimit:          4,
		DisableActiveMigration:  true,
		InitialSourceCID:        []byte{0x01, 0x02, 0x03, 0x04},
	}

	buf := make([]byte, 512)
	n := zqic.MarshalTransportParams(&tp, buf)
	if n == 0 {
		t.Fatal("marshal returned 0")
	}

	got, err := zqic.ParseTransportParams(buf[:n])
	if err != nil {
		t.Fatal(err)
	}

	if got.MaxIdleTimeout != tp.MaxIdleTimeout {
		t.Fatalf("MaxIdleTimeout=%d want %d", got.MaxIdleTimeout, tp.MaxIdleTimeout)
	}
	if got.InitialMaxData != tp.InitialMaxData {
		t.Fatalf("InitialMaxData=%d want %d", got.InitialMaxData, tp.InitialMaxData)
	}
	if got.InitialMaxStreamsBidi != tp.InitialMaxStreamsBidi {
		t.Fatalf("InitialMaxStreamsBidi=%d", got.InitialMaxStreamsBidi)
	}
	if got.InitialMaxStreamsUni != tp.InitialMaxStreamsUni {
		t.Fatalf("InitialMaxStreamsUni=%d", got.InitialMaxStreamsUni)
	}
	if got.AckDelayExponent != tp.AckDelayExponent {
		t.Fatalf("AckDelayExponent=%d", got.AckDelayExponent)
	}
	if got.MaxAckDelay != tp.MaxAckDelay {
		t.Fatalf("MaxAckDelay=%d", got.MaxAckDelay)
	}
	if got.ActiveCIDLimit != tp.ActiveCIDLimit {
		t.Fatalf("ActiveCIDLimit=%d", got.ActiveCIDLimit)
	}
	if !got.DisableActiveMigration {
		t.Fatal("DisableActiveMigration should be true")
	}
	if string(got.InitialSourceCID) != string(tp.InitialSourceCID) {
		t.Fatalf("InitialSourceCID mismatch")
	}
}

func TestTransportParamsDefaults(t *testing.T) {
	tp := zqic.DefaultTransportParams()
	if tp.AckDelayExponent != 3 {
		t.Fatalf("AckDelayExponent=%d want 3", tp.AckDelayExponent)
	}
	if tp.MaxAckDelay != 25 {
		t.Fatalf("MaxAckDelay=%d want 25", tp.MaxAckDelay)
	}
	if tp.ActiveCIDLimit != 2 {
		t.Fatalf("ActiveCIDLimit=%d want 2", tp.ActiveCIDLimit)
	}
	if tp.MaxUDPPayloadSize != 65527 {
		t.Fatalf("MaxUDPPayloadSize=%d", tp.MaxUDPPayloadSize)
	}
}

func TestTransportParamsWithCIDs(t *testing.T) {
	tp := zqic.TransportParams{
		MaxIdleTimeout:         5000,
		MaxUDPPayloadSize:      1472,
		InitialMaxData:         1024,
		AckDelayExponent:       3,
		MaxAckDelay:            25,
		ActiveCIDLimit:         2,
		OrigDestCID:            []byte{0xde, 0xad},
		RetrySourceCID:         []byte{0xbe, 0xef},
		HasStatelessResetToken: true,
	}
	copy(tp.StatelessResetToken[:], []byte("0123456789abcdef"))

	buf := make([]byte, 512)
	n := zqic.MarshalTransportParams(&tp, buf)

	got, err := zqic.ParseTransportParams(buf[:n])
	if err != nil {
		t.Fatal(err)
	}
	if string(got.OrigDestCID) != string(tp.OrigDestCID) {
		t.Fatal("OrigDestCID mismatch")
	}
	if string(got.RetrySourceCID) != string(tp.RetrySourceCID) {
		t.Fatal("RetrySourceCID mismatch")
	}
	if !got.HasStatelessResetToken {
		t.Fatal("should have reset token")
	}
	if got.StatelessResetToken != tp.StatelessResetToken {
		t.Fatal("reset token mismatch")
	}
}

func TestTransportParamsTruncated(t *testing.T) {
	// Truncated ID
	_, err := zqic.ParseTransportParams([]byte{0xc0})
	if err == nil {
		t.Fatal("expected error on truncated ID")
	}

	// Valid ID, truncated length
	_, err = zqic.ParseTransportParams([]byte{0x01, 0xc0})
	if err == nil {
		t.Fatal("expected error on truncated length")
	}

	// Valid ID+length, truncated value
	_, err = zqic.ParseTransportParams([]byte{0x01, 0x08, 0x00})
	if err == nil {
		t.Fatal("expected error on truncated value")
	}
}

func TestTransportParamsUnknownIgnored(t *testing.T) {
	buf := make([]byte, 64)
	off := 0
	// Unknown param ID 0xff with 2-byte value
	buf[off] = 0x40
	buf[off+1] = 0xff
	off += 2
	buf[off] = 0x02 // length=2
	off++
	buf[off] = 0xaa
	buf[off+1] = 0xbb
	off += 2

	_, err := zqic.ParseTransportParams(buf[:off])
	if err != nil {
		t.Fatalf("unknown params should be ignored: %v", err)
	}
}

func TestTransportParamsEmpty(t *testing.T) {
	tp, err := zqic.ParseTransportParams(nil)
	if err != nil {
		t.Fatal(err)
	}
	if tp.AckDelayExponent != 3 {
		t.Fatalf("expected default AckDelayExponent")
	}
}

func TestTransportParamsValidation(t *testing.T) {
	// MaxUDPPayloadSize < 1200
	tp := zqic.DefaultTransportParams()
	tp.MaxUDPPayloadSize = 1199
	buf := make([]byte, 512)
	n := zqic.MarshalTransportParams(&tp, buf)
	_, err := zqic.ParseTransportParams(buf[:n])
	if err == nil {
		t.Fatal("expected error for MaxUDPPayloadSize < 1200")
	}

	// AckDelayExponent > 20
	tp = zqic.DefaultTransportParams()
	tp.AckDelayExponent = 21
	n = zqic.MarshalTransportParams(&tp, buf)
	_, err = zqic.ParseTransportParams(buf[:n])
	if err == nil {
		t.Fatal("expected error for AckDelayExponent > 20")
	}

	// MaxAckDelay >= 2^14
	tp = zqic.DefaultTransportParams()
	tp.MaxAckDelay = 1 << 14
	n = zqic.MarshalTransportParams(&tp, buf)
	_, err = zqic.ParseTransportParams(buf[:n])
	if err == nil {
		t.Fatal("expected error for MaxAckDelay >= 2^14")
	}

	// ActiveCIDLimit < 2
	tp = zqic.DefaultTransportParams()
	tp.ActiveCIDLimit = 1
	n = zqic.MarshalTransportParams(&tp, buf)
	_, err = zqic.ParseTransportParams(buf[:n])
	if err == nil {
		t.Fatal("expected error for ActiveCIDLimit < 2")
	}
}

func TestTransportParamsMarshalSize(t *testing.T) {
	tp := zqic.DefaultTransportParams()
	tp.InitialSourceCID = []byte{1, 2, 3, 4}
	tp.DisableActiveMigration = true

	sz := zqic.MarshalTransportParamsSize(&tp)
	buf := make([]byte, sz)
	n := zqic.MarshalTransportParams(&tp, buf)
	if n != sz {
		t.Fatalf("size=%d marshal=%d", sz, n)
	}

	got, err := zqic.ParseTransportParams(buf[:n])
	if err != nil {
		t.Fatal(err)
	}
	if got.MaxUDPPayloadSize != tp.MaxUDPPayloadSize {
		t.Fatal("roundtrip mismatch")
	}
}

func TestTransportParamsMarshalInvalidVarint(t *testing.T) {
	tp := zqic.DefaultTransportParams()
	tp.InitialMaxData = zqic.MaxVarint + 1
	if size := zqic.MarshalTransportParamsSize(&tp); size != -1 {
		t.Fatalf("size=%d want -1", size)
	}
	if n := zqic.MarshalTransportParams(&tp, make([]byte, 512)); n != 0 {
		t.Fatalf("marshal=%d want 0", n)
	}
}

func BenchmarkMarshalTransportParams(b *testing.B) {
	tp := zqic.TransportParams{
		MaxIdleTimeout:        30000,
		MaxUDPPayloadSize:     1472,
		InitialMaxData:        65536,
		InitialMaxStreamsBidi: 100,
		InitialMaxStreamsUni:  100,
		AckDelayExponent:      3,
		MaxAckDelay:           25,
		ActiveCIDLimit:        4,
	}
	buf := make([]byte, 512)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		zqic.MarshalTransportParams(&tp, buf)
	}
}

func BenchmarkParseTransportParams(b *testing.B) {
	tp := zqic.TransportParams{
		MaxIdleTimeout:        30000,
		MaxUDPPayloadSize:     1472,
		InitialMaxData:        65536,
		InitialMaxStreamsBidi: 100,
		InitialMaxStreamsUni:  100,
		AckDelayExponent:      3,
		MaxAckDelay:           25,
		ActiveCIDLimit:        4,
	}
	buf := make([]byte, 512)
	n := zqic.MarshalTransportParams(&tp, buf)
	data := buf[:n]
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		zqic.ParseTransportParams(data)
	}
}
