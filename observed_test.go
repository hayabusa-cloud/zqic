// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"net/netip"
	"testing"

	"code.hybscloud.com/zqic"
)

func TestParseObservedAddressIPv4(t *testing.T) {
	// Build a payload: sequence=1, IPv4=192.168.1.1, port=443
	buf := make([]byte, 32)
	pos := 0
	buf[pos] = 0x01 // sequence number = 1 (1-byte varint)
	pos++
	buf[pos] = 192
	buf[pos+1] = 168
	buf[pos+2] = 1
	buf[pos+3] = 1
	pos += 4
	buf[pos] = 0x01 // port 443 = 0x01bb
	buf[pos+1] = 0xbb
	pos += 2

	oa, n, err := zqic.ParseObservedAddress(buf[:pos], false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if n != pos {
		t.Fatalf("expected %d bytes consumed, got %d", pos, n)
	}
	if oa.Sequence != 1 {
		t.Fatalf("expected sequence 1, got %d", oa.Sequence)
	}
	expected := netip.MustParseAddrPort("192.168.1.1:443")
	if oa.Addr != expected {
		t.Fatalf("expected %s, got %s", expected, oa.Addr)
	}
}

func TestParseObservedAddressIPv6(t *testing.T) {
	buf := make([]byte, 32)
	pos := 0
	buf[pos] = 0x02 // sequence number = 2
	pos++
	// ::1 in 16 bytes
	for i := 0; i < 15; i++ {
		buf[pos+i] = 0
	}
	buf[pos+15] = 1
	pos += 16
	buf[pos] = 0x00
	buf[pos+1] = 80 // port 80
	pos += 2

	oa, n, err := zqic.ParseObservedAddress(buf[:pos], true)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if n != pos {
		t.Fatalf("expected %d bytes consumed, got %d", pos, n)
	}
	if oa.Sequence != 2 {
		t.Fatalf("expected sequence 2, got %d", oa.Sequence)
	}
	expected := netip.MustParseAddrPort("[::1]:80")
	if oa.Addr != expected {
		t.Fatalf("expected %s, got %s", expected, oa.Addr)
	}
}

func TestParseObservedAddressTruncated(t *testing.T) {
	// Empty buffer
	_, _, err := zqic.ParseObservedAddress(nil, false)
	if err == nil {
		t.Fatal("expected error for empty buffer")
	}

	// Sequence only, missing address
	buf := []byte{0x01}
	_, _, err = zqic.ParseObservedAddress(buf, false)
	if err == nil {
		t.Fatal("expected error for truncated IPv4")
	}

	_, _, err = zqic.ParseObservedAddress(buf, true)
	if err == nil {
		t.Fatal("expected error for truncated IPv6")
	}
}

func TestMarshalObservedAddressIPv4(t *testing.T) {
	oa := zqic.ObservedAddress{
		Sequence: 5,
		Addr:     netip.MustParseAddrPort("10.0.0.1:8080"),
	}

	dst := make([]byte, 64)
	n := zqic.MarshalObservedAddress(dst, oa)
	if n == 0 {
		t.Fatal("marshal returned 0")
	}

	// Verify by parsing back (skip frame type varint)
	ftLen := 0
	for _, mask := range []byte{0xc0, 0x80, 0x40, 0x00} {
		if dst[0]&0xc0 == mask {
			switch mask {
			case 0x00:
				ftLen = 1
			case 0x40:
				ftLen = 2
			case 0x80:
				ftLen = 4
			case 0xc0:
				ftLen = 8
			}
			break
		}
	}
	oa2, _, err := zqic.ParseObservedAddress(dst[ftLen:n], false)
	if err != nil {
		t.Fatalf("round-trip parse failed: %v", err)
	}
	if oa2.Sequence != 5 {
		t.Fatalf("expected sequence 5, got %d", oa2.Sequence)
	}
	if oa2.Addr != oa.Addr {
		t.Fatalf("expected %s, got %s", oa.Addr, oa2.Addr)
	}
}

func TestMarshalObservedAddressIPv6(t *testing.T) {
	oa := zqic.ObservedAddress{
		Sequence: 100,
		Addr:     netip.MustParseAddrPort("[2001:db8::1]:443"),
	}

	dst := make([]byte, 64)
	n := zqic.MarshalObservedAddress(dst, oa)
	if n == 0 {
		t.Fatal("marshal returned 0")
	}
}

func TestMarshalObservedAddressTooSmall(t *testing.T) {
	oa := zqic.ObservedAddress{
		Sequence: 1,
		Addr:     netip.MustParseAddrPort("1.2.3.4:80"),
	}
	dst := make([]byte, 2) // too small
	n := zqic.MarshalObservedAddress(dst, oa)
	if n != 0 {
		t.Fatalf("expected 0 for too-small buffer, got %d", n)
	}
}

func TestAddressObserver(t *testing.T) {
	var obs zqic.AddressObserver

	// Initially no observation
	_, ok := obs.Observed()
	if ok {
		t.Fatal("expected no observation initially")
	}

	// Accept first observation
	oa1 := zqic.ObservedAddress{
		Sequence: 1,
		Addr:     netip.MustParseAddrPort("1.2.3.4:443"),
	}
	if !obs.OnObservedAddress(oa1) {
		t.Fatal("first observation should be accepted")
	}
	addr, ok := obs.Observed()
	if !ok || addr != oa1.Addr {
		t.Fatalf("expected %s, got %s", oa1.Addr, addr)
	}

	// Reject stale (same sequence)
	oa2 := zqic.ObservedAddress{
		Sequence: 1,
		Addr:     netip.MustParseAddrPort("5.6.7.8:80"),
	}
	if obs.OnObservedAddress(oa2) {
		t.Fatal("stale sequence should be rejected")
	}

	// Accept newer sequence
	oa3 := zqic.ObservedAddress{
		Sequence: 2,
		Addr:     netip.MustParseAddrPort("9.10.11.12:8443"),
	}
	if !obs.OnObservedAddress(oa3) {
		t.Fatal("newer sequence should be accepted")
	}
	addr, ok = obs.Observed()
	if !ok || addr != oa3.Addr {
		t.Fatalf("expected %s, got %s", oa3.Addr, addr)
	}

	// Reject older sequence
	oa4 := zqic.ObservedAddress{
		Sequence: 0,
		Addr:     netip.MustParseAddrPort("1.1.1.1:53"),
	}
	if obs.OnObservedAddress(oa4) {
		t.Fatal("older sequence should be rejected")
	}
}

func TestMarshalObservedAddressSequenceTooSmall(t *testing.T) {
	oa := zqic.ObservedAddress{
		Sequence: 1,
		Addr:     netip.MustParseAddrPort("1.2.3.4:80"),
	}
	// Buffer just big enough for frame type but not sequence
	dst := make([]byte, 4)
	n := zqic.MarshalObservedAddress(dst, oa)
	if n != 0 {
		t.Fatalf("expected 0, got %d", n)
	}
}

func TestMarshalObservedAddressIPv4AddressTooSmall(t *testing.T) {
	oa := zqic.ObservedAddress{
		Sequence: 0,
		Addr:     netip.MustParseAddrPort("1.2.3.4:80"),
	}
	// Big enough for type+seq but not address+port
	dst := make([]byte, 6)
	n := zqic.MarshalObservedAddress(dst, oa)
	if n != 0 {
		t.Fatalf("expected 0, got %d", n)
	}
}

func TestMarshalObservedAddressIPv6AddressTooSmall(t *testing.T) {
	oa := zqic.ObservedAddress{
		Sequence: 0,
		Addr:     netip.MustParseAddrPort("[2001:db8::1]:443"),
	}
	// Big enough for type+seq but not IPv6 address+port
	dst := make([]byte, 8)
	n := zqic.MarshalObservedAddress(dst, oa)
	if n != 0 {
		t.Fatalf("expected 0, got %d", n)
	}
}
