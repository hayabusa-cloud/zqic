// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"encoding/binary"
	"net/netip"

	"code.hybscloud.com/iox"
)

// OBSERVED_ADDRESS frame types per draft-ietf-quic-address-discovery-00 §4.1.
const (
	FrameObservedAddressIPv4 FrameType = 0x9f81a6
	FrameObservedAddressIPv6 FrameType = 0x9f81a7

	// Transport parameter ID for address_discovery negotiation.
	ParamAddressDiscovery uint64 = 0x9f81a176
)

// AddressDiscoveryMode controls the endpoint's role in address discovery.
type AddressDiscoveryMode uint8

const (
	AddressDiscoveryProvideOnly   AddressDiscoveryMode = 0
	AddressDiscoveryReceiveOnly   AddressDiscoveryMode = 1
	AddressDiscoveryBidirectional AddressDiscoveryMode = 2
)

// ObservedAddress holds a parsed OBSERVED_ADDRESS frame.
type ObservedAddress struct {
	Sequence uint64
	Addr     netip.AddrPort
}

// ParseObservedAddress decodes an OBSERVED_ADDRESS frame from b.
// The frame type must already be consumed; b starts at the Sequence Number.
// isIPv6 distinguishes 0x9f81a6 (IPv4) from 0x9f81a7 (IPv6).
func ParseObservedAddress(b []byte, isIPv6 bool) (ObservedAddress, int, error) {
	var oa ObservedAddress
	pos := 0

	seq, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return oa, 0, iox.ErrWouldBlock
	}
	oa.Sequence = seq
	pos += n

	if isIPv6 {
		if pos+16+2 > len(b) {
			return oa, 0, iox.ErrWouldBlock
		}
		addr := netip.AddrFrom16([16]byte(b[pos : pos+16]))
		pos += 16
		port := binary.BigEndian.Uint16(b[pos : pos+2])
		pos += 2
		oa.Addr = netip.AddrPortFrom(addr, port)
	} else {
		if pos+4+2 > len(b) {
			return oa, 0, iox.ErrWouldBlock
		}
		addr := netip.AddrFrom4([4]byte(b[pos : pos+4]))
		pos += 4
		port := binary.BigEndian.Uint16(b[pos : pos+2])
		pos += 2
		oa.Addr = netip.AddrPortFrom(addr, port)
	}

	return oa, pos, nil
}

// MarshalObservedAddress encodes an OBSERVED_ADDRESS frame into dst.
// Returns bytes written or 0 if dst is too small.
func MarshalObservedAddress(dst []byte, oa ObservedAddress) int {
	addr := oa.Addr.Addr()
	isIPv6 := addr.Is6() && !addr.Is4In6()

	pos := 0

	// Frame type
	var ft FrameType
	if isIPv6 {
		ft = FrameObservedAddressIPv6
	} else {
		ft = FrameObservedAddressIPv4
	}
	vl := VarintLen(uint64(ft))
	if vl < 0 || pos+vl > len(dst) {
		return 0
	}
	pos += appendVarintAt(dst[pos:], uint64(ft))

	// Sequence number
	vl = VarintLen(oa.Sequence)
	if vl < 0 || pos+vl > len(dst) {
		return 0
	}
	pos += appendVarintAt(dst[pos:], oa.Sequence)

	// Address + port
	if isIPv6 {
		if pos+16+2 > len(dst) {
			return 0
		}
		a16 := addr.As16()
		copy(dst[pos:], a16[:])
		pos += 16
	} else {
		if pos+4+2 > len(dst) {
			return 0
		}
		a4 := addr.As4()
		copy(dst[pos:], a4[:])
		pos += 4
	}
	binary.BigEndian.PutUint16(dst[pos:], oa.Addr.Port())
	pos += 2

	return pos
}

// AddressObserver tracks the highest received OBSERVED_ADDRESS sequence
// per RFC draft-ietf-quic-address-discovery-00 §4.1.
type AddressObserver struct {
	highestSeq uint64
	observed   netip.AddrPort
	valid      bool
}

// OnObservedAddress processes an incoming OBSERVED_ADDRESS frame.
// Returns true if the observation was accepted (newer sequence).
func (o *AddressObserver) OnObservedAddress(oa ObservedAddress) bool {
	if o.valid && oa.Sequence <= o.highestSeq {
		return false
	}
	o.highestSeq = oa.Sequence
	o.observed = oa.Addr
	o.valid = true
	return true
}

// Observed returns the most recently observed address and whether it is valid.
func (o *AddressObserver) Observed() (netip.AddrPort, bool) {
	return o.observed, o.valid
}
