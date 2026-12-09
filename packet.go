// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"bytes"
	"encoding/binary"
)

// PacketHeader represents a parsed QUIC packet header.
type PacketHeader struct {
	Form         HeaderForm
	Type         PacketType
	Version      uint32
	DCID         []byte
	SCID         []byte
	TokenLength  uint64
	Token        []byte
	PayloadLen   uint64 // long-header Length, including packet number and AEAD tag
	PacketNumLen int    // 1–4 bytes; meaningful only after header protection is removed
	PacketNumOff int    // offset of packet number field in original buffer
}

// ParseProtectedPacket locates the first protected packet in the remaining
// bytes of one UDP datagram. For v1/v2 Initial, 0-RTT and Handshake packets,
// the wire Length determines the boundary. A short header uses shortDCIDLen
// and consumes the rest of the datagram. Retry returns ErrPacketHeader and
// Version Negotiation or an unsupported version returns ErrPacketVersion.
//
// The packet and header fields borrow the input with capacity limited to their
// ends. The next packet starts at len(packet), even if this packet cannot be
// decrypted. A framing error returns a nil packet. For QUIC v1,
// [PacketKeys.OpenTo] opens a packet at a fixed encryption level, and
// [ApplicationKeys.OpenTo] tracks the key phase of a short packet.
func ParseProtectedPacket(datagram []byte, shortDCIDLen int) (PacketHeader, []byte, error) {
	if len(datagram) == 0 {
		return PacketHeader{}, nil, ErrPacketTruncated
	}
	if !IsLongHeader(datagram[0]) {
		h, _, err := ParseShortHeader(datagram, shortDCIDLen)
		if err != nil {
			return PacketHeader{}, nil, err
		}
		return h, datagram[:len(datagram):len(datagram)], nil
	}
	h, off, err := ParseLongHeader(datagram)
	if err != nil {
		return PacketHeader{}, nil, err
	}
	if h.PayloadLen > uint64(len(datagram)-off) {
		return PacketHeader{}, nil, ErrPacketTruncated
	}
	end := off + int(h.PayloadLen)
	return h, datagram[:end:end], nil
}

type coalescedDatagram struct {
	remaining   []byte
	destination []byte
	shortCIDLen int
}

// The first header selects the destination even if its packet is discarded.
// Advance before yielding so a caller that accepts a packet can resume at its end.
func (d *coalescedDatagram) packets(yield func(PacketHeader, []byte) bool) {
	for len(d.remaining) != 0 {
		h, part, err := ParseProtectedPacket(d.remaining, d.shortCIDLen)
		if err != nil {
			return
		}
		d.remaining = d.remaining[len(part):]
		if d.destination == nil {
			d.destination = h.DCID
		}
		if part[0]&0x40 != 0 && bytes.Equal(h.DCID, d.destination) && !yield(h, part) {
			return
		}
	}
}

// A client's minimum Initial size applies to the whole UDP payload.
func (d *coalescedDatagram) clientInitials(yield func(PacketHeader, []byte) bool) {
	wire := d.remaining
	if len(wire) < MaxDatagramSize || !IsLongHeader(wire[0]) || binary.BigEndian.Uint32(wire[1:5]) != Version1 {
		return
	}
	for h, part := range d.packets {
		if h.Type == PacketInitial && h.Version == Version1 && h.PayloadLen >= 20 && !yield(h, part) {
			return
		}
	}
}

// ParseLongHeader parses a QUIC v1 or v2 Initial, 0-RTT or Handshake header.
// It returns the packet-number offset without requiring the payload to be
// present. Use ParseProtectedPacket to delimit a packet in a UDP datagram.
// PacketNumLen is masked until header protection is removed.
// Retry and wrong header forms return ErrPacketHeader. Version Negotiation
// and unsupported versions return ErrPacketVersion. CID and token slices
// borrow b; this function does not authenticate the header or payload.
func ParseLongHeader(b []byte) (PacketHeader, int, error) {
	if len(b) < 7 {
		return PacketHeader{}, 0, ErrPacketTruncated
	}

	h := PacketHeader{Form: HeaderLong}
	first := b[0]
	if !IsLongHeader(first) {
		return h, 0, ErrPacketHeader
	}

	// Long header type bits — version-dependent mapping.
	wireBits := (first & 0x30) >> 4
	h.PacketNumLen = int(first&0x03) + 1

	h.Version = binary.BigEndian.Uint32(b[1:5])
	if h.Version != Version1 && h.Version != Version2 {
		return h, 0, ErrPacketVersion
	}
	h.Type = MapPacketType(wireBits, h.Version)
	if h.Type == PacketRetry {
		return h, 0, ErrPacketHeader
	}
	pos, err := h.readConnectionIDs(b, 20)
	if err != nil {
		return h, 0, err
	}

	// Token (Initial packets only)
	if h.Type == PacketInitial {
		tokLen, n := ConsumeVarint(b[pos:])
		if n == 0 {
			return h, 0, ErrPacketTruncated
		}
		pos += n
		h.TokenLength = tokLen
		if tokLen > uint64(len(b)-pos) {
			return h, 0, ErrPacketTruncated
		}
		if tokLen > 0 {
			end := pos + int(tokLen)
			h.Token = b[pos:end:end]
			pos = end
		}
	}

	// Payload Length (varint)
	payLen, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return h, 0, ErrPacketTruncated
	}
	h.PayloadLen = payLen
	pos += n

	h.PacketNumOff = pos
	return h, pos, nil
}

// The caller checks the seven-byte minimum and supplies its version's CID limit.
func (h *PacketHeader) readConnectionIDs(b []byte, limit int) (int, error) {
	dcidLen := int(b[5])
	if dcidLen > limit {
		return 0, ErrCIDLength
	}
	pos := 6 + dcidLen
	if pos > len(b) {
		return 0, ErrPacketTruncated
	}
	h.DCID = b[6:pos:pos]
	if pos == len(b) {
		return 0, ErrPacketTruncated
	}
	scidLen := int(b[pos])
	if scidLen > limit {
		return 0, ErrCIDLength
	}
	pos++
	if pos+scidLen > len(b) {
		return 0, ErrPacketTruncated
	}
	end := pos + scidLen
	h.SCID = b[pos:end:end]
	return end, nil
}

// ParseShortHeader parses a QUIC short (1-RTT) header. The caller must
// provide dcidLen because short headers do not self-describe the DCID
// length. It returns the packet-number offset and borrows the DCID from b.
// PacketNumLen is meaningful only after header protection is removed. A long
// header returns ErrPacketHeader; payload presence and authentication are separate.
func ParseShortHeader(b []byte, dcidLen int) (PacketHeader, int, error) {
	if dcidLen < 0 || dcidLen > 20 {
		return PacketHeader{}, 0, ErrCIDLength
	}
	if len(b) < 1+dcidLen {
		return PacketHeader{}, 0, ErrPacketTruncated
	}
	if IsLongHeader(b[0]) {
		return PacketHeader{}, 0, ErrPacketHeader
	}

	off := 1 + dcidLen
	return PacketHeader{
		Form:         HeaderShort,
		Type:         PacketOneRTT,
		DCID:         b[1:off:off],
		PacketNumLen: int(b[0]&0x03) + 1,
		PacketNumOff: off,
	}, off, nil
}

// IsLongHeader returns true if the first byte indicates a long header.
func IsLongHeader(b byte) bool {
	return b&0x80 != 0
}
