// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"bytes"
	"encoding/binary"
	"io"
	"math/rand/v2"
)

// A matching reply can arrive before the physical result of the first Initial.
type versionEvidence uint8

const (
	versionUnsent versionEvidence = iota
	versionAwaitingSend
	versionSent
	versionFinished // the opening already processed a peer packet or retired
)

const reservedVersionMask uint32 = 0x0f0f0f0f
const reservedVersionPattern uint32 = 0x0a0a0a0a

func usableVersion(v uint32) bool {
	return v != 0 && v&reservedVersionMask != reservedVersionPattern
}

// WriteVersionNegotiation prepares a v1 server's reply to an unsupported
// version on an unknown connection. Pass the entire received UDP datagram.
// A nil reply means discard or continue ordinary v1 processing. Send a
// nonempty reply to the source of the datagram. No opening flight is needed.
//
// The reply borrows dst and needs at most 525 bytes. The buffers may overlap.
// A short dst returns io.ErrShortBuffer without changing either buffer.
func WriteVersionNegotiation(dst, datagram []byte) ([]byte, error) {
	if len(datagram) < MaxDatagramSize || !IsLongHeader(datagram[0]) {
		return nil, nil
	}
	version := binary.BigEndian.Uint32(datagram[1:5])
	if version == 0 || version == Version1 {
		return nil, nil
	}
	var h PacketHeader
	// The minimum datagram size covers even two 255-byte invariant IDs.
	end, _ := h.readConnectionIDs(datagram, 255)
	size := end + 8
	if len(dst) < size {
		return nil, io.ErrShortBuffer
	}
	// Save one ID and move the other before overwriting any input bytes.
	var original [255]byte
	copy(original[:], h.DCID)
	pos := 6 + copy(dst[6:], h.SCID)
	dst[pos] = byte(len(h.DCID))
	copy(dst[pos+1:], original[:len(h.DCID)])
	dst[5] = byte(len(h.SCID))
	dst[0] = 0xc0 | byte(rand.Uint32()&0x3f)
	clear(dst[1:5])
	reserved := rand.Uint32()&^reservedVersionMask | reservedVersionPattern
	if reserved == version {
		reserved ^= 0x10
	}
	binary.BigEndian.PutUint32(dst[end:], Version1)
	binary.BigEndian.PutUint32(dst[end+4:], reserved)
	return dst[:size:size], nil
}

// ReceiveVersionNegotiation checks a complete datagram on the client's opening
// path. A reply reflecting its original Initial and offering no v1 ends the
// opening with ErrNoCompatibleVersion. No close packet is sent. If the first
// eligible Initial still awaits its host result, Release reports the error on
// a full send. A proven zero leaves the opening usable. Other replies are ignored.
func (f *HandshakeFlight) ReceiveVersionNegotiation(datagram []byte) error {
	if f.err != nil {
		return f.err
	}
	if f.version == versionFinished || f.version == versionAwaitingSend ||
		len(datagram) < 7 || !IsLongHeader(datagram[0]) || binary.BigEndian.Uint32(datagram[1:5]) != 0 {
		return nil
	}
	if f.version == versionUnsent && (f.tx.phase != datagramPublished || f.output.packet[PNSpaceInitial].size == 0 || f.output.peer != f.originalDCID) {
		return nil
	}
	var h PacketHeader
	pos, err := h.readConnectionIDs(datagram, 20)
	if err != nil || !bytes.Equal(h.DCID, f.localCID.Bytes()) || !bytes.Equal(h.SCID, f.originalDCID.Bytes()) ||
		pos == len(datagram) || (len(datagram)-pos)%4 != 0 {
		return nil
	}
	for ; pos < len(datagram); pos += 4 {
		if binary.BigEndian.Uint32(datagram[pos:]) == Version1 {
			return nil
		}
	}
	if f.version == versionSent {
		return f.fail(ErrNoCompatibleVersion)
	}
	f.version = versionAwaitingSend
	return nil
}
