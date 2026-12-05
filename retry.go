// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"io"
)

// RetryIntegrity writes and checks QUIC Retry packets for one version.
// The owner serializes calls and keeps scratch disjoint from input and output.
type RetryIntegrity struct {
	version uint32
	nonce   [12]byte
	aead    cipher.AEAD
	scratch []byte
}

// NewRetryIntegrity prepares the public Retry key for QUIC v1 or v2. The
// caller supplies scratch for the length-prefixed original destination CID
// followed by the Retry packet through the end of its token (RFC 9001 §5.8).
func NewRetryIntegrity(version uint32, scratch []byte) (*RetryIntegrity, error) {
	v, ok := VersionConfigFor(version)
	if !ok {
		return nil, ErrPacketVersion
	}
	block, err := aes.NewCipher(v.RetryKey[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &RetryIntegrity{version, v.RetryNonce, aead, scratch}, nil
}

// Write returns one complete Retry packet in dst. originalDCID and clientSCID
// come from the client's first Initial. retrySCID is the server's chosen ID.
// A short destination or scratch returns io.ErrShortBuffer before writing dst.
func (r *RetryIntegrity) Write(dst []byte, originalDCID, clientSCID, retrySCID ConnID, token []byte) ([]byte, error) {
	if len(token) == 0 || originalDCID == retrySCID {
		return nil, ErrPacketHeader
	}
	prefix := 1 + originalDCID.Len()
	header := 7 + clientSCID.Len() + retrySCID.Len()
	if len(token) > len(dst)-header-r.aead.Overhead() || len(token) > len(r.scratch)-prefix-header {
		return nil, io.ErrShortBuffer
	}
	end := header + len(token)
	aad := r.scratch[:prefix+end]
	aad[0] = originalDCID.len
	copy(aad[1:prefix], originalDCID.b[:originalDCID.len])
	wire := aad[prefix:]
	wire[0] = 0xcf | UnmapPacketType(PacketRetry, r.version)<<4
	binary.BigEndian.PutUint32(wire[1:5], r.version)
	wire[5] = clientSCID.len
	pos := 6 + copy(wire[6:], clientSCID.b[:clientSCID.len])
	wire[pos] = retrySCID.len
	copy(wire[pos+1:header], retrySCID.b[:retrySCID.len])
	copy(wire[header:], token)
	copy(dst, wire)
	return r.aead.Seal(dst[:end], r.nonce[:], nil, aad), nil
}

// Verify checks one complete Retry packet against this version and the two
// CIDs from the client's first Initial. On success the CIDs and nonempty token
// borrow packet. A short scratch returns io.ErrShortBuffer. The public tag
// binds the original destination CID. Peer authentication and whether this
// opening may still accept a Retry are separate connection decisions.
func (r *RetryIntegrity) Verify(packet []byte, originalDCID, clientSCID ConnID) (PacketHeader, error) {
	if len(packet) < 7+r.aead.Overhead() {
		return PacketHeader{}, ErrPacketTruncated
	}
	if binary.BigEndian.Uint32(packet[1:5]) != r.version {
		return PacketHeader{}, ErrPacketVersion
	}
	if packet[0]&0xc0 != 0xc0 || MapPacketType(packet[0]>>4, r.version) != PacketRetry {
		return PacketHeader{}, ErrPacketHeader
	}
	tagOffset := len(packet) - r.aead.Overhead()
	body := packet[:tagOffset:tagOffset]
	h := PacketHeader{Form: HeaderLong, Type: PacketRetry, Version: r.version}
	pos, err := h.readConnectionIDs(body, 20)
	if err != nil {
		return PacketHeader{}, err
	}
	if pos == len(body) || !bytes.Equal(h.DCID, clientSCID.b[:clientSCID.len]) || bytes.Equal(h.SCID, originalDCID.b[:originalDCID.len]) {
		return PacketHeader{}, ErrPacketHeader
	}
	prefix := 1 + originalDCID.Len()
	if len(body) > len(r.scratch)-prefix {
		return PacketHeader{}, io.ErrShortBuffer
	}
	aad := r.scratch[:prefix+len(body)]
	aad[0] = originalDCID.len
	copy(aad[1:prefix], originalDCID.b[:originalDCID.len])
	copy(aad[prefix:], body)
	if _, err := r.aead.Open(nil, r.nonce[:], packet[len(body):], aad); err != nil {
		return PacketHeader{}, ErrPacketProtection
	}
	h.Token = body[pos:]
	h.TokenLength = uint64(len(h.Token))
	return h, nil
}
