// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// FrameType identifies a QUIC frame type per RFC 9000 §19.
type FrameType uint64

// Frame types defined by RFC 9000 §19.
const (
	FramePadding            FrameType = 0x00
	FramePing               FrameType = 0x01
	FrameACK                FrameType = 0x02
	FrameACKECN             FrameType = 0x03
	FrameResetStream        FrameType = 0x04
	FrameStopSending        FrameType = 0x05
	FrameCrypto             FrameType = 0x06
	FrameNewToken           FrameType = 0x07
	FrameStream             FrameType = 0x08 // base: 0x08–0x0f
	FrameMaxData            FrameType = 0x10
	FrameMaxStreamData      FrameType = 0x11
	FrameMaxStreamsBidi     FrameType = 0x12
	FrameMaxStreamsUni      FrameType = 0x13
	FrameDataBlocked        FrameType = 0x14
	FrameStreamDataBlocked  FrameType = 0x15
	FrameStreamsBlockedBidi FrameType = 0x16
	FrameStreamsBlockedUni  FrameType = 0x17
	FrameNewConnectionID    FrameType = 0x18
	FrameRetireConnectionID FrameType = 0x19
	FramePathChallenge      FrameType = 0x1a
	FramePathResponse       FrameType = 0x1b
	FrameConnectionClose    FrameType = 0x1c
	FrameApplicationClose   FrameType = 0x1d
	FrameHandshakeDone      FrameType = 0x1e

	// RFC 9221: QUIC DATAGRAM Extension
	FrameDatagram    FrameType = 0x30
	FrameDatagramLen FrameType = 0x31

	// draft-ietf-quic-ack-frequency-14: ACK Frequency
	FrameACKFrequency FrameType = 0xaf
	FrameImmediateACK FrameType = 0x1f

	// draft-ietf-quic-reliable-stream-reset-08: Reliable Stream Reset
	FrameResetStreamAt FrameType = 0x24

	// Multipath QUIC (draft-ietf-quic-multipath)
	FramePathACK                FrameType = 0x3e
	FramePathACKECN             FrameType = 0x3f
	FramePathAbandon            FrameType = 0x3e75
	FramePathStatusBackup       FrameType = 0x3e76
	FramePathStatusAvailable    FrameType = 0x3e77
	FramePathNewConnectionID    FrameType = 0x3e78
	FramePathRetireConnectionID FrameType = 0x3e79
	FrameMaxPathID              FrameType = 0x3e7a
	FramePathsBlocked           FrameType = 0x3e7b
)

// STREAM frame flag bits (embedded in the type byte, 0x08–0x0f).
const (
	StreamFlagFin = 0x01
	StreamFlagLen = 0x02
	StreamFlagOff = 0x04
)

// A packet's strongest ACK request takes effect once all its frames are processed.
type ackUrgency uint8

const (
	ackNotElicited ackUrgency = iota
	ackElicited
	ackImmediate
)

func (ft FrameType) ackUrgency() ackUrgency {
	switch ft {
	case FramePadding, FrameACK, FrameACKECN, FramePathACK, FramePathACKECN, FrameConnectionClose, FrameApplicationClose:
		return ackNotElicited
	case FrameImmediateACK:
		return ackImmediate
	}
	return ackElicited
}

// IsStream returns true if the frame type falls in the STREAM range 0x08–0x0f.
func (ft FrameType) IsStream() bool {
	return ft&^0x07 == 0x08
}

// StreamFlags returns the FIN, LEN, OFF flag bits from a STREAM frame type.
func (ft FrameType) StreamFlags() (fin, hasLen, hasOff bool) {
	b := uint8(ft)
	return b&StreamFlagFin != 0, b&StreamFlagLen != 0, b&StreamFlagOff != 0
}

// HeaderForm distinguishes long and short packet headers.
type HeaderForm uint8

const (
	HeaderShort HeaderForm = iota
	HeaderLong
)

// PacketType identifies a QUIC packet type.
type PacketType uint8

const (
	PacketInitial   PacketType = 0
	PacketZeroRTT   PacketType = 1
	PacketHandshake PacketType = 2
	PacketRetry     PacketType = 3
	PacketOneRTT    PacketType = 4 // short header
)

// QUIC version 1 per RFC 9000.
const Version1 uint32 = 0x00000001

// QUIC version 2 per RFC 9369 (anti-ossification).
const Version2 uint32 = 0x6b3343cf

// VersionConfig holds version-dependent cryptographic parameters.
// RFC 9369 §3 defines the differences between v1 and v2.
type VersionConfig struct {
	Version    uint32
	InitSalt   [20]byte // Initial secret salt
	RetryKey   [16]byte // Retry Integrity Tag key
	RetryNonce [12]byte // Retry Integrity Tag nonce

	// HKDF-Expand-Label prefixes per RFC 9369 §4.
	LabelKey string // "quic key" (v1) or "quicv2 key" (v2)
	LabelIV  string // "quic iv"  (v1) or "quicv2 iv"  (v2)
	LabelHP  string // "quic hp"  (v1) or "quicv2 hp"  (v2)
	LabelKU  string // "quic ku"  (v1) or "quicv2 ku"  (v2)
}

// VersionConfig1 returns cryptographic parameters for QUIC v1 (RFC 9001).
func VersionConfig1() VersionConfig {
	return VersionConfig{
		Version: Version1,
		InitSalt: [20]byte{
			0x38, 0x76, 0x2c, 0xf7, 0xf5, 0x59, 0x34, 0xb3, 0x4d, 0x17,
			0x9a, 0xe6, 0xa4, 0xc8, 0x0c, 0xad, 0xcc, 0xbb, 0x7f, 0x0a,
		},
		RetryKey: [16]byte{
			0xbe, 0x0c, 0x69, 0x0b, 0x9f, 0x66, 0x57, 0x5a,
			0x1d, 0x76, 0x6b, 0x54, 0xe3, 0x68, 0xc8, 0x4e,
		},
		RetryNonce: [12]byte{
			0x46, 0x15, 0x99, 0xd3, 0x5d, 0x63, 0x2b, 0xf2,
			0x23, 0x98, 0x25, 0xbb,
		},
		LabelKey: "quic key",
		LabelIV:  "quic iv",
		LabelHP:  "quic hp",
		LabelKU:  "quic ku",
	}
}

// VersionConfig2 returns cryptographic parameters for QUIC v2 (RFC 9369).
func VersionConfig2() VersionConfig {
	return VersionConfig{
		Version: Version2,
		InitSalt: [20]byte{
			0x0d, 0xed, 0xe3, 0xde, 0xf7, 0x00, 0xa6, 0xdb, 0x81, 0x93,
			0x81, 0xbe, 0x6e, 0x26, 0x9d, 0xcb, 0xf9, 0xbd, 0x2e, 0xd9,
		},
		RetryKey: [16]byte{
			0x8f, 0xb4, 0xb0, 0x1b, 0x56, 0xac, 0x48, 0xe2,
			0x60, 0xfb, 0xcb, 0xce, 0xad, 0x7c, 0xcc, 0x92,
		},
		RetryNonce: [12]byte{
			0xd8, 0x69, 0x69, 0xbc, 0x2d, 0x7c, 0x6d, 0x99,
			0x90, 0xef, 0xb0, 0x4a,
		},
		LabelKey: "quicv2 key",
		LabelIV:  "quicv2 iv",
		LabelHP:  "quicv2 hp",
		LabelKU:  "quicv2 ku",
	}
}

// VersionConfigFor returns the cryptographic parameters for the given version.
func VersionConfigFor(v uint32) (VersionConfig, bool) {
	switch v {
	case Version1:
		return VersionConfig1(), true
	case Version2:
		return VersionConfig2(), true
	default:
		return VersionConfig{}, false
	}
}

// MapPacketType converts raw header type bits to canonical PacketType
// using the version-dependent mapping. QUIC v2 (RFC 9369 §3.2)
// deliberately remaps the type bits to resist ossification.
func MapPacketType(wireBits uint8, version uint32) PacketType {
	if version == Version2 {
		// v2 mapping: 0b00→Retry, 0b01→Initial, 0b10→0-RTT, 0b11→Handshake
		switch wireBits & 0x03 {
		case 0:
			return PacketRetry
		case 1:
			return PacketInitial
		case 2:
			return PacketZeroRTT
		default:
			return PacketHandshake
		}
	}
	// v1 mapping (identity): 0b00→Initial, 0b01→0-RTT, 0b10→Handshake, 0b11→Retry
	return PacketType(wireBits & 0x03)
}

// UnmapPacketType converts a canonical PacketType to wire header bits
// for the given version. Inverse of MapPacketType.
func UnmapPacketType(pt PacketType, version uint32) uint8 {
	if version == Version2 {
		switch pt {
		case PacketRetry:
			return 0
		case PacketInitial:
			return 1
		case PacketZeroRTT:
			return 2
		default:
			return 3
		}
	}
	return uint8(pt)
}

// Transport error codes per RFC 9000 §20.1.
type TransportError uint64

const (
	NoError                 TransportError = 0x00
	InternalError           TransportError = 0x01
	ConnectionRefused       TransportError = 0x02
	FlowControlError        TransportError = 0x03
	StreamLimitError        TransportError = 0x04
	StreamStateError        TransportError = 0x05
	FinalSizeError          TransportError = 0x06
	FrameEncodingError      TransportError = 0x07
	TransportParameterError TransportError = 0x08
	ConnectionIDLimitError  TransportError = 0x09
	ProtocolViolation       TransportError = 0x0a
	InvalidToken            TransportError = 0x0b
	ApplicationError        TransportError = 0x0c
	CryptoBufferExceeded    TransportError = 0x0d
	KeyUpdateError          TransportError = 0x0e
	AEADLimitReached        TransportError = 0x0f
	NoViablePath            TransportError = 0x10
	VersionNegotiationError TransportError = 0x11 // RFC 9368
)
