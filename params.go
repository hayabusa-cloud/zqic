// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"bytes"
	"encoding/binary"
	"slices"
)

// Role identifies an endpoint's fixed QUIC role.
type Role uint8

const (
	ServerRole Role = iota
	ClientRole
)

// Transport parameter IDs per RFC 9000 §18.2.
type TransportParamID uint64

const (
	ParamOrigDestCID             TransportParamID = 0x00
	ParamMaxIdleTimeout          TransportParamID = 0x01
	ParamStatelessResetToken     TransportParamID = 0x02
	ParamMaxUDPPayloadSize       TransportParamID = 0x03
	ParamInitialMaxData          TransportParamID = 0x04
	ParamInitialMaxStreamDataBL  TransportParamID = 0x05
	ParamInitialMaxStreamDataBR  TransportParamID = 0x06
	ParamInitialMaxStreamDataUni TransportParamID = 0x07
	ParamInitialMaxStreamsBidi   TransportParamID = 0x08
	ParamInitialMaxStreamsUni    TransportParamID = 0x09
	ParamAckDelayExponent        TransportParamID = 0x0a
	ParamMaxAckDelay             TransportParamID = 0x0b
	ParamDisableActiveMigration  TransportParamID = 0x0c
	ParamPreferredAddress        TransportParamID = 0x0d
	ParamActiveCIDLimit          TransportParamID = 0x0e
	ParamInitialSourceCID        TransportParamID = 0x0f
	ParamRetrySourceCID          TransportParamID = 0x10

	// RFC 9221: QUIC Datagram
	ParamMaxDatagramFrameSize TransportParamID = 0x20

	// draft-ietf-quic-multipath-21 §2.1.
	ParamInitialMaxPathID TransportParamID = 0x3e

	// draft-ietf-quic-ack-frequency-14 §3
	ParamMinAckDelay TransportParamID = 0xff04de1b

	// RFC 9368 §3: Compatible Version Negotiation
	ParamVersionInformation TransportParamID = 0x11

	// draft-ietf-quic-reliable-stream-reset-08 §4
	ParamReliableResetEnabled TransportParamID = 0x1d
)

// RFC 9000 §18.2 places both address/port pairs before the length-prefixed
// connection ID and the 16-byte reset token.
const preferredAddressCIDLenOffset = 4 + 2 + 16 + 2
const preferredAddressFixedLen = preferredAddressCIDLenOffset + 1 + 16

type preferredAddress [preferredAddressFixedLen + 20]byte

func (a *preferredAddress) cid() []byte {
	const start = preferredAddressCIDLenOffset + 1
	return a[start : start+int(a[preferredAddressCIDLenOffset])]
}

func (a *preferredAddress) resetToken() [16]byte {
	return [16]byte(a[preferredAddressCIDLenOffset+1+len(a.cid()):])
}

func (a *preferredAddress) bytes() []byte {
	n := len(a.cid())
	if n == 0 {
		return nil
	}
	return a[:preferredAddressFixedLen+n]
}

// TransportParams holds the QUIC transport parameters exchanged during handshake.
// Nil CIDs are absent; a non-nil empty CID encodes a present zero-length ID.
type TransportParams struct {
	present                 uint64
	preferredAddress        preferredAddress
	OrigDestCID             []byte
	MaxIdleTimeout          uint64
	StatelessResetToken     [16]byte
	HasStatelessResetToken  bool
	MaxUDPPayloadSize       uint64
	InitialMaxData          uint64
	InitialMaxStreamDataBL  uint64
	InitialMaxStreamDataBR  uint64
	InitialMaxStreamDataUni uint64
	InitialMaxStreamsBidi   uint64
	InitialMaxStreamsUni    uint64
	AckDelayExponent        uint64
	MaxAckDelay             uint64
	DisableActiveMigration  bool
	ActiveCIDLimit          uint64
	InitialSourceCID        []byte
	RetrySourceCID          []byte

	// draft-ietf-quic-ack-frequency-14 §3. Microseconds; zero is omitted when
	// constructing params, but a parsed present-zero parameter is preserved.
	MinAckDelay uint64
	// draft-ietf-quic-reliable-stream-reset-08 §4
	ReliableResetEnabled bool
	// RFC 9221: max datagram frame size; 0 = not sent
	MaxDatagramFrameSize uint64
	InitialMaxPathID     uint64
	HasInitialMaxPathID  bool // includes an explicitly advertised zero

	// RFC 9368: Compatible Version Negotiation.
	// ChosenVersion is the version used by this connection.
	// CompatibleVersions is the Available Versions list (RFC 9368 section 3).
	// Clients include ChosenVersion and order by preference. Servers list fully
	// deployed versions, without ordering requirements; their list may be empty.
	ChosenVersion      uint32
	CompatibleVersions []uint32
}

// PreferredAddressCID returns sequence 1 from a server's preferred_address
// parameter, if present. After ValidatePeer succeeds, a client can select
// this ID on its current path with ApplicationFlight.SetPeerCID.
func (tp *TransportParams) PreferredAddressCID() (ConnID, bool) {
	id, _ := NewConnID(tp.preferredAddress.cid())
	return id, id.Len() != 0
}

// An advertised second ID and its token must be distinct from sequence 0.
func (tp *TransportParams) validPreferredCID(initial []byte) bool {
	return len(initial) != 0 && !bytes.Equal(initial, tp.preferredAddress.cid()) &&
		(!tp.HasStatelessResetToken || tp.StatelessResetToken != tp.preferredAddress.resetToken())
}

func (tp *TransportParams) hasPathLimit() bool {
	return tp.HasInitialMaxPathID || tp.InitialMaxPathID != 0
}

func (tp *TransportParams) hasMinAckDelay() bool {
	return tp.MinAckDelay != 0 || tp.present&transportParamBit(ParamMinAckDelay) != 0
}

// draft-ietf-quic-ack-frequency-14 §3 compares microseconds to milliseconds.
func (tp *TransportParams) validAckDelays() bool {
	return tp.MaxAckDelay < 1<<14 && tp.MinAckDelay <= tp.MaxAckDelay*1000
}

// DefaultTransportParams returns transport params with RFC 9000 defaults.
func DefaultTransportParams() TransportParams {
	return TransportParams{
		MaxUDPPayloadSize: 65527,
		AckDelayExponent:  3,
		MaxAckDelay:       25,
		ActiveCIDLimit:    2,
	}
}

// MarshalTransportParamsSize returns the encoded size in bytes.
// Callers should use this to allocate dst before calling MarshalTransportParams.
func MarshalTransportParamsSize(tp *TransportParams) int {
	n := 0
	if tp.hasPathLimit() {
		if tp.InitialMaxPathID > MaxPathIDLimit {
			return -1
		}
		n = marshalParamUintSize(ParamInitialMaxPathID, tp.InitialMaxPathID)
	}
	n = addTransportParamSize(n, marshalParamUintSize(ParamMaxIdleTimeout, tp.MaxIdleTimeout))
	n = addTransportParamSize(n, marshalParamUintSize(ParamMaxUDPPayloadSize, tp.MaxUDPPayloadSize))
	n = addTransportParamSize(n, marshalParamUintSize(ParamInitialMaxData, tp.InitialMaxData))
	n = addTransportParamSize(n, marshalParamUintSize(ParamInitialMaxStreamDataBL, tp.InitialMaxStreamDataBL))
	n = addTransportParamSize(n, marshalParamUintSize(ParamInitialMaxStreamDataBR, tp.InitialMaxStreamDataBR))
	n = addTransportParamSize(n, marshalParamUintSize(ParamInitialMaxStreamDataUni, tp.InitialMaxStreamDataUni))
	n = addTransportParamSize(n, marshalParamUintSize(ParamInitialMaxStreamsBidi, tp.InitialMaxStreamsBidi))
	n = addTransportParamSize(n, marshalParamUintSize(ParamInitialMaxStreamsUni, tp.InitialMaxStreamsUni))
	n = addTransportParamSize(n, marshalParamUintSize(ParamAckDelayExponent, tp.AckDelayExponent))
	n = addTransportParamSize(n, marshalParamUintSize(ParamMaxAckDelay, tp.MaxAckDelay))
	n = addTransportParamSize(n, marshalParamUintSize(ParamActiveCIDLimit, tp.ActiveCIDLimit))
	if tp.DisableActiveMigration {
		n = addTransportParamSize(n, marshalParamEmptySize(ParamDisableActiveMigration))
	}
	if tp.OrigDestCID != nil {
		n = addTransportParamSize(n, marshalParamBytesSize(ParamOrigDestCID, tp.OrigDestCID))
	}
	if tp.InitialSourceCID != nil {
		n = addTransportParamSize(n, marshalParamBytesSize(ParamInitialSourceCID, tp.InitialSourceCID))
	}
	if tp.RetrySourceCID != nil {
		n = addTransportParamSize(n, marshalParamBytesSize(ParamRetrySourceCID, tp.RetrySourceCID))
	}
	if tp.HasStatelessResetToken {
		n = addTransportParamSize(n, marshalParamBytesSize(ParamStatelessResetToken, tp.StatelessResetToken[:]))
	}
	if addr := tp.preferredAddress.bytes(); addr != nil {
		n = addTransportParamSize(n, marshalParamBytesSize(ParamPreferredAddress, addr))
	}
	if tp.hasMinAckDelay() {
		n = addTransportParamSize(n, marshalParamUintSize(ParamMinAckDelay, tp.MinAckDelay))
	}
	if tp.ReliableResetEnabled {
		n = addTransportParamSize(n, marshalParamEmptySize(ParamReliableResetEnabled))
	}
	if tp.MaxDatagramFrameSize > 0 {
		n = addTransportParamSize(n, marshalParamUintSize(ParamMaxDatagramFrameSize, tp.MaxDatagramFrameSize))
	}
	if tp.ChosenVersion != 0 {
		n = addTransportParamSize(n, marshalVersionInfoSize(tp))
	}
	return n
}

// MarshalTransportParams encodes params into the wire format per RFC 9000 §18.
// dst must have at least MarshalTransportParamsSize(tp) bytes available.
func MarshalTransportParams(tp *TransportParams, dst []byte) int {
	size := MarshalTransportParamsSize(tp)
	if size < 0 || len(dst) < size {
		return 0
	}
	off := 0

	off += marshalParamUint(dst[off:], ParamMaxIdleTimeout, tp.MaxIdleTimeout)
	off += marshalParamUint(dst[off:], ParamMaxUDPPayloadSize, tp.MaxUDPPayloadSize)
	off += marshalParamUint(dst[off:], ParamInitialMaxData, tp.InitialMaxData)
	off += marshalParamUint(dst[off:], ParamInitialMaxStreamDataBL, tp.InitialMaxStreamDataBL)
	off += marshalParamUint(dst[off:], ParamInitialMaxStreamDataBR, tp.InitialMaxStreamDataBR)
	off += marshalParamUint(dst[off:], ParamInitialMaxStreamDataUni, tp.InitialMaxStreamDataUni)
	off += marshalParamUint(dst[off:], ParamInitialMaxStreamsBidi, tp.InitialMaxStreamsBidi)
	off += marshalParamUint(dst[off:], ParamInitialMaxStreamsUni, tp.InitialMaxStreamsUni)
	off += marshalParamUint(dst[off:], ParamAckDelayExponent, tp.AckDelayExponent)
	off += marshalParamUint(dst[off:], ParamMaxAckDelay, tp.MaxAckDelay)
	off += marshalParamUint(dst[off:], ParamActiveCIDLimit, tp.ActiveCIDLimit)
	if tp.hasPathLimit() {
		off += marshalParamUint(dst[off:], ParamInitialMaxPathID, tp.InitialMaxPathID)
	}

	if tp.DisableActiveMigration {
		off += marshalParamEmpty(dst[off:], ParamDisableActiveMigration)
	}

	if tp.OrigDestCID != nil {
		off += marshalParamBytes(dst[off:], ParamOrigDestCID, tp.OrigDestCID)
	}
	if tp.InitialSourceCID != nil {
		off += marshalParamBytes(dst[off:], ParamInitialSourceCID, tp.InitialSourceCID)
	}
	if tp.RetrySourceCID != nil {
		off += marshalParamBytes(dst[off:], ParamRetrySourceCID, tp.RetrySourceCID)
	}
	if tp.HasStatelessResetToken {
		off += marshalParamBytes(dst[off:], ParamStatelessResetToken, tp.StatelessResetToken[:])
	}
	if addr := tp.preferredAddress.bytes(); addr != nil {
		off += marshalParamBytes(dst[off:], ParamPreferredAddress, addr)
	}
	if tp.hasMinAckDelay() {
		off += marshalParamUint(dst[off:], ParamMinAckDelay, tp.MinAckDelay)
	}
	if tp.ReliableResetEnabled {
		off += marshalParamEmpty(dst[off:], ParamReliableResetEnabled)
	}
	if tp.MaxDatagramFrameSize > 0 {
		off += marshalParamUint(dst[off:], ParamMaxDatagramFrameSize, tp.MaxDatagramFrameSize)
	}

	if tp.ChosenVersion != 0 {
		off += marshalVersionInfo(dst[off:], tp)
	}

	return off
}

// ParseTransportParams decodes transport params from the wire format. Returned
// CIDs, preferred address and compatible versions are owned copies. A present
// empty CID is non-nil. Re-encoding preserves the entire preferred address.
// Recognized scalar values must consume their entire field. Duplicate IDs in
// the base parameter range and duplicate recognized extensions are rejected.
// Parsing does not authenticate the peer; use ValidatePeer with TLS-authenticated
// parameters and the connection IDs observed during establishment.
func ParseTransportParams(data []byte) (TransportParams, error) {
	tp := DefaultTransportParams()
	off := 0

	for off < len(data) {
		id, n := ConsumeVarint(data[off:])
		if n == 0 {
			return tp, ErrFrameTruncated
		}
		off += n

		length, n := ConsumeVarint(data[off:])
		if n == 0 {
			return tp, ErrFrameTruncated
		}
		off += n

		if length > uint64(len(data)-off) {
			return tp, ErrFrameTruncated
		}
		val := data[off : off+int(length)]
		off += int(length)
		bit := transportParamBit(TransportParamID(id))
		value, valid := transportParamValue(TransportParamID(id), val)
		if tp.present&bit != 0 || !valid {
			return tp, ErrTransportParam
		}
		tp.present |= bit

		switch TransportParamID(id) {
		case ParamOrigDestCID:
			tp.OrigDestCID = append([]byte{}, val...)
		case ParamMaxIdleTimeout:
			tp.MaxIdleTimeout = value
		case ParamStatelessResetToken:
			copy(tp.StatelessResetToken[:], val)
			tp.HasStatelessResetToken = true
		case ParamMaxUDPPayloadSize:
			tp.MaxUDPPayloadSize = value
		case ParamInitialMaxData:
			tp.InitialMaxData = value
		case ParamInitialMaxStreamDataBL:
			tp.InitialMaxStreamDataBL = value
		case ParamInitialMaxStreamDataBR:
			tp.InitialMaxStreamDataBR = value
		case ParamInitialMaxStreamDataUni:
			tp.InitialMaxStreamDataUni = value
		case ParamInitialMaxStreamsBidi:
			tp.InitialMaxStreamsBidi = value
		case ParamInitialMaxStreamsUni:
			tp.InitialMaxStreamsUni = value
		case ParamAckDelayExponent:
			tp.AckDelayExponent = value
		case ParamMaxAckDelay:
			tp.MaxAckDelay = value
		case ParamDisableActiveMigration:
			tp.DisableActiveMigration = true
		case ParamPreferredAddress:
			copy(tp.preferredAddress[:], val)
		case ParamActiveCIDLimit:
			tp.ActiveCIDLimit = value
		case ParamInitialSourceCID:
			tp.InitialSourceCID = append([]byte{}, val...)
		case ParamRetrySourceCID:
			tp.RetrySourceCID = append([]byte{}, val...)
		case ParamMinAckDelay:
			tp.MinAckDelay = value
		case ParamInitialMaxPathID:
			if value > MaxPathIDLimit {
				return tp, ErrTransportParam
			}
			tp.InitialMaxPathID, tp.HasInitialMaxPathID = value, true
		case ParamReliableResetEnabled:
			tp.ReliableResetEnabled = true
		case ParamMaxDatagramFrameSize:
			tp.MaxDatagramFrameSize = value
		case ParamVersionInformation:
			tp.ChosenVersion = binary.BigEndian.Uint32(val[:4])
			for i := 4; i < len(val); i += 4 {
				tp.CompatibleVersions = append(tp.CompatibleVersions, binary.BigEndian.Uint32(val[i:i+4]))
			}
		}
		// Unknown parameters are silently ignored per RFC 9000 §18.1
	}

	// RFC 9000 §18.2 validation
	if tp.MaxUDPPayloadSize < 1200 {
		return tp, ErrTransportParam
	}
	if tp.AckDelayExponent > 20 {
		return tp, ErrTransportParam
	}
	if !tp.validAckDelays() {
		return tp, ErrTransportParam
	}
	if tp.ActiveCIDLimit < 2 {
		return tp, ErrTransportParam
	}
	// RFC 9000 §18.2: initial_max_streams values MUST NOT exceed 2^60.
	if tp.InitialMaxStreamsBidi > MaxStreamsLimit {
		return tp, ErrTransportParam
	}
	if tp.InitialMaxStreamsUni > MaxStreamsLimit {
		return tp, ErrTransportParam
	}
	return tp, nil
}

func transportParamBit(id TransportParamID) uint64 {
	if id <= ParamMaxDatagramFrameSize || id == ParamInitialMaxPathID {
		return uint64(1) << id
	}
	if id == ParamMinAckDelay {
		return uint64(1) << 33
	}
	return 0
}

func transportParamValue(id TransportParamID, val []byte) (uint64, bool) {
	switch id {
	case ParamMaxIdleTimeout, ParamMaxUDPPayloadSize, ParamInitialMaxData,
		ParamInitialMaxStreamDataBL, ParamInitialMaxStreamDataBR, ParamInitialMaxStreamDataUni,
		ParamInitialMaxStreamsBidi, ParamInitialMaxStreamsUni, ParamAckDelayExponent,
		ParamMaxAckDelay, ParamActiveCIDLimit, ParamMaxDatagramFrameSize, ParamMinAckDelay, ParamInitialMaxPathID:
		v, n := ConsumeVarint(val)
		return v, n != 0 && n == len(val)
	case ParamOrigDestCID, ParamInitialSourceCID, ParamRetrySourceCID:
		return 0, len(val) <= 20
	case ParamStatelessResetToken:
		return 0, len(val) == 16
	case ParamDisableActiveMigration, ParamReliableResetEnabled:
		return 0, len(val) == 0
	case ParamPreferredAddress:
		if len(val) < preferredAddressFixedLen {
			return 0, false
		}
		cidLen := int(val[preferredAddressCIDLenOffset])
		return 0, cidLen >= 1 && cidLen <= 20 && len(val) == preferredAddressFixedLen+cidLen
	case ParamVersionInformation:
		if len(val) < 4 || len(val)%4 != 0 {
			return 0, false
		}
		for i := 0; i < len(val); i += 4 {
			if binary.BigEndian.Uint32(val[i:]) == 0 {
				return 0, false
			}
		}
	}
	return 0, true
}

// ValidatePeer validates parsed, TLS-authenticated parameters against the peer's
// role and handshake connection IDs (RFC 9000 sections 7.3 and 18). The peer's
// first SCID is initialSourceCID. For a server, originalDestCID is the client's
// first DCID; retrySourceCID is nil without Retry and otherwise its SCID, even
// if empty. The caller must authenticate the TLS exchange before using these
// parameters for application authorization. This method performs no TLS work;
// complete version-downgrade validation remains the connection owner's task.
func (tp *TransportParams) ValidatePeer(peer Role, initialSourceCID, originalDestCID, retrySourceCID []byte) error {
	if peer != ClientRole && peer != ServerRole ||
		tp.InitialSourceCID == nil || !bytes.Equal(tp.InitialSourceCID, initialSourceCID) || tp.hasPathLimit() && len(initialSourceCID) == 0 {
		return ErrTransportParam
	}
	if peer == ClientRole {
		serverOnly := transportParamBit(ParamOrigDestCID) | transportParamBit(ParamRetrySourceCID) |
			transportParamBit(ParamStatelessResetToken) | transportParamBit(ParamPreferredAddress)
		if tp.present&serverOnly != 0 {
			return ErrTransportParam
		}
		if tp.ChosenVersion != 0 && !slices.Contains(tp.CompatibleVersions, tp.ChosenVersion) {
			return ErrTransportParam
		}
		return nil
	}
	if tp.preferredAddress.bytes() != nil && !tp.validPreferredCID(initialSourceCID) ||
		tp.OrigDestCID == nil || !bytes.Equal(tp.OrigDestCID, originalDestCID) ||
		(tp.RetrySourceCID == nil) != (retrySourceCID == nil) || !bytes.Equal(tp.RetrySourceCID, retrySourceCID) {
		return ErrTransportParam
	}
	return nil
}

func marshalParamUint(dst []byte, id TransportParamID, val uint64) int {
	off := 0
	off += appendVarintAt(dst[off:], uint64(id))
	vlen := VarintLen(val)
	if vlen < 0 {
		return 0
	}
	off += appendVarintAt(dst[off:], uint64(vlen))
	off += appendVarintAt(dst[off:], val)
	return off
}

func marshalParamBytes(dst []byte, id TransportParamID, val []byte) int {
	off := 0
	off += appendVarintAt(dst[off:], uint64(id))
	off += appendVarintAt(dst[off:], uint64(len(val)))
	copy(dst[off:], val)
	off += len(val)
	return off
}

func marshalParamEmpty(dst []byte, id TransportParamID) int {
	off := 0
	off += appendVarintAt(dst[off:], uint64(id))
	off += appendVarintAt(dst[off:], 0) // zero-length value
	return off
}

func marshalParamUintSize(id TransportParamID, val uint64) int {
	idLen := VarintLen(uint64(id))
	vlen := VarintLen(val)
	if idLen < 0 || vlen < 0 {
		return -1
	}
	vlenLen := VarintLen(uint64(vlen))
	if vlenLen < 0 {
		return -1
	}
	return idLen + vlenLen + vlen
}

func marshalParamBytesSize(id TransportParamID, val []byte) int {
	idLen := VarintLen(uint64(id))
	valLen := VarintLen(uint64(len(val)))
	if idLen < 0 || valLen < 0 {
		return -1
	}
	return idLen + valLen + len(val)
}

func marshalParamEmptySize(id TransportParamID) int {
	idLen := VarintLen(uint64(id))
	if idLen < 0 {
		return -1
	}
	return idLen + 1
}

func addTransportParamSize(n, size int) int {
	if n < 0 || size < 0 {
		return -1
	}
	return n + size
}

func marshalVersionInfoSize(tp *TransportParams) int {
	vlen := 4 + 4*len(tp.CompatibleVersions) // chosen + compatible list
	idLen := VarintLen(uint64(ParamVersionInformation))
	vlenLen := VarintLen(uint64(vlen))
	if idLen < 0 || vlenLen < 0 {
		return -1
	}
	return idLen + vlenLen + vlen
}

// marshalVersionInfo encodes the version_information TP (RFC 9368).
// Format: Chosen Version (4 bytes) + Compatible Versions (4 bytes each).
func marshalVersionInfo(dst []byte, tp *TransportParams) int {
	off := 0
	vlen := 4 + 4*len(tp.CompatibleVersions)
	off += appendVarintAt(dst[off:], uint64(ParamVersionInformation))
	off += appendVarintAt(dst[off:], uint64(vlen))
	binary.BigEndian.PutUint32(dst[off:], tp.ChosenVersion)
	off += 4
	for _, v := range tp.CompatibleVersions {
		binary.BigEndian.PutUint32(dst[off:], v)
		off += 4
	}
	return off
}

// NegotiateVersion selects the first usable local version in the peer's
// Available Versions, or zero if none is available. Supply local versions in
// preference order. Versions reserved for negotiation are never selected.
func NegotiateVersion(local []uint32, peer *TransportParams) uint32 {
	if peer == nil || peer.ChosenVersion == 0 {
		return 0
	}
	for _, v := range local {
		if usableVersion(v) && slices.Contains(peer.CompatibleVersions, v) {
			return v
		}
	}
	return 0
}

// IsVersionCompatible reports whether version is usable and appears as the
// chosen or an available version in the peer's Version Information.
func IsVersionCompatible(version uint32, tp *TransportParams) bool {
	return tp != nil && tp.ChosenVersion != 0 && usableVersion(version) &&
		(version == tp.ChosenVersion || slices.Contains(tp.CompatibleVersions, version))
}
