// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// HTTP/3 frame codec per RFC 9114 §7.
// All HTTP/3 frames use a varint-encoded type + varint-encoded length
// prefix, followed by a type-specific payload.

// H3FrameType identifies an HTTP/3 frame type per RFC 9114 §7.2.
type H3FrameType uint64

const (
	H3FrameData        H3FrameType = 0x00
	H3FrameHeaders     H3FrameType = 0x01
	H3FrameCancelPush  H3FrameType = 0x03
	H3FrameSettings    H3FrameType = 0x04
	H3FramePushPromise H3FrameType = 0x05
	H3FrameGoaway      H3FrameType = 0x07
	H3FrameMaxPushID   H3FrameType = 0x0d

	// RFC 9218: Extensible Priorities
	H3FramePriorityUpdateRequest H3FrameType = 0x0f0700
	H3FramePriorityUpdatePush    H3FrameType = 0x0f0701
)

// RFC 9114 §7.2.8 reserves these HTTP/2 types and permits other unknown frames.
func (t H3FrameType) unknownFrameResult() H3Error {
	switch t {
	case 0x02, 0x06, 0x08, 0x09:
		return H3FrameUnexpected
	}
	return 0
}

// H3StreamType identifies an HTTP/3 unidirectional stream type per RFC 9114 §6.2.
type H3StreamType uint64

const (
	H3StreamControl     H3StreamType = 0x00
	H3StreamPush        H3StreamType = 0x01
	H3StreamQpackEnc    H3StreamType = 0x02
	H3StreamQpackDec    H3StreamType = 0x03
	H3StreamWebTransUni H3StreamType = 0x54 // WebTransport unidirectional
)

// H3Error represents an HTTP/3 error code per RFC 9114 §8.
type H3Error uint64

const (
	H3NoError                H3Error = 0x100
	H3GeneralProtocolError   H3Error = 0x101
	H3InternalError          H3Error = 0x102
	H3StreamCreationError    H3Error = 0x103
	H3ClosedCriticalStream   H3Error = 0x104
	H3FrameUnexpected        H3Error = 0x105
	H3FrameError             H3Error = 0x106
	H3ExcessiveLoad          H3Error = 0x107
	H3IDError                H3Error = 0x108
	H3SettingsError          H3Error = 0x109
	H3MissingSettings        H3Error = 0x10a
	H3RequestRejected        H3Error = 0x10b
	H3RequestCancelled       H3Error = 0x10c
	H3IncompleteRequest      H3Error = 0x10d
	H3MessageError           H3Error = 0x10e
	H3ConnectError           H3Error = 0x10f
	H3VersionFallback        H3Error = 0x110
	QpackDecompressionFailed H3Error = 0x200
	H3DatagramError          H3Error = 0x33
)

// H3Frame represents a decoded HTTP/3 frame. ParseH3Frame borrows Payload
// from its input with capacity equal to Length.
type H3Frame struct {
	Type    H3FrameType
	Length  uint64
	Payload []byte
}

// ParseH3Frame parses an HTTP/3 frame from data.
// Returns the frame, total bytes consumed, and any error.
func ParseH3Frame(data []byte) (H3Frame, int, error) {
	ft, n := ConsumeVarint(data)
	if n == 0 {
		return H3Frame{}, 0, ErrFrameTruncated
	}
	payload, m := consumeVarintBytes(data[n:])
	if m == 0 {
		return H3Frame{}, 0, ErrFrameTruncated
	}
	return H3Frame{
		Type:    H3FrameType(ft),
		Length:  uint64(len(payload)),
		Payload: payload,
	}, n + m, nil
}

// H3FrameSize returns the number of bytes [EncodeH3Frame] needs for the type,
// length and payload. It returns -1 if either field is outside the QUIC varint
// range or if the encoded size exceeds the largest int.
func H3FrameSize(ft H3FrameType, payloadLen int) int {
	typeLen, lengthLen := h3FrameFieldWidths(ft, payloadLen)
	if typeLen < 0 || lengthLen < 0 {
		return -1
	}
	return encodedFrameSize(typeLen+lengthLen, payloadLen)
}

func h3FrameFieldWidths(ft H3FrameType, payloadLen int) (typeLen, lengthLen int) {
	return VarintLen(uint64(ft)), VarintLen(uint64(payloadLen))
}

// EncodeH3Frame writes an HTTP/3 frame header and payload to dst and returns
// the number of bytes written. The payload may overlap dst. If dst is too
// small or a field exceeds the QUIC varint range, it returns 0 without writing.
func EncodeH3Frame(dst []byte, ft H3FrameType, payload []byte) int {
	typeLen, lengthLen := h3FrameFieldWidths(ft, len(payload))
	if typeLen < 0 || lengthLen < 0 {
		return 0
	}
	header := typeLen + lengthLen
	if len(payload) > len(dst)-header {
		return 0
	}
	copy(dst[header:], payload)
	appendVarintAt(dst, uint64(ft))
	appendVarintAt(dst[typeLen:], uint64(len(payload)))
	return header + len(payload)
}

// H3Setting represents a single HTTP/3 setting identifier.
type H3Setting uint64

const (
	H3SettingQpackMaxTableCapacity H3Setting = 0x01
	H3SettingMaxFieldSectionSize   H3Setting = 0x06
	H3SettingQpackBlockedStreams   H3Setting = 0x07
	H3SettingEnableWebTransport    H3Setting = 0x2b603742 // ENABLE_WEBTRANSPORT from draft-ietf-webtrans-http3-02
	H3SettingH3Datagram            H3Setting = 0x33
)

// H3Settings holds the HTTP/3 settings parameters.
type H3Settings struct {
	QpackMaxTableCapacity  uint64
	MaxFieldSectionSize    uint64
	HasMaxFieldSectionSize bool // an explicit zero limits field sections to zero bytes
	QpackBlockedStreams    uint64
	EnableWebTransport     bool
	H3Datagram             bool
}

// DefaultH3Settings returns conservative default HTTP/3 settings.
func DefaultH3Settings() H3Settings {
	return H3Settings{
		QpackMaxTableCapacity: 0,
		MaxFieldSectionSize:   16384,
		QpackBlockedStreams:   0,
	}
}

// MarshalH3Settings encodes HTTP/3 SETTINGS into dst.
// Returns the number of bytes written, or 0 if dst is too small or a
// varint operand is outside the QUIC 62-bit range.
func MarshalH3Settings(dst []byte, s H3Settings) int {
	n, _ := marshalH3Settings(dst, s)
	return n
}

func marshalH3Settings(dst []byte, s H3Settings) (int, bool) {
	need := 0
	if s.QpackMaxTableCapacity > 0 {
		n := h3SettingEncodedLen(H3SettingQpackMaxTableCapacity, s.QpackMaxTableCapacity)
		if n < 0 {
			return 0, false
		}
		need += n
	}
	if s.HasMaxFieldSectionSize || s.MaxFieldSectionSize != 0 {
		n := h3SettingEncodedLen(H3SettingMaxFieldSectionSize, s.MaxFieldSectionSize)
		if n < 0 {
			return 0, false
		}
		need += n
	}
	if s.QpackBlockedStreams > 0 {
		n := h3SettingEncodedLen(H3SettingQpackBlockedStreams, s.QpackBlockedStreams)
		if n < 0 {
			return 0, false
		}
		need += n
	}
	if s.EnableWebTransport {
		n := h3SettingEncodedLen(H3SettingEnableWebTransport, 1)
		if n < 0 {
			return 0, false
		}
		need += n
	}
	if s.H3Datagram {
		n := h3SettingEncodedLen(H3SettingH3Datagram, 1)
		if n < 0 {
			return 0, false
		}
		need += n
	}
	if need > len(dst) {
		return 0, false
	}

	tmp := dst[:0:len(dst)]
	if s.QpackMaxTableCapacity > 0 {
		tmp = appendH3Setting(tmp, H3SettingQpackMaxTableCapacity, s.QpackMaxTableCapacity)
	}
	if s.HasMaxFieldSectionSize || s.MaxFieldSectionSize != 0 {
		tmp = appendH3Setting(tmp, H3SettingMaxFieldSectionSize, s.MaxFieldSectionSize)
	}
	if s.QpackBlockedStreams > 0 {
		tmp = appendH3Setting(tmp, H3SettingQpackBlockedStreams, s.QpackBlockedStreams)
	}
	if s.EnableWebTransport {
		tmp = appendH3Setting(tmp, H3SettingEnableWebTransport, 1)
	}
	if s.H3Datagram {
		tmp = appendH3Setting(tmp, H3SettingH3Datagram, 1)
	}

	return len(tmp), true
}

func h3SettingEncodedLen(id H3Setting, val uint64) int {
	idLen := VarintLen(uint64(id))
	valLen := VarintLen(val)
	if idLen < 0 || valLen < 0 {
		return -1
	}
	return idLen + valLen
}

func appendH3Setting(dst []byte, id H3Setting, val uint64) []byte {
	dst = AppendVarint(dst, uint64(id))
	return AppendVarint(dst, val)
}

// ParseH3Settings decodes HTTP/3 SETTINGS from data.
func ParseH3Settings(data []byte) (H3Settings, error) {
	var s H3Settings
	off := 0
	for off < len(data) {
		id, n := ConsumeVarint(data[off:])
		if n == 0 {
			return s, ErrFrameTruncated
		}
		off += n
		val, n := ConsumeVarint(data[off:])
		if n == 0 {
			return s, ErrFrameTruncated
		}
		off += n

		// RFC 9114 §7.2.4.1: HTTP/2 settings with no HTTP/3 equivalent
		// are reserved. Receipt MUST be treated as H3_SETTINGS_ERROR.
		if id == 0x02 || id == 0x03 || id == 0x04 || id == 0x05 {
			return s, ErrH3SettingsReserved
		}
		switch H3Setting(id) {
		case H3SettingQpackMaxTableCapacity:
			s.QpackMaxTableCapacity = val
		case H3SettingMaxFieldSectionSize:
			s.MaxFieldSectionSize, s.HasMaxFieldSectionSize = val, true
		case H3SettingQpackBlockedStreams:
			s.QpackBlockedStreams = val
		case H3SettingEnableWebTransport:
			if val > 1 {
				return s, ErrFrameEncoding
			}
			s.EnableWebTransport = val == 1
		case H3SettingH3Datagram:
			if val > 1 {
				return s, ErrFrameEncoding
			}
			s.H3Datagram = val == 1
		}
		// Unknown settings are ignored per RFC 9114 §7.2.4.1.
	}
	return s, nil
}
