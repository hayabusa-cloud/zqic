// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "slices"

// WTSessionState represents the state of a WebTransport session.
type WTSessionState uint8

const (
	WTSessionConnecting WTSessionState = iota
	WTSessionOpen
	WTSessionDraining
	WTSessionClosed
)

const maxWTQuarterStreamID = MaxVarint >> 2

// WTSession tracks active data streams for one WebTransport CONNECT request.
// The HTTP/3 owner negotiates the session and serializes its transitions.
type WTSession struct {
	SessionID uint64
	State     WTSessionState

	streams [2][]uint64 // active stream IDs by StreamType
	limits  [2]int
}

// NewWTSession creates a connecting session for a client-initiated bidirectional
// CONNECT stream. An invalid ID returns nil. A positive limit caps the number
// of active streams of that direction. A nonpositive limit leaves it uncapped.
func NewWTSession(sessionID uint64, maxBidi, maxUni int) *WTSession {
	if !validWTSessionID(sessionID) {
		return nil
	}
	return &WTSession{
		SessionID: sessionID,
		State:     WTSessionConnecting,
		limits:    [2]int{StreamBidi: maxBidi, StreamUni: maxUni},
	}
}

// Open transitions the session from Connecting to Open.
// Returns false if the session is not in Connecting state.
func (s *WTSession) Open() bool {
	if s.State != WTSessionConnecting {
		return false
	}
	s.State = WTSessionOpen
	return true
}

// Close transitions the session to Closed and clears associated streams.
func (s *WTSession) Close() {
	s.State = WTSessionClosed
	s.streams = [2][]uint64{}
}

// Drain transitions the session to Draining (graceful shutdown).
// Returns false if not in Open state.
func (s *WTSession) Drain() bool {
	if s.State != WTSessionOpen {
		return false
	}
	s.State = WTSessionDraining
	return true
}

// AddBidiStream associates a fresh bidirectional data stream with this open
// session. An invalid ID, the CONNECT stream, a duplicate or a full limit returns false.
func (s *WTSession) AddBidiStream(streamID uint64) bool {
	return s.addStream(streamID, StreamBidi)
}

// AddUniStream associates a fresh unidirectional data stream with this open
// session. An invalid ID, a duplicate or a full limit returns false.
func (s *WTSession) AddUniStream(streamID uint64) bool {
	return s.addStream(streamID, StreamUni)
}

func (s *WTSession) addStream(id uint64, direction StreamType) bool {
	if s.State != WTSessionOpen || id > MaxVarint || id == s.SessionID || StreamID(id).Type() != direction {
		return false
	}
	active := s.streams[direction]
	limit := s.limits[direction]
	if (limit > 0 && len(active) >= limit) || slices.Contains(active, id) {
		return false
	}
	s.streams[direction] = append(active, id)
	return true
}

// RemoveStream releases an active stream's slot. An unknown ID has no effect.
func (s *WTSession) RemoveStream(streamID uint64) {
	direction := StreamID(streamID).Type()
	active := s.streams[direction]
	if i := slices.Index(active, streamID); i >= 0 {
		last := len(active) - 1
		active[i] = active[last]
		s.streams[direction] = active[:last]
	}
}

// BidiStreamCount returns the number of active bidirectional streams.
func (s *WTSession) BidiStreamCount() int { return len(s.streams[StreamBidi]) }

// UniStreamCount returns the number of active unidirectional streams.
func (s *WTSession) UniStreamCount() int { return len(s.streams[StreamUni]) }

// EncodeWTUniStreamHeader writes the WebTransport unidirectional stream
// header: stream type varint (0x54) + session ID varint.
// Returns the number of bytes written, or 0 if dst is too small or
// sessionID is invalid.
func EncodeWTUniStreamHeader(dst []byte, sessionID uint64) int {
	need := WTSessionSize(sessionID)
	if need < 0 || len(dst) < need {
		return 0
	}
	off := appendVarintAt(dst, uint64(H3StreamWebTransUni))
	off += appendVarintAt(dst[off:], sessionID)
	return off
}

// ParseWTUniStreamHeader parses the session ID after the caller consumes
// the entire 0x54 stream-type varint.
// Returns (sessionID, bytesConsumed), or (0, 0) for invalid input.
func ParseWTUniStreamHeader(data []byte) (uint64, int) {
	sessionID, n := ConsumeVarint(data)
	if n == 0 || !validWTSessionID(sessionID) {
		return 0, 0
	}
	return sessionID, n
}

// EncodeWTDatagram writes a WebTransport datagram header (quarter-stream-ID)
// followed by the payload. The payload may overlap dst.
// Returns the number of bytes written, or 0 if dst is too small or
// sessionID is invalid.
func EncodeWTDatagram(dst []byte, sessionID uint64, payload []byte) int {
	need := WTDatagramSize(sessionID, len(payload))
	if need < 0 || need > len(dst) {
		return 0
	}
	copy(dst[need-len(payload):need], payload)
	appendVarintAt(dst, sessionID/4)
	return need
}

// ParseWTDatagram extracts the session ID and payload from a WebTransport
// DATAGRAM frame payload. Returns (sessionID, payload, bytesConsumed),
// or (0, nil, 0) for invalid input. The payload borrows data and has capacity
// equal to its length.
func ParseWTDatagram(data []byte) (uint64, []byte, int) {
	quarterID, n := ConsumeVarint(data)
	if n == 0 || quarterID > maxWTQuarterStreamID {
		return 0, nil, 0
	}
	sessionID := quarterID * 4
	return sessionID, data[n:len(data):len(data)], len(data)
}

func validWTSessionID(sessionID uint64) bool {
	return sessionID <= MaxVarint && isH3RequestStreamID(sessionID)
}

// WTSessionSize returns the encoded size of a WebTransport unidirectional
// stream header for the given session ID.
// Returns -1 if sessionID is invalid.
func WTSessionSize(sessionID uint64) int {
	if !validWTSessionID(sessionID) {
		return -1
	}
	return VarintLen(uint64(H3StreamWebTransUni)) + VarintLen(sessionID)
}

// WTDatagramSize returns the size of the quarter-stream ID and the payload.
// It returns -1 if sessionID or payloadLen is invalid or if the total exceeds
// the largest int.
func WTDatagramSize(sessionID uint64, payloadLen int) int {
	if !validWTSessionID(sessionID) || uint64(payloadLen) > MaxVarint {
		return -1
	}
	return encodedFrameSize(VarintLen(sessionID/4), payloadLen)
}
