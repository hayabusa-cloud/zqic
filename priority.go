// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// H3Priority represents HTTP/3 Extensible Priority parameters per
// RFC 9218 §4. Urgency ranges from 0 (highest) to 7 (lowest).
// Incremental indicates whether the resource can be delivered in
// chunks interleaved with other streams.
type H3Priority struct {
	Urgency     uint8
	Incremental bool
}

// DefaultH3Priority returns the default priority per RFC 9218 §4:
// urgency=3, incremental=false.
func DefaultH3Priority() H3Priority {
	return H3Priority{Urgency: 3, Incremental: false}
}

// ParseH3Priority reads the RFC 9218 priority dictionary. Missing or
// unusable members take their defaults. A malformed field returns the defaults.
func ParseH3Priority(data []byte) H3Priority {
	priority, _ := parseH3Priority(data)
	return priority
}

// MarshalH3Priority encodes the priority as a Structured Field Dictionary
// value suitable for the Priority header. Returns the number of bytes
// written into dst, or 0 if dst is too small.
func MarshalH3Priority(dst []byte, p H3Priority) int {
	if p.Urgency > 7 {
		p.Urgency = 7
	}
	need := 3 // "u=N"
	if p.Incremental {
		need = 9 // "u=N, i=?1"
	}
	if len(dst) < need {
		return 0
	}
	off := 0
	dst[off] = 'u'
	off++
	dst[off] = '='
	off++
	dst[off] = '0' + p.Urgency
	off++
	if p.Incremental {
		dst[off] = ','
		off++
		dst[off] = ' '
		off++
		dst[off] = 'i'
		off++
		dst[off] = '='
		off++
		dst[off] = '?'
		off++
		dst[off] = '1'
		off++
	}
	return off
}

// H3PriorityUpdateFrame represents a PRIORITY_UPDATE frame per
// RFC 9218 §7.1-7.2.
type H3PriorityUpdateFrame struct {
	ElementID uint64 // stream ID for request, push ID for push
	Priority  []byte // Priority Field Value (structured header)
}

// ParseH3PriorityUpdate decodes a PRIORITY_UPDATE frame payload
// (after the H3 frame header). elementID is a varint followed by
// the Priority Field Value consuming the rest of the payload.
func ParseH3PriorityUpdate(data []byte) (H3PriorityUpdateFrame, error) {
	var f H3PriorityUpdateFrame
	id, n := ConsumeVarint(data)
	if n == 0 {
		return f, ErrFrameTruncated
	}
	f.ElementID = id
	f.Priority = data[n:]
	return f, nil
}

// EncodeH3PriorityUpdate writes a PRIORITY_UPDATE frame (header +
// payload) into dst. Returns the number of bytes written, or 0 if dst
// is too small or a varint operand is outside the QUIC 62-bit range.
func EncodeH3PriorityUpdate(dst []byte, ft H3FrameType, f H3PriorityUpdateFrame) int {
	ftLen := VarintLen(uint64(ft))
	idLen := VarintLen(f.ElementID)
	if ftLen < 0 || idLen < 0 {
		return 0
	}
	priorityLen := len(f.Priority)
	payloadSize := idLen + priorityLen
	if payloadSize < priorityLen || uint64(payloadSize) > MaxVarint {
		return 0
	}
	payloadLen := VarintLen(uint64(payloadSize))
	if payloadLen < 0 {
		return 0
	}
	headerLen := ftLen + payloadLen
	if payloadSize > len(dst) || headerLen > len(dst)-payloadSize {
		return 0
	}
	buf := dst[:0:len(dst)]
	buf = AppendVarint(buf, uint64(ft))
	buf = AppendVarint(buf, uint64(payloadSize))
	buf = AppendVarint(buf, f.ElementID)
	buf = append(buf, f.Priority...)
	return len(buf)
}
