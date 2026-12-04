// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "encoding/binary"

// Variable-length integer encoding per RFC 9000 §16.
//
// The two most-significant bits of the first byte encode the length:
//   - 00 → 1 byte  (6-bit value,  0–63)
//   - 01 → 2 bytes (14-bit value, 0–16383)
//   - 10 → 4 bytes (30-bit value, 0–1073741823)
//   - 11 → 8 bytes (62-bit value, 0–4611686018427387903)

// MaxVarint is the maximum value representable as a QUIC variable-length integer.
const MaxVarint = (1 << 62) - 1

// VarintLen returns the encoded length in bytes for a given value.
// Returns -1 if v exceeds the 62-bit range.
func VarintLen(v uint64) int {
	switch {
	case v <= 63:
		return 1
	case v <= 16383:
		return 2
	case v <= 1073741823:
		return 4
	case v <= MaxVarint:
		return 8
	default:
		return -1
	}
}

// AppendVarint appends a variable-length integer to dst. It panics
// if v exceeds the 62-bit range.
func AppendVarint(dst []byte, v uint64) []byte {
	switch {
	case v <= 63:
		return append(dst, byte(v))
	case v <= 16383:
		return binary.BigEndian.AppendUint16(dst, uint16(v)|0x4000)
	case v <= 1073741823:
		return binary.BigEndian.AppendUint32(dst, uint32(v)|0x80000000)
	case v <= MaxVarint:
		return binary.BigEndian.AppendUint64(dst, v|0xc000000000000000)
	default:
		panic("zqic: varint value exceeds 62-bit range")
	}
}

// ConsumeVarint reads a variable-length integer from b. It returns the
// decoded value and the number of bytes consumed, or (0, 0) if b is
// too short.
func ConsumeVarint(b []byte) (uint64, int) {
	if len(b) == 0 {
		return 0, 0
	}
	prefix := b[0] >> 6
	length := 1 << prefix
	if len(b) < length {
		return 0, 0
	}
	switch length {
	case 1:
		return uint64(b[0] & 0x3f), 1
	case 2:
		return uint64(binary.BigEndian.Uint16(b[:2]) & 0x3fff), 2
	case 4:
		return uint64(binary.BigEndian.Uint32(b[:4]) & 0x3fffffff), 4
	case 8:
		return binary.BigEndian.Uint64(b[:8]) & 0x3fffffffffffffff, 8
	}
	return 0, 0
}

// consumeVarintBytes borrows a field with a varint length prefix. A complete
// field consumes at least its prefix, even when its payload is empty.
func consumeVarintBytes(b []byte) ([]byte, int) {
	length, n := ConsumeVarint(b)
	if n == 0 || length > uint64(len(b)-n) {
		return nil, 0
	}
	end := n + int(length)
	return b[n:end:end], end
}
