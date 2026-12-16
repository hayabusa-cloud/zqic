// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "encoding/binary"

// QPACK field section encoder and decoder per RFC 9204 §4.5.
// Supports static table references and literal representations.
// Dynamic table references require encoder/decoder stream synchronization.

// QpackEncoder encodes HTTP field sections into QPACK wire format.
type QpackEncoder struct {
	dynTable *QpackDynTable
}

// NewQpackEncoder creates a QPACK encoder with the given dynamic table capacity.
func NewQpackEncoder(dynTableCap int) *QpackEncoder {
	return &QpackEncoder{
		dynTable: NewQpackDynTable(dynTableCap),
	}
}

// EncodeFieldSection writes a static QPACK field section. If the complete
// section does not fit, it returns zero and preserves dst.
func (enc *QpackEncoder) EncodeFieldSection(dst []byte, fields []QpackEntry) int {
	if len(dst) < 2 {
		return 0
	}
	remaining := uint64(len(dst) - 2)
	for _, field := range fields {
		n := staticFieldLine(field).size()
		if n > remaining {
			return 0
		}
		remaining -= n
	}

	dst[0], dst[1] = 0, 0 // Required Insert Count and Delta Base
	off := 2
	for _, field := range fields {
		off += staticFieldLine(field).write(dst[off:])
	}
	return off
}

// A static field line has one prefixed integer followed, for literals, by
// the name bytes (when present) and a length-prefixed value.
type qpackFieldLine struct {
	prefix int
	flags  byte
	arg    int
	name   string
	value  string
}

func staticFieldLine(f QpackEntry) qpackFieldLine {
	nameIdx, exact := qpackStaticIndices(f.Name, f.Value)
	if exact >= 0 {
		return qpackFieldLine{prefix: 6, flags: 0xc0, arg: exact}
	}
	if nameIdx >= 0 {
		return qpackFieldLine{prefix: 4, flags: 0x50, arg: nameIdx, value: f.Value}
	}
	return qpackFieldLine{prefix: 3, flags: 0x20, arg: len(f.Name), name: f.Name, value: f.Value}
}

func qpackIntSize(value, prefix int) int {
	limit := 1<<prefix - 1
	if value < limit {
		return 1
	}
	n := 2
	for value -= limit; value >= 128; value >>= 7 {
		n++
	}
	return n
}

func (f qpackFieldLine) size() uint64 {
	n := uint64(qpackIntSize(f.arg, f.prefix))
	if f.prefix != 6 {
		n += uint64(len(f.name)) + uint64(qpackIntSize(len(f.value), 7)) + uint64(len(f.value))
	}
	return n
}

func (f qpackFieldLine) write(dst []byte) int {
	dst[0] = f.flags
	n := QpackPrefixInt(dst, f.arg, f.prefix)
	if f.prefix != 6 {
		n += copy(dst[n:], f.name)
		dst[n] = 0 // value string without Huffman coding
		n += QpackPrefixInt(dst[n:], len(f.value), 7)
		n += copy(dst[n:], f.value)
	}
	return n
}

// QpackDecoder decodes QPACK field sections.
type QpackDecoder struct {
	dynTable *QpackDynTable
}

// NewQpackDecoder creates a QPACK decoder.
func NewQpackDecoder(dynTableCap int) *QpackDecoder {
	return &QpackDecoder{
		dynTable: NewQpackDynTable(dynTableCap),
	}
}

// DecodeFieldSection decodes a QPACK encoded field section.
// Calls emit for each decoded field line.
// Returns the number of bytes consumed or an error.
func (dec *QpackDecoder) DecodeFieldSection(data []byte, emit func(QpackEntry)) (int, error) {
	off, err := fieldSectionPrefix(data)
	if err != nil {
		return off, err
	}
	for off < len(data) {
		name, value, used, err := qpackField(data[off:])
		if err != nil {
			return off, err
		}
		n, err := name.stringValue()
		if err != nil {
			return off, err
		}
		v, err := value.stringValue()
		if err != nil {
			return off, err
		}
		emit(QpackEntry{Name: n, Value: v})
		off += used
	}
	return off, nil
}

// Static table strings and borrowed literals can be examined without first
// materializing the entire field section as Go strings.
type qpackText struct {
	static  string
	literal []byte
	huffman bool
}

// pushFieldSection owns an unambiguous sequence of decoded names and values.
// Small sections stay inline. A live slot reuses its larger buffer.
type pushFieldSection struct {
	inline [128]byte
	spill  []byte
	length int
}

func (s *pushFieldSection) bytes() []byte {
	if s.spill != nil {
		return s.spill
	}
	return s.inline[:s.length]
}

func (s *pushFieldSection) decode(encoded []byte) bool {
	off, err := fieldSectionPrefix(encoded)
	if err != nil {
		return false
	}
	dst := s.bytes()[:0]
	for off < len(encoded) {
		name, value, n, err := qpackField(encoded[off:])
		if err != nil {
			return false
		}
		dst, err = name.appendCounted(dst)
		if err != nil {
			return false
		}
		dst, err = value.appendCounted(dst)
		if err != nil {
			return false
		}
		off += n
	}
	s.length = len(dst)
	if s.spill != nil || s.length > len(s.inline) {
		s.spill = dst
	}
	return true
}

func (v qpackText) appendCounted(dst []byte) ([]byte, error) {
	start := len(dst)
	dst = binary.LittleEndian.AppendUint64(dst, 0)
	var err error
	switch {
	case v.huffman:
		err = walkHuffman(v.literal, func(b byte) { dst = append(dst, b) })
	case v.literal != nil:
		dst = append(dst, v.literal...)
	default:
		dst = append(dst, v.static...)
	}
	binary.LittleEndian.PutUint64(dst[start:], uint64(len(dst)-start-8))
	return dst, err
}

func (v qpackText) stringValue() (string, error) {
	if v.literal == nil {
		return v.static, nil
	}
	if v.huffman {
		return decodeHuffmanString(v.literal)
	}
	return string(v.literal), nil
}

// prefix copies at most len(dst) bytes and reports the full decoded length.
func (v qpackText) prefix(dst []byte) (int, error) {
	if v.literal == nil {
		copy(dst, v.static)
		return len(v.static), nil
	}
	if !v.huffman {
		copy(dst, v.literal)
		return len(v.literal), nil
	}
	n := 0
	err := walkHuffman(v.literal, func(b byte) {
		if n < len(dst) {
			dst[n] = b
		}
		n++
	})
	return n, err
}

func fieldSectionPrefix(data []byte) (int, error) {
	if len(data) < 2 {
		return 0, ErrFrameTruncated
	}

	reqInsertCnt, off := QpackConsumePrefixInt(data, 8)
	if off == 0 {
		return 0, ErrFrameTruncated
	}
	_, n := QpackConsumePrefixInt(data[off:], 7)
	if n == 0 {
		return 0, ErrFrameTruncated
	}
	// With zero required inserts, a set sign gives Base = -1 - Delta Base (RFC 9204 §4.5.1.2).
	if reqInsertCnt != 0 || data[off]&0x80 != 0 {
		return off + n, ErrFrameType
	}
	return off + n, nil
}

func qpackField(data []byte) (name, value qpackText, consumed int, err error) {
	b := data[0]
	switch {
	case b&0x80 != 0:
		idx, n := QpackConsumePrefixInt(data, 6)
		if n == 0 {
			return name, value, 0, ErrFrameTruncated
		}
		e, ok := QpackStaticGet(idx)
		if b&0x40 == 0 || !ok {
			return name, value, 0, ErrFrameType
		}
		return qpackText{static: e.Name}, qpackText{static: e.Value}, n, nil
	case b&0x40 != 0:
		idx, n := QpackConsumePrefixInt(data, 4)
		if n == 0 {
			return name, value, 0, ErrFrameTruncated
		}
		e, ok := QpackStaticGet(idx)
		if b&0x10 == 0 || !ok {
			return name, value, 0, ErrFrameType
		}
		name, consumed = qpackText{static: e.Name}, n
	case b&0x20 != 0:
		name, consumed, err = qpackLiteral(data, 3)
		if err != nil {
			return
		}
	default:
		return name, value, 0, ErrFrameType
	}
	value, n, err := qpackLiteral(data[consumed:], 7)
	return name, value, consumed + n, err
}

func qpackLiteral(data []byte, prefix int) (qpackText, int, error) {
	slen, n := QpackConsumePrefixInt(data, prefix)
	if n == 0 || slen < 0 || slen > len(data)-n {
		return qpackText{}, 0, ErrFrameTruncated
	}
	return qpackText{literal: data[n : n+slen], huffman: data[0]&(1<<prefix) != 0}, n + slen, nil
}

// responseStatus reads the HTTP control field while validating the QPACK
// section. Literal names and values, including Huffman strings, stay borrowed.
func responseStatus(data []byte) (int, H3Error) {
	off, err := fieldSectionPrefix(data)
	if err != nil {
		return 0, QpackDecompressionFailed
	}
	status := 0
	var malformed bool
	for first := true; off < len(data); first = false {
		name, value, used, err := qpackField(data[off:])
		if err != nil {
			return 0, QpackDecompressionFailed
		}
		off += used
		var key [7]byte
		n, err := name.prefix(key[:])
		if err != nil {
			return 0, QpackDecompressionFailed
		}
		// Only a leading :status is allowed. Finish decoding even after a
		// message error so a QPACK failure still takes precedence.
		if !first || n != len(key) || string(key[:]) != ":status" {
			if key[0] == ':' {
				malformed = true
			}
			if _, err := value.prefix(nil); err != nil {
				return 0, QpackDecompressionFailed
			}
			continue
		}
		var digits [3]byte
		n, err = value.prefix(digits[:])
		if err != nil {
			return 0, QpackDecompressionFailed
		}
		if n != len(digits) || digits[0] < '1' || digits[0] > '5' ||
			digits[1] < '0' || digits[1] > '9' || digits[2] < '0' || digits[2] > '9' {
			malformed = true
		} else {
			status = int(digits[0]-'0')*100 + int(digits[1]-'0')*10 + int(digits[2]-'0')
		}
	}
	if malformed {
		return 0, H3MessageError
	}
	return status, 0
}
