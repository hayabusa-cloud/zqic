// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// CryptoState manages per-space CRYPTO frame reassembly per RFC 9000 §7.
// CRYPTO frames carry TLS handshake data and are ordered per encryption
// level (Initial, Handshake, Application).
type CryptoState struct {
	ring *RingBuffer
}

// NewCryptoState creates a CRYPTO receive window of bufCap bytes.
// Fragments within the window may arrive in any order. The constructor
// panics if bufCap is not a positive power of two.
func NewCryptoState(bufCap int) *CryptoState {
	return &CryptoState{ring: newReceiveRing(bufCap)}
}

// Write inserts data at its absolute CRYPTO offset. Matching retransmissions
// are accepted. A conflict with a resident byte returns ErrOverlap. A range
// past the receive window returns ErrOutOfWindow.
func (cs *CryptoState) Write(offset uint64, data []byte) error {
	if !streamDataRangeOK(offset, uint64(len(data))) {
		return ErrOutOfWindow
	}
	if read := cs.ring.ReadOffset(); offset < read {
		if cs.ring.acceptedPrefixConflicts(offset, data) {
			return ErrOverlap
		}
		consumed := read - offset
		if consumed >= uint64(len(data)) {
			return nil
		}
		offset += consumed
		data = data[consumed:]
	}
	return cs.ring.Insert(offset, data)
}

// Read consumes the contiguous prefix at ReadOffset. It returns nil if
// the next byte is missing. A prefix can end inside a TLS message.
// The returned bytes are read-only and borrow ring storage until the next write.
func (cs *CryptoState) Read() []byte {
	data := cs.ring.Peek()
	if len(data) == 0 {
		return nil
	}
	cs.ring.Advance(uint64(len(data)))
	return data
}

// ReadOffset returns the current read offset.
func (cs *CryptoState) ReadOffset() uint64 {
	return cs.ring.ReadOffset()
}

// EncodeCryptoFrame encodes a CRYPTO frame into buf. The data may overlap buf.
// Returns the number of bytes written, or 0 if the frame is invalid or too large.
func EncodeCryptoFrame(buf []byte, offset uint64, data []byte) int {
	need := CryptoFrameSize(offset, len(data))
	if need < 0 || len(buf) < need {
		return 0
	}
	copy(buf[need-len(data):need], data)
	buf[0] = byte(FrameCrypto)
	off := 1 + appendVarintAt(buf[1:], offset)
	appendVarintAt(buf[off:], uint64(len(data)))
	return need
}

// CryptoFrameSize returns the encoded size of a CRYPTO frame, or -1 if the
// data range is invalid or the size exceeds the largest int.
func CryptoFrameSize(offset uint64, dataLen int) int {
	if !streamDataRangeOK(offset, uint64(dataLen)) {
		return -1
	}
	return encodedFrameSize(1+VarintLen(offset)+VarintLen(uint64(dataLen)), dataLen)
}
