// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// ConnID represents a QUIC connection ID per RFC 9000 §5.1.
// Connection IDs are variable-length (0–20 bytes).
type ConnID struct {
	b   [20]byte
	len uint8
}

// NewConnID creates a connection ID from the given bytes.
// Returns ErrCIDLength if length exceeds 20.
func NewConnID(b []byte) (ConnID, error) {
	if len(b) > 20 {
		return ConnID{}, ErrCIDLength
	}
	var cid ConnID
	cid.len = uint8(len(b))
	copy(cid.b[:], b)
	return cid, nil
}

// Bytes returns the connection ID as a byte slice.
func (cid ConnID) Bytes() []byte {
	return cid.b[:cid.len]
}

// Len returns the length of the connection ID.
func (cid ConnID) Len() int {
	return int(cid.len)
}

// Equal returns true if two connection IDs are identical.
func (cid ConnID) Equal(other ConnID) bool {
	if cid.len != other.len {
		return false
	}
	for i := uint8(0); i < cid.len; i++ {
		if cid.b[i] != other.b[i] {
			return false
		}
	}
	return true
}
