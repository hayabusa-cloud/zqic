// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// PacketNumberSpace identifies the three QUIC packet number spaces
// per RFC 9000 §17.2.
type PacketNumberSpace uint8

const (
	PNSpaceInitial PacketNumberSpace = iota
	PNSpaceHandshake
	PNSpaceApplication
)

// PNState tracks per-space packet number state.
type PNState struct {
	LargestRecv  int64 // largest received PN, -1 if none
	LargestSent  int64 // next PN to send
	LargestAcked int64 // largest PN acknowledged by peer, -1 if none

	received packetHistory
}

// NewPNState initializes a packet number state.
func NewPNState() PNState {
	return PNState{
		LargestRecv:  -1,
		LargestSent:  0,
		LargestAcked: -1,
	}
}

// RecordRecv records a newly received packet number. It returns false
// for duplicate, too-old, or invalid packet numbers.
func (s *PNState) RecordRecv(pn int64) bool {
	if !s.received.record(pn) {
		return false
	}
	if pn > s.LargestRecv {
		s.LargestRecv = pn
	}
	return true
}

// packetHistory keeps the highest disjoint runs in descending order. Packet
// admission precedes frame processing. An ACK can report a packet only after
// processing finishes, so each view owns a separate history.
type packetHistory struct {
	minPN  int64 // first number still eligible after a range was discarded
	n      int
	ranges [maxLocalACKRanges]ResolvedRange
}

func (h *packetHistory) record(pn int64) bool {
	if pn < h.minPN || pn > MaxVarint {
		return false
	}

	// Stop at the first range that can touch or follow pn.
	i := 0
	for i < h.n && h.ranges[i].Smallest > pn+1 {
		i++
	}
	if i < h.n {
		r := &h.ranges[i]
		switch {
		case pn == r.Largest+1:
			r.Largest = pn
			return true
		case pn < r.Smallest:
			// Only a downward extension can bridge two runs. An
			// adjacent higher run would have stopped the search first.
			r.Smallest = pn
			if i+1 < h.n && h.ranges[i+1].Largest+1 == pn {
				r.Smallest = h.ranges[i+1].Smallest
				copy(h.ranges[i+1:], h.ranges[i+2:h.n])
				h.n--
				h.ranges[h.n] = ResolvedRange{}
			}
			return true
		case pn <= r.Largest:
			return false
		}
	}

	if h.n < len(h.ranges) {
		h.n++
	} else if i == h.n {
		return false // no room, but a later arrival might connect this packet
	} else {
		// Never accept a packet from a discarded range again (RFC 9000 §13.2.3).
		h.minPN = h.ranges[h.n-1].Largest + 1
	}
	copy(h.ranges[i+1:], h.ranges[i:h.n-1])
	h.ranges[i] = ResolvedRange{Smallest: pn, Largest: pn}
	return true
}

// NextSend returns the next packet number to use and advances the counter.
func (s *PNState) NextSend() int64 {
	pn := s.LargestSent
	s.LargestSent++
	return pn
}

// RecordAck updates the largest acknowledged packet number.
func (s *PNState) RecordAck(pn int64) {
	if pn > s.LargestAcked {
		s.LargestAcked = pn
	}
}

// DecodePacketNumber recovers a full packet number from a truncated
// representation per RFC 9000 §A.3.
func DecodePacketNumber(largestPN int64, truncatedPN int64, pnNbits uint8) int64 {
	expectedPN := largestPN + 1
	pnWin := int64(1) << pnNbits
	pnHwin := pnWin / 2
	pnMask := pnWin - 1

	candidatePN := (expectedPN &^ pnMask) | truncatedPN
	if candidatePN <= expectedPN-pnHwin && candidatePN+pnWin < (1<<62) {
		return candidatePN + pnWin
	}
	if candidatePN > expectedPN+pnHwin && candidatePN >= pnWin {
		return candidatePN - pnWin
	}
	return candidatePN
}

// EncodePacketNumberLen returns the minimum number of bytes needed to
// encode pn given the largest acknowledged PN, per RFC 9000 §17.1.
func EncodePacketNumberLen(pn int64, largestAcked int64) uint8 {
	numUnacked := pn - largestAcked
	switch {
	case numUnacked < 0x80:
		return 1
	case numUnacked < 0x8000:
		return 2
	case numUnacked < 0x800000:
		return 3
	default:
		return 4
	}
}
