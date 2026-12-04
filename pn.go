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

	recvFloor      int64
	recvFloorValid bool
	recvRanges     [maxLocalACKRanges]ResolvedRange
	nRecvRanges    int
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
	if pn < 0 || pn > MaxVarint || (s.recvFloorValid && pn <= s.recvFloor) {
		return false
	}
	if !s.recordRecvRange(pn) {
		return false
	}
	if pn > s.LargestRecv {
		s.LargestRecv = pn
	}
	return true
}

func (s *PNState) recordRecvRange(pn int64) bool {
	if s.nRecvRanges == 0 {
		s.recvRanges[0] = ResolvedRange{Largest: pn, Smallest: pn}
		s.nRecvRanges = 1
		return true
	}

	for i := 0; i < s.nRecvRanges; i++ {
		r := s.recvRanges[i]
		if pn >= r.Smallest && pn <= r.Largest {
			return false
		}
		if pn == r.Largest+1 {
			s.recvRanges[i].Largest = pn
			s.mergeRecvRangeUp(i)
			return true
		}
		if pn+1 == r.Smallest {
			s.recvRanges[i].Smallest = pn
			s.mergeRecvRangeDown(i)
			return true
		}
	}

	insertAt := s.nRecvRanges
	for i := 0; i < s.nRecvRanges; i++ {
		if pn > s.recvRanges[i].Largest {
			insertAt = i
			break
		}
	}
	if s.nRecvRanges < len(s.recvRanges) {
		copy(s.recvRanges[insertAt+1:], s.recvRanges[insertAt:s.nRecvRanges])
		s.nRecvRanges++
	} else if insertAt == s.nRecvRanges {
		return false
	} else {
		s.advanceRecvFloor(s.recvRanges[s.nRecvRanges-1].Largest)
		copy(s.recvRanges[insertAt+1:], s.recvRanges[insertAt:s.nRecvRanges-1])
	}
	s.recvRanges[insertAt] = ResolvedRange{Largest: pn, Smallest: pn}
	return true
}

func (s *PNState) mergeRecvRangeUp(i int) {
	if i == 0 {
		return
	}
	prev := &s.recvRanges[i-1]
	cur := s.recvRanges[i]
	if prev.Smallest == cur.Largest+1 {
		prev.Smallest = cur.Smallest
		copy(s.recvRanges[i:], s.recvRanges[i+1:s.nRecvRanges])
		s.nRecvRanges--
		s.recvRanges[s.nRecvRanges] = ResolvedRange{}
	}
}

func (s *PNState) mergeRecvRangeDown(i int) {
	if i+1 >= s.nRecvRanges {
		return
	}
	cur := &s.recvRanges[i]
	next := s.recvRanges[i+1]
	if cur.Smallest == next.Largest+1 {
		cur.Smallest = next.Smallest
		copy(s.recvRanges[i+1:], s.recvRanges[i+2:s.nRecvRanges])
		s.nRecvRanges--
		s.recvRanges[s.nRecvRanges] = ResolvedRange{}
	}
}

func (s *PNState) advanceRecvFloor(pn int64) {
	if !s.recvFloorValid || pn > s.recvFloor {
		s.recvFloor = pn
		s.recvFloorValid = true
	}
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
