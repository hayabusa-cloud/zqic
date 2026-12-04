// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"

	"code.hybscloud.com/iox"
)

// Frame represents a decoded QUIC frame. ParseFrame borrows Data, ReasonPhrase,
// ConnID and any ACK pairs beyond its inline storage from the input. Keep the
// input unchanged while reading the frame. Each slice ends at its field boundary.
type Frame struct {
	Type              FrameType
	StreamID          uint64
	Offset            uint64
	Length            uint64
	Data              []byte
	Fin               bool
	datagramHeaderLen uint8
	ackExtraOffset    uint16 // into Data, after four varints and 31 pairs (at most 528 bytes)

	// ACK fields
	LargestAcked        uint64
	AckDelay            uint64
	ReorderingThreshold uint64
	AckRanges           []AckRange
	AckRangeCount       int
	ackRanges           [maxLocalACKRanges]AckRange

	// ACK-ECN fields
	ECT0  uint64
	ECT1  uint64
	ECNCE uint64

	// RESET_STREAM / STOP_SENDING
	ErrorCode uint64
	FinalSize uint64

	// CONNECTION_CLOSE / APPLICATION_CLOSE
	ReasonPhrase []byte
	FrameTypeVal uint64

	// NEW_CONNECTION_ID
	Sequence    uint64
	RetirePrior uint64
	ConnID      []byte
	ResetToken  [16]byte

	// PATH_CHALLENGE / PATH_RESPONSE
	PathData [8]byte
}

// AckRange represents a gap+ack range pair in an ACK frame.
type AckRange struct {
	Gap   uint64
	Range uint64
}

// NumAckRanges returns the number of raw ACK ranges in f.
func (f *Frame) NumAckRanges() int {
	if f.AckRangeCount > 0 {
		return f.AckRangeCount
	}
	return len(f.AckRanges)
}

// AckRange returns the i-th raw ACK range. The caller must pass a valid index.
// Beyond the inline prefix it scans the borrowed pairs. Use RawAckRanges
// to visit the whole frame in a single pass.
func (f *Frame) AckRange(i int) AckRange {
	prefix := f.ackRangePrefix()
	if i < len(prefix) {
		return prefix[i]
	}
	for r := range f.RawAckRanges {
		if i == 0 {
			return r
		}
		i--
	}
	panic("zqic: ACK range index outside frame")
}

// RawAckRanges yields the raw ACK ranges in wire order. The first range has
// no gap. Iteration uses constant space for any number of pairs.
func (f *Frame) RawAckRanges(yield func(AckRange) bool) {
	prefix := f.ackRangePrefix()
	for _, r := range prefix {
		if !yield(r) {
			return
		}
	}
	off := int(f.ackExtraOffset)
	if off == 0 || off > len(f.Data) {
		return
	}
	tail := f.Data[off:]
	for i := len(prefix); i < f.NumAckRanges(); i++ {
		r, n := consumeAckRange(tail)
		if n == 0 || !yield(r) {
			return
		}
		tail = tail[n:]
	}
}

func (f *Frame) ackRangePrefix() []AckRange {
	n := f.AckRangeCount
	if n <= 0 {
		return f.AckRanges
	}
	if n > len(f.ackRanges) && n <= len(f.AckRanges) {
		return f.AckRanges[:n]
	}
	return f.ackRanges[:min(n, len(f.ackRanges))]
}

// ParsedFrame projects f into the connection-processing frame carrier.
func (f Frame) ParsedFrame() ParsedFrame {
	pf, _ := f.ParsedFrameChecked()
	return pf
}

func streamDataRangeOK(offset uint64, dataLen uint64) bool {
	return dataLen <= MaxVarint && offset <= MaxVarint-dataLen
}

// encodedFrameSize adds a validated header length to a payload length.
func encodedFrameSize(headerLen, payloadLen int) int {
	if payloadLen < 0 || payloadLen > math.MaxInt-headerLen {
		return -1
	}
	return headerLen + payloadLen
}

func streamLimitCountFrame(ft FrameType) bool {
	switch ft {
	case FrameMaxStreamsBidi, FrameMaxStreamsUni,
		FrameStreamsBlockedBidi, FrameStreamsBlockedUni:
		return true
	}
	return false
}

// ParsedFrameChecked projects f and reports projection-time frame errors.
func (f Frame) ParsedFrameChecked() (ParsedFrame, error) {
	return f.ParsedFrameWithAckStorage(nil)
}

// ParsedFrameWithAckStorage projects f like ParsedFrameChecked. An ACK with
// more than 32 ranges uses storage if its capacity covers f.NumAckRanges().
// Otherwise it allocates the resolved ranges. A result using storage borrows
// it until the caller finishes processing the ACK. Other frames and smaller
// ACKs leave storage untouched, as does a projection error.
func (f Frame) ParsedFrameWithAckStorage(storage []ResolvedRange) (ParsedFrame, error) {
	pf := ParsedFrame{
		Type:              f.Type,
		StreamID:          f.StreamID,
		Offset:            f.Offset,
		Data:              f.Data,
		Fin:               f.Fin,
		DatagramHeaderLen: f.datagramHeaderLen,
		ErrorCode:         f.ErrorCode,
		FinalSize:         f.FinalSize,
		Reason:            f.ReasonPhrase,
		Sequence:          f.Sequence,
		RetirePrior:       f.RetirePrior,
		ResetToken:        f.ResetToken,
	}

	if f.Type.IsStream() && !streamDataRangeOK(f.Offset, uint64(len(f.Data))) {
		pf.Err = ErrFrameEncoding
		return pf, ErrFrameEncoding
	}
	if streamLimitCountFrame(f.Type) && f.StreamID > MaxStreamsLimit {
		pf.Err = ErrFrameEncoding
		return pf, ErrFrameEncoding
	}

	switch f.Type {
	case FrameMaxData, FrameDataBlocked, FrameMaxPathID, FramePathsBlocked:
		pf.MaxData = f.Length
	case FrameMaxStreamData:
		pf.MaxStreamData = f.Length
	case FrameStreamDataBlocked:
		pf.MaxData = f.Length
	case FrameNewConnectionID:
		if len(f.ConnID) == 0 || len(f.ConnID) > 20 || f.RetirePrior > f.Sequence {
			pf.Err = ErrFrameEncoding
			return pf, ErrFrameEncoding
		}
		pf.Data = f.ConnID
	case FrameACKFrequency:
		pf.AckFreqValue = AckFreqFrame{
			SequenceNumber:        f.Sequence,
			AckElicitingThreshold: f.Length,
			RequestMaxAckDelay:    f.AckDelay,
			ReorderingThreshold:   f.ReorderingThreshold,
		}
		pf.HasAckFreq = true
	case FrameACK, FrameACKECN, FramePathACK, FramePathACKECN:
		af, err := f.parsedACKFrame(storage)
		if err != nil {
			pf.Err = err
			return pf, err
		}
		pf.AckFrameValue = af
		pf.HasAckFrame = true
	}

	return pf, nil
}

func (f *Frame) parsedACKFrame(storage []ResolvedRange) (AckFrame, error) {
	count := f.NumAckRanges()
	prefix := f.ackRangePrefix()
	ecn := f.Type == FrameACKECN || f.Type == FramePathACKECN
	if len(prefix) == 0 || f.LargestAcked > MaxVarint || f.AckDelay > MaxVarint {
		return AckFrame{}, ErrFrameEncoding
	}
	if ecn && (f.ECT0 > MaxVarint || f.ECT1 > MaxVarint || f.ECNCE > MaxVarint) {
		return AckFrame{}, ErrFrameEncoding
	}

	af := AckFrame{
		LargestAcked:  int64(f.LargestAcked),
		AckDelay:      int64(f.AckDelay),
		FirstAckRange: int64(prefix[0].Range),
		RangeCount:    count,
	}
	resolved := af.ranges[:]
	if count > len(resolved) {
		// Validate every pair before allocating or writing to caller storage.
		if !f.resolveAckRanges(nil) {
			return AckFrame{}, ErrFrameEncoding
		}
		if cap(storage) < count {
			storage = make([]ResolvedRange, count)
		}
		af.Ranges = storage[:count:count]
		resolved = af.Ranges
	}
	if !f.resolveAckRanges(resolved) {
		return AckFrame{}, ErrFrameEncoding
	}

	if ecn {
		af.setECN(ECNCounts{
			ECT0:  f.ECT0,
			ECT1:  f.ECT1,
			ECNCE: f.ECNCE,
		})
	}

	return af, nil
}

// A nil destination checks all intervals without publishing any of them.
func (f *Frame) resolveAckRanges(dst []ResolvedRange) bool {
	largest := f.LargestAcked
	var smallest uint64
	i := 0
	for r := range f.RawAckRanges {
		if i > 0 {
			if smallest < 2 || r.Gap > smallest-2 {
				return false
			}
			largest = smallest - 2 - r.Gap
		}
		if r.Range > largest {
			return false
		}
		smallest = largest - r.Range
		if dst != nil {
			dst[i] = ResolvedRange{Largest: int64(largest), Smallest: int64(smallest)}
		}
		i++
	}
	return i == f.NumAckRanges()
}

// ParseFrame decodes one QUIC frame from the remaining plaintext of a packet.
// The byte count includes the type and body. A short input returns
// zero bytes consumed and iox.ErrWouldBlock.
func ParseFrame(b []byte) (Frame, int, error) {
	if len(b) == 0 {
		return Frame{}, 0, iox.ErrWouldBlock
	}

	// Read frame type as varint.
	ft, n := ConsumeVarint(b)
	if n == 0 {
		return Frame{}, 0, iox.ErrWouldBlock
	}
	pos := n
	ftype := FrameType(ft)

	switch {
	case ftype == FramePadding || ftype == FramePing:
		return Frame{Type: ftype}, pos, nil

	case ftype == FrameACK || ftype == FrameACKECN:
		return parseACK(b, pos, ftype)

	case ftype == FrameResetStream:
		return parseResetStream(b, pos)

	case ftype == FrameStopSending:
		return parseStopSending(b, pos)

	case ftype == FrameCrypto:
		return parseCrypto(b, pos)

	case ftype == FrameNewToken:
		return parseNewToken(b, pos)

	case ftype.IsStream():
		return parseStream(b, pos, ftype)

	case ftype == FrameMaxData:
		return parseOneVarint(b, pos, ftype)

	case ftype == FrameMaxStreamData:
		return parseTwoVarint(b, pos, ftype)

	case ftype == FrameMaxStreamsBidi || ftype == FrameMaxStreamsUni:
		return parseOneVarint(b, pos, ftype)

	case ftype == FrameDataBlocked:
		return parseOneVarint(b, pos, ftype)

	case ftype == FrameStreamDataBlocked:
		return parseTwoVarint(b, pos, ftype)

	case ftype == FrameStreamsBlockedBidi || ftype == FrameStreamsBlockedUni:
		return parseOneVarint(b, pos, ftype)

	case ftype == FrameNewConnectionID:
		return parseNewConnectionID(b, pos)

	case ftype == FrameRetireConnectionID:
		return parseOneVarint(b, pos, ftype)

	case ftype == FramePathChallenge:
		return parsePathData(b, pos, ftype)

	case ftype == FramePathResponse:
		return parsePathData(b, pos, ftype)

	case ftype == FrameConnectionClose || ftype == FrameApplicationClose:
		return parseConnectionClose(b, pos, ftype)

	case ftype == FrameHandshakeDone || ftype == FrameImmediateACK:
		return Frame{Type: ftype}, pos, nil

	case ftype == FrameDatagram || ftype == FrameDatagramLen:
		return parseDatagram(b, pos, ftype)

	case ftype == FrameACKFrequency:
		return parseACKFrequency(b, pos)

	case ftype == FrameResetStreamAt:
		return parseResetStreamAt(b, pos)

	// Multipath QUIC frames
	case ftype == FramePathAbandon:
		return parsePathAbandon(b, pos)

	case ftype == FramePathStatusBackup || ftype == FramePathStatusAvailable:
		return parsePathStatus(b, pos, ftype)

	case ftype == FrameMaxPathID || ftype == FramePathsBlocked:
		return parseOneVarint(b, pos, ftype)

	case ftype == FramePathACK || ftype == FramePathACKECN:
		return parsePathACK(b, pos, ftype)

	// Address Discovery frames — store raw addr+port in Data
	case ftype == FrameObservedAddressIPv4 || ftype == FrameObservedAddressIPv6:
		return parseObservedAddr(b, pos, ftype)
	}

	return Frame{}, 0, ErrFrameType
}

func parseACK(b []byte, pos int, ft FrameType) (Frame, int, error) {
	f := Frame{Type: ft}
	payloadStart := pos

	// Largest Acknowledged
	v, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.LargestAcked = v
	pos += n

	// ACK Delay
	v, n = ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.AckDelay = v
	pos += n

	// ACK Range Count
	rangeCount, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	pos += n

	// First ACK Range
	firstRange, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	pos += n

	// Each gap+range pair requires at least 2 bytes.
	if rangeCount > uint64(len(b)-pos)/2 {
		return f, 0, iox.ErrWouldBlock
	}
	count := 1 + int(rangeCount)
	f.ackRanges[0] = AckRange{Range: firstRange}
	tailStart := pos
	for i := 1; i < count; i++ {
		r, n := consumeAckRange(b[pos:])
		if n == 0 {
			return f, 0, iox.ErrWouldBlock
		}
		pos += n
		if i < len(f.ackRanges) {
			f.ackRanges[i] = r
			tailStart = pos
		}
	}
	if count > len(f.ackRanges) {
		f.ackExtraOffset = uint16(tailStart - payloadStart)
	}
	f.AckRangeCount = count

	if ft == FrameACKECN {
		v, n = ConsumeVarint(b[pos:])
		if n == 0 {
			return f, 0, iox.ErrWouldBlock
		}
		f.ECT0 = v
		pos += n

		v, n = ConsumeVarint(b[pos:])
		if n == 0 {
			return f, 0, iox.ErrWouldBlock
		}
		f.ECT1 = v
		pos += n

		v, n = ConsumeVarint(b[pos:])
		if n == 0 {
			return f, 0, iox.ErrWouldBlock
		}
		f.ECNCE = v
		pos += n
	}

	f.Data = b[payloadStart:pos:pos]
	return f, pos, nil
}

func consumeAckRange(b []byte) (AckRange, int) {
	gap, n := ConsumeVarint(b)
	if n == 0 {
		return AckRange{}, 0
	}
	length, m := ConsumeVarint(b[n:])
	if m == 0 {
		return AckRange{}, 0
	}
	return AckRange{Gap: gap, Range: length}, n + m
}

func parseResetStream(b []byte, pos int) (Frame, int, error) {
	f := Frame{Type: FrameResetStream}

	v, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.StreamID = v
	pos += n

	v, n = ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.ErrorCode = v
	pos += n

	v, n = ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.FinalSize = v
	pos += n

	return f, pos, nil
}

func parseStopSending(b []byte, pos int) (Frame, int, error) {
	f := Frame{Type: FrameStopSending}

	v, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.StreamID = v
	pos += n

	v, n = ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.ErrorCode = v
	pos += n

	return f, pos, nil
}

func parseCrypto(b []byte, pos int) (Frame, int, error) {
	f := Frame{Type: FrameCrypto}

	v, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.Offset = v
	pos += n

	data, n := consumeVarintBytes(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.Data = data
	f.Length = uint64(len(data))
	return f, pos + n, nil
}

func parseNewToken(b []byte, pos int) (Frame, int, error) {
	f := Frame{Type: FrameNewToken}

	data, n := consumeVarintBytes(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.Data = data
	f.Length = uint64(len(data))
	return f, pos + n, nil
}

func parseStream(b []byte, pos int, ft FrameType) (Frame, int, error) {
	fin, hasLen, hasOff := ft.StreamFlags()
	f := Frame{Type: ft, Fin: fin}

	v, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.StreamID = v
	pos += n

	if hasOff {
		v, n = ConsumeVarint(b[pos:])
		if n == 0 {
			return f, 0, iox.ErrWouldBlock
		}
		f.Offset = v
		pos += n
	}

	data := b[pos:len(b):len(b)]
	consumed := len(data)
	if hasLen {
		data, consumed = consumeVarintBytes(b[pos:])
		if consumed == 0 {
			return f, 0, iox.ErrWouldBlock
		}
	}
	if !streamDataRangeOK(f.Offset, uint64(len(data))) {
		return f, 0, ErrFrameEncoding
	}
	f.Data = data
	f.Length = uint64(len(data))
	return f, pos + consumed, nil
}

// parseOneVarint parses a frame containing a single varint field.
// Used for MAX_DATA, MAX_STREAMS_*, DATA_BLOCKED, STREAMS_BLOCKED_*,
// RETIRE_CONNECTION_ID.
func parseOneVarint(b []byte, pos int, ft FrameType) (Frame, int, error) {
	f := Frame{Type: ft}
	v, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	pos += n

	switch ft {
	case FrameMaxData, FrameDataBlocked:
		f.Length = v
	case FrameMaxStreamsBidi, FrameMaxStreamsUni,
		FrameStreamsBlockedBidi, FrameStreamsBlockedUni:
		if v > MaxStreamsLimit {
			return f, 0, ErrFrameEncoding
		}
		f.StreamID = v
	case FrameRetireConnectionID:
		f.Sequence = v
	case FrameMaxPathID, FramePathsBlocked:
		f.Length = v
	}
	return f, pos, nil
}

// parseTwoVarint parses frames containing two varint fields (stream ID + value).
// Used for MAX_STREAM_DATA, STREAM_DATA_BLOCKED.
func parseTwoVarint(b []byte, pos int, ft FrameType) (Frame, int, error) {
	f := Frame{Type: ft}

	v, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.StreamID = v
	pos += n

	v, n = ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.Length = v
	pos += n

	return f, pos, nil
}

func parseNewConnectionID(b []byte, pos int) (Frame, int, error) {
	f := Frame{Type: FrameNewConnectionID}

	v, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.Sequence = v
	pos += n

	v, n = ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.RetirePrior = v
	pos += n
	if f.RetirePrior > f.Sequence {
		return f, 0, ErrFrameEncoding
	}

	if pos >= len(b) {
		return f, 0, iox.ErrWouldBlock
	}
	cidLen := int(b[pos])
	pos++
	if cidLen == 0 || cidLen > 20 {
		return f, 0, ErrCIDLength
	}

	end := pos + cidLen
	if end > len(b) {
		return f, 0, iox.ErrWouldBlock
	}
	f.ConnID = b[pos:end:end]
	pos = end

	if pos+16 > len(b) {
		return f, 0, iox.ErrWouldBlock
	}
	copy(f.ResetToken[:], b[pos:pos+16])
	pos += 16

	return f, pos, nil
}

func parsePathData(b []byte, pos int, ft FrameType) (Frame, int, error) {
	f := Frame{Type: ft}
	end := pos + len(f.PathData)
	if end > len(b) {
		return f, 0, iox.ErrWouldBlock
	}
	f.Data = b[pos:end:end]
	copy(f.PathData[:], f.Data)
	return f, end, nil
}

func parseConnectionClose(b []byte, pos int, ft FrameType) (Frame, int, error) {
	f := Frame{Type: ft}

	v, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.ErrorCode = v
	pos += n

	if ft == FrameConnectionClose {
		v, n = ConsumeVarint(b[pos:])
		if n == 0 {
			return f, 0, iox.ErrWouldBlock
		}
		f.FrameTypeVal = v
		pos += n
	}

	reason, n := consumeVarintBytes(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.ReasonPhrase = reason
	return f, pos + n, nil
}

// datagramHeaderSize is the shortest header for a payload in this wire form.
func datagramHeaderSize(ft FrameType, payloadLen int) int {
	if ft == FrameDatagramLen {
		return 1 + VarintLen(uint64(payloadLen))
	}
	return 1
}

func parseDatagram(b []byte, pos int, ft FrameType) (Frame, int, error) {
	length := uint64(len(b) - pos)
	if ft == FrameDatagramLen {
		dlen, n := ConsumeVarint(b[pos:])
		if n == 0 || dlen > uint64(len(b)-pos-n) {
			return Frame{Type: ft}, 0, iox.ErrWouldBlock
		}
		pos += n
		length = dlen
	}
	end := pos + int(length)
	return Frame{Type: ft, Data: b[pos:end:end], Length: length, datagramHeaderLen: uint8(pos)}, end, nil
}

func parseACKFrequency(b []byte, pos int) (Frame, int, error) {
	f := Frame{Type: FrameACKFrequency}

	// Sequence Number
	v, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.Sequence = v
	pos += n

	// Ack-Eliciting Threshold
	v, n = ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.Length = v // reuse Length for threshold
	pos += n

	// Request Max Ack Delay
	v, n = ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.AckDelay = v
	pos += n

	// Reordering Threshold
	v, n = ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.ReorderingThreshold = v
	pos += n

	return f, pos, nil
}

func parseResetStreamAt(b []byte, pos int) (Frame, int, error) {
	f := Frame{Type: FrameResetStreamAt}

	sid, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.StreamID = sid
	pos += n

	ec, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.ErrorCode = ec
	pos += n

	fs, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.FinalSize = fs
	pos += n

	rs, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.Offset = rs // reuse Offset for reliable size
	pos += n

	if rs > fs {
		return f, 0, ErrFrameEncoding
	}

	return f, pos, nil
}

// parsePathAbandon decodes a PATH_ABANDON frame:
// Path ID (varint) + Error Code (varint)
// Maps: StreamID=PathID, ErrorCode=ErrorCode
func parsePathAbandon(b []byte, pos int) (Frame, int, error) {
	f := Frame{Type: FramePathAbandon}

	v, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.StreamID = v // PathID
	pos += n

	v, n = ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.ErrorCode = v
	pos += n

	return f, pos, nil
}

// parsePathStatus decodes a PATH_STATUS frame:
// Path ID (varint) + Path Status Sequence Number (varint)
// Frame type encodes availability: 0x3e77=Available, 0x3e76=Backup
// Maps: StreamID=PathID, Sequence=PathStatusSeq, Fin=Available
func parsePathStatus(b []byte, pos int, ft FrameType) (Frame, int, error) {
	f := Frame{Type: ft}

	v, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.StreamID = v // PathID
	pos += n

	v, n = ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.Sequence = v // PathStatusSeq
	pos += n

	f.Fin = (ft == FramePathStatusAvailable)
	return f, pos, nil
}

// parsePathACK decodes a PATH_ACK frame (multipath variant of ACK):
// Path ID (varint) followed by the standard ACK body.
// Maps: StreamID=PathID, plus all ACK fields.
func parsePathACK(b []byte, pos int, ft FrameType) (Frame, int, error) {
	pathID, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return Frame{Type: ft}, 0, iox.ErrWouldBlock
	}
	pos += n

	ackType := FrameACK
	if ft == FramePathACKECN {
		ackType = FrameACKECN
	}
	f, consumed, err := parseACK(b, pos, ackType)
	if err != nil {
		return f, 0, err
	}

	f.Type = ft
	f.StreamID = pathID
	return f, consumed, nil
}

func parseObservedAddr(b []byte, pos int, ft FrameType) (Frame, int, error) {
	f := Frame{Type: ft}
	seq, n := ConsumeVarint(b[pos:])
	if n == 0 {
		return f, 0, iox.ErrWouldBlock
	}
	f.Sequence = seq
	pos += n

	addrLen := 4 + 2 // IPv4 + port
	if ft == FrameObservedAddressIPv6 {
		addrLen = 16 + 2 // IPv6 + port
	}
	end := pos + addrLen
	if end > len(b) {
		return f, 0, iox.ErrWouldBlock
	}
	f.Data = b[pos:end:end]
	return f, end, nil
}
