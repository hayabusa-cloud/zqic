// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// AckFreqFrame represents an ACK_FREQUENCY frame per
// draft-ietf-quic-ack-frequency-14 §4.
type AckFreqFrame struct {
	SequenceNumber        uint64
	AckElicitingThreshold uint64
	RequestMaxAckDelay    uint64 // microseconds
	ReorderingThreshold   uint64
}

// ParseAckFreqFrame decodes an ACK_FREQUENCY frame payload (after the
// type byte has been consumed). Returns the parsed frame and number
// of bytes consumed from data.
func ParseAckFreqFrame(data []byte) (AckFreqFrame, int, error) {
	var f AckFreqFrame
	off := 0

	seq, n := ConsumeVarint(data[off:])
	if n == 0 {
		return f, 0, ErrFrameTruncated
	}
	f.SequenceNumber = seq
	off += n

	threshold, n := ConsumeVarint(data[off:])
	if n == 0 {
		return f, 0, ErrFrameTruncated
	}
	f.AckElicitingThreshold = threshold
	off += n

	delay, n := ConsumeVarint(data[off:])
	if n == 0 {
		return f, 0, ErrFrameTruncated
	}
	f.RequestMaxAckDelay = delay
	off += n

	reorder, n := ConsumeVarint(data[off:])
	if n == 0 {
		return f, 0, ErrFrameTruncated
	}
	f.ReorderingThreshold = reorder
	off += n

	return f, off, nil
}

// EncodeAckFreqFrame writes an ACK_FREQUENCY frame into dst.
// Returns the number of bytes written, or 0 if dst is too small.
func EncodeAckFreqFrame(dst []byte, f AckFreqFrame) int {
	need := AckFreqFrameSize(f)
	if need < 0 || need > len(dst) {
		return 0
	}
	buf := dst[:0:len(dst)]
	buf = AppendVarint(buf, uint64(FrameACKFrequency))
	buf = AppendVarint(buf, f.SequenceNumber)
	buf = AppendVarint(buf, f.AckElicitingThreshold)
	buf = AppendVarint(buf, f.RequestMaxAckDelay)
	buf = AppendVarint(buf, f.ReorderingThreshold)
	return len(buf)
}

// AckFreqFrameSize returns the encoded size of an ACK_FREQUENCY frame.
func AckFreqFrameSize(f AckFreqFrame) int {
	ftLen := VarintLen(uint64(FrameACKFrequency))
	seqLen := VarintLen(f.SequenceNumber)
	thresholdLen := VarintLen(f.AckElicitingThreshold)
	delayLen := VarintLen(f.RequestMaxAckDelay)
	reorderLen := VarintLen(f.ReorderingThreshold)
	if ftLen < 0 || seqLen < 0 || thresholdLen < 0 || delayLen < 0 || reorderLen < 0 {
		return -1
	}
	return ftLen + seqLen + thresholdLen + delayLen + reorderLen
}

// ResetStreamAtFrame represents a RESET_STREAM_AT frame per
// draft-ietf-quic-reliable-stream-reset-08 §3.
type ResetStreamAtFrame struct {
	StreamID     uint64
	ErrorCode    uint64
	FinalSize    uint64
	ReliableSize uint64 // data up to this offset is reliably delivered
}

// ParseResetStreamAtFrame decodes a RESET_STREAM_AT frame payload.
func ParseResetStreamAtFrame(data []byte) (ResetStreamAtFrame, int, error) {
	var f ResetStreamAtFrame
	off := 0

	sid, n := ConsumeVarint(data[off:])
	if n == 0 {
		return f, 0, ErrFrameTruncated
	}
	f.StreamID = sid
	off += n

	ec, n := ConsumeVarint(data[off:])
	if n == 0 {
		return f, 0, ErrFrameTruncated
	}
	f.ErrorCode = ec
	off += n

	fs, n := ConsumeVarint(data[off:])
	if n == 0 {
		return f, 0, ErrFrameTruncated
	}
	f.FinalSize = fs
	off += n

	rs, n := ConsumeVarint(data[off:])
	if n == 0 {
		return f, 0, ErrFrameTruncated
	}
	f.ReliableSize = rs
	off += n

	if f.ReliableSize > f.FinalSize {
		return f, 0, ErrFrameEncoding
	}

	return f, off, nil
}

// EncodeResetStreamAtFrame writes a RESET_STREAM_AT frame into dst.
func EncodeResetStreamAtFrame(dst []byte, f ResetStreamAtFrame) int {
	need := ResetStreamAtFrameSize(f)
	if need < 0 || need > len(dst) {
		return 0
	}
	buf := dst[:0:len(dst)]
	buf = AppendVarint(buf, uint64(FrameResetStreamAt))
	buf = AppendVarint(buf, f.StreamID)
	buf = AppendVarint(buf, f.ErrorCode)
	buf = AppendVarint(buf, f.FinalSize)
	buf = AppendVarint(buf, f.ReliableSize)
	return len(buf)
}

// ResetStreamAtFrameSize returns the encoded size of a RESET_STREAM_AT frame.
func ResetStreamAtFrameSize(f ResetStreamAtFrame) int {
	ftLen := VarintLen(uint64(FrameResetStreamAt))
	sidLen := VarintLen(f.StreamID)
	errLen := VarintLen(f.ErrorCode)
	finalLen := VarintLen(f.FinalSize)
	reliableLen := VarintLen(f.ReliableSize)
	if ftLen < 0 || sidLen < 0 || errLen < 0 || finalLen < 0 || reliableLen < 0 {
		return -1
	}
	return ftLen + sidLen + errLen + finalLen + reliableLen
}
