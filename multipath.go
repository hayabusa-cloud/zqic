// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// MaxPathIDLimit is the greatest path ID in the draft-21 nonce construction.
const MaxPathIDLimit = 1<<32 - 1

// Multipath QUIC frame codecs per draft-ietf-quic-multipath-21.
//
// Frame types:
//   PATH_ABANDON (0x3e75)       — abandon a path
//   PATH_STATUS  (0x3e76/77)    — signal path standby/available
//   MAX_PATH_ID  (0x3e7a)       — advertise maximum path ID
//   PATHS_BLOCKED (0x3e7b)      — blocked by path ID limit

// PathAbandonFrame represents a PATH_ABANDON frame.
type PathAbandonFrame struct {
	PathID    uint64
	ErrorCode uint64
}

// ParsePathAbandonFrame parses a PATH_ABANDON frame from data
// (after the frame type has been consumed).
// Returns the parsed frame and bytes consumed, or 0 on truncation.
func ParsePathAbandonFrame(data []byte) (PathAbandonFrame, int) {
	var f PathAbandonFrame
	off := 0

	pid, n := ConsumeVarint(data[off:])
	if n == 0 {
		return f, 0
	}
	f.PathID = pid
	off += n

	ec, n := ConsumeVarint(data[off:])
	if n == 0 {
		return f, 0
	}
	f.ErrorCode = ec
	off += n

	return f, off
}

// EncodePathAbandonFrame writes a PATH_ABANDON frame into dst.
// Returns the number of bytes written, or 0 if dst is too small.
func EncodePathAbandonFrame(dst []byte, f PathAbandonFrame) int {
	need := PathAbandonFrameSize(f)
	if need < 0 || need > len(dst) {
		return 0
	}
	buf := dst[:0:len(dst)]
	buf = AppendVarint(buf, uint64(FramePathAbandon))
	buf = AppendVarint(buf, f.PathID)
	buf = AppendVarint(buf, f.ErrorCode)
	return len(buf)
}

// PathAbandonFrameSize returns the encoded size of a PATH_ABANDON frame.
func PathAbandonFrameSize(f PathAbandonFrame) int {
	ftLen := VarintLen(uint64(FramePathAbandon))
	pathLen := VarintLen(f.PathID)
	errLen := VarintLen(f.ErrorCode)
	if ftLen < 0 || pathLen < 0 || errLen < 0 {
		return -1
	}
	return ftLen + pathLen + errLen
}

// PathStatusFrame represents a PATH_STATUS frame (both Backup and Available).
type PathStatusFrame struct {
	PathID        uint64
	PathStatusSeq uint64
	Available     bool // true=Available (0x3e77), false=Standby (0x3e76)
}

// ParsePathStatusFrame parses a PATH_STATUS frame from data
// (after the frame type has been consumed). The available flag
// indicates which frame type was parsed (Backup=false, Available=true).
func ParsePathStatusFrame(data []byte, available bool) (PathStatusFrame, int) {
	var f PathStatusFrame
	f.Available = available
	off := 0

	pid, n := ConsumeVarint(data[off:])
	if n == 0 {
		return f, 0
	}
	f.PathID = pid
	off += n

	seq, n := ConsumeVarint(data[off:])
	if n == 0 {
		return f, 0
	}
	f.PathStatusSeq = seq
	off += n

	return f, off
}

// EncodePathStatusFrame writes a PATH_STATUS frame into dst.
// Returns the number of bytes written, or 0 if dst is too small.
func EncodePathStatusFrame(dst []byte, f PathStatusFrame) int {
	need := PathStatusFrameSize(f)
	if need < 0 || need > len(dst) {
		return 0
	}
	ft := FramePathStatusBackup
	if f.Available {
		ft = FramePathStatusAvailable
	}
	buf := dst[:0:len(dst)]
	buf = AppendVarint(buf, uint64(ft))
	buf = AppendVarint(buf, f.PathID)
	buf = AppendVarint(buf, f.PathStatusSeq)
	return len(buf)
}

// PathStatusFrameSize returns the encoded size of a PATH_STATUS frame.
func PathStatusFrameSize(f PathStatusFrame) int {
	ft := FramePathStatusBackup
	if f.Available {
		ft = FramePathStatusAvailable
	}
	ftLen := VarintLen(uint64(ft))
	pathLen := VarintLen(f.PathID)
	seqLen := VarintLen(f.PathStatusSeq)
	if ftLen < 0 || pathLen < 0 || seqLen < 0 {
		return -1
	}
	return ftLen + pathLen + seqLen
}

// MaxPathIDFrame represents a MAX_PATH_ID frame.
type MaxPathIDFrame struct {
	MaxPathID uint64
}

// ParseMaxPathIDFrame parses a MAX_PATH_ID frame from data
// (after the frame type has been consumed).
func ParseMaxPathIDFrame(data []byte) (MaxPathIDFrame, int) {
	v, n := ConsumeVarint(data)
	return MaxPathIDFrame{MaxPathID: v}, n
}

// EncodeMaxPathIDFrame writes a MAX_PATH_ID frame into dst.
// Returns the number of bytes written, or 0 if dst is too small.
func EncodeMaxPathIDFrame(dst []byte, f MaxPathIDFrame) int {
	need := MaxPathIDFrameSize(f)
	if need < 0 || need > len(dst) {
		return 0
	}
	buf := dst[:0:len(dst)]
	buf = AppendVarint(buf, uint64(FrameMaxPathID))
	buf = AppendVarint(buf, f.MaxPathID)
	return len(buf)
}

// MaxPathIDFrameSize returns the encoded size of a MAX_PATH_ID frame.
func MaxPathIDFrameSize(f MaxPathIDFrame) int {
	if f.MaxPathID > MaxPathIDLimit {
		return -1
	}
	ftLen := VarintLen(uint64(FrameMaxPathID))
	maxLen := VarintLen(f.MaxPathID)
	if ftLen < 0 || maxLen < 0 {
		return -1
	}
	return ftLen + maxLen
}

// PathsBlockedFrame represents a PATHS_BLOCKED frame.
type PathsBlockedFrame struct {
	MaxPathID uint64
}

// ParsePathsBlockedFrame parses a PATHS_BLOCKED frame from data
// (after the frame type has been consumed).
func ParsePathsBlockedFrame(data []byte) (PathsBlockedFrame, int) {
	v, n := ConsumeVarint(data)
	return PathsBlockedFrame{MaxPathID: v}, n
}

// EncodePathsBlockedFrame writes a PATHS_BLOCKED frame into dst.
// Returns the number of bytes written, or 0 if dst is too small.
func EncodePathsBlockedFrame(dst []byte, f PathsBlockedFrame) int {
	need := PathsBlockedFrameSize(f)
	if need < 0 || need > len(dst) {
		return 0
	}
	buf := dst[:0:len(dst)]
	buf = AppendVarint(buf, uint64(FramePathsBlocked))
	buf = AppendVarint(buf, f.MaxPathID)
	return len(buf)
}

// PathsBlockedFrameSize returns the encoded size of a PATHS_BLOCKED frame.
func PathsBlockedFrameSize(f PathsBlockedFrame) int {
	if f.MaxPathID > MaxPathIDLimit {
		return -1
	}
	ftLen := VarintLen(uint64(FramePathsBlocked))
	maxLen := VarintLen(f.MaxPathID)
	if ftLen < 0 || maxLen < 0 {
		return -1
	}
	return ftLen + maxLen
}
