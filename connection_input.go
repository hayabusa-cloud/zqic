// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// ParsedFrame holds a parsed frame type and its data for Conn processing.
type ParsedFrame struct {
	Type     FrameType
	StreamID uint64
	Offset   uint64
	Data     []byte
	Fin      bool
	// DatagramHeaderLen counts the encoded type and optional Length. Zero
	// selects their shortest encoding for a caller-constructed DATAGRAM.
	DatagramHeaderLen uint8
	Err               error

	// ACK-specific
	AckFrame      *AckFrame
	AckFrameValue AckFrame
	HasAckFrame   bool

	// Flow control
	MaxData       uint64
	MaxStreamData uint64

	// RESET_STREAM / STOP_SENDING / RESET_STREAM_AT
	ErrorCode uint64
	FinalSize uint64
	Reason    []byte

	// ACK frequency extension
	AckFreq      *AckFreqFrame
	AckFreqValue AckFreqFrame
	HasAckFreq   bool

	// Connection ID management
	Sequence    uint64
	RetirePrior uint64
	ResetToken  [16]byte
}
