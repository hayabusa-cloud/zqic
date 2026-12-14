// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// PacketBuilder assembles QUIC packets from frames. It tracks the
// current packet's accumulated size and enforces the congestion window.
type PacketBuilder struct {
	buf     []byte
	off     int
	maxSize int
	carrier packetCarrier
	limits  sentLimits
	draft   *applicationDraft
}

// NewPacketBuilder creates a builder with the given buffer and max payload.
// The payloads passed to WriteCrypto, WriteStream, WriteConnectionClose and
// WriteDatagram may overlap buf.
func NewPacketBuilder(buf []byte, maxSize int) *PacketBuilder {
	if maxSize < 0 {
		maxSize = 0
	}
	if maxSize > len(buf) {
		maxSize = len(buf)
	}
	return &PacketBuilder{
		buf:     buf[:maxSize],
		maxSize: maxSize,
	}
}

// Reset prepares the builder for a new packet.
func (pb *PacketBuilder) Reset() {
	pb.off = 0
	pb.maxSize = len(pb.buf)
}

// Remaining returns the number of bytes available for frames.
func (pb *PacketBuilder) Remaining() int {
	r := pb.maxSize - pb.off
	if r < 0 {
		return 0
	}
	return r
}

// Written returns the number of bytes written so far.
func (pb *PacketBuilder) Written() int {
	return pb.off
}

// Bytes returns the assembled packet payload.
func (pb *PacketBuilder) Bytes() []byte {
	return pb.buf[:pb.off]
}

// WriteACK appends an ACK frame to the packet.
func (pb *PacketBuilder) WriteACK(af AckFrame) bool {
	buf := pb.buf[pb.off:]
	room := pb.Remaining()
	if pb.draft != nil && pb.draft.probe && pb.off == 0 {
		room-- // an ACK alone cannot serve as a probe, leave room for PING
	}
	n := EncodeAckFrame(buf[:min(len(buf), room)], af)
	pb.off += n
	return n != 0
}

// WritePathACK appends an ACK for the indicated Application packet-number space.
func (pb *PacketBuilder) WritePathACK(pathID uint64, af AckFrame) bool {
	buf := pb.buf[pb.off:]
	limit, idLen := min(len(buf), pb.Remaining()), VarintLen(pathID)
	if pathID > MaxPathIDLimit || idLen >= limit {
		return false
	}
	// Reserve the prefix. The ordinary encoder's type byte lies underneath
	// the last byte of the path ID and is overwritten after encoding.
	n := EncodeAckFrame(buf[idLen:limit], af)
	if n == 0 {
		return false
	}
	ft := FramePathACK
	if af.hasECN() {
		ft = FramePathACKECN
	}
	buf[0] = byte(ft)
	appendVarintAt(buf[1:], pathID)
	pb.off += n + idLen
	return true
}

// WriteCrypto appends a CRYPTO frame to the packet.
func (pb *PacketBuilder) WriteCrypto(offset uint64, data []byte) bool {
	n := EncodeCryptoFrame(pb.buf[pb.off:pb.maxSize], offset, data)
	pb.off += n
	return n != 0
}

// A sendRange borrows at most one window of buf. Linear writes start at
// zero. Writer data may continue at the beginning of the ring.
type sendRange struct {
	buf         []byte
	start, size int
}

// advance removes a proper prefix from a retained range.
func (d *sendRange) advance(n int) {
	d.size -= n
	if tail := len(d.buf) - d.start; n >= tail {
		d.start = n - tail
	} else {
		d.start += n
	}
}

// WriteStream appends a STREAM frame to the packet.
func (pb *PacketBuilder) WriteStream(streamID uint64, offset uint64, data []byte, fin bool) bool {
	return pb.writeStream(streamID, offset, sendRange{buf: data, size: len(data)}, fin)
}

func (pb *PacketBuilder) writeStream(streamID, offset uint64, data sendRange, fin bool) bool {
	size := streamFrameSize(streamID, offset, data.size)
	if size < 0 || size > pb.Remaining() {
		return false
	}
	buf := pb.buf[pb.off : pb.off+size]
	// Copy before writing the header. Public WriteStream permits overlap.
	dst := buf[size-data.size:]
	if n := copy(dst, data.buf[data.start:]); n < data.size {
		copy(dst[n:], data.buf[:data.size-n])
	}
	buf[0] = byte(FrameStream) | StreamFlagOff | StreamFlagLen
	if fin {
		buf[0] |= StreamFlagFin
	}
	off := 1 + appendVarintAt(buf[1:], streamID)
	off += appendVarintAt(buf[off:], offset)
	appendVarintAt(buf[off:], uint64(data.size))
	pb.off += size
	return true
}

// WritePing appends a PING frame.
func (pb *PacketBuilder) WritePing() bool {
	if pb.off+1 > pb.maxSize {
		return false
	}
	pb.buf[pb.off] = byte(FramePing)
	pb.off++
	return true
}

// WriteConnectionClose appends a CONNECTION_CLOSE frame.
func (pb *PacketBuilder) WriteConnectionClose(errCode uint64, reasonPhrase []byte) bool {
	return pb.writeTransportClose(errCode, 0, reasonPhrase)
}

func (pb *PacketBuilder) writeTransportClose(errCode, trigger uint64, reasonPhrase []byte) bool {
	header := closeFrameHeaderSize(errCode, VarintLen(trigger), len(reasonPhrase))
	if header == 0 || len(reasonPhrase) > pb.Remaining()-header {
		return false
	}
	buf := pb.buf[pb.off:]
	copy(buf[header:], reasonPhrase)
	buf[0] = byte(FrameConnectionClose)
	off := 1 + appendVarintAt(buf[1:], errCode)
	off += appendVarintAt(buf[off:], trigger)
	appendVarintAt(buf[off:], uint64(len(reasonPhrase)))
	pb.off += header + len(reasonPhrase)
	return true
}

func (c *schedClose) reasonFits(reasonLen, room int) bool {
	triggerLen := 0
	if !c.application {
		triggerLen = VarintLen(c.trigger)
	}
	header := closeFrameHeaderSize(c.errorCode, triggerLen, reasonLen)
	return header != 0 && reasonLen <= room-header
}

// An application close omits the triggering frame type and uses zero trigger bytes.
func closeFrameHeaderSize(code uint64, triggerLen, reasonLen int) int {
	codeLen, lengthLen := VarintLen(code), VarintLen(uint64(reasonLen))
	if codeLen < 0 || triggerLen < 0 || lengthLen < 0 {
		return 0
	}
	return 1 + codeLen + triggerLen + lengthLen
}

// The stream ID, application error and final size have already been validated.
func (pb *PacketBuilder) writeResetStream(st *Stream) bool {
	id := uint64(st.ID)
	if st.sendReset == reliableReset {
		return pb.WriteResetStreamAt(ResetStreamAtFrame{
			StreamID: id, ErrorCode: st.resetCode, FinalSize: st.SendCredit, ReliableSize: st.reliableEnd,
		})
	}
	size := 1 + VarintLen(id) + VarintLen(st.resetCode) + VarintLen(st.SendCredit)
	if size > pb.Remaining() {
		return false
	}
	pb.buf[pb.off] = byte(FrameResetStream)
	pb.off++
	pb.off += appendVarintAt(pb.buf[pb.off:], id)
	pb.off += appendVarintAt(pb.buf[pb.off:], st.resetCode)
	pb.off += appendVarintAt(pb.buf[pb.off:], st.SendCredit)
	return true
}

func (pb *PacketBuilder) writeNewConnectionID(entry *connIDEntry) bool {
	cid := &entry.cid
	size := 1 + VarintLen(entry.seqNum) + 1 + 1 + cid.Len() + len(entry.resetToken)
	if pb.off+size > pb.maxSize {
		return false
	}
	pb.buf[pb.off] = byte(FrameNewConnectionID)
	pb.off++
	pb.off += appendVarintAt(pb.buf[pb.off:], entry.seqNum)
	pb.buf[pb.off] = 0 // retire_prior_to
	pb.buf[pb.off+1] = cid.len
	pb.off += 2
	pb.off += copy(pb.buf[pb.off:], cid.b[:cid.len])
	pb.off += copy(pb.buf[pb.off:], entry.resetToken[:])
	if d := pb.draft; d != nil {
		d.largestCID = max(d.largestCID, entry.seqNum)
	}
	return true
}

// WriteRetireConnectionID appends a RETIRE_CONNECTION_ID frame.
func (pb *PacketBuilder) WriteRetireConnectionID(sequence uint64) bool {
	vl := VarintLen(sequence)
	if vl < 0 {
		return false
	}
	size := 1 + vl
	if pb.off+size > pb.maxSize {
		return false
	}
	pb.buf[pb.off] = byte(FrameRetireConnectionID)
	pb.off++
	pb.off += appendVarintAt(pb.buf[pb.off:], sequence)
	return true
}

// WriteMaxData appends a MAX_DATA frame.
func (pb *PacketBuilder) WriteMaxData(maxData uint64) bool {
	return pb.writeLimit(FrameMaxData, maxData)
}

// WriteMaxStreamData appends a MAX_STREAM_DATA frame.
func (pb *PacketBuilder) WriteMaxStreamData(streamID uint64, maxData uint64) bool {
	return pb.writeStreamControl(FrameMaxStreamData, streamID, maxData)
}

func (pb *PacketBuilder) writeStreamControl(kind FrameType, streamID, value uint64) bool {
	vl1 := VarintLen(streamID)
	vl2 := VarintLen(value)
	if vl1 < 0 || vl2 < 0 {
		return false
	}
	size := 1 + vl1 + vl2
	if pb.off+size > pb.maxSize {
		return false
	}
	pb.buf[pb.off] = byte(kind)
	pb.off++
	pb.off += appendVarintAt(pb.buf[pb.off:], streamID)
	pb.off += appendVarintAt(pb.buf[pb.off:], value)
	return true
}

// WriteMaxStreamsBidi appends a MAX_STREAMS frame for bidirectional streams.
func (pb *PacketBuilder) WriteMaxStreamsBidi(max uint64) bool {
	return pb.writeLimit(FrameMaxStreamsBidi, max)
}

// WriteMaxStreamsUni appends a MAX_STREAMS frame for unidirectional streams.
func (pb *PacketBuilder) WriteMaxStreamsUni(max uint64) bool {
	return pb.writeLimit(FrameMaxStreamsUni, max)
}

func (pb *PacketBuilder) writeLimit(kind FrameType, max uint64) bool {
	vl := VarintLen(max)
	if vl < 0 {
		return false
	}
	size := 1 + vl
	if pb.off+size > pb.maxSize {
		return false
	}
	pb.buf[pb.off] = byte(kind)
	pb.off++
	pb.off += appendVarintAt(pb.buf[pb.off:], max)
	return true
}

// WriteDatagram appends a DATAGRAM frame per RFC 9221.
// Uses type 0x31 (DATAGRAM with Length) for unambiguous framing.
func (pb *PacketBuilder) WriteDatagram(data []byte) bool {
	header := datagramHeaderSize(FrameDatagramLen, len(data))
	if header == 0 || header > pb.Remaining()-len(data) {
		return false
	}
	buf := pb.buf[pb.off:]
	copy(buf[header:], data)
	buf[0] = byte(FrameDatagramLen)
	appendVarintAt(buf[1:], uint64(len(data)))
	pb.off += header + len(data)
	return true
}

// Without a Length field the payload occupies the remainder of the packet.
// Closing the builder to further writes preserves that boundary until Reset.
func (pb *PacketBuilder) writeFinalDatagram(data []byte) bool {
	if len(data) >= pb.Remaining() {
		return false
	}
	if d := pb.draft; d != nil && (d.hasChallenge || d.hasResponse) {
		end := pb.maxSize - len(data) - 1
		clear(pb.buf[pb.off:end])
		pb.off = end
	}
	pb.buf[pb.off] = byte(FrameDatagram)
	pb.off++
	pb.off += copy(pb.buf[pb.off:], data)
	pb.maxSize = pb.off
	return true
}

// The plaintext helper leaves the datagram envelope to its caller. On an
// established flight the complete padded response must fit both budgets.
func (pb *PacketBuilder) canExpandPathValidation() bool {
	return pb.draft == nil || pb.maxSize == MaxDatagramSize-applicationOverhead(pb.draft.peer)
}

// WritePathChallenge appends a PATH_CHALLENGE frame (RFC 9000 §19.17).
func (pb *PacketBuilder) WritePathChallenge(data [8]byte) bool {
	if pb.off+9 > pb.maxSize { // 1 type + 8 data
		return false
	}
	pb.buf[pb.off] = byte(FramePathChallenge)
	pb.off++
	copy(pb.buf[pb.off:], data[:])
	pb.off += 8
	return true
}

// WritePathResponse appends a PATH_RESPONSE frame (RFC 9000 §19.18).
func (pb *PacketBuilder) WritePathResponse(data [8]byte) bool {
	if pb.off+9 > pb.maxSize { // 1 type + 8 data
		return false
	}
	pb.buf[pb.off] = byte(FramePathResponse)
	pb.off++
	copy(pb.buf[pb.off:], data[:])
	pb.off += 8
	return true
}

func streamFrameSize(streamID, offset uint64, dataLen int) int {
	sidLen := VarintLen(streamID)
	if sidLen < 0 || !streamDataRangeOK(offset, uint64(dataLen)) {
		return -1
	}
	return encodedFrameSize(1+sidLen+VarintLen(offset)+VarintLen(uint64(dataLen)), dataLen)
}

// WriteACKFrequency appends an ACK_FREQUENCY frame to the packet.
func (pb *PacketBuilder) WriteACKFrequency(f AckFreqFrame) bool {
	size := AckFreqFrameSize(f)
	if size < 0 || pb.off+size > pb.maxSize {
		return false
	}
	n := EncodeAckFreqFrame(pb.buf[pb.off:], f)
	pb.off += n
	return true
}

// WriteImmediateACK appends an IMMEDIATE_ACK frame to the packet.
func (pb *PacketBuilder) WriteImmediateACK() bool {
	size := VarintLen(uint64(FrameImmediateACK))
	if pb.off+size > pb.maxSize {
		return false
	}
	buf := pb.buf[pb.off : pb.off : pb.off+size]
	buf = AppendVarint(buf, uint64(FrameImmediateACK))
	pb.off += len(buf)
	return true
}

// WriteResetStreamAt appends a RESET_STREAM_AT frame to the packet.
func (pb *PacketBuilder) WriteResetStreamAt(f ResetStreamAtFrame) bool {
	size := ResetStreamAtFrameSize(f)
	if size < 0 || pb.off+size > pb.maxSize {
		return false
	}
	n := EncodeResetStreamAtFrame(pb.buf[pb.off:], f)
	pb.off += n
	return true
}

// WritePathAbandon appends a PATH_ABANDON frame.
func (pb *PacketBuilder) WritePathAbandon(f PathAbandonFrame) bool {
	size := PathAbandonFrameSize(f)
	if size < 0 || pb.off+size > pb.maxSize {
		return false
	}
	n := EncodePathAbandonFrame(pb.buf[pb.off:], f)
	pb.off += n
	return true
}

// WritePathStatus appends a PATH_STATUS frame.
func (pb *PacketBuilder) WritePathStatus(f PathStatusFrame) bool {
	size := PathStatusFrameSize(f)
	if size < 0 || pb.off+size > pb.maxSize {
		return false
	}
	n := EncodePathStatusFrame(pb.buf[pb.off:], f)
	pb.off += n
	return true
}

// WriteMaxPathID appends a MAX_PATH_ID frame.
func (pb *PacketBuilder) WriteMaxPathID(f MaxPathIDFrame) bool {
	size := MaxPathIDFrameSize(f)
	if size < 0 || pb.off+size > pb.maxSize {
		return false
	}
	n := EncodeMaxPathIDFrame(pb.buf[pb.off:], f)
	pb.off += n
	return true
}

// WritePathsBlocked appends a PATHS_BLOCKED frame.
func (pb *PacketBuilder) WritePathsBlocked(f PathsBlockedFrame) bool {
	size := PathsBlockedFrameSize(f)
	if size < 0 || pb.off+size > pb.maxSize {
		return false
	}
	n := EncodePathsBlockedFrame(pb.buf[pb.off:], f)
	pb.off += n
	return true
}

func (pb *PacketBuilder) writeHandshakeDone() bool {
	if pb.Remaining() < 1 {
		return false
	}
	pb.buf[pb.off] = byte(FrameHandshakeDone)
	pb.off++
	return true
}

func (pb *PacketBuilder) writeClose(c *schedClose, reason []byte) bool {
	if !c.application {
		return pb.writeTransportClose(c.errorCode, c.trigger, reason)
	}
	if !c.reasonFits(len(reason), pb.Remaining()) {
		return false
	}
	pb.buf[pb.off] = byte(FrameApplicationClose)
	pb.off++
	pb.off += appendVarintAt(pb.buf[pb.off:], c.errorCode)
	pb.off += appendVarintAt(pb.buf[pb.off:], uint64(len(reason)))
	pb.off += copy(pb.buf[pb.off:], reason)
	return true
}
