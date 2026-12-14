// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

func (s *Scheduler) writePathResponse(pb *PacketBuilder) bool {
	if s.nPathResponses != 0 && !pb.canExpandPathValidation() {
		return false
	}
	for i, response := range s.pathResponses[:s.nPathResponses] {
		if response.path != pb.carrier.path || !pb.WritePathResponse(response.token) {
			continue
		}
		if d := pb.draft; d != nil {
			d.response, d.hasResponse = response, true
		} else {
			if response.owner != nil {
				response.owner.ResponseSent()
			}
			s.removePathResponse(i)
		}
		return true
	}
	return false
}

// BuildPacket writes pending frames into pb in priority order:
// ACK -> CRYPTO -> control frames (PATH_*, CONNECTION_CLOSE,
// RETIRE_CONNECTION_ID, MAX_*, RESET_STREAM_AT, PING) -> STREAM/DATAGRAM.
// Returns the number of frames written. Use Conn.Tick for numbered output
// with connection-owned flow control and recovery.
func (s *Scheduler) BuildPacket(pb *PacketBuilder) int {
	if c := s.conn; c != nil && c.closing() {
		if c.State == ConnClosing {
			return s.buildConnectionClose(pb)
		}
		return 0
	}
	n, _ := s.buildPacket(pb, nil)
	return n
}

func (s *Scheduler) buildPacket(pb *PacketBuilder, c *Conn) (int, bool) {
	if s.close != nil {
		return s.buildConnectionClose(pb), false
	}
	// Priority 0: ACK
	n := s.buildACK(pb)
	ackEliciting := false

	// Priority 1: CRYPTO
	keepCrypto := 0
	for _, cr := range s.crypto[:s.nCrypto] {
		count, full := s.writeData(pb, cr, c, FrameCrypto)
		if count > 0 || full {
			ackEliciting = true
			n++
		}
		if full {
			if cr.source != nil {
				cr.source.refs--
			}
			continue
		}
		cr.offset += uint64(count)
		cr.data = cr.data[count:]
		s.crypto[keepCrypto] = cr
		keepCrypto++
	}
	clear(s.crypto[keepCrypto:s.nCrypto])
	s.nCrypto = keepCrypto

	// Priority 2: Control frames
	for c != nil && s.abandonHead != nil {
		p := s.abandonHead
		if !s.recovery.canRecord() || !pb.WritePathAbandon(PathAbandonFrame{PathID: p.PathID}) {
			break
		}
		s.recovery.record(recoveryFrame{kind: FramePathAbandon, streamID: p.PathID}, pb)
		s.abandonHead, p.abandonNext = p.abandonNext, nil
		if s.abandonHead == nil {
			s.abandonTail = nil
		}
		ackEliciting = true
		n++
	}
	if s.writePathResponse(pb) {
		ackEliciting = true
		n++
	}

	if s.pathChPending && pb.carrier.path == 0 && pb.canExpandPathValidation() {
		if pb.WritePathChallenge(s.pathChallenge) {
			ackEliciting = true
			if d := pb.draft; d != nil {
				d.challenge, d.hasChallenge = s.pathChallenge, true
			} else {
				s.pathChPending = false
			}
			n++
		}
	}

	if c != nil && s.nNewCID > 0 {
		keep := 0
		for _, seq := range s.newCID[:s.nNewCID] {
			entry := c.LocalCIDs.entry(seq)
			if entry == nil {
				continue
			}
			if s.recovery.canRecord() && pb.writeNewConnectionID(entry) {
				s.recovery.record(recoveryFrame{kind: FrameNewConnectionID, cidSequence: seq}, pb)
				ackEliciting = true
				n++
				continue
			}
			s.newCID[keep] = seq
			keep++
		}
		s.nNewCID = keep
	}

	keepRetireCID := 0
	for i := 0; i < s.nRetireCID; i++ {
		retire := s.retireCID[i]
		seq := retire.sequence
		if (c == nil || s.recovery.canRecord()) && pb.WriteRetireConnectionID(seq) {
			if c != nil {
				s.recovery.record(recoveryFrame{kind: FrameRetireConnectionID, cidSequence: seq}, pb)
			}
			ackEliciting = true
			n++
			continue
		}
		s.retireCID[keepRetireCID] = retire
		keepRetireCID++
	}
	for i := keepRetireCID; i < s.nRetireCID; i++ {
		s.retireCID[i] = schedRetireCID{}
	}
	s.nRetireCID = keepRetireCID

	if s.maxDataPending {
		if c != nil {
			s.maxData = max(s.maxData, c.FlowCtrl.MaxData())
		}
		if pb.WriteMaxData(s.maxData) {
			if pb.issue(c, creditGrant{kind: FrameMaxData, limit: s.maxData}) {
				s.maxDataPending = false
			}
			ackEliciting = true
			n++
		}
	}

	if count := s.writeStreamGrants(pb, c); count > 0 {
		ackEliciting = true
		n += count
	}
	for i := range s.maxStreams {
		grant := &s.maxStreams[i]
		if !grant.pending {
			continue
		}
		if c != nil {
			grant.limit = max(grant.limit, c.localMaxStreams[i])
		}
		kind := FrameMaxStreamsBidi + FrameType(i)
		if pb.writeLimit(kind, grant.limit) {
			if pb.issue(c, creditGrant{kind: kind, limit: grant.limit}) {
				grant.pending = false
			}
			ackEliciting = true
			n++
		}
	}

	if pb.draft != nil && s.recovery.reportsDue() {
		if count := s.recovery.writeBlockedStreams(pb, c.Streams); count > 0 {
			ackEliciting = true
			n += count
		}
	}
	if pb.draft != nil && s.byteReportsDue() {
		if count := s.writeByteReports(pb); count > 0 {
			ackEliciting = true
			n += count
		}
	}

	if s.maxPathIDPending {
		if c != nil {
			s.maxPathID = max(s.maxPathID, c.localMaxPathID)
		}
		if pb.WriteMaxPathID(MaxPathIDFrame{MaxPathID: s.maxPathID}) {
			if pb.issue(c, creditGrant{kind: FrameMaxPathID, limit: s.maxPathID}) {
				s.maxPathIDPending = false
			}
			ackEliciting = true
			n++
		}
	}

	for st := s.readStops.head; st != nil; st = s.readStops.head {
		if !s.recovery.canRecord() || !pb.writeStreamControl(FrameStopSending, uint64(st.ID), st.readValue) {
			break
		}
		s.recovery.record(recoveryFrame{kind: FrameStopSending, streamID: uint64(st.ID)}, pb)
		s.readStops.remove(st)
		ackEliciting = true
		n++
	}
	for s.resetHead != nil && s.writeStreamReset(pb, c) {
		ackEliciting = true
		n++
	}

	keepResetStreamAt := 0
	for i := 0; i < s.nResetStreamAt; i++ {
		r := s.resetStreamAt[i]
		if (c == nil || !r.owned || s.recovery.canRecord()) && pb.WriteResetStreamAt(r.ResetStreamAtFrame) {
			if c != nil && r.owned {
				s.recovery.record(recoveryFrame{kind: FrameResetStreamAt, streamID: r.StreamID}, pb)
				if st := c.Streams.Get(StreamID(r.StreamID)); pb.draft == nil && st != nil {
					st.SendState = StreamSendDataSent
				}
			}
			ackEliciting = true
			n++
			continue
		}
		s.resetStreamAt[keepResetStreamAt] = r
		keepResetStreamAt++
	}
	for i := keepResetStreamAt; i < s.nResetStreamAt; i++ {
		s.resetStreamAt[i] = schedResetStreamAt{}
	}
	s.nResetStreamAt = keepResetStreamAt

	if c != nil && s.handshakeDone && s.recovery.canRecord() && pb.writeHandshakeDone() {
		s.recovery.record(recoveryFrame{kind: FrameHandshakeDone}, pb)
		s.handshakeDone, ackEliciting = false, true
		n++
	}
	if s.ping {
		if pb.WritePing() {
			ackEliciting = true
			if d := pb.draft; d != nil {
				d.ping = true
			} else {
				s.ping = false
			}
			n++
		}
	}

	// Priority 3: STREAM — sorted by H3 urgency (insertion sort, zero-alloc)
	if c != nil && s.recovery.retries > 0 {
		written := s.recovery.writeRetries(pb, c)
		ackEliciting = ackEliciting || written != 0
		n += written
	}
	for i := range s.nStream {
		if f := &s.streams[i]; f.prioritySource != nil {
			f.urgency = f.prioritySource.StreamPriority(f.streamID).Urgency
		}
	}
	for i := 1; i < s.nStream; i++ {
		key := s.streams[i]
		j := i - 1
		for j >= 0 && s.streams[j].urgency > key.urgency {
			s.streams[j+1] = s.streams[j]
			j--
		}
		s.streams[j+1] = key
	}
	keepStream := 0
	for i := 0; i < s.nStream; i++ {
		st := s.streams[i]
		count, full := s.writeData(pb, st, c, FrameStream)
		if count > 0 || full {
			n++
			ackEliciting = true
		}
		if full {
			if st.source != nil {
				st.source.refs--
			}
			continue
		}
		st.offset += uint64(count)
		st.data = st.data[count:]
		s.streams[keepStream] = st
		keepStream++
	}
	for i := keepStream; i < s.nStream; i++ {
		s.streams[i] = queuedData{}
	}
	s.nStream = keepStream

	if c != nil && s.hasWriter() {
		written := s.writeBufferedStreams(pb)
		// The last assigned byte can exhaust either or both grants.
		if pb.draft != nil && s.byteReportsDue() {
			written += s.writeByteReports(pb)
		}
		n += written
		ackEliciting = ackEliciting || written != 0
	}
	datagrams := s.writeDatagrams(pb)
	return n + datagrams, ackEliciting || datagrams != 0
}

func (s *Scheduler) writeStreamReset(pb *PacketBuilder, c *Conn) bool {
	if c != nil && !s.recovery.canRecord() {
		return false
	}
	st := s.resetHead
	if !pb.writeResetStream(st) {
		return false
	}
	if c != nil {
		s.recovery.record(recoveryFrame{kind: FrameType(st.sendReset), streamID: uint64(st.ID)}, pb)
	}
	s.resetHead, st.nextEnding = st.nextEnding, nil
	if s.resetHead == nil {
		s.resetTail = nil
	}
	return true
}

func (s *Scheduler) writeDatagrams(pb *PacketBuilder) int {
	written, keep := 0, 0
	for i, data := range s.datagrams[:s.nDatagram] {
		if s.conn == nil {
			if pb.WriteDatagram(data) {
				written++
			}
			continue
		}
		size := len(data) + datagramHeaderSize(FrameDatagramLen, len(data))
		withLength := uint64(size) <= s.conn.peerDatagramLimit && pb.WriteDatagram(data)
		if withLength || pb.writeFinalDatagram(data) {
			written++
			if d := pb.draft; d != nil {
				d.datagrams |= 1 << i
			}
			continue
		}
		if pb.draft != nil {
			continue
		}
		// Keep this payload and its own storage. Later smaller frames may fit.
		s.datagrams[keep], s.datagrams[i] = s.datagrams[i], s.datagrams[keep]
		keep++
	}
	if pb.draft == nil {
		s.keepDatagrams(keep)
	}
	return written
}

func (s *Scheduler) writeData(pb *PacketBuilder, frame queuedData, c *Conn, kind FrameType) (int, bool) {
	if c != nil && !s.recovery.canRecord() {
		return 0, false
	}
	data := sendRange{buf: frame.data, size: len(frame.data)}
	n, full := pb.writeDataPrefix(kind, frame.streamID, frame.offset, data, frame.fin)
	if c != nil && (n > 0 || full) {
		data.size, frame.fin = n, frame.fin && full
		s.recovery.record(recoveryFrame{
			kind: kind, streamID: frame.streamID, offset: frame.offset,
			source: frame.source, data: data, fin: frame.fin,
		}, pb)
		if frame.fin && pb.draft == nil {
			if stream := c.Streams.Get(StreamID(frame.streamID)); stream != nil && stream.SendState < StreamSendDataSent {
				stream.SendState = StreamSendDataSent
			}
		}
	}
	return n, full
}

// Newly queued and lost data use the same wire budget. A complete empty
// frame (including a FIN) is distinguished from a prefix that did not fit.
func (pb *PacketBuilder) writeDataPrefix(kind FrameType, streamID, offset uint64, data sendRange, fin bool) (int, bool) {
	if kind == FrameCrypto {
		buf := data.buf[data.start : data.start+data.size]
		if pb.WriteCrypto(offset, buf) {
			return data.size, true
		}
		n := cryptoPayloadFit(offset, data.size, pb.Remaining())
		if n > 0 {
			pb.WriteCrypto(offset, buf[:n])
		}
		return n, false
	}
	if pb.writeStream(streamID, offset, data, fin) {
		return data.size, true
	}
	data.size = streamPayloadFit(streamID, offset, data.size, pb.Remaining())
	if data.size > 0 {
		pb.writeStream(streamID, offset, data, false)
	}
	return data.size, false
}

func cryptoPayloadFit(offset uint64, dataLen, room int) int {
	return dataPayloadFit(0, offset, dataLen, room)
}

func streamPayloadFit(streamID, offset uint64, dataLen, room int) int {
	return dataPayloadFit(VarintLen(streamID), offset, dataLen, room)
}

// STREAM and CRYPTO both pay for a type, an offset and a length.
// Only STREAM pays for an ID. A wider length field first fits when
// there is room for both the field and its smallest payload.
func dataPayloadFit(idLen int, offset uint64, dataLen, room int) int {
	offLen := VarintLen(offset)
	header := 1 + idLen + offLen
	if idLen < 0 || offLen < 0 || dataLen <= 0 || room <= header+1 {
		return 0
	}
	room -= header
	switch {
	case room < 1<<6+2:
		room = min(room-1, 1<<6-1)
	case room < 1<<14+4:
		room = min(room-2, 1<<14-1)
	case room < 1<<30+8:
		room = min(room-4, 1<<30-1)
	default:
		room -= 8
	}
	return int(min(uint64(min(dataLen, room)), MaxVarint-offset))
}

func (s *Scheduler) buildConnectionClose(pb *PacketBuilder) int {
	if s.close == nil {
		return 0
	}
	reason := s.close.reason
	if d := pb.draft; d != nil && !s.close.reasonFits(len(reason), MaxDatagramSize-applicationOverhead(d.peer)) {
		reason = nil
	}
	if !pb.writeClose(s.close, reason) {
		return 0
	}
	if d := pb.draft; d != nil {
		d.close = s.close
	} else {
		s.discardOutput()
	}
	return 1
}

func (s *Scheduler) buildACK(pb *PacketBuilder) int {
	if !s.ack.pending || pb.draft != nil && pb.draft.autoACK || !pb.WriteACK(s.ack.frame) {
		return 0
	}
	if d := pb.draft; d != nil {
		d.manualACK = true
	} else {
		s.ack.pending = false
	}
	return 1
}
