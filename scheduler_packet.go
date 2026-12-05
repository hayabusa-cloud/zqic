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
		slot := s.recovery.freeSlot()
		if slot < 0 || !pb.WritePathAbandon(PathAbandonFrame{PathID: p.PathID}) {
			break
		}
		s.recovery.sent(slot, recoveryFrame{kind: FramePathAbandon, queuedData: queuedData{streamID: p.PathID}}, pb.carrier)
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
			slot := s.recovery.freeSlot()
			if slot >= 0 && pb.writeNewConnectionID(entry) {
				s.recovery.sent(slot, recoveryFrame{kind: FrameNewConnectionID, cidSequence: seq}, pb.carrier)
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
		slot := 0
		if c != nil {
			slot = s.recovery.freeSlot()
		}
		if slot >= 0 && pb.WriteRetireConnectionID(seq) {
			if c != nil {
				s.recovery.sent(slot, recoveryFrame{kind: FrameRetireConnectionID, cidSequence: seq}, pb.carrier)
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

	keepMaxStreamData := 0
	for i := 0; i < s.nMaxStreamData; i++ {
		msd := s.maxStreamData[i]
		var st *Stream
		if c != nil {
			st = c.Streams.Get(StreamID(msd.streamID))
			if st == nil || st.RecvState != StreamRecvRecv || st.readStop != 0 {
				continue // the receive direction finished while the grant was queued
			}
			msd.maxData = max(st.RecvMaxData, msd.maxData)
		}
		if pb.WriteMaxStreamData(msd.streamID, msd.maxData) {
			consumed := pb.issue(c, creditGrant{FrameMaxStreamData, msd.streamID, msd.maxData})
			ackEliciting = true
			n++
			if consumed {
				continue
			}
		}
		s.maxStreamData[keepMaxStreamData] = msd
		keepMaxStreamData++
	}
	for i := keepMaxStreamData; i < s.nMaxStreamData; i++ {
		s.maxStreamData[i] = schedMaxStreamData{}
	}
	s.nMaxStreamData = keepMaxStreamData

	if grant := &s.maxStreamsBidi; grant.pending {
		if c != nil {
			grant.limit = max(grant.limit, c.localMaxStreamsBidi)
		}
		if pb.WriteMaxStreamsBidi(grant.limit) {
			if pb.issue(c, creditGrant{kind: FrameMaxStreamsBidi, limit: grant.limit}) {
				grant.pending = false
			}
			ackEliciting = true
			n++
		}
	}

	if grant := &s.maxStreamsUni; grant.pending {
		if c != nil {
			grant.limit = max(grant.limit, c.localMaxStreamsUni)
		}
		if pb.WriteMaxStreamsUni(grant.limit) {
			if pb.issue(c, creditGrant{kind: FrameMaxStreamsUni, limit: grant.limit}) {
				grant.pending = false
			}
			ackEliciting = true
			n++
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

	for st := s.readStopHead; st != nil; st = s.readStopHead {
		slot := s.recovery.freeSlot()
		if slot < 0 || !pb.writeStreamControl(FrameStopSending, uint64(st.ID), st.readStop-1) {
			break
		}
		s.recovery.sent(slot, recoveryFrame{kind: FrameStopSending, queuedData: queuedData{streamID: uint64(st.ID)}}, pb.carrier)
		s.removeReadStop(st)
		ackEliciting = true
		n++
	}
	for r := s.stopHead; r != nil; r = s.stopHead {
		slot := 0
		if c != nil {
			slot = s.recovery.freeSlot()
		}
		if slot < 0 || !pb.writeResetStream(r) {
			break
		}
		if c != nil {
			s.recovery.sent(slot, recoveryFrame{kind: FrameResetStream, reset: r}, pb.carrier)
		}
		s.stopHead, r.next = r.next, nil
		if s.stopHead == nil {
			s.stopTail = nil
		}
		ackEliciting = true
		n++
	}

	keepResetStreamAt := 0
	for i := 0; i < s.nResetStreamAt; i++ {
		r := s.resetStreamAt[i]
		slot := 0
		if c != nil && r.owned != nil {
			slot = s.recovery.freeSlot()
		}
		if slot >= 0 && pb.WriteResetStreamAt(r.ResetStreamAtFrame) {
			if c != nil && r.owned != nil {
				s.recovery.sent(slot, recoveryFrame{kind: FrameResetStreamAt, reset: r.owned}, pb.carrier)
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

	if c != nil && s.handshakeDone {
		slot := s.recovery.freeSlot()
		if slot >= 0 && pb.writeHandshakeDone() {
			s.recovery.sent(slot, recoveryFrame{kind: FrameHandshakeDone}, pb.carrier)
			s.handshakeDone, ackEliciting = false, true
			n++
		}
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

	if c != nil && s.writeHead != nil {
		written := s.writeBufferedStreams(pb)
		n += written
		ackEliciting = ackEliciting || written != 0
	}
	datagrams := s.writeDatagrams(pb)
	return n + datagrams, ackEliciting || datagrams != 0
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
	slot := 0
	if c != nil {
		slot = s.recovery.freeSlot()
		if slot < 0 {
			return 0, false
		}
	}
	n, full := pb.writeDataPrefix(kind, frame)
	if c != nil && (n > 0 || full) {
		frame.data, frame.fin = frame.data[:n], frame.fin && full
		s.recovery.sent(slot, recoveryFrame{kind: kind, queuedData: frame}, pb.carrier)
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
func (pb *PacketBuilder) writeDataPrefix(kind FrameType, f queuedData) (int, bool) {
	if kind == FrameCrypto {
		if pb.WriteCrypto(f.offset, f.data) {
			return len(f.data), true
		}
		n := cryptoPayloadFit(f.offset, len(f.data), pb.Remaining())
		if n > 0 {
			pb.WriteCrypto(f.offset, f.data[:n])
		}
		return n, false
	}
	if pb.WriteStream(f.streamID, f.offset, f.data, f.fin) {
		return len(f.data), true
	}
	n := streamPayloadFit(f.streamID, f.offset, len(f.data), pb.Remaining())
	if n > 0 {
		pb.WriteStream(f.streamID, f.offset, f.data[:n], false)
	}
	return n, false
}

func cryptoPayloadFit(offset uint64, dataLen int, maxSize int) int {
	if dataLen <= 0 || maxSize <= 0 {
		return 0
	}
	lo, hi := 1, dataLen
	best := 0
	for lo <= hi {
		mid := lo + (hi-lo)/2
		size := CryptoFrameSize(offset, mid)
		if size >= 0 && size <= maxSize {
			best = mid
			lo = mid + 1
			continue
		}
		hi = mid - 1
	}
	return best
}

func streamPayloadFit(streamID, offset uint64, dataLen int, maxSize int) int {
	if dataLen <= 0 || maxSize <= 0 {
		return 0
	}
	lo, hi := 1, dataLen
	best := 0
	for lo <= hi {
		mid := lo + (hi-lo)/2
		size := streamFrameSize(streamID, offset, mid)
		if size >= 0 && size <= maxSize {
			best = mid
			lo = mid + 1
			continue
		}
		hi = mid - 1
	}
	return best
}

func (s *Scheduler) buildConnectionClose(pb *PacketBuilder) int {
	if s.close == nil {
		return 0
	}
	reason := s.close.reason
	if d := pb.draft; d != nil && !connectionCloseFits(s.close.errorCode, len(reason), MaxDatagramSize-applicationOverhead(d.peer)) {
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
