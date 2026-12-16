// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// Either direction can finish last. Several fragments of a single ACK
// can observe that same terminal state before the next output turn.
func (c *Conn) finishStream(st *Stream) {
	if st.retiring || !st.IsTerminal() {
		return
	}
	if c.ownsStreamState && !c.closing() {
		st.retiring = true
		st.nextEnding, c.terminalStreams = c.terminalStreams, st
	}
	if c.H3State == nil || st.h3Rejected || st.h3Closed || st.unannounced {
		return
	}
	st.h3Closed = true
	if st.recvMode == sendOnly && st.sendReset != 0 {
		c.H3State.RemoveStreamPriority(uint64(st.ID))
		if p := c.H3State.pushOnStream(uint64(st.ID)); p != nil {
			c.H3State.settlePush(p.id, &c.H3State.canceledPushes)
		}
	} else {
		c.H3State.StreamClosedID(uint64(st.ID))
	}
}

func (c *Conn) sendControlStream(sid StreamID) *Stream {
	if sid.Type() == StreamUni && sid.Initiator() != c.initiator {
		c.closeWithTransportError(StreamStateError)
		return nil
	}
	if c.Streams.isClosed(sid) {
		return nil
	}
	if sid.Initiator() == c.initiator {
		if st := c.Streams.Get(sid); st != nil {
			return st
		}
		if !c.Streams.localOpened(sid) {
			c.closeWithTransportError(StreamStateError)
			return nil
		}
		return c.materializeStream(sid)
	}
	return c.recvStream(sid, 0)
}

// A nil stream with ok=true is already open by use of a higher ID.
// Leave it sparse until the requested operation has passed its checks.
func (c *Conn) lookupOpenStream(id StreamID) (*Stream, bool) {
	if c.applicationClosed() {
		return nil, false
	}
	if st := c.Streams.Get(id); st != nil {
		return st, !st.h3Rejected
	}
	if c.Streams.isClosed(id) {
		return nil, false
	}
	if id.Initiator() == c.initiator {
		return nil, c.Streams.localOpened(id)
	}
	return nil, uint64(id>>2) < c.peerOpened[id.Type()]
}

func (c *Conn) lookupReceive(id StreamID) (*Stream, bool) {
	if id.Type() == StreamUni && id.Initiator() == c.initiator {
		return nil, false
	}
	return c.lookupOpenStream(id)
}

func (c *Conn) materializeStream(sid StreamID) *Stream {
	if !c.exposesStream(sid) {
		return c.newPendingStream(sid)
	}
	st := c.newStream(sid, c.recvBufferSize)
	c.Streams.Insert(st)
	return st
}

// A handle needs a stable cursor. Even a control frame that triggers
// OnStream leaves the receive storage undecided.
func (c *Conn) newPendingStream(sid StreamID) *Stream {
	st := c.newStreamState(sid)
	st.RecvRing.mask = uint64(c.recvBufferSize - 1)
	st.recvMode = recvPending
	c.Streams.Insert(st)
	return st
}

// admitStream handles an unannounced peer stream and reports whether OnStream is due.
// HTTP/3 rejection decides the reset code before a peer stop can do so.
func (c *Conn) admitStream(st *Stream) bool {
	st.unannounced = false
	if c.H3State != nil && !c.H3State.CanOpenStream(uint64(st.ID)) {
		st.h3Rejected = true
		if isH3RequestStreamID(uint64(st.ID)) {
			c.resetSend(st, uint64(H3RequestRejected))
		}
		return false
	}
	if c.H3State != nil && isH3RequestStreamID(uint64(st.ID)) {
		c.H3State.StreamOpened()
	}
	return c.handler != nil
}

func (c *Conn) notifyStream(st *Stream) bool {
	c.handler.OnStream(&c.State, st.ID)
	return !c.applicationClosed()
}

// introduceStream reports whether the current frame can proceed after OnStream.
func (c *Conn) introduceStream(st *Stream) bool {
	return !st.unannounced || !c.admitStream(st) || c.notifyStream(st)
}

// SendStream admits a copy of data and its optional FIN for numbered output
// from Tick. The caller can reuse data on return. A false result admits
// nothing. Repeated writes at the same offset must specify the same bytes.
// A local ID opens implicitly within the peer grant. A peer-initiated
// bidirectional ID must already be open, explicitly or implicitly.
// Network loss makes unacknowledged fragments eligible for retry.
func (c *Conn) SendStream(streamID uint64, offset uint64, data []byte, fin bool) bool {
	return c.sendStream(streamID, offset, data, fin, 3, c.H3State)
}

func (c *Conn) sendStream(streamID, offset uint64, data []byte, fin bool, urgency uint8, prioritySource *H3ConnState) bool {
	if c.applicationClosed() {
		return false
	}
	if streamFrameSize(streamID, offset, len(data)) < 0 {
		return false
	}
	end := offset + uint64(len(data))
	if end < offset {
		return false
	}
	sid := StreamID(streamID)
	st := c.Streams.Get(sid)
	if !c.canSendOn(sid, st) || !c.checkSendCredit(sid, st, end) {
		return false
	}
	if st != nil {
		if st.finalKnown && (end > st.SendCredit || fin && end != st.SendCredit) || fin && end < st.SendCredit {
			return false
		}
		// A reset permits only its outstanding prefix. Both frame types
		// can end the send direction with no prefix at all.
		if st.SendState == StreamSendDataRecvd || st.SendState == StreamSendResetRecvd ||
			st.sendReset != 0 && (st.reliableEnd == 0 || fin || end > st.reliableEnd) {
			return false
		}
	}

	s := &c.Scheduler
	if s.nStream == len(s.streams) {
		return false
	}
	source := s.recovery.own(data)
	if source == nil {
		return false
	}
	s.appendStream(queuedData{source: source, streamID: streamID, offset: offset, data: source.buf, fin: fin,
		urgency: urgency, prioritySource: prioritySource, keepOnReset: st != nil && st.sendReset != 0})
	st = c.commitSendCredit(sid, end, fin, st)
	if st.SendState == StreamSendReady {
		st.SendState = StreamSendSend
	}
	c.route.wake()
	return true
}

// Open local IDs lazily so a high stream number consumes its cumulative
// grant without allocating each implicitly opened lower stream.
func (c *Conn) canSendOn(sid StreamID, st *Stream) bool {
	if c.Streams.isClosed(sid) || st != nil && st.writer != nil {
		return false
	}
	seq := uint64(sid >> 2)
	if sid.Initiator() != c.initiator {
		if st != nil && st.h3Rejected {
			return false
		}
		if c.H3State != nil && (st == nil || st.unannounced) && !c.H3State.CanOpenStream(uint64(sid)) {
			return false
		}
		return sid.Type() == StreamBidi && (st != nil || seq < c.peerOpened[StreamBidi])
	}
	return seq < c.Streams.local[sid.Type()].limit
}

// SetPeerStreamDataLimits installs the peer's initial_max_stream_data values
// in transport-parameter order (bidi_local, bidi_remote, uni). Each defaults
// to zero. A later installation can raise limits without revoking credit.
func (c *Conn) SetPeerStreamDataLimits(bidiLocal, bidiRemote, uni uint64) bool {
	limits := [3]uint64{bidiLocal, bidiRemote, uni}
	for i, n := range limits {
		if n > MaxVarint || n < c.peerStreamData[i] {
			return false
		}
	}
	c.peerStreamData = limits
	for _, st := range c.Streams.streams {
		c.initSendLimit(st)
	}
	return true
}

func (c *Conn) initialSendLimit(sid StreamID) uint64 {
	if sid.Type() == StreamUni {
		return c.peerStreamData[2]
	}
	if sid.Initiator() == c.initiator {
		return c.peerStreamData[1]
	}
	return c.peerStreamData[0]
}

func (c *Conn) initSendLimit(st *Stream) {
	if st.ID.Type() != StreamUni || st.ID.Initiator() == c.initiator {
		c.raiseSendLimit(st, c.initialSendLimit(st.ID))
	}
}

func (c *Conn) raiseSendLimit(st *Stream, limit uint64) {
	st.SendMaxDataKnown = true
	if limit > st.SendMaxData {
		st.SendMaxData = limit
		if w := st.writer; w != nil && w.queue != nil && w.queue != &c.Scheduler.writers[allWriters] {
			c.Scheduler.removeWriter(w)
			c.Scheduler.scheduleWriter(w)
		}
	}
}

func (c *Conn) initialReceiveWindow(id StreamID) uint64 {
	if id.Type() == StreamUni {
		return c.localStreamData[2]
	}
	if id.Initiator() == c.initiator {
		return c.localStreamData[0]
	}
	return c.localStreamData[1]
}

// OpenStream and a standalone Conn's stream map expose the ring itself.
// A flight delivers peer streams only through handler spans or StreamReader.
func (c *Conn) exposesStream(id StreamID) bool {
	return !c.ownsStreamState || id.Initiator() == c.initiator
}

func (c *Conn) newStreamState(id StreamID) *Stream {
	var st *Stream
	if c.exposesStream(id) {
		// A caller can keep the ring without retaining the stream.
		st = &Stream{RecvRing: new(RingBuffer)}
	} else {
		record := new(struct {
			stream Stream
			ring   RingBuffer
		})
		st = &record.stream
		st.RecvRing = &record.ring
	}
	local := id.Initiator() == c.initiator
	st.ID = id
	st.unannounced = !local
	c.initSendLimit(st)
	if local && id.Type() == StreamUni {
		st.recvMode = sendOnly
	} else {
		st.RecvMaxData = c.initialReceiveWindow(id)
		st.recvWindow = st.RecvMaxData
	}
	return st
}

func (c *Conn) newStream(id StreamID, capacity int) *Stream {
	st := c.newStreamState(id)
	// A flight can wait for the first positive grant before reserving
	// storage. A standalone Conn also accepts caller-sized rings.
	if st.recvMode == sendOnly || c.ownsStreamState && st.recvWindow == 0 {
		return st
	}
	if uint64(capacity) < st.RecvMaxData {
		capacity = c.recvBufferSize
	}
	c.reserveStreamReceive(st, capacity)
	return st
}

func (c *Conn) reserveStreamReceive(st *Stream, capacity int) {
	// Exposed rings also support single-slice reads across a wrap.
	st.RecvRing.reserveReceive(capacity, c.exposesStream(st.ID))
}

func (c *Conn) checkSendCredit(sid StreamID, st *Stream, end uint64) bool {
	var credit uint64
	limit := c.initialSendLimit(sid)
	if st != nil {
		if st.SendMaxDataKnown {
			limit = max(limit, st.SendMaxData)
		}
		credit = st.SendCredit
	}
	return end <= limit && (end <= credit || end-credit <= c.SendFlowCtrl.Available())
}

// Commit only after reserving output so a refused write consumes no stream ID or credit.
func (c *Conn) commitSendCredit(sid StreamID, end uint64, final bool, st *Stream) *Stream {
	if st == nil {
		st = c.materializeStream(sid)
	}
	if sid.Initiator() == c.initiator {
		count := &c.Streams.local[sid.Type()]
		count.next = max(count.next, uint64(sid>>2)+1)
	}
	if end > st.SendCredit {
		c.SendFlowCtrl.consumed += end - st.SendCredit
		st.SendCredit = end
	}
	st.finalKnown = st.finalKnown || final
	return st
}

// OpenStream opens a new locally-initiated bidirectional stream.
// Returns the stream or an error if the peer's stream limit is reached.
func (c *Conn) OpenStream() (*Stream, error) {
	return c.Streams.OpenBidi(c.initiator, c.recvBufferSize)
}

// OpenUniStream opens a new locally-initiated unidirectional stream.
// Returns the stream or an error if the peer's stream limit is reached.
func (c *Conn) OpenUniStream() (*Stream, error) {
	return c.Streams.OpenUni(c.initiator, c.recvBufferSize)
}

// A peer stop can cancel an unprotected writer waiting for credit. Once
// the reset is queued, its final size and error code are fixed.
func (c *Conn) resetSend(st *Stream, code uint64) {
	protected := st.writer != nil && st.writer.protected
	if st.SendState >= StreamSendDataRecvd || st.sendReset != 0 && (st.finalKnown || protected) {
		return
	}
	kind := baseReset
	var end uint64
	if protected {
		kind, end = reliableReset, st.reliableEnd
	} else if st.stopReceived && c.peerReliableReset && st.ID.Initiator() != c.initiator {
		// STOP_SENDING can open a bidirectional stream before OnStream
		// has a chance to protect the empty reply prefix.
		kind = reliableReset
	}
	c.startReset(st, kind, code, end)
}

// Remove carriers of the previous ending before changing the decision.
// Their ACKs can still cover surviving bytes, never the new reset.
func (s *Scheduler) setReset(st *Stream, kind resetKind, code, reliableSize uint64) {
	s.trimStream(uint64(st.ID), reliableSize)
	st.sendReset, st.resetCode, st.reliableEnd = kind, code, reliableSize
	st.endAcked = false
}

func (c *Conn) startReset(st *Stream, kind resetKind, code, reliableSize uint64) {
	s := &c.Scheduler
	s.setReset(st, kind, code, reliableSize)
	if w := st.writer; w != nil {
		w.finished, w.waiting = false, false
		w.readyAppend()
		// Keep the writer's place and charge only bytes actually assigned.
		// The peer may grant further credit only after reading this prefix.
		if st.SendCredit < reliableSize {
			w.end = reliableSize
			return
		}
		if st.SendCredit < w.end {
			w.end = st.SendCredit
			s.recovery.finishDemand()
		}
		s.removeWriter(w)
	}
	s.queueStreamReset(st)
}

// Each send direction owns one reset independently of optional frame slots.
func (s *Scheduler) queueStreamReset(st *Stream) {
	if w := st.writer; w != nil {
		// Recovery records retain their own slices of the promised prefix.
		w.source.buf = nil
	}
	st.SendState, st.finalKnown = StreamSendResetSent, true
	if s.resetTail == nil {
		s.resetHead = st
	} else {
		s.resetTail.nextEnding = st
	}
	s.resetTail = st
}

// ResetStreamAt queues a reliable stream reset and fixes the final size
// when the peer advertised ReliableResetEnabled through NewConnWithParams.
// The caller supplies any missing prefix bytes through SendStream. Tick
// enters Data Sent on emission. The smallest admitted reliable prefix and
// its reset must both be acknowledged for the sending direction to finish.
func (c *Conn) ResetStreamAt(streamID StreamID, errorCode, finalSize, reliableSize uint64) bool {
	if !c.peerReliableReset || c.closing() {
		return false
	}
	f := ResetStreamAtFrame{
		StreamID:     uint64(streamID),
		ErrorCode:    errorCode,
		FinalSize:    finalSize,
		ReliableSize: reliableSize,
	}
	if ResetStreamAtFrameSize(f) < 0 {
		return false
	}
	st := c.Streams.Get(streamID)
	if !c.canSendOn(streamID, st) || !c.checkSendCredit(streamID, st, finalSize) {
		return false
	}
	if st != nil {
		if st.SendCredit > finalSize || st.finalKnown && st.SendCredit != finalSize {
			return false
		}
		if st.sendReset != 0 {
			if st.sendReset == baseReset || errorCode != st.resetCode || reliableSize > st.reliableEnd {
				return false
			}
			if reliableSize == st.reliableEnd {
				return true
			}
		}
		if st.SendState == StreamSendDataRecvd || st.SendState == StreamSendResetRecvd {
			return false
		}
	}
	if !c.Scheduler.enqueueReset(f, true) {
		return false
	}
	st = c.commitSendCredit(streamID, finalSize, true, st)
	if st.sendReset == 0 {
		st.SendState = StreamSendResetSent
	}
	c.Scheduler.setReset(st, reliableReset, errorCode, reliableSize)
	return true
}

// The reset and retirement queues share this link. A retained handle must
// not keep the rest of either queue alive after its owner discards it.
func unlinkEndings(head *Stream) {
	for head != nil {
		head, head.nextEnding = head.nextEnding, nil
	}
}

func (c *Conn) collectStreams() {
	if !c.ownsStreamState {
		// A standalone Conn also admits caller-managed stream transitions.
		c.Streams.gc(c)
		return
	}
	for st := c.terminalStreams; st != nil; st = c.terminalStreams {
		c.terminalStreams, st.nextEnding = st.nextEnding, nil
		c.Streams.retire(st, c)
	}
}

func (c *Conn) retireStream(st *Stream) {
	id := st.ID
	c.Scheduler.trimStream(uint64(id), 0)
	if c.H3State != nil && !st.h3Closed {
		// Rejected and caller-managed streams can bypass HTTP/3 completion.
		c.H3State.retireStreamPriority(uint64(id))
	}
	if id.Initiator() != c.initiator && !c.closing() {
		kind := id.Type()
		c.Scheduler.maxStreams[kind].returnSlot(c.localMaxStreams[kind])
	}
}
