// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

func (c *Conn) finishH3Stream(st *Stream) {
	if c.H3State == nil || st.h3Rejected || st.h3Closed || st.unannounced || !st.IsTerminal() {
		return
	}
	st.h3Closed = true
	if st.sendOnly && st.sendReset != nil {
		if p := c.H3State.pushOnStream(uint64(st.ID)); p != nil {
			c.H3State.settlePush(p.id, &c.H3State.canceledPushes)
		}
	} else {
		c.H3State.StreamClosedID(uint64(st.ID))
	}
	c.H3State.RemoveStreamPriority(uint64(st.ID))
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
	st := c.recvStream(sid)
	if st != nil && !c.introduceStream(st) {
		return nil
	}
	return st
}

func (c *Conn) materializeStream(sid StreamID) *Stream {
	st := c.newStream(sid, c.recvBufferSize)
	st.unannounced = sid.Initiator() != c.initiator
	c.Streams.Insert(st)
	return st
}

// introduceStream reports whether the current frame can proceed after OnStream.
func (c *Conn) introduceStream(st *Stream) bool {
	if !st.unannounced {
		return true
	}
	st.unannounced = false
	if c.H3State != nil && !c.H3State.CanOpenStream(uint64(st.ID)) {
		st.h3Rejected = true
		if isH3RequestStreamID(uint64(st.ID)) {
			c.resetSend(st, uint64(H3RequestRejected))
		}
		return true
	}
	if c.H3State != nil && isH3RequestStreamID(uint64(st.ID)) {
		c.H3State.StreamOpened()
	}
	if c.handler != nil {
		c.handler.OnStream(&c.State, st.ID)
		return !c.applicationClosed()
	}
	return true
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
		if st.SendState == StreamSendDataRecvd || st.SendState == StreamSendResetRecvd ||
			st.sendReset != nil && (st.sendReset.base || fin || end > st.sendReset.ReliableSize) {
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
		urgency: urgency, prioritySource: prioritySource, keepOnReset: st != nil && st.sendReset != nil})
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
		return sid.Type() == StreamBidi && (st != nil || seq < c.peerOpenedBidi)
	}
	if sid.Type() == StreamBidi {
		return seq < c.Streams.maxBidiLocal
	}
	return seq < c.Streams.maxUniLocal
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
		st.SendMaxData = max(st.SendMaxData, c.initialSendLimit(st.ID))
		st.SendMaxDataKnown = true
	}
}

func (c *Conn) newStream(id StreamID, capacity int) *Stream {
	window := c.localStreamData[1] // peer-initiated bidirectional
	if id.Type() == StreamUni {
		window = c.localStreamData[2]
	} else if id.Initiator() == c.initiator {
		window = c.localStreamData[0]
	}
	if uint64(capacity) < window {
		capacity = c.recvBufferSize
	}
	st := NewStream(id, capacity)
	st.sendOnly = id.Type() == StreamUni && id.Initiator() == c.initiator
	st.RecvMaxData, st.recvWindow = window, window
	c.initSendLimit(st)
	return st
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
		next := uint64(sid>>2) + 1
		if sid.Type() == StreamBidi {
			c.Streams.nextBidi = max(c.Streams.nextBidi, next)
		} else {
			c.Streams.nextUni = max(c.Streams.nextUni, next)
		}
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

// The local writer or a STOP_SENDING from the peer can abort the send half.
// Queue its single base reset independently of the optional extension slots.
func (c *Conn) resetSend(st *Stream, code uint64) {
	if st.sendReset != nil || st.SendState >= StreamSendDataRecvd {
		return
	}
	reset := &outgoingReset{ResetStreamAtFrame: ResetStreamAtFrame{
		StreamID: uint64(st.ID), ErrorCode: code, FinalSize: st.SendCredit,
	}, base: true}
	if w := st.writer; w != nil {
		c.Scheduler.removeWriter(w)
		w.waiting = false
		w.source.buf = nil
	}
	c.Scheduler.trimStream(uint64(st.ID), 0)
	st.sendReset, st.SendState, st.finalKnown = reset, StreamSendResetSent, true
	s := &c.Scheduler
	if s.stopTail == nil {
		s.stopHead = reset
	} else {
		s.stopTail.next = reset
	}
	s.stopTail = reset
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
		if prev := st.sendReset; prev != nil {
			if prev.base || errorCode != prev.ErrorCode || reliableSize > prev.ReliableSize {
				return false
			}
			if reliableSize == prev.ReliableSize {
				return true
			}
		}
		if st.SendState == StreamSendDataRecvd || st.SendState == StreamSendResetRecvd {
			return false
		}
	}
	reset := &outgoingReset{ResetStreamAtFrame: f}
	if !c.Scheduler.enqueueReset(f, reset) {
		return false
	}
	c.Scheduler.trimStream(uint64(streamID), reliableSize)
	st = c.commitSendCredit(streamID, finalSize, true, st)
	if st.sendReset == nil {
		st.SendState = StreamSendResetSent
	}
	st.sendReset = reset
	return true
}

func (c *Conn) retireStream(id StreamID) {
	c.Scheduler.trimStream(uint64(id), 0)
	if c.H3State != nil {
		c.H3State.RemoveStreamPriority(uint64(id))
	}
	if id.Initiator() != c.initiator && !c.closing() {
		if id.Type() == StreamBidi {
			c.Scheduler.maxStreamsBidi.returnSlot(c.localMaxStreamsBidi)
		} else {
			c.Scheduler.maxStreamsUni.returnSlot(c.localMaxStreamsUni)
		}
	}
}
