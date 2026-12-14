// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

func (c *Conn) recvStream(sid StreamID) *Stream {
	st, ok := c.lookupIncomingStream(sid)
	if ok && st == nil {
		return c.materializeStream(sid)
	}
	return st
}

// Only a fresh peer stream on a flight returns (nil, true). Its first
// frame can determine storage. A standalone Conn exposes the full ring.
func (c *Conn) lookupIncomingStream(sid StreamID) (*Stream, bool) {
	if sid.Type() == StreamUni && sid.Initiator() == c.initiator {
		c.closeWithTransportError(StreamStateError)
		return nil, false
	}
	if st := c.Streams.Get(sid); st != nil {
		return st, true
	}
	if c.Streams.isClosed(sid) {
		return nil, false
	}
	if sid.Initiator() == c.initiator {
		if c.Streams.localOpened(sid) {
			return c.materializeStream(sid), true
		}
		c.closeWithTransportError(StreamStateError)
		return nil, false
	}
	seq := uint64(sid >> 2)
	if seq >= c.localMaxStreams[sid.Type()] {
		c.closeWithTransportError(StreamLimitError)
		return nil, false
	}
	c.peerOpened[sid.Type()] = max(c.peerOpened[sid.Type()], seq+1)
	if !c.ownsStreamState {
		return c.materializeStream(sid), true
	}
	return nil, true
}

func (c *Conn) checkRecvCredit(st *Stream, end uint64) bool {
	if end > st.RecvMaxData {
		c.closeWithTransportError(FlowControlError)
		return false
	}
	if end <= st.RecvCredit {
		return true
	}
	if end-st.RecvCredit > c.FlowCtrl.Available() {
		c.closeWithTransportError(FlowControlError)
		return false
	}
	return true
}

func (c *Conn) consumeRecvCredit(st *Stream, end uint64) bool {
	if end <= st.RecvCredit {
		return true
	}
	delta := end - st.RecvCredit
	if err := c.FlowCtrl.Consume(delta); err != nil {
		c.closeWithTransportError(FlowControlError)
		return false
	}
	st.RecvCredit = end
	if st.readStopped {
		c.recvReleased += delta
		c.updateConnCredit(false)
	}
	return true
}

// Charge a first FIN or reset before using its final size for storage.
// OnStream needs a cursor even when no bytes remain to deliver.
func (c *Conn) newFinalStream(sid StreamID, end uint64) *Stream {
	st := c.newStreamState(sid)
	if !c.checkRecvCredit(st, end) || !c.consumeRecvCredit(st, end) {
		return nil
	}
	st.RecvRing = &RingBuffer{mask: uint64(c.recvBufferSize - 1)}
	c.Streams.Insert(st)
	return st
}

func (c *Conn) onStreamReset(f *ParsedFrame) {
	reliable := f.Type == FrameResetStreamAt
	// RESET_STREAM_AT carries the reliable size in Offset.
	if reliable && f.Offset > f.FinalSize {
		c.closeWithTransportError(FrameEncodingError)
		return
	}
	sid := StreamID(f.StreamID)
	st, ok := c.lookupIncomingStream(sid)
	if !ok {
		return
	}
	if st == nil {
		st = c.newFinalStream(sid, f.FinalSize)
		if st == nil {
			return
		}
		// While a prefix is missing, later STREAM frames can overlap
		// anywhere below the final size, even beyond the promised bytes.
		if reliable && f.Offset != 0 {
			st.RecvRing.reserveFinal(f.FinalSize, true)
		}
	} else if !c.acceptResetFields(st, f.FinalSize, f.ErrorCode) {
		return
	}
	if !c.introduceStream(st) || c.receiveSettled(st) {
		return
	}
	if !reliable {
		st.FinalSize = f.FinalSize
		c.resetRecvStream(st, f.ErrorCode)
		return
	}
	if st.ReliableSizeKnown && f.Offset > st.ReliableSize {
		return // A reordered reset cannot extend the promised prefix.
	}
	c.releaseReadSuffix(st, f.Offset)
	st.FinalSize = f.FinalSize
	st.ReliableSize = f.Offset
	st.ReliableSizeKnown = true
	st.ResetErrorKnown = true
	st.ResetErrorCode = f.ErrorCode
	if st.RecvState < StreamRecvSizeKnown {
		c.Scheduler.removeStreamGrant(st)
		st.RecvState = StreamRecvSizeKnown
	}
	c.deliverStreamData(st)
}

func (c *Conn) acceptResetFields(st *Stream, finalSize, errorCode uint64) bool {
	if finalSize < st.RecvCredit || st.RecvState >= StreamRecvSizeKnown && st.FinalSize != finalSize {
		c.closeWithTransportError(FinalSizeError)
		return false
	}
	if st.ResetErrorKnown && st.ResetErrorCode != errorCode {
		c.closeWithTransportError(StreamStateError)
		return false
	}
	if !c.checkRecvCredit(st, finalSize) {
		return false
	}
	return c.consumeRecvCredit(st, finalSize)
}

// releaseReadSuffix runs before shortening the delivery limit. The final
// size stays charged. Only the unread part of the old promise can be freed.
func (c *Conn) releaseReadSuffix(st *Stream, keep uint64) {
	if st.readStopped {
		return
	}
	end := st.RecvCredit
	if st.ReliableSizeKnown {
		end = st.ReliableSize
	}
	if start := max(keep, st.RecvRing.ReadOffset()); start < end {
		c.recvReleased += end - start
	}
}

func (c *Conn) resetRecvStream(st *Stream, errorCode uint64) {
	c.releaseReadSuffix(st, 0)
	st.ResetErrorKnown = true
	st.ResetErrorCode = errorCode
	c.Scheduler.removeStreamGrant(st)
	st.RecvState = StreamRecvResetRecvd
	if c.onReadable == nil && c.handler != nil && !st.h3Rejected && !st.readStopped {
		c.handler.OnStreamReset(&c.State, st.ID, errorCode)
	}
	c.settleReset(st)
	if c.onReadable != nil && !st.h3Rejected {
		c.notifyReadable(st, 0)
	}
}

// A retained prefix can still be shortened by a peer reset until consumption.
func (c *Conn) receiveSettled(st *Stream) bool {
	if st.RecvState == StreamRecvDataRecvd && c.onReadable != nil && !st.h3Rejected {
		return st.resetDelivered
	}
	return st.RecvState >= StreamRecvDataRecvd
}

func (c *Conn) settleReset(st *Stream) {
	if st.resetDelivered {
		return
	}
	st.resetDelivered = true
	if st.readStopped {
		c.finishReadStop(st)
		return
	}
	c.finishReceive(st)
	c.updateConnCredit(false)
}

// Receive storage ends independently of the reply writer. Retained handles
// still observe the same offsets and terminal result after collection.
func (c *Conn) finishReceive(st *Stream) {
	if c.ownsStreamState {
		r := st.RecvRing
		*r = RingBuffer{readOff: r.readOff, highOff: r.highOff}
	}
	c.finishStream(st)
}

func (c *Conn) completeReliableReset(sid StreamID, st *Stream) {
	st.RecvState = StreamRecvDataRecvd
	if c.onReadable == nil && c.handler != nil && !st.h3Rejected {
		c.handler.OnStreamReset(&c.State, sid, st.ResetErrorCode)
	}
	st.ReliableResetDelivered = true
	c.settleReset(st)
}

func (c *Conn) onStreamData(f *ParsedFrame) {
	offset := f.Offset
	data := f.Data
	dataLen := uint64(len(data))
	if !streamDataRangeOK(offset, dataLen) {
		c.closeWithTransportError(FrameEncodingError)
		return
	}
	end := offset + dataLen

	sid := StreamID(f.StreamID)
	st, ok := c.lookupIncomingStream(sid)
	if !ok {
		return
	}
	if st == nil {
		if f.Fin {
			c.receiveFirstFIN(sid, offset, data)
			return
		}
		st = c.materializeStream(sid)
	}

	if st.RecvState >= StreamRecvSizeKnown && end > st.FinalSize {
		c.closeWithTransportError(FinalSizeError)
		return
	}
	if f.Fin {
		if st.RecvState >= StreamRecvSizeKnown && st.FinalSize != end {
			c.closeWithTransportError(FinalSizeError)
			return
		}
		if end < st.RecvCredit {
			c.closeWithTransportError(FinalSizeError)
			return
		}
	}
	if st.RecvState >= StreamRecvDataRecvd {
		// Stream receive side is terminal or reset; final-size checks above still apply.
		return
	}
	if !c.checkRecvCredit(st, end) {
		return
	}
	if f.Fin {
		st.FinalSize = end
		if st.RecvState < StreamRecvSizeKnown {
			c.Scheduler.removeStreamGrant(st)
			st.RecvState = StreamRecvSizeKnown
		}
	}

	readOff := st.RecvRing.ReadOffset()
	var err error
	if st.readStopped {
		if lo := max(offset, readOff); lo < end {
			err = st.RecvRing.recordRange(lo, end)
		}
	} else {
		if offset < readOff {
			if st.RecvRing.acceptedPrefixConflicts(offset, data) {
				c.closeWithTransportError(ProtocolViolation)
				return
			}
			if end <= readOff {
				if f.Fin {
					c.deliverStreamData(st)
				}
				return
			}
			data = data[readOff-offset:]
			offset = readOff
		}
		err = st.RecvRing.Insert(offset, data)
	}
	if err != nil {
		c.closeForStreamInsertError(err)
		return
	}
	// The peer can first name an implicit stream after the owner stopped reading it.
	if !c.consumeRecvCredit(st, end) || !c.introduceStream(st) {
		return
	}
	c.deliverStreamData(st)
}

// The first FIN fixes every possible byte position before the flight has
// reserved a window. Charge the whole range, including any missing prefix.
func (c *Conn) receiveFirstFIN(sid StreamID, offset uint64, data []byte) {
	end := offset + uint64(len(data))
	st := c.newFinalStream(sid, end)
	if st == nil {
		return
	}
	st.RecvState, st.FinalSize = StreamRecvSizeKnown, end
	r := st.RecvRing
	if offset == 0 && c.onReadable == nil {
		// StopRead needs coverage even during OnStream. Keep the borrow
		// on the call stack so no exit can leave the packet in the stream.
		r.highOff = end
		if c.introduceStream(st) && !st.readStopped {
			c.deliverEager(st, data[:len(data):len(data)], nil, true)
		}
		return
	}

	r.reserveFinal(end, offset != 0)
	if err := r.Insert(offset, data); err != nil {
		c.closeForStreamInsertError(err)
		return
	}
	if c.introduceStream(st) {
		c.deliverStreamData(st)
	}
}

func (c *Conn) closeForStreamInsertError(err error) {
	switch err {
	case ErrOverlap:
		c.closeWithTransportError(ProtocolViolation)
	case ErrOutOfWindow:
		c.closeWithTransportError(FlowControlError)
	case ErrGapOverflow:
		c.closeWithTransportError(InternalError)
	default:
		c.closeWithTransportError(InternalError)
	}
}

func (c *Conn) deliverStreamData(st *Stream) {
	if st.readStopped {
		c.completeStoppedRead(st)
		return
	}
	n := st.readableBytes()
	off := st.RecvRing.ReadOffset()
	end := off + uint64(n)
	if c.onReadable != nil && !st.h3Rejected {
		if st.completeReadPrefix(end) {
			st.RecvState = StreamRecvDataRecvd
		}
		c.advanceStreamRead(st, 0)
		c.notifyReadable(st, n)
		return
	}
	first, second := st.RecvRing.spans(off, n)
	finalDelivered := !st.ReliableSizeKnown && st.RecvState == StreamRecvSizeKnown && end == st.FinalSize
	c.deliverEager(st, first, second, finalDelivered)
}

func (c *Conn) deliverEager(st *Stream, first, second []byte, finalDelivered bool) {
	if c.handler != nil && !st.h3Rejected {
		if len(first) > 0 {
			c.handler.OnStreamData(&c.State, st.ID, first, finalDelivered && len(second) == 0)
		}
		if len(second) > 0 && !st.readStopped && !c.applicationClosed() {
			c.handler.OnStreamData(&c.State, st.ID, second, finalDelivered)
		}
		if len(first) == 0 && finalDelivered {
			c.handler.OnStreamData(&c.State, st.ID, nil, true)
		}
	}
	if !st.readStopped && !c.applicationClosed() {
		c.advanceStreamRead(st, len(first)+len(second))
	}
}

func (c *Conn) advanceStreamRead(st *Stream, n int) {
	if n > 0 {
		st.RecvRing.Advance(uint64(n))
		c.recvReleased += uint64(n)
	}
	off := st.RecvRing.ReadOffset()
	if st.ReliableSizeKnown && off >= st.ReliableSize {
		c.completeReliableReset(st.ID, st)
		return
	}
	if (st.RecvState == StreamRecvSizeKnown || st.RecvState == StreamRecvDataRecvd) && off == st.FinalSize {
		st.RecvState = StreamRecvDataRead
		c.finishReceive(st)
	}
	c.updateConnCredit(false)
	c.updateStreamCredit(st, false)
}
