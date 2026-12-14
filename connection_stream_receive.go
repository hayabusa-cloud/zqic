// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

func (c *Conn) recvStream(sid StreamID) *Stream {
	if sid.Type() == StreamUni && sid.Initiator() == c.initiator {
		c.closeWithTransportError(StreamStateError)
		return nil
	}
	if st := c.Streams.Get(sid); st != nil {
		return st
	}
	if c.Streams.isClosed(sid) {
		return nil
	}
	if sid.Initiator() == c.initiator {
		if c.Streams.localOpened(sid) {
			return c.materializeStream(sid)
		}
		c.closeWithTransportError(StreamStateError)
		return nil
	}
	seq := uint64(sid >> 2)
	if seq >= c.localMaxStreams[sid.Type()] {
		c.closeWithTransportError(StreamLimitError)
		return nil
	}
	c.peerOpened[sid.Type()] = max(c.peerOpened[sid.Type()], seq+1)
	return c.materializeStream(sid)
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
	st := c.recvStream(sid)
	if st == nil {
		return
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
					c.deliverStreamData(sid, st)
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
	c.deliverStreamData(sid, st)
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

func (c *Conn) deliverStreamData(sid StreamID, st *Stream) {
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
	if c.handler != nil && !st.h3Rejected {
		first, second := st.RecvRing.spans(off, n)
		finalDelivered := !st.ReliableSizeKnown && st.RecvState == StreamRecvSizeKnown && end == st.FinalSize
		if len(first) > 0 {
			c.handler.OnStreamData(&c.State, sid, first, finalDelivered && len(second) == 0)
		}
		if len(second) > 0 && !st.readStopped && !c.applicationClosed() {
			c.handler.OnStreamData(&c.State, sid, second, finalDelivered)
		}
		if n == 0 && finalDelivered {
			c.handler.OnStreamData(&c.State, sid, nil, true)
		}
	}
	if !st.readStopped && !c.applicationClosed() {
		c.advanceStreamRead(st, n)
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
