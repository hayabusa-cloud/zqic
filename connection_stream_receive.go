// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// Charge the first end before allocating a peer stream on a flight.
// Control frames that introduce a stream carry no receive charge.
func (c *Conn) recvStream(sid StreamID, end uint64) *Stream {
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
	if !c.ownsStreamState {
		return c.materializeStream(sid)
	}
	if end > c.initialReceiveWindow(sid) || c.FlowCtrl.Consume(end) != nil {
		c.closeWithTransportError(FlowControlError)
		return nil
	}
	st := c.newPendingStream(sid)
	st.RecvCredit = end
	return st
}

// Only the increase in the highest offset consumes connection credit.
// On a flight, recvStream has already charged a new peer stream's first frame.
func (c *Conn) receiveCharge(st *Stream, end uint64) (uint64, bool) {
	if end > st.RecvMaxData {
		return 0, false
	}
	if end <= st.RecvCredit {
		return 0, true
	}
	delta := end - st.RecvCredit
	return delta, delta <= c.FlowCtrl.Available()
}

// No owner callback can spend credit between receiveCharge and this commit.
func (c *Conn) commitRecvCredit(st *Stream, delta uint64) {
	if delta == 0 {
		return
	}
	c.FlowCtrl.consumed += delta
	st.RecvCredit += delta
	if st.recvMode == recvStopped {
		c.recvReleased += delta
		c.updateConnCredit(false)
	}
}

func (c *Conn) onStreamReset(f *ParsedFrame) {
	reliable := f.Type == FrameResetStreamAt
	// RESET_STREAM_AT carries the reliable size in Offset.
	if reliable && f.Offset > f.FinalSize {
		c.closeWithTransportError(FrameEncodingError)
		return
	}
	st := c.recvStream(StreamID(f.StreamID), f.FinalSize)
	if st == nil || !c.acceptResetFields(st, f.FinalSize, f.ErrorCode) {
		return
	}
	// A grant raised by OnStream cannot extend the accepted final size.
	// Wait for that callback to choose delivery or discard before reserving.
	introducing := st.unannounced && st.recvMode == recvPending
	if introducing {
		st.recvMode = recvNormal
	}
	if !c.introduceStream(st) || c.receiveSettled(st) {
		return
	}
	if reliable && st.ReliableSizeKnown && f.Offset > st.ReliableSize {
		return // A reordered reset cannot extend the promised prefix.
	}
	first := c.commitReceiveSize(st)
	st.ResetErrorCode, st.ResetErrorKnown = f.ErrorCode, true
	if reliable {
		c.releaseReadSuffix(st, f.Offset)
		st.ReliableSize, st.ReliableSizeKnown = f.Offset, true
		if introducing && f.Offset != 0 {
			if st.recvMode == recvStopped {
				st.RecvRing.reserveFixedHoles(f.Offset, f.Offset)
			} else {
				st.recvMode = recvPending
			}
		}
		c.deliverStreamData(st)
	} else {
		c.resetRecvStream(st)
	}
	if first {
		c.notifyFinalSize(st)
	}
}

// A first end must cover every charged offset, even across a gap.
// After that, data may end earlier but every FIN and reset must agree.
func (st *Stream) acceptsReceiveEnd(end uint64, final bool) bool {
	if !final {
		return st.RecvState < StreamRecvSizeKnown || end <= st.FinalSize
	}
	return end >= st.RecvCredit && (st.RecvState < StreamRecvSizeKnown || end == st.FinalSize)
}

func (c *Conn) acceptResetFields(st *Stream, finalSize, errorCode uint64) bool {
	if !st.acceptsReceiveEnd(finalSize, true) {
		c.closeWithTransportError(FinalSizeError)
		return false
	}
	if st.ResetErrorKnown && st.ResetErrorCode != errorCode {
		c.closeWithTransportError(StreamStateError)
		return false
	}
	delta, ok := c.receiveCharge(st, finalSize)
	if !ok {
		c.closeWithTransportError(FlowControlError)
		return false
	}
	c.commitRecvCredit(st, delta)
	return true
}

// An accepted FIN or reset covers every charged offset, so its end is
// now RecvCredit. The first such frame fixes the size and retires the grant.
// Only that frame reports the size, after delivery callbacks return.
func (c *Conn) commitReceiveSize(st *Stream) bool {
	if st.RecvState >= StreamRecvSizeKnown {
		return false
	}
	c.Scheduler.removeStreamGrant(st)
	st.FinalSize, st.RecvState = st.RecvCredit, StreamRecvSizeKnown
	return true
}

func (c *Conn) notifyFinalSize(st *Stream) {
	if h, ok := c.handler.(ReceiveFinalSizeHandler); ok && !st.h3Rejected && !c.applicationClosed() {
		h.OnReceiveFinalSize(&c.State, st.ID, st.FinalSize)
	}
}

// releaseReadSuffix runs before shortening the delivery limit. The final
// size stays charged. Only the unread part of the old promise can be freed.
func (c *Conn) releaseReadSuffix(st *Stream, keep uint64) {
	if st.recvMode == recvStopped {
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

func (c *Conn) resetRecvStream(st *Stream) {
	c.releaseReadSuffix(st, 0)
	st.RecvState = StreamRecvResetRecvd
	if c.onReadable == nil && c.handler != nil && !st.h3Rejected && st.recvMode != recvStopped {
		c.handler.OnStreamReset(&c.State, st.ID, st.ResetErrorCode)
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
	if st.recvMode == recvStopped {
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

	st := c.recvStream(StreamID(f.StreamID), end)
	if st == nil {
		return
	}

	if !st.acceptsReceiveEnd(end, f.Fin) {
		c.closeWithTransportError(FinalSizeError)
		return
	}
	if st.RecvState >= StreamRecvDataRecvd {
		// Stream receive side is terminal or reset; final-size checks above still apply.
		return
	}
	delta, ok := c.receiveCharge(st, end)
	if !ok {
		c.closeWithTransportError(FlowControlError)
		return
	}
	// An empty frame can raise RecvCredit. Even a matching FIN adds no
	// coverage to a reset whose prefix is still entirely missing.
	r := st.RecvRing
	if st.recvMode == recvPending && (dataLen != 0 || f.Fin && !st.ReliableSizeKnown) {
		st.recvMode = recvNormal
		switch {
		case st.ReliableSizeKnown && (offset != 0 || end < st.ReliableSize):
			// Until the prefix is complete, overlaps anywhere below the
			// final size must still agree, including beyond the promise.
			gaps := st.FinalSize
			if end == st.FinalSize {
				gaps = offset
			}
			r.reserveFinal(st.FinalSize, gaps)
		case st.ReliableSizeKnown:
			// The reset already introduced and charged the stream. Only
			// the promised bytes remain visible, followed by the reset.
			keep := st.ReliableSize
			data = data[:keep:keep]
			if c.onReadable == nil {
				r.highOff = keep
				c.deliverEager(st, data, nil, false)
				return
			}
			r.reserveFinal(keep, 0)
		case !f.Fin:
			r.reserveReceive(c.recvBufferSize, false)
		case offset == 0 && c.onReadable == nil:
			// OnStream can stop the read. Record coverage before the
			// callback and keep the packet borrow on the stack.
			r.highOff = end
			c.acceptStreamData(st, delta, true, data[:len(data):len(data)])
			return
		default:
			r.reserveFinal(end, offset)
		}
	}
	readOff := r.ReadOffset()
	var err error
	if st.recvMode == recvStopped {
		if st.ReliableSizeKnown {
			end = min(end, st.ReliableSize)
		}
		if lo := max(offset, readOff); lo < end {
			err = r.recordRange(lo, end)
		}
	} else {
		if offset < readOff {
			if r.acceptedPrefixConflicts(offset, data) {
				c.closeWithTransportError(ProtocolViolation)
				return
			}
			if end <= readOff {
				if f.Fin {
					c.acceptStreamData(st, delta, true, nil)
				}
				return
			}
			data = data[readOff-offset:]
			offset = readOff
		}
		err = r.Insert(offset, data)
	}
	if err != nil {
		c.closeForStreamInsertError(err)
		return
	}
	c.acceptStreamData(st, delta, f.Fin, nil)
}

// Commit credit and FIN only after validating the data and its overlaps.
// A retained reader can observe this end even after connection closure.
func (c *Conn) acceptStreamData(st *Stream, delta uint64, fin bool, borrowed []byte) {
	c.commitRecvCredit(st, delta)
	first := fin && c.commitReceiveSize(st)
	// A previously stopped implicit stream still needs its introduction.
	if !c.introduceStream(st) {
		return
	}
	if borrowed == nil {
		c.deliverStreamData(st)
	} else if st.recvMode != recvStopped {
		c.deliverEager(st, borrowed, nil, true)
	}
	if first {
		c.notifyFinalSize(st)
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
	if st.recvMode == recvStopped {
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
		if len(second) > 0 && st.recvMode != recvStopped && !c.applicationClosed() {
			c.handler.OnStreamData(&c.State, st.ID, second, finalDelivered)
		}
		if len(first) == 0 && finalDelivered {
			c.handler.OnStreamData(&c.State, st.ID, nil, true)
		}
	}
	if st.recvMode != recvStopped && !c.applicationClosed() {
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
