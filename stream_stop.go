// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "io"

// StopRead discards the receive direction of an existing stream. A handler
// can call it from OnStream or OnStreamData, including with eager delivery.
// It never opens a stream. A retained StreamReader can stop the same direction.
func (f *ApplicationFlight) StopRead(id StreamID, code uint64) error {
	st := f.conn.Streams.Get(id)
	if st == nil || st.sendOnly || st.h3Rejected {
		return ErrInvalidTransition
	}
	return (StreamReader{f.conn, st}).StopRead(code)
}

// StopRead discards unread bytes and requests STOP_SENDING if the peer still
// owes data. The bidirectional send half stays usable. Copies of the reader
// subsequently return io.ErrClosedPipe. Repeating the same stop succeeds.
// An already consumed FIN or delivered peer reset returns its original result.
func (r StreamReader) StopRead(code uint64) error {
	c, st := r.conn, r.stream
	if c == nil || c.applicationClosed() {
		return ErrInvalidTransition
	}
	if code > MaxVarint {
		return ErrVarintTooLarge
	}
	if st.readStop != 0 {
		if st.readStop == code+1 {
			return nil
		}
		return io.ErrClosedPipe
	}
	if st.resetDelivered || st.RecvState == StreamRecvResetRecvd ||
		st.RecvState == StreamRecvDataRecvd && st.ReliableSizeKnown && st.RecvRing.readOff >= st.ReliableSize {
		return StreamResetError{Code: st.ResetErrorCode}
	}
	if st.RecvState == StreamRecvDataRead {
		return io.EOF
	}
	st.readStop = code + 1
	st.creditPending = false
	ring := st.RecvRing
	ring.buf, ring.scratch = nil, nil
	c.recvReleased += st.RecvCredit - ring.readOff
	c.updateConnCredit(false)
	if c.completeStoppedRead(st) {
		r.wakeForCredit()
		return nil
	}
	s := &c.Scheduler
	st.readStopPrev = s.readStopTail
	if s.readStopTail == nil {
		s.readStopHead = st
	} else {
		s.readStopTail.readStopNext = st
	}
	s.readStopTail = st
	c.route.wake()
	return nil
}

// After a clean FIN the final offset must be fully covered. An extension
// reset only promises the prefix through the smallest reliable size.
func (c *Conn) completeStoppedRead(st *Stream) bool {
	if st.RecvState < StreamRecvSizeKnown {
		return false
	}
	cut := st.FinalSize
	if st.ReliableSizeKnown {
		cut = st.ReliableSize
	}
	r := st.RecvRing
	if r.contiguousEnd(r.readOff, r.highOff) < cut {
		return false
	}
	if st.ReliableSizeKnown {
		st.RecvState = StreamRecvResetRead
	} else {
		st.RecvState = StreamRecvDataRead
	}
	c.finishReadStop(st)
	return true
}

func (c *Conn) finishReadStop(st *Stream) {
	st.RecvRing.presence = nil
	s := &c.Scheduler
	s.removeReadStop(st)
	// A terminal response settles the request even if its packet ACK is
	// late. A published host target still owns its ciphertext independently.
	for i := range s.recovery.fragments {
		f := &s.recovery.fragments[i]
		if f.kind == FrameStopSending && f.streamID == uint64(st.ID) {
			s.recovery.release(f)
			s.recovery.compact()
			break
		}
	}
	c.finishH3Stream(st)
}

func (s *Scheduler) removeReadStop(st *Stream) {
	if st.readStopPrev != nil {
		st.readStopPrev.readStopNext = st.readStopNext
	} else if s.readStopHead == st {
		s.readStopHead = st.readStopNext
	} else {
		return
	}
	if st.readStopNext != nil {
		st.readStopNext.readStopPrev = st.readStopPrev
	} else {
		s.readStopTail = st.readStopPrev
	}
	st.readStopPrev, st.readStopNext = nil, nil
}
