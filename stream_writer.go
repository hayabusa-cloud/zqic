// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"io"

	"code.hybscloud.com/iox"
)

// StreamWriter appends bytes on the connection owner. Copies share the same
// offset, storage and FIN. Drop retained handles when finished.
type StreamWriter struct{ state *streamWrite }

type streamWrite struct {
	flight        *ApplicationFlight
	stream        *Stream
	source        sendSource
	end           uint64 // admitted end; Stream.SendCredit is the numbered end
	finished      bool
	waiting       bool
	appendPending bool // a Service.Append request holds this writer

	prev, next *streamWrite // streams with unnumbered bytes or FIN
	afterACK   *streamWrite // writers whose first retained byte was just acknowledged
}

// StreamWriter obtains the writer for an existing send direction. The first
// lookup reserves its byte window and gives it exclusive ownership of send
// offsets. A stream that already admitted an explicit SendStream is ineligible.
func (f *ApplicationFlight) StreamWriter(id StreamID) (StreamWriter, error) {
	c := f.conn
	s := c.Streams.Get(id)
	if c.applicationClosed() || s == nil || s.h3Rejected || id.Type() == StreamUni && id.Initiator() != c.initiator {
		return StreamWriter{}, ErrInvalidTransition
	}
	if s.writer == nil {
		if s.SendState != StreamSendReady || s.finalKnown {
			return StreamWriter{}, ErrInvalidTransition
		}
		s.writer = &streamWrite{flight: f, stream: s, source: sendSource{buf: make([]byte, f.writeSize)}}
	}
	return StreamWriter{s.writer}, nil
}

// ID returns the stream ID. A zero writer has ID zero and cannot write.
func (w StreamWriter) ID() StreamID {
	if w.state == nil {
		return 0
	}
	return w.state.stream.ID
}

func (w *streamWrite) room() int {
	return len(w.source.buf) - int(w.end-w.stream.ackedBytes.prefix)
}

// Writable checks whether a one-byte Write would succeed without consuming
// space. On a full window it returns iox.ErrWouldBlock and requests the
// configured OnWritable callback when an acknowledgment frees space.
// A finished or reset writer returns [io.ErrClosedPipe]. A zero writer or a
// closing connection returns [ErrInvalidTransition]. At the maximum stream
// offset it returns [ErrVarintTooLarge].
//
// On the connection owner, an [iox.WriteStep] trigger can register its signal
// and then call Writable to account for an earlier acknowledgment.
func (writer StreamWriter) Writable() error {
	w := writer.state
	if err := w.checkWrite(1); err != nil {
		return err
	}
	if w.room() == 0 {
		return w.waitForSpace()
	}
	return nil
}

func (w *streamWrite) checkWrite(size int) error {
	if w == nil || w.flight.conn.applicationClosed() {
		return ErrInvalidTransition
	}
	if w.finished || w.stream.sendReset != nil {
		return io.ErrClosedPipe
	}
	if uint64(size) > MaxVarint-w.end {
		return ErrVarintTooLarge
	}
	return nil
}

func (w *streamWrite) waitForSpace() error {
	w.waiting = w.flight.onWritable != nil
	return iox.ErrWouldBlock
}

// Write copies the accepted prefix at the next stream offset. Local storage
// permits admission even with zero peer credit. If only a prefix fits, Write
// returns its length and iox.ErrWouldBlock. Retry p[n:]. An end beyond
// MaxVarint returns ErrVarintTooLarge before any bytes are copied.
func (writer StreamWriter) Write(p []byte) (int, error) {
	w := writer.state
	n, err := w.write(p)
	if n > 0 {
		w.flight.conn.route.wake()
	}
	return n, err
}

func (w *streamWrite) write(p []byte) (int, error) {
	if err := w.checkWrite(len(p)); err != nil {
		return 0, err
	}
	n := min(len(p), w.room())
	if n > 0 {
		buf := w.source.buf
		i := int(w.end & uint64(len(buf)-1))
		k := copy(buf[i:], p[:n])
		copy(buf, p[k:n])
		w.end += uint64(n)
		w.stream.SendState = StreamSendSend
		w.flight.conn.Scheduler.scheduleWriter(w)
	}
	if n < len(p) {
		return n, w.waitForSpace()
	}
	return n, nil
}

// CloseWrite fixes FIN at the admitted offset, including on an empty or full
// writer. Repeated calls succeed on the finished send half of a live connection.
// The peer can continue sending on a bidirectional stream.
func (writer StreamWriter) CloseWrite() error {
	w := writer.state
	if w == nil || w.flight.conn.applicationClosed() {
		return ErrInvalidTransition
	}
	if w.stream.sendReset != nil {
		return io.ErrClosedPipe
	}
	if !w.finished {
		w.finished, w.waiting = true, false
		w.stream.SendState = StreamSendSend
		w.flight.conn.Scheduler.scheduleWriter(w)
		w.flight.conn.route.wake()
	}
	return nil
}

// ResetWrite aborts this send direction with a QUIC application error code.
// The reset accounts for every byte already assigned to a packet. Repeating
// the same reset succeeds. A completed FIN or another reset returns io.ErrClosedPipe.
func (writer StreamWriter) ResetWrite(code uint64) error {
	w := writer.state
	if w == nil || w.flight.conn.applicationClosed() {
		return ErrInvalidTransition
	}
	if code > MaxVarint {
		return ErrVarintTooLarge
	}
	if reset := w.stream.sendReset; reset != nil {
		if reset.ErrorCode == code {
			return nil
		}
		return io.ErrClosedPipe
	}
	if w.stream.SendState == StreamSendDataRecvd {
		return io.ErrClosedPipe
	}
	w.flight.conn.resetSend(w.stream, code)
	w.flight.conn.route.wake()
	return nil
}

func (s *Scheduler) scheduleWriter(w *streamWrite) {
	if w.prev != nil || s.writeHead == w {
		return
	}
	w.prev = s.writeTail
	if s.writeTail == nil {
		s.writeHead = w
	} else {
		s.writeTail.next = w
	}
	s.writeTail = w
}

func (s *Scheduler) removeWriter(w *streamWrite) {
	if w.prev != nil {
		w.prev.next = w.next
	} else if s.writeHead == w {
		s.writeHead = w.next
	} else {
		return
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else {
		s.writeTail = w.prev
	}
	w.prev, w.next = nil, nil
}

func (s *Scheduler) writeBufferedStreams(pb *PacketBuilder) int {
	n := 0
	last := s.writeTail
	for w := s.writeHead; w != nil && pb.Remaining() >= 4; {
		next := w.next
		if count := w.writePacket(pb); count > 0 {
			n += count
			s.removeWriter(w)
			if w.stream.SendCredit < w.end || w.finished && !w.stream.finalKnown {
				s.scheduleWriter(w)
			}
		}
		if w == last {
			break
		}
		w = next
	}
	return n
}

func (w *streamWrite) writePacket(pb *PacketBuilder) int {
	c, st, buf := w.flight.conn, w.stream, w.source.buf
	frames := 0
	for {
		off := st.SendCredit
		i := int(off & uint64(len(buf)-1))
		n := min(w.end-off, st.SendMaxData-off, c.SendFlowCtrl.Available(), uint64(len(buf)-i))
		fin := w.finished && off+n == w.end
		if n == 0 && !fin {
			return frames
		}
		frame := queuedData{streamID: uint64(st.ID), source: &w.source, offset: off, data: buf[i : i+int(n)], fin: fin}
		count, full := c.Scheduler.writeData(pb, frame, c, FrameStream)
		if count == 0 && !full {
			return frames
		}
		end := off + uint64(count)
		c.commitSendCredit(st.ID, end, full && fin, st)
		frames++
		if !full || end == w.end || i+count < len(buf) {
			return frames
		}
		// A wrapped suffix can fit as a second STREAM frame in the same packet.
	}
}

// Numbered writer bytes have one live recovery interval until acknowledged.
// A split replaces its parent with disjoint children. Once the leading
// interval retires, the remaining intervals already identify the first byte
// that must stay in storage, even when intervening ACKs arrived out of order.
func (r *packetRecovery) reclaimWriters(head *streamWrite, c *Conn) {
	for w := head; w != nil; w = w.afterACK {
		w.stream.ackedBytes.prefix = w.stream.SendCredit
	}
	for i := range r.fragments {
		f := &r.fragments[i]
		if f.kind == FrameStream && len(f.data) != 0 {
			if s := c.Streams.Get(StreamID(f.streamID)); s != nil && s.writer != nil {
				s.ackedBytes.prefix = min(s.ackedBytes.prefix, f.offset)
			}
		}
	}
	for w := head; w != nil; w = w.afterACK {
		w.stream.finishSend()
		c.finishH3Stream(w.stream)
	}
}

func notifyStreamWriters(head *streamWrite) {
	for w := head; w != nil; {
		next := w.afterACK
		w.afterACK = nil
		if w.waiting && !w.flight.conn.applicationClosed() && w.room() > 0 {
			w.waiting = false
			w.flight.onWritable(StreamWriter{w})
		}
		w = next
	}
}
