// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"io"

	"code.hybscloud.com/iox"
)

// StreamWriter appends bytes on the connection owner. Copies share the same
// offset, storage and send decision. Drop retained handles when finished.
type StreamWriter struct{ state *streamWrite }

type streamWrite struct {
	conn       *Conn
	stream     *Stream
	source     sendSource
	end        uint64 // admitted end; Stream.SendCredit is the numbered end
	finished   bool
	waiting    bool
	protected  bool          // reliableEnd is a required prefix, including an explicit zero
	appendSlot int           // one plus the Service.Append slot, zero when free
	nextAppend *streamWrite  // shared by the ready and parked lists
	parkedLink **streamWrite // points to this writer only while parked

	queue    *writerQueue // runnable or waiting at a stream limit
	links    [writerViewCount]writerLinks
	report   streamLimit
	afterACK *streamWrite // writers whose first retained byte was just acknowledged
}

// StreamWriter obtains the writer for an existing send direction, including
// one implicitly opened by a higher stream ID of the same type. The first
// lookup reserves its byte window and gives it exclusive ownership of send
// offsets. A stream that already admitted an explicit SendStream is ineligible.
func (f *ApplicationFlight) StreamWriter(id StreamID) (StreamWriter, error) {
	c := f.conn
	s, ok := c.lookupOpenStream(id)
	if !ok || id.Type() == StreamUni && id.Initiator() != c.initiator {
		return StreamWriter{}, ErrInvalidTransition
	}
	if s == nil {
		s = c.materializeStream(id)
	}
	if s.writer == nil {
		if s.SendState != StreamSendReady || s.finalKnown {
			return StreamWriter{}, ErrInvalidTransition
		}
		s.writer = &streamWrite{conn: c, stream: s, source: sendSource{buf: make([]byte, f.writeSize)}}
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

// FinalSize reports the local byte count committed by FIN or reset. A
// pending write, FIN or reliable reset can still be waiting for credit.
// Until commitment, and on a zero writer, it returns (0, false). A known
// end survives collection and does not imply acknowledgment.
func (w StreamWriter) FinalSize() (uint64, bool) {
	if w.state == nil || !w.state.stream.finalKnown {
		return 0, false
	}
	return w.state.stream.SendCredit, true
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
		w.requestWritable()
		return iox.ErrWouldBlock
	}
	return nil
}

func (w *streamWrite) checkWrite(size int) error {
	if w == nil || w.conn.applicationClosed() {
		return ErrInvalidTransition
	}
	if w.sendClosed() {
		return io.ErrClosedPipe
	}
	if uint64(size) > MaxVarint-w.end {
		return ErrVarintTooLarge
	}
	return nil
}

func (w *streamWrite) sendClosed() bool {
	return w.finished || w.stream.sendReset != 0
}

func (w *streamWrite) requestWritable() {
	w.waiting = w.conn.onWritable != nil
}

func (e *Endpoint) queueAppend(w *streamWrite) {
	w.nextAppend, e.readyAppend = e.readyAppend, w
}

// A blocked suffix waits with its connection. Link writers, since a callback
// can grow the service table or move another request into a vacant slot.
func (w *streamWrite) parkAppend() {
	head := &w.conn.parkedAppend
	w.parkedLink, w.nextAppend = head, *head
	if w.nextAppend != nil {
		w.nextAppend.parkedLink = &w.nextAppend
	}
	*head = w
}

// Only parked writers need moving. A writer already in the current batch
// observes a close during its grant when the owner rechecks its cause.
func (w *streamWrite) readyAppend() {
	if w.parkedLink == nil {
		return
	}
	*w.parkedLink = w.nextAppend
	if w.nextAppend != nil {
		w.nextAppend.parkedLink = w.parkedLink
	}
	w.parkedLink = nil
	w.conn.route.ep.queueAppend(w)
}

func (c *Conn) wakeAppends() {
	for c.parkedAppend != nil {
		c.parkedAppend.readyAppend()
	}
}

// Write copies the accepted prefix at the next stream offset. Local storage
// permits admission even with zero peer credit. If only a prefix fits, Write
// returns its length and iox.ErrWouldBlock and requests the configured
// OnWritable callback. Retry p[n:]. An end beyond MaxVarint returns
// ErrVarintTooLarge before any bytes are copied.
func (writer StreamWriter) Write(p []byte) (int, error) {
	w := writer.state
	n, err := w.write(p)
	if err == iox.ErrWouldBlock {
		w.requestWritable()
	}
	if n > 0 {
		w.conn.route.wake()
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
		s := &w.conn.Scheduler
		if w.end == w.stream.SendCredit {
			s.recovery.waiting++
		}
		w.end += uint64(n)
		w.stream.SendState = StreamSendSend
		s.scheduleWriter(w)
	}
	if n < len(p) {
		return n, iox.ErrWouldBlock
	}
	return n, nil
}

// CloseWrite fixes FIN at the admitted offset, including on an empty or full
// writer. Repeated calls succeed on the finished send half of a live connection.
// The peer can continue sending on a bidirectional stream.
func (writer StreamWriter) CloseWrite() error {
	w := writer.state
	if w == nil || w.conn.applicationClosed() {
		return ErrInvalidTransition
	}
	if w.stream.sendReset != 0 {
		return io.ErrClosedPipe
	}
	if !w.finished {
		w.finished, w.waiting = true, false
		w.readyAppend()
		w.stream.SendState = StreamSendSend
		w.conn.Scheduler.scheduleWriter(w)
		w.conn.route.wake()
	}
	return nil
}

// RequireReliablePrefix protects the bytes before the absolute end against
// both local reset and peer STOP_SENDING. Call it after writing the prefix
// and before returning control to the owner. The end is absolute and can
// only increase. Zero selects RESET_STREAM_AT even with an empty prefix.
//
// The peer must have advertised reliable reset. The writer must be open and
// the prefix already accepted. A protected reset still needs flow credit
// for its prefix, even after a peer stop. Copies share the same protection.
func (writer StreamWriter) RequireReliablePrefix(end uint64) error {
	w := writer.state
	if err := w.checkWrite(0); err != nil {
		return err
	}
	if end > MaxVarint {
		return ErrVarintTooLarge
	}
	if end < w.stream.reliableEnd || end > w.end {
		return ErrInvalidTransition
	}
	if !w.conn.peerReliableReset {
		return ErrReliableResetUnsupported
	}
	w.protected, w.stream.reliableEnd = true, end
	return nil
}

// ResetWrite aborts this send direction with a QUIC application error code.
// The reset accounts for every byte already assigned to a packet. Repeating
// the same reset succeeds. A completed FIN or another reset returns io.ErrClosedPipe.
// With [StreamWriter.RequireReliablePrefix], it preserves the protected prefix.
func (writer StreamWriter) ResetWrite(code uint64) error {
	if w := writer.state; w != nil && w.protected {
		return writer.ResetWriteAt(code, w.stream.reliableEnd)
	}
	return writer.ResetWriteAt(code, 0)
}

// ResetWriteAt stops further writes and requests reliable delivery of the
// first reliableSize bytes before a reset. The size is an absolute offset
// across all accepted writes. Bytes already sent beyond it can still reach
// the peer. Without prefix protection a zero size selects [StreamWriter.ResetWrite].
//
// A positive size requires peer support ([ErrReliableResetUnsupported]).
// A size below a protected prefix or beyond the accepted end returns
// [ErrInvalidTransition]. Repeating the current decision succeeds.
// A conflicting decision or a completed FIN returns [io.ErrClosedPipe].
//
// The owner sends the prefix as credit permits, then queues RESET_STREAM_AT.
// A peer STOP_SENDING cancels an unprotected prefix still waiting for
// credit and fixes the final size at the assigned offset. On a stream
// opened by the peer, this uses RESET_STREAM_AT with reliable size zero
// if the peer supports it. [StreamWriter.RequireReliablePrefix] preserves
// the chosen reliable size and error code through a peer stop.
func (writer StreamWriter) ResetWriteAt(code, reliableSize uint64) error {
	w := writer.state
	if w == nil || w.conn.applicationClosed() {
		return ErrInvalidTransition
	}
	if code > MaxVarint || reliableSize > MaxVarint {
		return ErrVarintTooLarge
	}
	if st := w.stream; st.sendReset != 0 {
		if st.resetCode == code && st.reliableEnd == reliableSize {
			return nil
		}
		return io.ErrClosedPipe
	}
	if w.stream.SendState == StreamSendDataRecvd {
		return io.ErrClosedPipe
	}
	if reliableSize < w.stream.reliableEnd || reliableSize > w.end {
		return ErrInvalidTransition
	}
	c := w.conn
	kind := baseReset
	if reliableSize != 0 || w.protected {
		if !c.peerReliableReset {
			return ErrReliableResetUnsupported
		}
		kind = reliableReset
	}
	c.startReset(w.stream, kind, code, reliableSize)
	c.route.wake()
	return nil
}

// Both views keep the same order. Only an empty FIN can proceed without
// connection credit. A writer short of stream credit waits on its stream.
const (
	allWriters = iota
	emptyFINs
	writerViewCount
)

type writerQueue struct{ head, tail *streamWrite }
type writerLinks struct{ prev, next *streamWrite }

func (s *Scheduler) hasWriter() bool {
	return s.writers[emptyFINs].head != nil ||
		s.writers[allWriters].head != nil && s.conn.SendFlowCtrl.Available() != 0
}

func (s *Scheduler) scheduleWriter(w *streamWrite) {
	st := w.stream
	if st.finalKnown || w.queue != nil {
		return
	}
	if st.SendCredit == w.end {
		if !w.finished {
			return
		}
		s.writers[emptyFINs].push(w, emptyFINs)
	} else if st.SendCredit == st.SendMaxData {
		w.move(&s.recovery.blocked)
		return
	}
	w.move(&s.writers[allWriters])
}

func (q *writerQueue) push(w *streamWrite, view int) {
	w.links[view].prev = q.tail
	if q.tail == nil {
		q.head = w
	} else {
		q.tail.links[view].next = w
	}
	q.tail = w
}

func (q *writerQueue) remove(w *streamWrite, view int) {
	link := &w.links[view]
	if link.prev != nil {
		link.prev.links[view].next = link.next
	} else if q.head == w {
		q.head = link.next
	} else {
		return
	}
	if link.next != nil {
		link.next.links[view].prev = link.prev
	} else {
		q.tail = link.prev
	}
	*link = writerLinks{}
}

func (w *streamWrite) move(q *writerQueue) {
	if w.queue != nil {
		w.queue.remove(w, allWriters)
	}
	w.queue = q
	if q != nil {
		q.push(w, allWriters)
	}
}

func (s *Scheduler) removeWriter(w *streamWrite) {
	if w.queue == &s.writers[allWriters] {
		s.writers[emptyFINs].remove(w, emptyFINs)
	} else if w.queue != nil {
		if w.queue == &s.recovery.selected {
			s.recovery.withdrawn = true
		}
		w.report.unlink()
	}
	w.move(nil)
}

func (s *Scheduler) writeBufferedStreams(pb *PacketBuilder) int {
	n := 0
	q := s.writers[allWriters]
	fin := s.writers[emptyFINs].head
	// Even an empty FIN needs a fresh record. This pass only consumes them.
	for w := q.head; w != nil && pb.Remaining() >= 4 && s.recovery.canRecord(); {
		// Credit can only decrease in this pass. Advance both cursors so
		// switching views never revisits a FIN that did not fit.
		if s.conn.SendFlowCtrl.Available() == 0 {
			w = fin
			if w == nil {
				break
			}
		}
		next := w.links[allWriters].next
		if w == fin {
			fin = w.links[emptyFINs].next
		}
		data := w.stream.SendCredit < w.end
		if w.writePacket(pb) {
			n++
			s.removeWriter(w)
			if w.stream.SendCredit < w.end {
				s.scheduleWriter(w)
			} else if data {
				s.recovery.finishDemand()
			}
			if w.stream.SendCredit == w.end && w.stream.sendReset != 0 {
				s.queueStreamReset(w.stream)
				// Share the last prefix packet when there is room. A short
				// packet leaves the reset queued ahead of new writer data.
				if s.resetHead == w.stream && s.writeStreamReset(pb, s.conn) {
					n++
				}
			}
		}
		if w == q.tail {
			break
		}
		w = next
	}
	return n
}

func (w *streamWrite) writePacket(pb *PacketBuilder) bool {
	c, st, buf := w.conn, w.stream, w.source.buf
	off := st.SendCredit
	n := min(w.end-off, st.SendMaxData-off, c.SendFlowCtrl.Available())
	fin := w.finished && off+n == w.end
	if n == 0 && !fin {
		return false
	}
	data := sendRange{buf: buf, start: int(off & uint64(len(buf)-1)), size: int(n)}
	count, full := pb.writeDataPrefix(FrameStream, uint64(st.ID), off, data, fin)
	if count == 0 && !full {
		return false
	}
	data.size, fin = count, full && fin
	c.Scheduler.recovery.record(recoveryFrame{
		kind: FrameStream, streamID: uint64(st.ID), offset: off,
		source: &w.source, data: data, fin: fin,
	}, pb)
	c.commitSendCredit(st.ID, off+uint64(count), fin, st)
	return true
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
		if f.kind == FrameStream && f.data.size != 0 {
			if s := c.Streams.Get(StreamID(f.streamID)); s != nil && s.writer != nil {
				s.ackedBytes.prefix = min(s.ackedBytes.prefix, f.offset)
			}
		}
	}
	for w := head; w != nil; w = w.afterACK {
		w.stream.finishSend()
		c.finishStream(w.stream)
		// Queue every affected writer before OnWritable can retire the route.
		w.readyAppend()
	}
}

func notifyStreamWriters(head *streamWrite) {
	for w := head; w != nil; {
		next := w.afterACK
		w.afterACK = nil
		if w.waiting && !w.conn.applicationClosed() && w.room() > 0 {
			w.waiting = false
			w.conn.onWritable(StreamWriter{w})
		}
		w = next
	}
}
