// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"io"

	"code.hybscloud.com/iox"
)

// StreamReader reads one stream on its connection owner. Copies share the
// same cursor and pending notification. A reader can outlive its callback
// and the stream's collection. Drop retained copies when finished to release
// their references to the stream and connection. A reliable reset preserves
// its promised prefix. The discarded suffix can fund other streams even
// while a gap blocks this reader. Closing the connection revokes its readers.
type StreamReader struct {
	conn   *Conn
	stream *Stream
}

const readPaused uint64 = MaxVarint + 1

// StreamReader returns the reader for an existing receive direction when the
// flight was configured with OnReadable. Looking up an implicitly opened
// peer stream creates its record without reserving a receive buffer.
// Looking up an ID never opens it.
func (f *ApplicationFlight) StreamReader(id StreamID) (StreamReader, error) {
	c := f.conn
	s, ok := c.lookupReceive(id)
	if !ok || c.onReadable == nil {
		return StreamReader{}, ErrInvalidTransition
	}
	if s == nil {
		s = c.materializeStream(id)
	}
	return StreamReader{c, s}, nil
}

// ID returns the stream ID. A zero reader has ID zero and cannot read.
func (r StreamReader) ID() StreamID {
	if r.stream == nil {
		return 0
	}
	return r.stream.ID
}

// FinalSize reports the peer's final byte count once a FIN or reset fixes it.
// It includes gaps and any discarded suffix beyond a reliable prefix.
// The result survives StopRead and collection. A zero reader or an unknown
// end returns (0, false). This query leaves the readable wait untouched.
func (r StreamReader) FinalSize() (uint64, bool) {
	if r.stream == nil || r.stream.RecvState < StreamRecvSizeKnown {
		return 0, false
	}
	return r.stream.FinalSize, true
}

// Peek borrows the contiguous unread prefix as one or two read-only spans.
// Consume or copy them before the next owner operation that can change the
// stream. A gap returns iox.ErrWouldBlock. After consumption, FIN yields
// io.EOF and a reliable reset yields StreamResetError at its promised offset.
func (r StreamReader) Peek() (first, second []byte, err error) {
	if err := r.checkRead(); err != nil {
		return nil, nil, err
	}
	s := r.stream
	if err := s.readEnd(); err != nil {
		return nil, nil, err
	}
	n := s.readableBytes()
	if n == 0 {
		return nil, nil, s.shortRead(s.RecvRing.ReadOffset())
	}
	first, second = s.RecvRing.spans(s.RecvRing.ReadOffset(), n)
	return first, second, nil
}

// Connection closure and local cancellation take precedence over the peer's result.
func (r StreamReader) checkRead() error {
	if r.conn == nil || r.conn.applicationClosed() {
		return ErrInvalidTransition
	}
	if r.stream.recvMode == recvStopped {
		return io.ErrClosedPipe
	}
	return nil
}

// Peek and Readable report a settled end. Consume checks its count instead.
func (s *Stream) readEnd() error {
	if s.resetDelivered {
		return s.resetError()
	}
	if s.RecvState == StreamRecvDataRead {
		return io.EOF
	}
	return nil
}

// The peer can shorten the promised prefix, but the reset code is fixed.
// Convert it to error only when a caller first observes the reset.
func (s *Stream) resetError() error {
	if s.resetErr == nil {
		s.resetErr = StreamResetError{Code: s.ResetErrorCode}
	}
	return s.resetErr
}

// Readable checks for n contiguous bytes at the current cursor. On
// iox.ErrWouldBlock, OnReadable will run once when the requested end becomes
// readable or a shorter terminal prefix is ready. A short FIN returns io.EOF.
// A short reliable reset returns StreamResetError. Peek still borrows any
// remaining bytes. Readable neither consumes bytes nor grants peer credit.
//
// Copies share one wait. Each valid check replaces it. Consuming through a
// copy preserves the absolute end of a pending wait. If OnStream drains the
// prefix through that end, OnReadable still runs and Peek may return
// iox.ErrWouldBlock.
//
// Even before the first grant, n must be positive and fit the configured
// capacity and offset range.
// Otherwise Readable returns ErrOutOfWindow and preserves the previous wait.
// A connection close ends the wait. Handle it in OnConnectionClose, where
// [ApplicationFlight.CloseCause] identifies the cause.
func (r StreamReader) Readable(n int) error {
	if err := r.checkRead(); err != nil {
		return err
	}
	s := r.stream
	if err := s.readEnd(); err != nil {
		return err
	}
	off := s.RecvRing.ReadOffset()
	if n <= 0 || n > r.conn.recvBufferSize || uint64(n) > MaxVarint-off {
		return ErrOutOfWindow
	}
	var err error
	if available := s.readableBytes(); n > available {
		err = s.shortRead(off + uint64(available))
		if err == iox.ErrWouldBlock {
			s.readNotifyAt = off + uint64(n)
			return err
		}
	}
	if s.readNotifyAt != 0 {
		s.readNotifyAt = readPaused
	}
	return err
}

// OnStream can inspect the first FIN before delivery advances the receive state.
func (s *Stream) shortRead(end uint64) error {
	if !s.completeReadPrefix(end) {
		return iox.ErrWouldBlock
	}
	if s.ReliableSizeKnown {
		return s.resetError()
	}
	return io.EOF
}

// Consume releases n bytes from the current prefix. A negative count or a
// count beyond that prefix returns ErrOutOfWindow and leaves the cursor and
// flow credit intact. Consume(0) is a no-op while the reader is open.
func (r StreamReader) Consume(n int) error {
	if err := r.checkRead(); err != nil {
		return err
	}
	if n == 0 {
		return nil
	}
	s := r.stream
	if n < 0 || s.resetDelivered || s.RecvState == StreamRecvDataRead {
		return ErrOutOfWindow
	}
	available := s.readableBytes()
	if n > available {
		return ErrOutOfWindow
	}
	r.conn.advanceStreamRead(s, n)
	if n == available && s.readNotifyAt == readPaused && !s.resetDelivered && s.RecvState != StreamRecvDataRead {
		s.readNotifyAt = 0
	}
	r.wakeForCredit()
	return nil
}

func (r StreamReader) wakeForCredit() {
	// Collecting a terminal stream can return a peer slot even when neither
	// byte window needs an update.
	if r.conn.Scheduler.hasStreamGrant(r.stream) || r.conn.Scheduler.maxDataPending || r.stream.IsTerminal() {
		r.conn.route.wake()
	}
}

func (s *Stream) readableBytes() int {
	n := s.RecvRing.Available()
	if s.ReliableSizeKnown {
		off := s.RecvRing.ReadOffset()
		if off >= s.ReliableSize {
			return 0
		}
		n = int(min(uint64(n), s.ReliableSize-off))
	}
	return n
}

func (s *Stream) completeReadPrefix(end uint64) bool {
	return s.RecvState == StreamRecvDataRecvd || s.RecvState == StreamRecvSizeKnown &&
		(end == s.FinalSize || s.ReliableSizeKnown && end >= s.ReliableSize)
}

func (c *Conn) notifyReadable(s *Stream, n int) {
	if s.recvMode == recvStopped || s.readNotifyAt == readPaused || c.applicationClosed() {
		return
	}
	terminal := s.resetDelivered || s.RecvState == StreamRecvDataRead || s.RecvState == StreamRecvDataRecvd
	if !terminal && s.RecvRing.ReadOffset()+uint64(n) < s.readNotifyAt {
		return
	}
	if n == 0 && !terminal {
		if s.readNotifyAt == 0 {
			return
		}
		// OnStream drained the requested prefix. Spend the wait and
		// leave ordinary readiness armed for the next byte.
		s.readNotifyAt = 0
	} else {
		s.readNotifyAt = readPaused
	}
	c.onReadable(StreamReader{c, s})
}
