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
// their references to the stream and connection. Closing the connection
// revokes its readers.
type StreamReader struct {
	conn   *Conn
	stream *Stream
}

const readPaused uint64 = MaxVarint + 1

// StreamReader returns the reader for an existing receive direction when the
// flight was configured with OnReadable. Looking up an ID never opens it.
func (f *ApplicationFlight) StreamReader(id StreamID) (StreamReader, error) {
	c := f.conn
	s := c.Streams.Get(id)
	if c.onReadable == nil || c.applicationClosed() || s == nil || s.sendOnly || s.h3Rejected {
		return StreamReader{}, ErrInvalidTransition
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

// Peek borrows the contiguous unread prefix as one or two read-only spans.
// Consume or copy them before the next owner operation that can change the
// stream. A gap returns iox.ErrWouldBlock. After consumption, FIN yields
// io.EOF and a reliable reset yields StreamResetError at its promised offset.
func (r StreamReader) Peek() (first, second []byte, err error) {
	if err := r.readError(); err != nil {
		return nil, nil, err
	}
	s := r.stream
	n := s.readableBytes()
	if n == 0 {
		return nil, nil, iox.ErrWouldBlock
	}
	first, second = s.RecvRing.spans(s.RecvRing.ReadOffset(), n)
	return first, second, nil
}

func (r StreamReader) readError() error {
	if r.conn == nil || r.conn.applicationClosed() {
		return ErrInvalidTransition
	}
	s := r.stream
	if s.readStop != 0 {
		return io.ErrClosedPipe
	}
	if s.resetDelivered {
		return StreamResetError{Code: s.ResetErrorCode}
	}
	if s.RecvState == StreamRecvDataRead {
		return io.EOF
	}
	return nil
}

// Readable checks for n contiguous bytes at the current cursor. On
// iox.ErrWouldBlock, OnReadable will run once when the requested end becomes
// readable or a shorter terminal prefix is ready. A short FIN returns io.EOF.
// A short reliable reset returns StreamResetError. Peek still borrows any
// remaining bytes. Readable neither consumes bytes nor grants peer credit.
//
// Copies share one wait. Each valid check replaces it. Consuming through a
// copy preserves the absolute end of a pending wait. On a live receive
// direction, n must be positive and fit the ring and stream offset range.
// Otherwise Readable returns ErrOutOfWindow and preserves the previous wait.
// A connection close ends the wait. Handle it in OnConnectionClose, where
// [ApplicationFlight.CloseCause] identifies the cause.
func (r StreamReader) Readable(n int) error {
	if err := r.readError(); err != nil {
		return err
	}
	s := r.stream
	off := s.RecvRing.ReadOffset()
	if n <= 0 || n > len(s.RecvRing.buf) || uint64(n) > MaxVarint-off {
		return ErrOutOfWindow
	}
	available := s.readableBytes()
	if n > available && !s.completeReadPrefix(off+uint64(available)) {
		s.readNotifyAt = off + uint64(n)
		return iox.ErrWouldBlock
	}
	if s.readNotifyAt != 0 {
		s.readNotifyAt = readPaused
	}
	if n <= available {
		return nil
	}
	if s.ReliableSizeKnown {
		return StreamResetError{Code: s.ResetErrorCode}
	}
	return io.EOF
}

// Consume releases n bytes from the current prefix. A negative count or a
// count beyond that prefix returns ErrOutOfWindow and leaves the cursor and
// flow credit intact. Consume(0) is a no-op while the reader is open.
func (r StreamReader) Consume(n int) error {
	if r.conn == nil || r.conn.applicationClosed() {
		return ErrInvalidTransition
	}
	if r.stream.readStop != 0 {
		return io.ErrClosedPipe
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
	if r.stream.creditPending || r.conn.Scheduler.maxDataPending || r.stream.IsTerminal() {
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
	if s.readStop != 0 || s.readNotifyAt == readPaused || c.applicationClosed() {
		return
	}
	terminal := s.resetDelivered || s.RecvState == StreamRecvDataRead || s.RecvState == StreamRecvDataRecvd
	if !terminal && (n == 0 || s.RecvRing.ReadOffset()+uint64(n) < s.readNotifyAt) {
		return
	}
	s.readNotifyAt = readPaused
	c.onReadable(StreamReader{c, s})
}
