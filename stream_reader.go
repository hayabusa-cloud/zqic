// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"io"

	"code.hybscloud.com/iox"
)

// StreamReader reads one stream on its connection owner. Copies share the
// same cursor. A reader can outlive its callback and the stream's collection.
// Drop retained copies when finished to release their references to the stream
// and connection. Closing the connection revokes its readers.
type StreamReader struct {
	conn   *Conn
	stream *Stream
}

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
	if r.conn == nil || r.conn.applicationClosed() {
		return nil, nil, ErrInvalidTransition
	}
	s := r.stream
	if s.readStop != 0 {
		return nil, nil, io.ErrClosedPipe
	}
	if s.resetDelivered {
		return nil, nil, StreamResetError{Code: s.ResetErrorCode}
	}
	if s.RecvState == StreamRecvDataRead {
		return nil, nil, io.EOF
	}
	n := s.readableBytes()
	if n == 0 {
		return nil, nil, iox.ErrWouldBlock
	}
	first, second = s.RecvRing.spans(s.RecvRing.ReadOffset(), n)
	return first, second, nil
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
	if n == available && !s.resetDelivered && s.RecvState != StreamRecvDataRead {
		s.readNotified = false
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

func (c *Conn) notifyReadable(s *Stream, n int) {
	if s.readStop == 0 && !s.readNotified && !c.applicationClosed() && (n > 0 || s.RecvState == StreamRecvDataRead || s.resetDelivered) {
		s.readNotified = true
		c.onReadable(StreamReader{c, s})
	}
}
