// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"slices"
	"sort"
)

// StreamRecvState tracks the receiving side of a QUIC stream per
// RFC 9000 §3.2.
type StreamRecvState uint8

const (
	StreamRecvRecv       StreamRecvState = iota // receiving data
	StreamRecvSizeKnown                         // FIN or reliable reset fixed the final size
	StreamRecvDataRecvd                         // all data received (gaps filled)
	StreamRecvDataRead                          // application consumed all data
	StreamRecvResetRecvd                        // RESET_STREAM received
	StreamRecvResetRead                         // application acknowledged reset
)

// StreamSendState tracks the sending side of a QUIC stream per
// RFC 9000 §3.1.
type StreamSendState uint8

const (
	StreamSendReady      StreamSendState = iota // no data queued yet
	StreamSendSend                              // sending data
	StreamSendDataSent                          // FIN sent, awaiting ACK
	StreamSendDataRecvd                         // all data acknowledged
	StreamSendResetSent                         // RESET_STREAM sent
	StreamSendResetRecvd                        // reset acknowledged by peer
)

// StreamType distinguishes bidirectional and unidirectional streams.
type StreamType uint8

const (
	StreamBidi StreamType = iota
	StreamUni
)

// StreamInitiator identifies who initiated a stream.
type StreamInitiator uint8

const (
	StreamInitClient StreamInitiator = iota
	StreamInitServer
)

// StreamID encodes initiator and type per RFC 9000 §2.1:
//
//	0x00: client-initiated bidirectional
//	0x01: server-initiated bidirectional
//	0x02: client-initiated unidirectional
//	0x03: server-initiated unidirectional
type StreamID uint64

// Initiator returns who initiated this stream.
func (id StreamID) Initiator() StreamInitiator {
	return StreamInitiator(id & 0x01)
}

// Type returns whether this is a bidirectional or unidirectional stream.
func (id StreamID) Type() StreamType {
	return StreamType((id >> 1) & 0x01)
}

// NewStreamID constructs a stream ID from the initiator, type, and
// sequence number.
func NewStreamID(init StreamInitiator, st StreamType, seq uint64) StreamID {
	return StreamID(seq<<2 | uint64(st)<<1 | uint64(init))
}

// The local receive mode is independent of the peer's FIN or reset.
type recvMode uint8

const (
	recvNormal  recvMode = iota
	recvPending          // private cursor, storage undecided even with a charged offset
	recvStopped          // discard payload but track coverage
	sendOnly
)

// Stream represents a single QUIC stream with receive and send state.
// On a connection's send-only streams RecvRing is empty and RecvMaxData is zero.
type Stream struct {
	ID               StreamID
	RecvState        StreamRecvState
	SendState        StreamSendState
	SendMaxDataKnown bool
	sendReset        resetKind // zero until reset, including while finishing with FIN
	finalKnown       bool      // SendCredit is now the final size
	endAcked         bool      // FIN or the current reset
	stopReceived     bool
	retiring         bool
	RecvRing         *RingBuffer
	RecvMaxData      uint64 // locally issued receive limit
	RecvCredit       uint64 // largest receive offset counted against connection flow control
	SendMaxData      uint64 // per-stream send flow control limit advertised by peer
	SendCredit       uint64 // largest sent offset counted against connection flow control
	FinalSize        uint64
	ReliableSize     uint64 // RESET_STREAM_AT: data up to this offset must be delivered
	// ReliableSizeKnown records a received RESET_STREAM_AT reliable prefix.
	// This is separate from ReliableSize so a zero reliable size is exact.
	ReliableSizeKnown      bool
	ReliableResetDelivered bool
	ResetErrorKnown        bool
	recvMode               recvMode
	resetDelivered         bool
	h3Closed               bool
	h3Rejected             bool
	unannounced            bool
	ResetErrorCode         uint64
	resetErr               error   // shared after the first observation of ResetErrorCode
	nextEnding             *Stream // queued reset, then retirement only after acknowledgment
	readNotifyAt           uint64  // zero for first readability, an absolute end, or readPaused
	readValue              uint64  // pending receive limit, or STOP_SENDING code once stopped
	readPrev, readNext     *Stream
	recvWindow             uint64
	grant                  streamLimit
	writer                 *streamWrite
	ackedBytes             sequenceSet
	resetCode              uint64
	reliableEnd            uint64
}

type resetKind uint8

const (
	baseReset     resetKind = resetKind(FrameResetStream)
	reliableReset resetKind = resetKind(FrameResetStreamAt)
)

// NewStream creates a new stream with the given ID and receive buffer
// capacity (must be a power of two).
func NewStream(id StreamID, recvBufCap int) *Stream {
	s := &Stream{
		ID:          id,
		RecvRing:    newReceiveRing(recvBufCap),
		RecvMaxData: uint64(recvBufCap),
		recvWindow:  uint64(recvBufCap),
	}
	if id.Type() == StreamUni && id.Initiator() == StreamInitServer {
		s.recvMode = sendOnly
	}
	return s
}

type localStreamCount struct {
	next, limit uint64
}

// StreamMap tracks active and retired stream IDs and cumulative opening limits.
type StreamMap struct {
	conn    *Conn
	streams map[StreamID]*Stream
	closed  [4]sequenceSet
	local   [2]localStreamCount // indexed by StreamType
}

// NewStreamMap creates a stream map with the given initial limits.
func NewStreamMap(maxBidi, maxUni uint64) *StreamMap {
	return &StreamMap{
		streams: make(map[StreamID]*Stream),
		local:   [2]localStreamCount{StreamBidi: {limit: maxBidi}, StreamUni: {limit: maxUni}},
	}
}

// Get retrieves a stream by ID.
func (m *StreamMap) Get(id StreamID) *Stream {
	return m.streams[id]
}

// Insert registers a stream. It returns false for active or retired IDs.
func (m *StreamMap) Insert(s *Stream) bool {
	if m.isClosed(s.ID) {
		return false
	}
	if _, ok := m.streams[s.ID]; ok {
		return false
	}
	m.streams[s.ID] = s
	return true
}

// Remove deletes the stream and records its ID as consumed. A live connection
// keeps streams with an unfinished direction. A standalone map, or a connection
// that is draining or closed, permits explicit removal in any stream state.
func (m *StreamMap) Remove(id StreamID) {
	st := m.streams[id]
	if st == nil || m.conn != nil && !m.conn.closing() && !st.IsTerminal() {
		return
	}
	m.retire(st, m.conn)
}

// Len returns the number of active streams.
func (m *StreamMap) Len() int {
	return len(m.streams)
}

// OpenBidi opens a new bidirectional stream for the given initiator.
// A connection-owned map requires the local initiator and uses negotiated
// credit. It uses the connection's receive capacity if recvBufCap is too small.
func (m *StreamMap) OpenBidi(init StreamInitiator, recvBufCap int) (*Stream, error) {
	return m.open(init, StreamBidi, recvBufCap)
}

// OpenUni opens a new unidirectional stream. A connection-owned map requires
// the local initiator and ignores recvBufCap on this send-only stream.
func (m *StreamMap) OpenUni(init StreamInitiator, recvBufCap int) (*Stream, error) {
	return m.open(init, StreamUni, recvBufCap)
}

func (m *StreamMap) open(init StreamInitiator, kind StreamType, recvBufCap int) (*Stream, error) {
	if init > StreamInitServer || m.conn != nil && (init != m.conn.initiator || m.conn.applicationClosed()) {
		return nil, ErrInvalidTransition
	}
	count := &m.local[kind]
	retired := &m.closed[NewStreamID(init, kind, 0)]
	limit := min(count.limit, MaxStreamsLimit)
	for seq := retired.nextMissing(count.next); seq < limit; seq = retired.nextMissing(seq + 1) {
		id := NewStreamID(init, kind, seq)
		if m.streams[id] != nil {
			continue
		}
		s := m.newStream(id, recvBufCap)
		if kind == StreamUni {
			s.recvMode = sendOnly
		}
		m.streams[id] = s
		count.next = seq + 1
		return s, nil
	}
	return nil, ErrStreamLimit
}

func (m *StreamMap) newStream(id StreamID, recvBufCap int) *Stream {
	if m.conn == nil {
		return NewStream(id, recvBufCap)
	}
	return m.conn.newStream(id, recvBufCap)
}

func (m *StreamMap) localOpened(id StreamID) bool {
	return uint64(id>>2) < m.local[id.Type()].next
}

// SetMaxBidi raises the cumulative bidirectional stream limit.
func (m *StreamMap) SetMaxBidi(limit uint64) {
	m.raiseLimit(StreamBidi, limit)
}

// SetMaxUni raises the cumulative unidirectional stream limit.
func (m *StreamMap) SetMaxUni(limit uint64) {
	m.raiseLimit(StreamUni, limit)
}

// IsTerminal reports whether a stream has reached a terminal state
// on all directions present at this endpoint per RFC 9000 §3.
// Send terminal: DataRecvd or ResetRecvd (NOT ResetSent — ACK pending).
// Recv terminal: DataRead, ResetRead, or a reliable reset whose prefix and
// reset notification were delivered.
func (s *Stream) IsTerminal() bool {
	recvDone := s.RecvState == StreamRecvDataRead || s.RecvState == StreamRecvResetRead || s.resetDelivered ||
		(s.RecvState == StreamRecvDataRecvd && s.ReliableSizeKnown && s.ReliableResetDelivered)
	sendDone := s.SendState == StreamSendDataRecvd || s.SendState == StreamSendResetRecvd
	if s.ID.Type() == StreamUni {
		if s.recvMode == sendOnly {
			return sendDone
		}
		return recvDone
	}
	return recvDone && sendDone
}

// GC removes all terminal streams and returns their number. A live connection
// replenishes peer stream counts up to MaxStreamsLimit.
func (m *StreamMap) GC() int {
	bidi, uni := m.GCDetailed()
	return bidi + uni
}

// GCDetailed performs the same collection as GC and returns the number of
// bidirectional and unidirectional streams removed, in that order.
func (m *StreamMap) GCDetailed() (bidi, uni int) {
	return m.gc(m.conn)
}

func (m *StreamMap) isClosed(id StreamID) bool {
	return m.closed[id&3].contains(uint64(id >> 2))
}

func (m *StreamMap) retire(st *Stream, c *Conn) {
	id := st.ID
	seq := uint64(id >> 2)
	m.closed[id&3].add(seq, seq+1)
	delete(m.streams, id)
	if c != nil {
		c.Scheduler.removeStreamGrant(st)
		c.retireStream(st)
	}
}

// A contiguous prefix and sorted, disjoint half-open ranges above it.
type sequenceSet struct {
	prefix uint64
	ranges []Gap
}

func (s *sequenceSet) contains(n uint64) bool {
	return s.nextMissing(n) != n
}

// nextMissing returns the first unrecorded number at or above n.
func (s *sequenceSet) nextMissing(n uint64) uint64 {
	if n < s.prefix {
		return s.prefix
	}
	i := sort.Search(len(s.ranges), func(i int) bool { return s.ranges[i].End > n })
	if i < len(s.ranges) && s.ranges[i].Start <= n {
		return s.ranges[i].End
	}
	return n
}

func (s *sequenceSet) add(lo, hi uint64) {
	if hi <= s.prefix || hi <= lo {
		return
	}
	i := sort.Search(len(s.ranges), func(i int) bool { return s.ranges[i].End >= lo })
	j := i
	for j < len(s.ranges) && s.ranges[j].Start <= hi {
		lo = min(lo, s.ranges[j].Start)
		hi = max(hi, s.ranges[j].End)
		j++
	}
	if lo <= s.prefix {
		s.prefix = hi
		s.ranges = slices.Delete(s.ranges, i, j)
	} else {
		s.ranges = slices.Replace(s.ranges, i, j, Gap{Start: lo, End: hi})
	}
}

func (m *StreamMap) gc(c *Conn) (bidi, uni int) {
	for id, s := range m.streams {
		if !s.IsTerminal() {
			continue
		}
		m.retire(s, c)
		if id.Type() == StreamBidi {
			bidi++
		} else {
			uni++
		}
	}
	return bidi, uni
}

// ErrStreamLimit indicates the stream limit has been reached.
var ErrStreamLimit = &connError{"zqic: stream limit reached"}
