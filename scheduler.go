// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "slices"

// Scheduler priority levels for frame ordering within a packet.
// Lower values are higher priority.
const (
	PrioACK     = 0 // acknowledgments first
	PrioCrypto  = 1 // handshake frames
	PrioControl = 2 // flow control, connection management
	PrioStream  = 3 // application data
)

// ScheduleItem describes a pending frame to be written into a packet.
type ScheduleItem struct {
	Priority int
	StreamID uint64
	Offset   uint64
	Data     []byte
	Fin      bool
	Kind     ScheduleKind
}

// ScheduleKind identifies the type of scheduled frame.
type ScheduleKind uint8

const (
	SchedACK           ScheduleKind = iota
	SchedCrypto                     // CRYPTO frame
	SchedStream                     // STREAM frame
	SchedDatagram                   // DATAGRAM frame (RFC 9221)
	SchedPing                       // PING (ack-eliciting keepalive)
	SchedConnClose                  // CONNECTION_CLOSE
	SchedMaxData                    // MAX_DATA
	SchedMaxStream                  // MAX_STREAM_DATA
	SchedPathChallenge              // PATH_CHALLENGE
	SchedPathResponse               // PATH_RESPONSE
)

// Scheduler manages pending frames and emits them in priority order.
// It uses inline arrays and queues linked through existing stream state.
type Scheduler struct {
	conn                     *Conn           // connection-owned grants and DATAGRAM storage
	recovery                 *packetRecovery // set by NewConn for numbered output
	ack                      schedACK
	crypto                   [4]queuedData
	nCrypto                  int
	streams                  [16]queuedData
	nStream                  int
	writers                  [writerViewCount]writerQueue
	datagrams                [8][]byte
	nDatagram                int
	ping                     bool
	handshakeDone            bool
	close                    *schedClose
	maxData                  uint64
	maxDataPending           bool
	maxStreamData            [maxStreamGrants]schedMaxStreamData // detached scheduler
	nMaxStreamData           int
	pathChallenge            [8]byte
	pathChPending            bool
	pathResponses            [maxPathResponses]queuedPathResponse
	nPathResponses           int
	maxStreams               [2]streamCountGrant
	abandonHead, abandonTail *Path
	resetHead, resetTail     *Stream
	readGrants, readStops    readQueue
	resetStreamAt            [4]schedResetStreamAt
	nResetStreamAt           int
	maxPathID                uint64
	maxPathIDPending         bool
	retireCID                [16]schedRetireCID // twice the maximum active CID limit
	nRetireCID               int
	newCID                   [8]uint64 // one announcement per active local CID
	nNewCID                  int
}

type queuedPathResponse struct {
	token [8]byte
	path  uint64
	owner *MigrationController
}

type schedRetireCID struct {
	sequence  uint64
	mandatory bool // a peer-requested retirement survives a scheduler reset
}

type schedResetStreamAt struct {
	ResetStreamAtFrame
	owned bool // connection-owned resets survive Scheduler.Reset
}

type schedACK struct {
	pending bool
	frame   AckFrame
}

type queuedData struct {
	source         *sendSource
	streamID       uint64
	offset         uint64
	data           []byte
	fin            bool
	keepOnReset    bool         // bytes promised by an admitted RESET_STREAM_AT
	prioritySource *H3ConnState // optional exchange state for pending output
	urgency        uint8        // H3 priority: 0 (highest) to 7 (lowest), default 3
}

func (f *queuedData) keepPrefix(limit uint64) bool {
	f.fin = false
	if f.offset >= limit {
		return false
	}
	f.data = f.data[:min(uint64(len(f.data)), limit-f.offset)]
	return len(f.data) != 0
}

func (s *Scheduler) trimStream(streamID, reliableSize uint64) {
	keep := 0
	for _, f := range s.streams[:s.nStream] {
		if f.streamID == streamID {
			if !f.keepPrefix(reliableSize) {
				f.source.refs--
				continue
			}
			f.keepOnReset = true
		}
		s.streams[keep] = f
		keep++
	}
	clear(s.streams[keep:s.nStream])
	s.nStream = keep
	s.recovery.trim(streamID, reliableSize)
}

type schedClose struct {
	application bool
	errorCode   uint64
	trigger     uint64
	reason      []byte
}

const maxStreamGrants = 8

type schedMaxStreamData struct {
	streamID uint64
	maxData  uint64
}

func (s *Scheduler) acceptsFrames() bool {
	return s.close == nil && (s.conn == nil || !s.conn.closing())
}

// EnqueueACK snapshots the resolved ranges and ECN counters for pending output.
// Replacing the ACK reuses any range storage the scheduler already owns.
func (s *Scheduler) EnqueueACK(af AckFrame) {
	if !s.acceptsFrames() || AckFrameSize(af) <= 0 {
		s.ack.pending = false
		return
	}
	dst := &s.ack.frame
	ranges := af.RangesView()
	dst.LargestAcked = af.LargestAcked
	dst.AckDelay = af.AckDelay
	dst.FirstAckRange = af.FirstAckRange
	dst.HasECN = af.hasECN()
	dst.ECN = af.ecnCounts()
	dst.RangeCount = len(ranges)
	if len(ranges) <= len(dst.ranges) {
		copy(dst.ranges[:], ranges)
	} else {
		dst.Ranges = append(dst.Ranges[:0], ranges...)
	}
	s.ack.pending = true
}

// EnqueueCrypto queues CRYPTO bytes in this scheduler's encryption level.
// A connection owns a copy for retransmission. A standalone scheduler borrows
// data until BuildPacket consumes it or Reset clears it.
func (s *Scheduler) EnqueueCrypto(offset uint64, data []byte) bool {
	if !s.acceptsFrames() || CryptoFrameSize(offset, len(data)) < 0 {
		return false
	}
	if s.nCrypto >= len(s.crypto) {
		return false
	}
	var source *sendSource
	if s.recovery != nil {
		source = s.recovery.own(data)
		if source == nil {
			return false
		}
		data = source.buf
	}
	s.crypto[s.nCrypto] = queuedData{source: source, offset: offset, data: data}
	s.nCrypto++
	return true
}

// DiscardCrypto releases queued and unacknowledged outbound CRYPTO bytes for
// this scheduler's encryption level when the owner discards its keys.
func (s *Scheduler) DiscardCrypto() {
	s.clearQueuedCrypto()
	if r := s.recovery; r != nil {
		for i := range r.fragments {
			if f := &r.fragments[i]; f.kind == FrameCrypto {
				r.release(i)
			}
		}
		r.compact()
	}
}

func (s *Scheduler) clearQueuedCrypto() {
	for _, f := range s.crypto[:s.nCrypto] {
		if f.source != nil {
			f.source.refs--
		}
	}
	clear(s.crypto[:s.nCrypto])
	s.nCrypto = 0
}

// EnqueueStream queues a STREAM frame with default urgency (3).
func (s *Scheduler) EnqueueStream(streamID uint64, offset uint64, data []byte, fin bool) bool {
	return s.EnqueueStreamWithPriority(streamID, offset, data, fin, 3)
}

// EnqueueStreamWithPriority queues a STREAM frame with the given H3
// urgency (0 = highest, 7 = lowest). Streams are written in urgency
// order per RFC 9218. A standalone Scheduler borrows the bytes until
// BuildPacket consumes them or Reset clears them. A connection applies the
// same stream and credit checks as SendStream and owns a copy on success.
func (s *Scheduler) EnqueueStreamWithPriority(streamID uint64, offset uint64, data []byte, fin bool, urgency uint8) bool {
	if s.conn != nil {
		return s.conn.sendStream(streamID, offset, data, fin, urgency, nil)
	}
	if !s.acceptsFrames() || streamFrameSize(streamID, offset, len(data)) < 0 || s.nStream == len(s.streams) {
		return false
	}
	s.appendStream(queuedData{streamID: streamID, offset: offset, data: data, fin: fin, urgency: urgency})
	return true
}

func (s *Scheduler) appendStream(frame queuedData) {
	s.streams[s.nStream] = frame
	s.nStream++
}

// EnqueuePing marks a PING as pending.
func (s *Scheduler) EnqueuePing() {
	if s.acceptsFrames() {
		s.ping = true
	}
}

// EnqueueDatagram queues one whole unreliable payload. A connection copies
// the payload on success and refuses a closed connection, an unsupported or
// oversized send, or a full queue. A standalone scheduler borrows the payload
// until BuildPacket consumes it or Reset clears it.
func (s *Scheduler) EnqueueDatagram(data []byte) bool {
	if s.conn != nil {
		return s.conn.QueueDatagram(data) == nil
	}
	if !s.acceptsFrames() || s.nDatagram >= len(s.datagrams) {
		return false
	}
	s.datagrams[s.nDatagram] = data
	s.nDatagram++
	return true
}

// Free connection slots retain their private backing arrays. A standalone
// scheduler releases the caller's borrowed slices when it consumes them.
func (s *Scheduler) keepDatagrams(n int) {
	if s.conn == nil {
		clear(s.datagrams[n:s.nDatagram])
	}
	s.nDatagram = n
}

// EnqueueConnectionClose replaces pending output with a transport
// CONNECTION_CLOSE. It copies the wire reason. If the reason exceeds the
// connection's maximum packet capacity, the wire reason is empty. An
// attached connection enters ConnClosing and notifies its handler once with
// the original reason. Draining and closed connections stay silent.
func (s *Scheduler) EnqueueConnectionClose(errorCode uint64, reason []byte) {
	if s.enqueueClose(schedClose{errorCode: errorCode, reason: reason}) && s.conn != nil {
		s.conn.notifyClose(TransportCloseError{Code: TransportError(errorCode)}, errorCode, reason)
	}
}

// The owner finishes retiring its packet spaces before it calls the handler.
func (s *Scheduler) enqueueClose(frame schedClose) bool {
	if frame.errorCode > MaxVarint || s.conn != nil && s.conn.closing() {
		return false
	}
	if s.conn != nil && !frame.reasonFits(len(frame.reason), MaxDatagramSize) {
		frame.reason = nil
	} else {
		frame.reason = slices.Clone(frame.reason)
	}
	s.discardOutput()
	s.close = new(frame)
	if c := s.conn; c != nil {
		c.State = ConnClosing
	}
	return true
}

func (s *Scheduler) discardOutput() {
	if c := s.conn; c != nil {
		c.Tracker.discardLimits()
		if c.PathMgr != nil {
			for _, p := range c.PathMgr.paths {
				if p.conn == c && p.sent != nil {
					p.sent.discardLimits()
				}
			}
		}
	}
	s.readGrants.clear()
	s.readStops.clear()
	unlinkEndings(s.resetHead)
	for s.writers[allWriters].head != nil {
		s.removeWriter(s.writers[allWriters].head)
	}
	for p := s.abandonHead; p != nil; p = s.abandonHead {
		s.abandonHead, p.abandonNext = p.abandonNext, nil
	}
	for i := range s.nPathResponses {
		if owner := s.pathResponses[i].owner; owner != nil {
			owner.ResponseSent()
		}
	}
	r := s.recovery
	s.keepDatagrams(0)
	*s = Scheduler{conn: s.conn, recovery: r, datagrams: s.datagrams}
	if r != nil {
		for _, q := range []*writerQueue{&r.blocked, &r.selected, &r.reported} {
			for q.head != nil {
				q.head.move(nil)
			}
		}
		clear(r.fragments)
		*r = packetRecovery{fragments: r.fragments[:0]}
	}
}

// EnqueueRetireConnectionID queues a RETIRE_CONNECTION_ID frame.
func (s *Scheduler) EnqueueRetireConnectionID(sequence uint64) bool {
	return s.enqueueRetire(sequence, false)
}

func (s *Scheduler) forgetLocalCID(seq uint64) {
	for i, queued := range s.newCID[:s.nNewCID] {
		if queued == seq {
			s.nNewCID--
			copy(s.newCID[i:s.nNewCID], s.newCID[i+1:s.nNewCID+1])
			break
		}
	}
	r := s.recovery
	for i := range r.fragments {
		if f := &r.fragments[i]; f.kind == FrameNewConnectionID && f.cidSequence == seq {
			r.release(i)
		}
	}
	r.compact()
}

func (s *Scheduler) enqueueRetire(sequence uint64, mandatory bool) bool {
	if !s.acceptsFrames() || sequence > MaxVarint {
		return false
	}
	for i := range s.nRetireCID {
		r := &s.retireCID[i]
		if r.sequence == sequence {
			r.mandatory = r.mandatory || mandatory
			return true
		}
	}
	if s.nRetireCID == len(s.retireCID) || !mandatory && s.nRetireCID >= 8 {
		return false
	}
	s.retireCID[s.nRetireCID] = schedRetireCID{sequence, mandatory}
	s.nRetireCID++
	return true
}

// EnqueueMaxData marks a MAX_DATA update as pending.
func (s *Scheduler) EnqueueMaxData(maxData uint64) {
	if !s.acceptsFrames() || maxData > MaxVarint {
		return
	}
	if s.maxDataPending {
		maxData = max(s.maxData, maxData)
	}
	s.maxData = maxData
	s.maxDataPending = true
}

// EnqueueMaxStreamData queues a MAX_STREAM_DATA update. A connection keeps
// the largest pending limit per open receive direction, bounded by the
// backing ring. Each packet carries at most eight updates. A standalone
// scheduler has room for eight distinct streams.
func (s *Scheduler) EnqueueMaxStreamData(streamID uint64, maxData uint64) bool {
	if !s.acceptsFrames() || streamID > MaxVarint || maxData > MaxVarint {
		return false
	}
	if s.conn != nil {
		st := s.conn.prepareStreamGrant(StreamID(streamID), maxData)
		if st == nil {
			return false
		}
		s.queueStreamGrant(st, maxData)
		return true
	}
	i := 0
	for ; i < s.nMaxStreamData; i++ {
		if s.maxStreamData[i].streamID == streamID {
			break
		}
	}
	if i == len(s.maxStreamData) {
		return false
	}
	if i == s.nMaxStreamData {
		s.maxStreamData[i] = schedMaxStreamData{streamID: streamID}
		s.nMaxStreamData++
	}
	s.maxStreamData[i].maxData = max(s.maxStreamData[i].maxData, maxData)
	return true
}

// EnqueuePathChallenge queues a PATH_CHALLENGE frame with 8-byte data.
func (s *Scheduler) EnqueuePathChallenge(data [8]byte) {
	if !s.acceptsFrames() {
		return
	}
	s.pathChallenge = data
	s.pathChPending = true
}

// EnqueuePathResponse queues a response when a slot is available. Responses
// retain their arrival order and each packet carries at most one response.
func (s *Scheduler) EnqueuePathResponse(data []byte) {
	s.enqueuePathResponse(data, 0, nil)
}

func (s *Scheduler) enqueuePathResponse(data []byte, path uint64, owner *MigrationController) {
	if !s.acceptsFrames() || s.nPathResponses == len(s.pathResponses) || owner != nil && !owner.OnPathChallenge() {
		return
	}
	response := queuedPathResponse{owner: owner, path: path}
	copy(response.token[:], data)
	s.pathResponses[s.nPathResponses] = response
	s.nPathResponses++
}

func (s *Scheduler) removePathResponse(i int) {
	s.nPathResponses--
	copy(s.pathResponses[i:], s.pathResponses[i+1:s.nPathResponses+1])
	s.pathResponses[s.nPathResponses] = queuedPathResponse{}
}

type streamCountGrant struct {
	limit, retired, window uint64
	pending, managed, lost bool
}

func (g *streamCountGrant) enqueue(limit uint64) {
	if limit > MaxStreamsLimit {
		return
	}
	if g.pending {
		limit = max(g.limit, limit)
	}
	g.limit, g.pending = limit, true
}

// Each retirement counts even if the owner sets the first window later.
func (g *streamCountGrant) returnSlot(issued uint64) {
	g.retired++
	if g.managed {
		g.resize(issued)
		return
	}
	if g.pending {
		issued = max(issued, g.limit)
	}
	if issued < MaxStreamsLimit {
		g.limit, g.pending = issued+1, true
	}
}

// Already issued IDs remain usable. A smaller window can withdraw an
// unsent increase, but a lost grant still needs a carrier.
func (g *streamCountGrant) resize(issued uint64) {
	g.limit = max(issued, min(MaxStreamsLimit, g.retired+g.window))
	g.pending = g.lost || g.limit > issued
}

// EnqueueMaxStreamsBidi queues a MAX_STREAMS frame for bidirectional streams.
func (s *Scheduler) EnqueueMaxStreamsBidi(limit uint64) {
	if s.acceptsFrames() {
		s.maxStreams[StreamBidi].enqueue(limit)
	}
}

// EnqueueMaxStreamsUni queues a MAX_STREAMS frame for unidirectional streams.
func (s *Scheduler) EnqueueMaxStreamsUni(limit uint64) {
	if s.acceptsFrames() {
		s.maxStreams[StreamUni].enqueue(limit)
	}
}

// EnqueueResetStreamAt queues a RESET_STREAM_AT frame. An attached scheduler
// uses the connection's negotiated permission, credit and reliable prefix.
func (s *Scheduler) EnqueueResetStreamAt(streamID, errorCode, finalSize, reliableSize uint64) bool {
	if s.conn != nil {
		return s.conn.ResetStreamAt(StreamID(streamID), errorCode, finalSize, reliableSize)
	}
	f := ResetStreamAtFrame{
		StreamID:     streamID,
		ErrorCode:    errorCode,
		FinalSize:    finalSize,
		ReliableSize: reliableSize,
	}
	return s.enqueueReset(f, false)
}

func (s *Scheduler) enqueueReset(f ResetStreamAtFrame, owned bool) bool {
	if !s.acceptsFrames() || ResetStreamAtFrameSize(f) < 0 {
		return false
	}
	if owned {
		for i := range s.nResetStreamAt {
			if prev := &s.resetStreamAt[i]; prev.owned && prev.StreamID == f.StreamID {
				*prev = schedResetStreamAt{f, owned}
				return true
			}
		}
	}
	if s.nResetStreamAt >= len(s.resetStreamAt) {
		return false
	}
	s.resetStreamAt[s.nResetStreamAt] = schedResetStreamAt{f, owned}
	s.nResetStreamAt++
	return true
}

// EnqueueMaxPathID queues a MAX_PATH_ID frame.
func (s *Scheduler) EnqueueMaxPathID(max uint64) {
	if !s.acceptsFrames() || max > MaxPathIDLimit || max < s.maxPathID {
		return
	}
	s.maxPathID = max
	s.maxPathIDPending = true
}

// Pending reports frames queued in the scheduler. Conn.NextDeadline reports
// pending automatic ACKs, including those waiting for a larger packet budget.
func (s *Scheduler) Pending() bool {
	if c := s.conn; c != nil && c.closing() {
		return c.State == ConnClosing && s.close != nil
	}
	return s.ack.pending || s.pendingData(true)
}

// Pending includes work waiting for a fresh recovery record. A send
// wake can exclude that work while the table is full. Retries already
// own their records, and grants and reports use the packet tracker.
func (s *Scheduler) pendingData(fresh bool) bool {
	if fresh && (s.handshakeDone || s.nCrypto > 0 || s.nStream > 0 || s.hasWriter() ||
		s.abandonHead != nil || s.resetHead != nil || s.readStops.head != nil || s.nResetStreamAt > 0 ||
		s.nRetireCID > 0 || s.nNewCID > 0) {
		return true
	}
	r := s.recovery
	return r != nil && (r.retries != 0 || r.reportsDue() || s.byteReportsDue()) ||
		s.nDatagram > 0 || s.ping || s.close != nil ||
		s.maxDataPending || s.readGrants.head != nil || s.nMaxStreamData > 0 ||
		s.pathChPending || s.nPathResponses != 0 ||
		s.maxStreams[StreamBidi].pending || s.maxStreams[StreamUni].pending || s.maxPathIDPending
}

// Reset clears optional queued frames. A connection retains emitted recovery
// records, admitted resets and their reliable prefixes, flow and stream-count
// grants, path control obligations, CID obligations and its pending local close.
func (s *Scheduler) Reset() {
	s.ack.pending = false
	s.clearQueuedCrypto()
	keep := 0
	for _, frame := range s.streams[:s.nStream] {
		if frame.keepOnReset {
			s.streams[keep] = frame
			keep++
		} else if src := frame.source; src != nil {
			src.refs--
		}
	}
	clear(s.streams[keep:s.nStream])
	s.nStream = keep
	s.keepDatagrams(0)
	s.ping = false
	if s.conn == nil || s.conn.State != ConnClosing {
		s.close = nil
	}
	s.pathChPending = false
	if s.recovery == nil {
		s.maxDataPending = false
		s.nMaxStreamData = 0
		s.maxStreams[StreamBidi].pending = false
		s.maxStreams[StreamUni].pending = false
		s.maxPathIDPending = false
		s.maxPathID = 0
		clear(s.pathResponses[:s.nPathResponses])
		s.nPathResponses = 0
	}
	keep = 0
	for _, reset := range s.resetStreamAt[:s.nResetStreamAt] {
		if reset.owned {
			s.resetStreamAt[keep] = reset
			keep++
		}
	}
	clear(s.resetStreamAt[keep:s.nResetStreamAt])
	s.nResetStreamAt = keep
	keep = 0
	for _, retire := range s.retireCID[:s.nRetireCID] {
		if retire.mandatory {
			s.retireCID[keep] = retire
			keep++
		}
	}
	clear(s.retireCID[keep:s.nRetireCID])
	s.nRetireCID = keep
}
