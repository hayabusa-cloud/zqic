// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "slices"

// A STREAM or CRYPTO write owns one reusable buffer. Its scheduler suffix
// and each unacknowledged interval hold a reference, including split retries.
type sendSource struct {
	buf   []byte
	refs  int32  // one queued suffix plus at most maxTrackedPackets * MaxDatagramSize pieces
	probe uint16 // one-based scratch index for the current probe
}

// A carrier identifies one transmission. number is the wire packet number
// plus one, so the zero value means no transmission yet.
type packetCarrier struct {
	path   uint64
	number int64
}

func (p packetCarrier) acknowledged(path uint64, ack *AckFrame) bool {
	return p.path == path && p.number != 0 && AckContains(ack, p.number-1)
}

func (p packetCarrier) lostOn(path uint64, packets []int64) bool {
	return p.path == path && packetWasLost(packets, p.number-1)
}

type recoveryFrame struct {
	source           *sendSource
	streamID, offset uint64
	data             sendRange
	kind             FrameType
	cidSequence      uint64
	first, latest    packetCarrier
	older            uint64 // most recent intervening carrier covering this interval
	fin              bool
	due              bool   // needs a send even if the current draft is abandoned
	prepared         bool   // a probe can select a record still in flight
	prefix           uint16 // nonzero for a partial retry, bounded by MaxDatagramSize
}

func (f *recoveryFrame) live() bool { return f.kind != 0 }

type oldCarrier struct {
	pn       packetCarrier
	previous uint64
}

type packetRecovery struct {
	sources    [maxTrackedPackets]sendSource
	fragments  []recoveryFrame
	firstFree  int // first hole, or len(fragments)
	open       [2]streamWait
	waiting    int // writers with admitted bytes still to assign
	dataReport streamReport
	blocked    writerQueue // STREAM_DATA_BLOCKED due
	selected   writerQueue // in the single sealed draft
	reported   writerQueue // sent at the current limit
	retries    int         // due records outside the current draft
	retryFirst bool        // a lost frame needs a packet without a control-frame prefix
	withdrawn  bool        // a selected record retired while the single draft was held
	// The original and latest carriers always remain known. Remember recent
	// intervening carriers as well. Eviction conservatively keeps the bytes owed.
	history       [maxTrackedPackets]oldCarrier
	historySerial uint64
}

func (r *packetRecovery) own(data []byte) *sendSource {
	for i := range r.sources {
		s := &r.sources[i]
		if s.refs == 0 {
			s.buf = append(s.buf[:0], data...)
			s.refs = 1
			return s
		}
	}
	return nil
}

func (r *packetRecovery) canRecord() bool {
	// Subdividing existing intervals may need more records. Resume admission
	// of fresh transmissions once those intervals fit the original table.
	return len(r.fragments) <= maxTrackedPackets && r.firstFree < maxTrackedPackets
}

// Both fresh frames and split retries take the first vacancy. Between
// retirements each occupied slot is passed at most once.
func (r *packetRecovery) put(frame recoveryFrame) int {
	slot := r.firstFree
	if slot == len(r.fragments) {
		r.fragments = append(r.fragments, frame)
	} else {
		r.fragments[slot] = frame
	}
	r.firstFree = slot + 1
	for r.firstFree < len(r.fragments) && r.fragments[r.firstFree].live() {
		r.firstFree++
	}
	return slot
}

func (r *packetRecovery) record(frame recoveryFrame, pb *PacketBuilder) {
	if frame.source != nil {
		frame.source.refs++
	}
	frame.due = true
	r.selectFrame(r.put(frame), pb)
}

// A protected draft can be abandoned. Only the synchronous numbered
// builder commits a transmission as soon as it selects a frame.
func (r *packetRecovery) selectFrame(slot int, pb *PacketBuilder) {
	if pb.draft != nil {
		r.fragments[slot].prepared = true
		return
	}
	r.commit(slot, pb.carrier)
}

func (r *packetRecovery) commit(slot int, pn packetCarrier) *recoveryFrame {
	f := &r.fragments[slot]
	count := int(f.prefix)
	f.prefix, f.prepared = 0, false
	if count > 0 && count < f.data.size {
		// Both children inherit the old carriers. Only the prefix travels
		// on this packet. The suffix keeps FIN and its previous loss status.
		suffix := *f
		suffix.offset += uint64(count)
		suffix.data.advance(count)
		suffix.source.refs++
		f.data.size, f.fin = count, false
		r.put(suffix)
		if suffix.due {
			r.retries++
		}
		f = &r.fragments[slot] // put can grow the table
	}
	if f.first.number == 0 {
		f.first = pn
	} else if f.latest != f.first {
		// Adjacent intervals can share the same packet and history.
		// Only the newest entry gives both a full retention window.
		old := oldCarrier{f.latest, f.older}
		if r.historySerial == 0 || r.history[(r.historySerial-1)%maxTrackedPackets] != old {
			r.history[r.historySerial%maxTrackedPackets] = old
			r.historySerial++
		}
		f.older = r.historySerial
	}
	f.latest, f.due = pn, false
	return f
}

func (r *packetRecovery) abandon() {
	r.withdrawn = false
	r.settleReports(selectedReport, 0)
	r.settleBlockedWriters(nil)
	for i := range r.fragments {
		f := &r.fragments[i]
		if f.prepared {
			f.prepared, f.prefix = false, 0
			if f.due {
				r.retries++
			}
		}
	}
}

func (r *packetRecovery) lost(path uint64, packets []int64) {
	if path == 0 {
		if p := r.dataReport; p > 0 && packetWasLost(packets, int64(p)-1) {
			r.settleReports(p, 0)
		}
		for i := range r.open {
			if p := r.open[i].report; p > 0 && packetWasLost(packets, int64(p)-1) {
				r.settleReports(p, 0)
			}
		}
	}
	for i := range r.fragments {
		f := &r.fragments[i]
		if f.live() && !f.due && f.latest.lostOn(path, packets) {
			f.due = true
			if !f.prepared {
				r.retries++
			}
		}
	}
}

// Only nonempty pieces that may have siblings need a span. All live
// pieces of one writer fit within one window, even across a wrap.
func (f *recoveryFrame) probeKey() *uint16 {
	if f.data.size == 0 || f.source.refs <= 1 {
		return nil
	}
	return &f.source.probe
}

// Start with the least recently sent stream head that fits. The original
// packet keeps its own flight charge until feedback settles it.
func (r *packetRecovery) writeStreamProbe(pb *PacketBuilder, c *Conn) bool {
	var head *recoveryFrame
	var group *uint16
	var many bool
	for i := range r.fragments {
		f := &r.fragments[i]
		if f.kind != FrameStream || f.due {
			continue
		}
		if key := f.probeKey(); key != nil {
			*key = 0 // the index from any earlier probe is stale
			many = many || group != nil && group != key
			group = key
		}
		if head != nil && f.latest.number >= head.latest.number {
			continue
		}
		st := c.Streams.Get(StreamID(f.streamID))
		if st == nil || f.offset != st.ackedBytes.prefix || st.covers(f) {
			continue
		}
		if streamFrameSize(f.streamID, f.offset, min(1, f.data.size)) <= pb.Remaining() {
			head = f
		}
	}
	if head == nil {
		return false
	}
	if many {
		return r.writeManySpans(pb, c, head)
	}
	var one [1]probeSpan
	return r.writeProbeFrames(pb, c, head, one[:])
}

func (r *packetRecovery) writeManySpans(pb *PacketBuilder, c *Conn, head *recoveryFrame) bool {
	var spans [maxTrackedPackets]probeSpan
	return r.writeProbeFrames(pb, c, head, spans[:])
}

// Disjoint pieces from one source cover [start,end) exactly when their
// lengths fill that interval, regardless of slot order or ring position.
type probeCover struct {
	size int
	end  uint64
}

func (p *probeCover) add(f *recoveryFrame) {
	p.size += f.data.size
	p.end = max(p.end, f.offset+uint64(f.data.size))
}

func (p probeCover) covers(start uint64) bool {
	return start+uint64(p.size) == p.end
}

type probeSpan struct {
	head       *recoveryFrame
	kept, live probeCover
	cost, sent uint16
	fin        bool
}

func (f *recoveryFrame) probeLive(c *Conn) bool {
	st := c.Streams.Get(StreamID(f.streamID))
	return st != nil && !st.covers(f)
}

// Reserve the latest packet's surviving frames before extending any of
// them. Both the reserved prefix and its extension must be gap-free.
func (r *packetRecovery) probeCost(c *Conn, carrier packetCarrier, spans []probeSpan) int {
	reserved, active := 0, 0
	for i := range r.fragments {
		f := &r.fragments[i]
		if f.kind != FrameStream || f.due || f.prepared {
			continue
		}
		key := f.probeKey()
		if key == nil && f.latest != carrier || !f.probeLive(c) {
			continue
		}
		if key == nil {
			reserved += streamFrameSize(f.streamID, f.offset, f.data.size)
			continue
		}
		// Only a fresh transmission can introduce a new span.
		// Split retries consume no additional indices.
		if *key == 0 {
			active++
			*key = uint16(active)
		}
		s := &spans[*key-1]
		if s.head == nil || f.offset < s.head.offset {
			s.head = f
		}
		s.live.add(f)
		s.fin = s.fin || f.fin
		if f.latest == carrier {
			s.kept.add(f)
			// Only another span can spend space left by separate pieces.
			if len(spans) > 1 {
				s.cost += uint16(streamFrameSize(f.streamID, f.offset, f.data.size))
			}
		}
	}
	for i := range active {
		s := &spans[i]
		if s.kept.size == 0 {
			continue
		}
		if s.kept.covers(s.head.offset) && s.live.covers(s.head.offset) {
			// With no competing reservation the whole remainder is available.
			if len(spans) > 1 || reserved > 0 {
				s.cost = uint16(streamFrameSize(s.head.streamID, s.head.offset, s.kept.size))
			}
		} else {
			s.head = nil // repeat the individual records
		}
		reserved += int(s.cost)
	}
	return reserved
}

// Probes are prepared only in a protected draft. A host result will
// commit or abandon all selected records together.
func (r *packetRecovery) writeProbeFrames(pb *PacketBuilder, c *Conn, head *recoveryFrame, spans []probeSpan) bool {
	// Single frames before the first shared span can use their space immediately.
	// Only the unselected frames still need a reservation.
	extra := -1
	write := func(f *recoveryFrame) bool {
		if key := f.probeKey(); key != nil {
			if extra < 0 {
				extra = max(0, pb.Remaining()-r.probeCost(c, head.latest, spans))
			}
			s := &spans[*key-1]
			if s.head != nil {
				return f == s.head && s.write(pb, &extra)
			}
		}
		f.prepared = f.writeData(pb)
		return f.prepared
	}
	if !write(head) {
		return false
	}
	for i := range r.fragments {
		if pb.Remaining() < 4 {
			break
		}
		f := &r.fragments[i]
		if f != head && f.kind == FrameStream && !f.due && f.latest == head.latest && f.probeLive(c) {
			write(f)
		}
	}
	if extra < 0 {
		return true
	}
	// Keep each piece's own prior carriers. Only the piece straddling the
	// new end needs to split on a confirmed send.
	for i := range r.fragments {
		f := &r.fragments[i]
		if f.kind != FrameStream || f.due {
			continue
		}
		key := f.probeKey()
		if key == nil || *key == 0 {
			continue
		}
		s := &spans[*key-1]
		if s.sent == 0 || f.offset < s.head.offset || f.offset >= s.head.offset+uint64(s.sent) {
			continue
		}
		f.prepared = true
		if left := s.head.offset + uint64(s.sent) - f.offset; left < uint64(f.data.size) {
			f.prefix = uint16(left)
		}
	}
	return true
}

func (s *probeSpan) write(pb *PacketBuilder, extra *int) bool {
	f := s.head
	room := min(pb.Remaining(), int(s.cost)+*extra)
	n := streamPayloadFit(f.streamID, f.offset, s.live.size, room)
	before := pb.Written()
	data := f.data
	data.size = n
	if n == 0 || !pb.writeStream(f.streamID, f.offset, data, s.fin && n == s.live.size) {
		return false
	}
	s.sent = uint16(n)
	*extra -= max(0, pb.Written()-before-int(s.cost))
	return true
}

func (f *recoveryFrame) writeData(pb *PacketBuilder) bool {
	count, full := pb.writeDataPrefix(f.kind, f.streamID, f.offset, f.data, f.fin)
	if !full && count > 0 {
		f.prefix = uint16(count)
	}
	return full || count > 0
}

func (r *packetRecovery) writeRetries(pb *PacketBuilder, c *Conn) int {
	n := 0
	for i := range r.fragments {
		f := &r.fragments[i]
		if !f.due || f.prepared {
			continue
		}
		if f.kind == FrameStream {
			if st := c.Streams.Get(StreamID(f.streamID)); st != nil && st.covers(f) {
				r.release(i)
				continue
			}
		}
		var written bool
		switch f.kind {
		case FrameHandshakeDone:
			written = pb.writeHandshakeDone()
		case FrameResetStream, FrameResetStreamAt, FrameStopSending:
			st := c.Streams.Get(StreamID(f.streamID))
			if st == nil {
				r.release(i)
				continue
			}
			if f.kind == FrameStopSending {
				written = pb.writeStreamControl(FrameStopSending, f.streamID, st.readValue)
			} else {
				written = pb.writeResetStream(st)
			}
		case FrameCrypto, FrameStream:
			written = f.writeData(pb)
		case FramePathAbandon:
			written = pb.WritePathAbandon(PathAbandonFrame{PathID: f.streamID})
		case FrameRetireConnectionID:
			written = pb.WriteRetireConnectionID(f.cidSequence)
		case FrameNewConnectionID:
			entry := c.LocalCIDs.entry(f.cidSequence)
			if entry == nil {
				r.release(i)
				continue
			}
			written = pb.writeNewConnectionID(entry)
		}
		if !written {
			r.retryFirst = true
			continue
		}
		r.selectFrame(i, pb)
		r.retries--
		n++
	}
	r.compact()
	return n
}

func (r *packetRecovery) acknowledge(path uint64, ack *AckFrame, c *Conn) *streamWrite {
	var head *streamWrite
	var checkCopies bool
	var history [maxTrackedPackets]uint8
	for i := range r.fragments {
		f := &r.fragments[i]
		if f.live() && (f.latest.acknowledged(path, ack) || (f.first != f.latest && f.first.acknowledged(path, ack)) ||
			f.older != 0 && r.olderAcknowledged(f.older, path, ack, &history)) {
			w, done := r.delivered(i, c)
			checkCopies = checkCopies || done
			if w != nil {
				w.afterACK, head = head, w
			}
		}
	}
	if checkCopies {
		c.Scheduler.discardFinishedSends()
	}
	r.compact()
	if head != nil {
		r.reclaimWriters(head, c)
	}
	return head
}

// Each retained link needs at most one packet lookup per ACK, even when
// many intervals share a tail. Check the serial before using either array
// since an evicted link can name a slot now occupied by another packet.
func (r *packetRecovery) olderAcknowledged(head, path uint64, ack *AckFrame, memo *[maxTrackedPackets]uint8) bool {
	const miss, hit = 1, 2
	for serial := head; serial != 0 && r.historySerial-serial < maxTrackedPackets; {
		i := (serial - 1) % maxTrackedPackets
		if memo[i] == miss {
			return false
		}
		if memo[i] == hit || r.history[i].pn.acknowledged(path, ack) {
			memo[i] = hit
			// Every link we followed to reach this match also settles.
			for head != serial {
				j := (head - 1) % maxTrackedPackets
				memo[j] = hit
				head = r.history[j].previous
			}
			return true
		}
		memo[i] = miss
		serial = r.history[i].previous
	}
	return false
}

func (r *packetRecovery) compact() {
	if len(r.fragments) > maxTrackedPackets {
		// Carrier history belongs to intervals, so a live interval can move
		// into a hole and immediately return capacity to fresh sends.
		r.fragments = slices.DeleteFunc(r.fragments, func(f recoveryFrame) bool { return !f.live() })
		r.firstFree = len(r.fragments)
	} else {
		for len(r.fragments) > 0 && !r.fragments[len(r.fragments)-1].live() {
			r.fragments = r.fragments[:len(r.fragments)-1]
		}
	}
	if len(r.fragments) == 0 {
		r.historySerial = 0
		r.retryFirst = false
	}
}

func (r *packetRecovery) delivered(slot int, c *Conn) (reclaim *streamWrite, finished bool) {
	f := &r.fragments[slot]
	if f.kind == FrameResetStream || f.kind == FrameResetStreamAt {
		if s := c.Streams.Get(StreamID(f.streamID)); s != nil {
			s.endAcked = true
			s.finishSend()
			finished = s.SendState == StreamSendDataRecvd
			c.finishStream(s)
		}
	} else if f.kind == FrameStream {
		if s := c.Streams.Get(StreamID(f.streamID)); s != nil {
			end := f.offset + uint64(f.data.size)
			if w := s.writer; w != nil {
				// Writer fragments are disjoint. Exactly one nonempty fragment
				// can start at the first retained offset in this ACK batch.
				if f.data.size != 0 && f.offset == s.ackedBytes.prefix {
					reclaim = w
				}
				if f.fin {
					s.endAcked = true
					s.finishSend()
				}
			} else {
				s.acknowledge(f.offset, end, f.fin)
				finished = s.SendState == StreamSendDataRecvd
			}
			c.finishStream(s)
		}
	}
	r.release(slot)
	return reclaim, finished
}

// SendStream permits several copies of the same range or FIN. An ACK can
// finish the send half while the receive half keeps the stream alive.
// Sweep once per ACK batch. Buffered writers already have disjoint ranges.
func (s *Scheduler) discardFinishedSends() {
	finished := func(id uint64) bool {
		st := s.conn.Streams.Get(StreamID(id))
		return st != nil && st.SendState == StreamSendDataRecvd
	}
	s.nStream = len(slices.DeleteFunc(s.streams[:s.nStream], func(f queuedData) bool {
		if !finished(f.streamID) {
			return false
		}
		f.source.refs--
		return true
	}))
	r := s.recovery
	for i := range r.fragments {
		f := &r.fragments[i]
		if f.kind == FrameStream && finished(f.streamID) {
			r.release(i)
		}
	}
}

func (r *packetRecovery) release(slot int) {
	f := &r.fragments[slot]
	if f.prepared {
		r.withdrawn = true
	} else if f.due {
		r.retries--
	}
	if f.source != nil {
		f.source.refs--
	}
	*f = recoveryFrame{}
	r.firstFree = min(r.firstFree, slot)
}

func (r *packetRecovery) trim(streamID, reliableSize uint64) {
	for i := range r.fragments {
		f := &r.fragments[i]
		if f.streamID != streamID {
			continue
		}
		switch f.kind {
		case FrameResetStream, FrameResetStreamAt:
			r.release(i)
		case FrameStream:
			// A split retry seals only its leading bytes and never its FIN.
			// Trimming the rest can leave that preparation valid.
			if f.prepared {
				n := uint64(f.prefix)
				if n == 0 {
					n = uint64(f.data.size)
					r.withdrawn = r.withdrawn || f.fin
				}
				r.withdrawn = r.withdrawn || f.offset+n > reliableSize
			}
			f.fin = false
			if f.offset >= reliableSize || f.data.size == 0 {
				r.release(i)
			} else {
				f.data.size = int(min(uint64(f.data.size), reliableSize-f.offset))
			}
		}
	}
	r.compact()
}

// Keep the acknowledged prefix and only disjoint intervals above it. A FIN
// can arrive before an earlier data ACK, including on a different carrier.
func (s *Stream) acknowledge(lo, hi uint64, fin bool) {
	if s.SendState == StreamSendResetRecvd {
		return
	}
	if fin {
		s.endAcked = true
	}
	s.ackedBytes.add(lo, hi)
	s.finishSend()
}

func (s *Stream) finishSend() {
	if !s.endAcked {
		return
	}
	switch s.sendReset {
	case baseReset:
		s.SendState = StreamSendResetRecvd
	case reliableReset:
		if s.ackedBytes.prefix >= s.reliableEnd {
			s.SendState = StreamSendDataRecvd
		}
	default:
		if s.ackedBytes.prefix != s.SendCredit {
			return
		}
		s.SendState = StreamSendDataRecvd
		if s.writer != nil {
			s.writer.source.buf = nil
		}
	}
}

func (s *Stream) covers(f *recoveryFrame) bool {
	end := f.offset + uint64(f.data.size)
	if f.fin && (!s.endAcked || s.SendCredit != end) {
		return false
	}
	if end <= s.ackedBytes.prefix {
		return true
	}
	for _, interval := range s.ackedBytes.ranges {
		if interval.Start > f.offset {
			break
		}
		if interval.End >= end {
			return true
		}
	}
	return false
}
