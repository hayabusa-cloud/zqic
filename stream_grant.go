// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// A bidirectional stream can grant receive credit and report a send
// limit in the same packet. Each direction owns one independent link
// to its latest carrier. A newer limit unlinks it in constant time.
type streamLimit struct {
	stream *Stream
	link   **streamLimit
	next   *streamLimit
}

type sentLimits struct {
	first, last *streamLimit
}

func (l *streamLimit) unlink() {
	if l.link == nil {
		return
	}
	*l.link = l.next
	if l.next != nil {
		l.next.link = l.link
	}
	*l = streamLimit{}
}

func (g *sentLimits) add(st *Stream, l *streamLimit) {
	l.unlink()
	l.stream = st
	if g.first == nil {
		g.first = l
	} else {
		g.last.next = l
		l.link = &g.last.next
	}
	g.last = l
}

// The tracker can compact its ring before admitting this packet.
func (g *sentLimits) bind(slot **streamLimit) {
	if g.first != nil {
		*slot = g.first
		g.first.link = slot
		*g = sentLimits{}
	}
}

func (t *SentPacketTracker) settleLimits(slot int, retry *Scheduler) {
	l := t.limits[slot]
	t.limits[slot] = nil
	for l != nil {
		st, next := l.stream, l.next
		*l = streamLimit{}
		if retry != nil && l != &st.grant {
			st.writer.move(&retry.recovery.blocked)
		} else if retry != nil && st.canGrantCredit() {
			retry.queueStreamGrant(st, max(st.RecvMaxData, st.nextStreamLimit()))
		}
		l = next
	}
}

func (t *SentPacketTracker) discardLimits() {
	for slot := range t.limits {
		if t.limits[slot] != nil {
			t.settleLimits(slot, nil)
		}
	}
}

// A receive direction can ask for more bytes or stop reading. StopRead
// withdraws the grant before reusing its links and value for STOP_SENDING.
type readQueue struct {
	head, tail *Stream
}

func (q *readQueue) push(st *Stream) {
	st.readPrev = q.tail
	if q.tail == nil {
		q.head = st
	} else {
		q.tail.readNext = st
	}
	q.tail = st
}

func (q *readQueue) remove(st *Stream) {
	if st.readPrev != nil {
		st.readPrev.readNext = st.readNext
	} else if q.head == st {
		q.head = st.readNext
	} else {
		return
	}
	if st.readNext != nil {
		st.readNext.readPrev = st.readPrev
	} else {
		q.tail = st.readPrev
	}
	st.readPrev, st.readNext = nil, nil
}

func (q *readQueue) clear() {
	for q.head != nil {
		q.remove(q.head)
	}
}

func (s *Scheduler) hasStreamGrant(st *Stream) bool {
	return st.recvMode != recvStopped && (st.readPrev != nil || s.readGrants.head == st)
}

func (s *Scheduler) queueStreamGrant(st *Stream, limit uint64) {
	if s.hasStreamGrant(st) {
		st.readValue = max(st.readValue, limit)
		return
	}
	st.readValue = limit
	s.readGrants.push(st)
}

func (s *Scheduler) removeStreamGrant(st *Stream) {
	st.grant.unlink()
	if st.recvMode != recvStopped {
		s.readGrants.remove(st)
	}
}

func (s *Scheduler) writeStreamGrants(pb *PacketBuilder, c *Conn) int {
	if s.conn == nil {
		keep := 0
		for _, grant := range s.maxStreamData[:s.nMaxStreamData] {
			if !pb.WriteMaxStreamData(grant.streamID, grant.maxData) {
				s.maxStreamData[keep] = grant
				keep++
			}
		}
		n := s.nMaxStreamData - keep
		s.nMaxStreamData = keep
		return n
	}
	// The type, stream ID and limit each need at least one byte.
	n := 0
	for st := s.readGrants.head; st != nil && n < maxStreamGrants && pb.Remaining() >= 3; {
		next := st.readNext
		if !st.canGrantCredit() {
			// A standalone Conn also allows caller-managed transitions.
			s.removeStreamGrant(st)
		} else if limit := max(st.RecvMaxData, st.readValue); pb.WriteMaxStreamData(uint64(st.ID), limit) {
			if pb.issue(c, creditGrant{FrameMaxStreamData, uint64(st.ID), limit}) {
				s.readGrants.remove(st)
			}
			n++
		}
		st = next
	}
	return n
}
