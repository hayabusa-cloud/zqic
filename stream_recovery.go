// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "slices"

// A STREAM or CRYPTO write owns one reusable buffer. Its scheduler suffix
// and each unacknowledged interval hold a reference, including split retries.
type sendSource struct {
	buf  []byte
	refs int
}

// A carrier identifies one transmission. number is the wire packet number
// plus one, so the zero value represents a grant that has never been sent.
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
	queuedData
	kind          FrameType
	cidSequence   uint64
	reset         *outgoingReset
	first, latest packetCarrier
	older         uint64 // most recent intervening carrier covering this interval
	retry         bool
}

// The current RESET_STREAM_AT and its reliable prefix complete independently.
type outgoingReset struct {
	ResetStreamAtFrame
	acked bool
	base  bool           // STOP_SENDING requires the QUIC v1 RESET_STREAM wire format
	next  *outgoingReset // pending base resets, one per sending direction
}

func (f *recoveryFrame) live() bool { return f.kind != 0 }

type oldCarrier struct {
	pn       packetCarrier
	previous uint64
}

type packetRecovery struct {
	obsoleteStop int64 // largest base-path packet number plus one with a settled STOP_SENDING
	sources      [maxTrackedPackets]sendSource
	fragments    []recoveryFrame
	retries      int
	retryFirst   bool // a lost frame needs a packet without a control-frame prefix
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

func (r *packetRecovery) freeSlot() int {
	// Subdividing existing intervals may need more records. Resume admission
	// of fresh transmissions once those intervals fit the original table.
	if len(r.fragments) <= maxTrackedPackets {
		if i := r.vacant(); i < maxTrackedPackets {
			return i
		}
	}
	return -1
}

func (r *packetRecovery) vacant() int {
	for i := range r.fragments {
		if !r.fragments[i].live() {
			return i
		}
	}
	return len(r.fragments)
}

func (r *packetRecovery) put(slot int, frame recoveryFrame) {
	if slot == len(r.fragments) {
		r.fragments = append(r.fragments, frame)
	} else {
		r.fragments[slot] = frame
	}
}

func (r *packetRecovery) sent(slot int, frame recoveryFrame, pn packetCarrier) {
	if frame.source != nil {
		frame.source.refs++
	}
	frame.prioritySource = nil // the numbered carrier has already been scheduled
	frame.first, frame.latest = pn, pn
	r.put(slot, frame)
}

func (r *packetRecovery) lost(path uint64, packets []int64) {
	for i := range r.fragments {
		f := &r.fragments[i]
		if f.live() && !f.retry && f.latest.lostOn(path, packets) {
			f.retry = true
			r.retries++
		}
	}
}

func (r *packetRecovery) writeRetries(pb *PacketBuilder, c *Conn) int {
	n := 0
	for i := range r.fragments {
		f := &r.fragments[i]
		if !f.retry {
			continue
		}
		if f.kind == FrameStream {
			if st := c.Streams.Get(StreamID(f.streamID)); st != nil && st.covers(f) {
				r.release(f)
				continue
			}
		}
		var written bool
		switch f.kind {
		case FrameHandshakeDone:
			written = pb.writeHandshakeDone()
		case FrameResetStream:
			written = pb.writeResetStream(f.reset)
		case FrameStopSending:
			st := c.Streams.Get(StreamID(f.streamID))
			if st == nil {
				r.release(f)
				continue
			}
			written = pb.writeStreamControl(FrameStopSending, f.streamID, st.readStop-1)
		case FrameResetStreamAt:
			written = pb.WriteResetStreamAt(f.reset.ResetStreamAtFrame)
		case FrameCrypto, FrameStream:
			count, full := pb.writeDataPrefix(f.kind, f.queuedData)
			written = full || count > 0
			if !full && count > 0 {
				// Earlier carriers cover both children. Only the prefix travels
				// on this packet. The unsent suffix retains FIN and stays due.
				suffix := *f
				suffix.offset += uint64(count)
				suffix.data = suffix.data[count:]
				suffix.source.refs++
				f.data, f.fin = f.data[:count], false
				r.put(r.vacant(), suffix)
				r.retries++
				f = &r.fragments[i] // put can grow the table
			}
		case FramePathAbandon:
			written = pb.WritePathAbandon(PathAbandonFrame{PathID: f.streamID})
		case FrameRetireConnectionID:
			written = pb.WriteRetireConnectionID(f.cidSequence)
		case FrameNewConnectionID:
			entry := c.LocalCIDs.entry(f.cidSequence)
			if entry == nil {
				r.release(f)
				continue
			}
			written = pb.writeNewConnectionID(entry)
		}
		if !written {
			r.retryFirst = true
			continue
		}
		if f.latest != f.first {
			r.historySerial++
			r.history[(r.historySerial-1)%uint64(len(r.history))] = oldCarrier{f.latest, f.older}
			f.older = r.historySerial
		}
		f.latest, f.retry = pb.carrier, false
		r.retries--
		n++
	}
	r.compact()
	return n
}

func (r *packetRecovery) acknowledge(path uint64, ack *AckFrame, c *Conn) *streamWrite {
	var head *streamWrite
	for i := range r.fragments {
		f := &r.fragments[i]
		if f.live() && (f.latest.acknowledged(path, ack) || (f.first != f.latest && f.first.acknowledged(path, ack)) ||
			r.olderAcknowledged(f.older, path, ack)) {
			if w := r.delivered(f, c); w != nil {
				w.afterACK, head = head, w
			}
		}
	}
	r.compact()
	if head != nil {
		r.reclaimWriters(head, c)
	}
	return head
}

// A split shares the parent's immutable carrier history. Stop at the first
// evicted entry so a reused ring position cannot settle unrelated bytes.
func (r *packetRecovery) olderAcknowledged(serial, path uint64, ack *AckFrame) bool {
	for serial != 0 && r.historySerial-serial < uint64(len(r.history)) {
		old := r.history[(serial-1)%uint64(len(r.history))]
		if old.pn.acknowledged(path, ack) {
			return true
		}
		serial = old.previous
	}
	return false
}

func (r *packetRecovery) compact() {
	if len(r.fragments) > maxTrackedPackets {
		// Carrier history belongs to intervals, so a live interval can move
		// into a hole and immediately return capacity to fresh sends.
		r.fragments = slices.DeleteFunc(r.fragments, func(f recoveryFrame) bool { return !f.live() })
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

func (r *packetRecovery) delivered(f *recoveryFrame, c *Conn) *streamWrite {
	var reclaim *streamWrite
	if reset := f.reset; reset != nil {
		reset.acked = true
		if s := c.Streams.Get(StreamID(reset.StreamID)); s != nil {
			s.finishSend()
			c.finishH3Stream(s)
		}
	} else if f.kind == FrameStream {
		if s := c.Streams.Get(StreamID(f.streamID)); s != nil {
			end := f.offset + uint64(len(f.data))
			if w := s.writer; w != nil {
				// Writer fragments are disjoint. Exactly one nonempty fragment
				// can start at the first retained offset in this ACK batch.
				if len(f.data) != 0 && f.offset == s.ackedBytes.prefix {
					reclaim = w
				}
				if f.fin {
					s.sendFINAcked, s.sendFinal = true, end
					s.finishSend()
				}
			} else {
				s.acknowledge(f.offset, end, f.fin)
			}
			c.finishH3Stream(s)
		}
	}
	r.release(f)
	return reclaim
}

func (r *packetRecovery) release(f *recoveryFrame) {
	if f.kind == FrameStopSending && f.latest.path == 0 {
		r.obsoleteStop = max(r.obsoleteStop, f.latest.number)
	}
	if f.retry {
		r.retries--
	}
	if f.source != nil {
		f.source.refs--
	}
	*f = recoveryFrame{}
}

func (r *packetRecovery) trim(streamID, reliableSize uint64) {
	for i := range r.fragments {
		f := &r.fragments[i]
		if f.reset != nil && f.reset.StreamID == streamID ||
			f.kind == FrameStream && f.streamID == streamID && !f.keepPrefix(reliableSize) {
			r.release(f)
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
		s.sendFINAcked = true
		s.sendFinal = hi
	}
	s.ackedBytes.add(lo, hi)
	s.finishSend()
}

func (s *Stream) finishSend() {
	if reset := s.sendReset; reset != nil {
		if reset.acked && s.ackedBytes.prefix >= reset.ReliableSize {
			if reset.base {
				s.SendState = StreamSendResetRecvd
			} else {
				s.SendState = StreamSendDataRecvd
			}
		}
	} else if s.sendFINAcked && s.ackedBytes.prefix == s.sendFinal {
		s.SendState = StreamSendDataRecvd
		if s.writer != nil {
			s.writer.source.buf = nil
		}
	}
}

func (s *Stream) covers(f *recoveryFrame) bool {
	end := f.offset + uint64(len(f.data))
	if f.fin && (!s.sendFINAcked || s.sendFinal != end) {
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
