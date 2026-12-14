// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

type creditGrant struct {
	kind            FrameType
	streamID, limit uint64
}

// A synchronous builder issues the grant immediately. A sealed draft holds the
// exact advertised value while the owner can change the queued limit.
func (pb *PacketBuilder) issue(c *Conn, g creditGrant) bool {
	if d := pb.draft; d != nil {
		d.grants[d.nGrants] = g
		d.nGrants++
		return false
	}
	if c != nil {
		c.issueGrant(g, pb.carrier, &pb.limits)
	}
	return true
}

func (c *Conn) issueGrant(g creditGrant, carrier packetCarrier, limits *sentLimits) {
	switch g.kind {
	case FrameMaxData:
		c.FlowCtrl.Update(max(g.limit, c.FlowCtrl.MaxData()))
		c.maxDataCarrier = carrier
	case FrameMaxStreamData:
		if s := c.Streams.Get(StreamID(g.streamID)); s != nil {
			s.RecvMaxData = max(s.RecvMaxData, g.limit)
			if s.canGrantCredit() {
				limits.add(s, &s.grant)
			}
		}
	case FrameMaxStreamsBidi, FrameMaxStreamsUni:
		i := g.kind - FrameMaxStreamsBidi
		c.localMaxStreams[i], c.streamCountCarrier[i] = max(c.localMaxStreams[i], g.limit), carrier
		// The host may have sent more than the owner now wants.
		next := &c.Scheduler.maxStreams[i]
		next.limit = max(next.limit, c.localMaxStreams[i])
		next.pending, next.lost = next.limit > c.localMaxStreams[i], false
	case FrameMaxPathID:
		c.localMaxPathID, c.pathLimitCarrier = max(c.localMaxPathID, g.limit), carrier
	}
}

func (s *Scheduler) settleGrant(g creditGrant) {
	switch g.kind {
	case FrameMaxData:
		if s.maxData <= g.limit {
			s.maxDataPending = false
		}
	case FrameMaxPathID:
		if s.maxPathID <= g.limit {
			s.maxPathIDPending = false
		}
	case FrameMaxStreamData:
		if st := s.conn.Streams.Get(StreamID(g.streamID)); st != nil && s.hasStreamGrant(st) {
			s.readGrants.remove(st)
			// The frozen limit used this turn. An increase during the send
			// waits behind every reader still owed its first grant.
			if st.readValue > g.limit {
				s.readGrants.push(st)
			}
		}
	}
}

// A peer can act on new credit before the owner's send completion is visible.
// Only a grant carried in this published packet can postpone its dependent input.
func (d *applicationDraft) permits(c *Conn, p *ParsedFrame) bool {
	if d.nGrants == 0 {
		return false
	}
	sid := StreamID(p.StreamID)
	var end uint64
	var data bool
	switch {
	case p.Type.IsStream():
		data, end = true, p.Offset+uint64(len(p.Data))
	case p.Type == FrameResetStream || p.Type == FrameResetStreamAt:
		data, end = true, p.FinalSize
	case p.Type == FrameStreamDataBlocked || p.Type == FrameMaxStreamData || p.Type == FrameStopSending:
		// These frames can also introduce a peer stream.
	case p.Type == FrameStreamsBlockedBidi || p.Type == FrameStreamsBlockedUni:
		i := p.Type - FrameStreamsBlockedBidi
		// The owner controls this window under either send outcome.
		if c.Scheduler.maxStreams[i].managed {
			return false
		}
		kind, issued := FrameMaxStreamsBidi+i, c.localMaxStreams[i]
		for _, g := range d.grants[:d.nGrants] {
			if g.kind == kind && g.limit > issued && (p.StreamID == g.limit || p.StreamID == issued) {
				return true
			}
		}
		return false
	case p.Type == FrameDataBlocked:
		for _, g := range d.grants[:d.nGrants] {
			if g.kind == FrameMaxData && p.MaxData >= c.FlowCtrl.MaxData() && p.MaxData < g.limit {
				return true
			}
		}
		return false
	default:
		return false
	}
	if sid.Initiator() != c.initiator {
		seq := uint64(sid >> 2)
		if seq >= c.localMaxStreams[sid.Type()] {
			wanted := FrameMaxStreamsBidi + FrameType(sid.Type())
			for _, g := range d.grants[:d.nGrants] {
				if g.kind == wanted && seq < g.limit {
					return true
				}
			}
		}
	}
	if !data && p.Type != FrameStreamDataBlocked {
		return false
	}
	limit := c.initialReceiveWindow(sid)
	var high uint64
	if st := c.Streams.Get(sid); st != nil {
		limit, high = st.RecvMaxData, st.RecvCredit
	}
	for _, g := range d.grants[:d.nGrants] {
		switch g.kind {
		case FrameMaxStreamData:
			if p.Type == FrameStreamDataBlocked && g.streamID == p.StreamID && p.MaxData >= limit && p.MaxData < g.limit {
				return true
			}
			if g.streamID == p.StreamID && end > limit && end <= g.limit {
				return true
			}
		case FrameMaxData:
			if end > high {
				delta := end - high
				if delta > c.FlowCtrl.Available() && g.limit >= c.FlowCtrl.consumed && delta <= g.limit-c.FlowCtrl.consumed {
					return true
				}
			}
		}
	}
	return false
}
