// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

type creditGrant struct {
	kind            FrameType
	streamID, limit uint64
}

// A synchronous builder issues the grant immediately. A sealed draft holds the
// exact advertised value while the queue can advance to a larger backed limit.
func (pb *PacketBuilder) issue(c *Conn, g creditGrant) bool {
	if d := pb.draft; d != nil {
		d.grants[d.nGrants] = g
		d.nGrants++
		return false
	}
	if c != nil {
		c.issueGrant(g, pb.carrier)
	}
	return true
}

func (c *Conn) issueGrant(g creditGrant, carrier packetCarrier) {
	switch g.kind {
	case FrameMaxData:
		c.FlowCtrl.Update(max(g.limit, c.FlowCtrl.MaxData()))
		c.maxDataCarrier = carrier
	case FrameMaxStreamData:
		if s := c.Streams.Get(StreamID(g.streamID)); s != nil {
			s.RecvMaxData, s.creditCarrier = max(s.RecvMaxData, g.limit), carrier
			s.creditPending = false
		}
	case FrameMaxStreamsBidi:
		c.localMaxStreamsBidi, c.bidiCarrier = max(c.localMaxStreamsBidi, g.limit), carrier
	case FrameMaxStreamsUni:
		c.localMaxStreamsUni, c.uniCarrier = max(c.localMaxStreamsUni, g.limit), carrier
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
	case FrameMaxStreamsBidi:
		if s.maxStreamsBidi.limit <= g.limit {
			s.maxStreamsBidi.pending = false
		}
	case FrameMaxStreamsUni:
		if s.maxStreamsUni.limit <= g.limit {
			s.maxStreamsUni.pending = false
		}
	case FrameMaxPathID:
		if s.maxPathID <= g.limit {
			s.maxPathIDPending = false
		}
	case FrameMaxStreamData:
		for i, p := range s.maxStreamData[:s.nMaxStreamData] {
			if p.streamID != g.streamID {
				continue
			}
			if p.maxData <= g.limit {
				s.nMaxStreamData--
				copy(s.maxStreamData[i:], s.maxStreamData[i+1:s.nMaxStreamData+1])
				s.maxStreamData[s.nMaxStreamData] = schedMaxStreamData{}
			}
			break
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
	var count, end uint64
	var data bool
	switch {
	case p.Type.IsStream():
		data, end = true, p.Offset+uint64(len(p.Data))
	case p.Type == FrameResetStream || p.Type == FrameResetStreamAt:
		data, end = true, p.FinalSize
	case p.Type == FrameStreamDataBlocked || p.Type == FrameMaxStreamData || p.Type == FrameStopSending:
		// These frames can also introduce a peer stream.
	case p.Type == FrameStreamsBlockedBidi || p.Type == FrameStreamsBlockedUni:
		kind, issued := FrameMaxStreamsBidi, c.localMaxStreamsBidi
		if p.Type == FrameStreamsBlockedUni {
			kind, issued = FrameMaxStreamsUni, c.localMaxStreamsUni
		}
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
		wanted := FrameMaxStreamsBidi
		count = c.localMaxStreamsBidi
		if sid.Type() == StreamUni {
			wanted, count = FrameMaxStreamsUni, c.localMaxStreamsUni
		}
		seq := uint64(sid >> 2)
		if seq >= count {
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
	limit := c.localStreamData[1]
	if sid.Type() == StreamUni {
		limit = c.localStreamData[2]
	} else if sid.Initiator() == c.initiator {
		limit = c.localStreamData[0]
	}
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
