// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"
	"time"

	"code.hybscloud.com/iox"
)

// Reliable source remains in packetRecovery during a reservation. These are
// the other effects of the selected frames, which become public on a full send.
type applicationDraft struct {
	peer                            ConnID
	path                            *endpointPath
	check                           *pathCheck
	control                         bool
	pn                              int64
	grants                          [maxStreamGrants + 4]creditGrant // plus four connection limits
	nGrants                         int
	afterACK                        ackEpoch
	largestCID                      uint64
	autoACK, manualACK              bool
	datagrams                       uint8 // stable queue positions until settlement
	challenge                       [8]byte
	response                        queuedPathResponse
	hasChallenge, hasResponse, ping bool
	close                           *schedClose
	eliciting, probe                bool
	probeEpoch                      uint64
}

// ApplicationFlight seals a four-byte packet number and a 16-byte authentication tag.
func applicationOverhead(peer ConnID) int { return 1 + peer.Len() + 4 + 16 }

// A larger host draft can help ordinary output only if the path can
// carry at least one payload byte and record the resulting packet.
// ACKs, probes and validation packets have separate wake conditions.
func (f *ApplicationFlight) ordinaryPending() bool {
	c := f.conn
	if !c.Tracker.hasRoom() || !c.Scheduler.pendingData(c.Scheduler.recovery.canRecord()) {
		return false
	}
	minimum := applicationOverhead(f.peer) + 1
	if r := f.paths; r != nil && (!r.active.hasPeer || !r.active.amp.CanSend(uint64(minimum))) {
		return false
	}
	return c.Congestion.remainingWindow() >= minimum
}

// Prepare seals one short-header packet directly into dst. Refusal returns
// iox.ErrWouldBlock with no host attempt. A successful prefix stays immutable
// until abandoned or released by the host. Once a routed server observes
// another client port, use Endpoint.Prepare for its addressed output.
func (f *ApplicationFlight) Prepare(dst []byte, now time.Time) (PreparedDatagram, int, error) {
	f.Service(now)
	if ref := f.conn.route; f.paths != nil && ref.ep != nil && (f.State() == ConnEstablished || f.State() == ConnClosing) {
		original := ref.ep.slots[ref.slot].path.Peer
		for _, p := range f.paths.known {
			if p != nil && p.addr.Peer != original {
				return PreparedDatagram{}, 0, ErrDatagramPath
			}
		}
	}
	return f.prepare(dst, now)
}

func (f *ApplicationFlight) prepare(dst []byte, now time.Time) (PreparedDatagram, int, error) {
	c := f.conn
	if f.err != nil {
		return PreparedDatagram{}, 0, f.err
	}
	if c.State == ConnDraining || c.State == ConnClosed {
		return PreparedDatagram{}, 0, ErrInvalidTransition
	}
	if f.outputHeld() {
		return PreparedDatagram{}, 0, iox.ErrWouldBlock
	}
	pacing := c.Congestion.deferSend(now)
	// Remember the pacing decision even if dst cannot hold the header.
	// The deadline query checks what could leave with a full draft.
	f.tx.paceWait = pacing && !f.probe
	d := &f.draft
	*d = applicationDraft{peer: f.peer, pn: c.nextPN, probeEpoch: f.probeEpoch}
	if f.tx.id == math.MaxUint64 || d.pn > MaxVarint {
		return PreparedDatagram{}, 0, f.failSend()
	}
	limit := min(len(dst), MaxDatagramSize)
	if r := f.paths; r != nil {
		controlBudget := 0
		if !c.closing() && !pacing {
			controlBudget = f.pathControls(limit, now, d)
		}
		if controlBudget != 0 {
			limit = controlBudget
		} else {
			p := r.active
			e := c.RemoteCIDs.entry(p.peerSeq)
			if !p.hasPeer || e == nil {
				return PreparedDatagram{}, 0, iox.ErrWouldBlock
			}
			d.path, d.peer = p, e.cid
			limit = int(min(uint64(limit), p.amp.available()))
		}
	}
	h := applicationOverhead(d.peer)
	room := limit - h
	if room <= 0 {
		return PreparedDatagram{}, 0, iox.ErrWouldBlock
	}
	offset := 1 + d.peer.Len()
	dst[0] = 0x43
	copy(dst[1:], d.peer.b[:d.peer.len])
	c.builder = PacketBuilder{buf: dst[offset+4 : offset+4+room : offset+4+room], maxSize: room, draft: d}
	if d.control {
		if d.hasResponse {
			c.builder.WritePathResponse(d.response.token)
		}
		if d.hasChallenge {
			c.builder.WritePathChallenge(d.challenge)
		}
		// An ACK makes the response non-probing and binds it to the active path.
		if d.hasResponse && d.path == f.paths.active && c.AckMgr.pending != 0 {
			c.writeAutoACK(c.AckMgr, 0, false, now)
		}
	} else if c.State == ConnClosing {
		if f.closing != nil && f.closing.due&(1<<PNSpaceApplication) != 0 {
			c.Scheduler.buildConnectionClose(&c.builder)
		}
	} else {
		budget := min(room, c.Congestion.remainingWindow()-h)
		canTrack := c.Tracker.canTrack()
		d.probe = f.probe
		if d.probe {
			budget = room
		} else if pacing {
			// Give a due ACK the whole available draft while data waits.
			budget = 0
		}
		d.eliciting = c.buildValidatedPayload(0, now, budget, canTrack)
		if d.probe && !d.eliciting {
			if !c.Scheduler.recovery.writeStreamProbe(&c.builder, c) {
				c.builder.WritePing()
			}
			d.eliciting = true
		}
		// A pending ACK can use space left by ordinary output before its timer fires.
		if d.eliciting && !d.autoACK && !d.manualACK && c.AckMgr.pending > 0 && c.builder.Remaining() > 0 {
			c.writeAutoACK(c.AckMgr, 0, false, now)
		}
	}
	payload := c.builder.Written()
	if limit == MaxDatagramSize && (d.hasResponse || d.hasChallenge) {
		clear(c.builder.buf[payload:room])
		payload = room
	}
	c.builder = PacketBuilder{} // release the borrowed host draft before returning
	if payload == 0 {
		return PreparedDatagram{}, 0, iox.ErrWouldBlock
	}
	wire, err := f.keys.Seal(dst[:offset+4+payload], offset, uint64(d.pn))
	if err != nil {
		f.stop(err)
		return PreparedDatagram{}, 0, err
	}
	c.nextPacketNumber(nil)
	if d.autoACK {
		c.AckMgr.afterSeal = &d.afterACK
	}
	f.tx.closing, f.tx.levels = f.closing, 1<<PNSpaceApplication
	return f.tx.prepare(len(wire), d.eliciting, now), len(wire), nil
}

func (f *ApplicationFlight) sendEligible() bool {
	c, d := f.conn, &f.draft
	if f.err != nil || !f.keys.InWritePhase(d.pn) || c.Scheduler.recovery.withdrawn {
		return false
	}
	// Stream grants stay provisional outside recovery until a full send.
	for _, g := range d.grants[:d.nGrants] {
		switch g.kind {
		case FrameMaxStreamData:
			if !c.Streams.Get(StreamID(g.streamID)).canGrantCredit() {
				return false
			}
		case FrameMaxStreamsBidi, FrameMaxStreamsUni:
			if g.limit > c.Scheduler.maxStreams[g.kind-FrameMaxStreamsBidi].limit {
				return false
			}
		}
	}
	if p := d.path; p != nil {
		e := c.RemoteCIDs.entry(p.peerSeq)
		if !f.paths.contains(p) || !p.hasPeer || e == nil || e.cid != d.peer ||
			!p.amp.CanSend(uint64(f.tx.size)) || (!d.control || d.autoACK) && f.paths.active != p ||
			d.check != nil && p.check != d.check ||
			d.control && f.tx.size < MaxDatagramSize && p.amp.CanSend(MaxDatagramSize) {
			return false
		}
	} else if f.peer != d.peer {
		return false
	}
	if c.closing() {
		return c.State == ConnClosing && f.closing != nil && f.closing.due&(1<<PNSpaceApplication) != 0 && d.close != nil && c.Scheduler.close == d.close
	}
	if !d.eliciting || d.probe && f.probe && d.probeEpoch == f.probeEpoch {
		return true
	}
	// An ordinary draft had room when sealed. A probe whose timeout has
	// since retired must qualify for an ordinary receipt before publication.
	return (!d.probe || c.Tracker.hasRoom()) && !c.Congestion.deferSend(f.tx.at) &&
		f.tx.size <= c.Congestion.remainingWindow()
}

func (f *ApplicationFlight) sendInterval(size int) time.Duration {
	if !f.draft.eliciting || f.conn.closing() {
		return 0
	}
	return f.conn.Congestion.sendInterval(&f.conn.Loss, size)
}

func (f *ApplicationFlight) abandonSend() {
	d := &f.draft
	f.conn.AckMgr.afterSeal = nil
	if !f.conn.closing() {
		f.skipped.add(d.pn)
		// Keep any loss established while the host held a probe copy.
		f.conn.Scheduler.recovery.abandon()
	}
	if d.peer != f.peer {
		f.trimDatagrams()
	}
	*d = applicationDraft{}
}

func (f *ApplicationFlight) commitSend(at time.Time, written int) {
	d, c := &f.draft, f.conn
	if p := d.path; p != nil {
		p.amp.RecordSent(uint64(written))
	}
	if f.handshake != nil {
		f.handshake.amp.RecordSent(uint64(written))
	}
	if c.closing() {
		*d = applicationDraft{}
		return
	}
	if p, check := d.path, d.check; check != nil && p.check == check && f.paths.contains(p) &&
		(written >= MaxDatagramSize || !p.amp.IsValidated()) {
		check.sent[check.n] = sentChallenge{d.challenge, written >= MaxDatagramSize}
		check.n++
		check.next = at.Add(check.interval)
		if check.n > 1 {
			check.next = check.next.Add(check.interval)
		}
	}
	f.sentCID = max(f.sentCID, d.largestCID)
	s := &c.Scheduler
	carrier := packetCarrier{number: d.pn + 1}
	var limits sentLimits
	for _, g := range d.grants[:d.nGrants] {
		c.issueGrant(g, carrier, &limits)
		s.settleGrant(g)
	}
	s.recovery.withdrawn = false
	s.recovery.settleReports(selectedReport, streamReport(carrier.number))
	s.recovery.settleBlockedWriters(&limits)
	for i := range s.recovery.fragments {
		if !s.recovery.fragments[i].prepared {
			continue
		}
		r := s.recovery.commit(i, carrier)
		if r.kind == FrameStream && r.fin {
			if st := c.Streams.Get(StreamID(r.streamID)); st != nil && st.SendState < StreamSendDataSent {
				st.SendState = StreamSendDataSent
			}
		} else if r.kind == FrameResetStreamAt {
			if st := c.Streams.Get(StreamID(r.streamID)); st != nil {
				st.SendState = StreamSendDataSent
			}
		}
	}
	if d.manualACK || d.autoACK {
		s.ack.pending = false
	}
	if d.autoACK {
		c.AckMgr.ackEpoch = d.afterACK
		c.AckMgr.afterSeal = nil
	}
	if d.datagrams != 0 {
		keep := 0
		for i := range s.nDatagram {
			if d.datagrams&(1<<i) != 0 {
				continue
			}
			s.datagrams[i], s.datagrams[keep] = s.datagrams[keep], s.datagrams[i]
			keep++
		}
		s.keepDatagrams(keep)
	}
	if d.peer != f.peer {
		f.trimDatagrams()
	}
	if d.hasResponse {
		for i, p := range s.pathResponses[:s.nPathResponses] {
			if p != d.response {
				continue
			}
			if p.owner != nil {
				p.owner.ResponseSent()
			}
			s.removePathResponse(i)
			break
		}
	}
	if d.hasChallenge && d.check == nil && s.pathChallenge == d.challenge {
		s.pathChPending = false
	}
	if d.ping {
		s.ping = false
	}
	if d.eliciting {
		c.Congestion.paceSent(at, f.tx.interval)
		sp := SentPacket{PacketNumber: d.pn, TimeSent: at, Size: written, AckEliciting: true, Space: PNSpaceApplication}
		if c.Tracker.canTrack() {
			c.Tracker.trackSent(sp, c.Congestion, &limits)
		} else {
			// At a full history only a probe or path control can elicit
			// an ACK. Neither can carry a receive grant.
			c.Tracker.trackProbe(sp, c.Congestion)
		}
		f.lastSent = at
	} else {
		c.Tracker.recordACKOnly(d.pn, at)
	}
	if d.probe && d.probeEpoch == f.probeEpoch {
		f.probe = false
	}
	*d = applicationDraft{}
}

func (f *ApplicationFlight) failSend() error {
	if f.err == nil {
		f.stop(TransportCloseError{Code: InternalError})
	}
	return f.err
}

func (f *ApplicationFlight) stop(err error) {
	c := f.conn
	notify := !c.closing()
	f.err = err
	c.State, f.closing = ConnClosed, nil
	f.discardHandshake()
	if h := f.handshake; h != nil {
		h.err, h.closing = err, nil
	}
	c.Scheduler.discardOutput()
	f.retireRecovery()
	c.route.wake()
	if notify {
		code := InternalError
		if e, ok := err.(TransportCloseError); ok {
			code = e.Code
		} else if err == ErrKeyLimit {
			code = AEADLimitReached
		} else if err == ErrIdleTimeout {
			code = NoError
		}
		c.notifyClose(err, uint64(code), nil)
	}
}

func (f *ApplicationFlight) beginRetirement(now time.Time, cause error, code uint64, reason []byte) {
	c := f.conn
	if f.closing == nil {
		cl := newFlightClose(now, f.pto())
		f.closing = cl
		cl.cause = cause
		if c.State == ConnClosing {
			cl.levels, cl.due = 1<<PNSpaceApplication, 1<<PNSpaceApplication
			cl.trigger = c.Scheduler.close.trigger
		}
		if h := f.handshake; h != nil {
			h.startClosing(cl)
		}
		f.retireRecovery()
	}
	if c.State == ConnDraining {
		f.closing.drain(cause)
		f.discardHandshake()
	}
	c.route.wake()
	c.notifyClose(cause, code, reason)
}

func (f *ApplicationFlight) retireRecovery() {
	c := f.conn
	c.wakeAppends()
	// Readers and writers can outlive the connection. Drop the stream
	// table without visiting idle streams. A published send owns its bytes.
	unlinkEndings(c.terminalStreams)
	c.terminalStreams = nil
	*c.Streams = StreamMap{conn: c}
	c.AckMgr.afterSeal = nil
	c.Tracker = SentPacketTracker{}
	c.Congestion.bytesInFlight, c.Congestion.limitedFlight = 0, 0
	c.lossArmed, f.probe, f.early.n = false, false, 0
	f.early.idleWait = false
	f.early.path = nil
}
