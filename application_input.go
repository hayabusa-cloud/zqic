// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "time"

type packetOrigin struct {
	localSeq uint64
	addr     DatagramPath
	credit   amplificationBalance
}

type applicationInput struct {
	buf      []byte
	n        int
	pn       int64
	origin   packetOrigin
	path     *endpointPath
	at       time.Time
	urgency  ackUrgency
	idleWait bool
}

func (e *applicationInput) held() bool { return e.n != 0 || e.idleWait }

func (f *ApplicationFlight) inputErr() error {
	if f.err != nil {
		return f.err
	}
	return f.conn.serviceErr()
}

// OpenPacket authenticates one short-header packet routed to this connection.
// The owner checks its path and destination CID and supplies writable scratch.
// On a registered flight this call uses the original path. Use
// Endpoint.OpenPacket to supply the actual receiving address.
// The input and scratch may be reused on return.
// Do not call OpenPacket from this connection's packet callbacks.
func (f *ApplicationFlight) OpenPacket(dst, wire []byte, pnOffset int, now time.Time) error {
	if err := f.inputErr(); err != nil {
		return err
	}
	origin := packetOrigin{credit: receivedAllowance(uint64(len(wire)))}
	ref := f.conn.route
	if ep := ref.ep; ep != nil {
		origin.addr = ep.slots[ref.slot].path
		if pnOffset != 1+ep.cidLength {
			return ErrPacketHeader
		}
	}
	if ids := &f.conn.LocalCIDs; ref.ep != nil || ids.nextSeqNum > 1 {
		if pnOffset < 1 || pnOffset > len(wire) {
			return ErrPacketHeader
		}
		cid, err := NewConnID(wire[1:pnOffset])
		if err != nil {
			return ErrPacketHeader
		}
		entry := ids.byCID(cid)
		if entry == nil {
			if f.matchReset(wire, origin.addr.Peer, now) {
				return ErrStatelessReset
			}
			return ErrPacketHeader
		}
		origin.localSeq = entry.seqNum
	}
	if !f.canOpenPacket(now) {
		return f.err
	}
	opened, err := f.openPacket(dst, wire, pnOffset, origin, now)
	if !opened && len(dst) >= len(wire)-16 && f.matchReset(wire, origin.addr.Peer, now) {
		return ErrStatelessReset
	}
	return err
}

func (f *ApplicationFlight) canOpenPacket(now time.Time) bool {
	if f.closing != nil {
		f.Service(now)
	}
	return f.State() != ConnDraining && f.State() != ConnClosed
}

// Report whether this packet was processed. A local failure can stop the
// flight before authentication and still leave the datagram unclaimed.
func (f *ApplicationFlight) openPacket(dst, wire []byte, pnOffset int, origin packetOrigin, now time.Time) (bool, error) {
	if f.err != nil || f.expireIdle(now) {
		return false, f.err
	}
	if f.inputHeld() {
		return false, nil
	}
	payload, pn, err := f.keys.OpenTo(dst, wire, pnOffset, now, f.pto())
	if err != nil {
		if f.closing != nil && (err == ErrReservedBits || err == ErrKeyUpdate) {
			return false, nil
		}
		switch err {
		case ErrPacketProtection, ErrPacketHeader, ErrPacketTruncated:
			return false, err
		case ErrReservedBits:
			return true, f.protocolError(ProtocolViolation, 0, now)
		case ErrKeyUpdate:
			return true, f.protocolError(KeyUpdateError, 0, now)
		case ErrKeyLimit:
			f.stop(err)
			return false, err
		}
		return true, err
	}
	return true, f.receive(pn, payload, origin, now)
}

// Receive processes an already authenticated, eligible Application payload
// addressed to the local handshake CID on the original path. Use
// Endpoint.OpenPacket for addressed input on a routed connection.
// It retains the suffix beginning at the first ACK or stream operation that
// needs the pending UDP result. Later packets are dropped until settlement.
// Do not call Receive from this connection's packet callbacks.
func (f *ApplicationFlight) Receive(pn int64, payload []byte, now time.Time) error {
	if err := f.inputErr(); err != nil {
		return err
	}
	if f.expireIdle(now) {
		return f.err
	}
	if _, live := f.conn.LocalCIDs.Find(0); !live {
		return nil
	}
	origin := packetOrigin{credit: receivedAllowance(uint64(len(payload)))}
	if r := f.conn.route; r.ep != nil {
		origin.addr = r.ep.slots[r.slot].path
	}
	return f.receive(pn, payload, origin, now)
}

func (f *ApplicationFlight) receive(pn int64, payload []byte, origin packetOrigin, now time.Time) error {
	c := f.conn
	c.route.resume()
	if pn < 0 || pn > MaxVarint || len(payload) > len(f.early.buf) {
		return ErrPacketHeader
	}
	if f.closing != nil {
		f.Service(now)
	}
	if f.closing != nil && f.paths != nil && f.paths.active.addr.Peer != origin.addr.Peer {
		return nil // closing retains its sending path
	}
	if c.State == ConnDraining || c.State == ConnClosed || f.inputHeld() || !c.PNState.RecordRecv(pn) {
		return nil
	}
	if cl := f.closing; cl != nil {
		if f.paths != nil {
			f.paths.active.amp.add(origin.credit)
		}
		if fr, ok := closingFrame(payload, true); ok {
			f.receivePeerClose(&fr, now)
		} else {
			cl.heard(now)
		}
		return nil
	}
	// Endpoint.Adopt can run while this packet awaits a send result.
	if p := f.handoffPath; p != nil && pn == c.PNState.LargestRecv {
		p.localSeq = origin.localSeq
	}
	if f.tx.idle.needsResult(now) {
		e := &f.early
		e.pn, e.origin, e.at, e.idleWait = pn, origin, now, true
		e.n = copy(e.buf, payload)
		return nil
	}
	return f.processInput(pn, payload, origin, now)
}

func (f *ApplicationFlight) processInput(pn int64, payload []byte, origin packetOrigin, now time.Time) error {
	if len(payload) == 0 {
		return f.protocolError(ProtocolViolation, 0, now)
	}
	var path *endpointPath
	if f.conn.initiator == StreamInitServer && !f.conn.closing() {
		path = f.observePath(origin, pn, payload, now)
	}
	return f.frames(payload, pn, origin, path, now, ackNotElicited)
}

func (f *ApplicationFlight) protocolError(code TransportError, trigger FrameType, now time.Time) error {
	if f.conn.Scheduler.enqueueClose(schedClose{errorCode: uint64(code), trigger: uint64(trigger)}) {
		f.retireLocalClose(now, nil)
	}
	if f.err != nil {
		return f.err
	}
	return TransportCloseError{Code: code}
}

// acknowledge applies feedback only when every acknowledged number could have been sent.
func (f *ApplicationFlight) acknowledge(ack *AckFrame, now time.Time) bool {
	c := f.conn
	if ack.LargestAcked >= c.nextPN || f.tx.phase != 0 && AckContains(ack, f.draft.pn) {
		return false
	}
	for _, r := range ack.RangesView() {
		if f.skipped.overlaps(r.Smallest, r.Largest) {
			return false
		}
	}
	if c.onACK(ack, now, nil) {
		// Before confirmation a client can still be waiting for the server
		// to validate its address. Such an ACK cannot reset the path PTO.
		if c.confirmed || f.handshake == nil || f.handshake.peerValidated {
			*f.ptoBackoff() = 0
		}
		f.probe = false
	}
	f.keys.Acknowledge(ack.LargestAcked, now, f.pto())
	return true
}

func (f *ApplicationFlight) acceptsExtension(typ FrameType) bool {
	switch typ {
	case FrameDatagram, FrameDatagramLen:
		return true // Conn checks the complete frame against the local size limit.
	case FrameResetStreamAt:
		return f.receiveResetAt
	case FrameACKFrequency, FrameImmediateACK:
		return f.receiveAckFreq
	}
	return false
}

func (f *ApplicationFlight) frames(payload []byte, pn int64, origin packetOrigin, path *endpointPath, now time.Time, urgency ackUrgency) error {
	c := f.conn
	for len(payload) > 0 && !c.applicationClosed() {
		if payload[0] == 0 {
			payload = payload[1:]
			continue
		}
		input := payload
		raw, n, err := ParseFrame(input)
		if err != nil {
			trigger, _ := ConsumeVarint(input)
			return f.protocolError(FrameEncodingError, FrameType(trigger), now)
		}
		payload = input[n:]
		p, err := raw.ParsedFrameWithAckStorage(f.ranges)
		if err != nil {
			f.protocolError(FrameEncodingError, raw.Type, now)
			break
		}
		ack := p.ackFrame()
		if ack != nil && ack.RangeCount > len(ack.ranges) {
			f.ranges = ack.Ranges
		}
		if raw.Type > FrameHandshakeDone && !f.acceptsExtension(raw.Type) {
			f.protocolError(FrameEncodingError, raw.Type, now)
			break
		}
		retire := raw.Type == FrameRetireConnectionID
		pendingCID := retire && p.Sequence != origin.localSeq && p.Sequence > f.sentCID && p.Sequence <= f.draft.largestCID
		pendingResponse := raw.Type == FramePathResponse && f.paths != nil && f.checkPending([8]byte(p.Data))
		if f.tx.phase == datagramPublished && (pendingCID || pendingResponse || ack != nil && AckContains(ack, f.draft.pn) || f.draft.permits(c, &p)) {
			e := &f.early
			e.n = copy(e.buf, input)
			e.pn, e.origin, e.path, e.at, e.urgency = pn, origin, path, now, urgency
			return nil
		}
		urgency = max(urgency, raw.Type.ackUrgency())
		if ack != nil {
			if !f.acknowledge(ack, now) {
				c.closeWithTransportError(ProtocolViolation)
			}
		} else {
			if retire && (p.Sequence == origin.localSeq || p.Sequence > f.sentCID) ||
				raw.Type == FrameNewConnectionID && f.peer.Len() == 0 {
				f.protocolError(ProtocolViolation, raw.Type, now)
				break
			}
			if retire && c.route.ep != nil {
				c.route.retireRoute(p.Sequence)
			}
			switch {
			case raw.Type == FrameConnectionClose || raw.Type == FrameApplicationClose:
				f.receivePeerClose(&raw, now)
			case raw.Type == FramePathChallenge:
				if f.paths == nil {
					// A client or an unregistered server has one validated path.
					c.Scheduler.EnqueuePathResponse(p.Data)
					urgency = ackImmediate
				} else if f.paths.contains(path) {
					c.Scheduler.enqueuePathResponse(p.Data, path.id, nil)
					if path == f.paths.active {
						urgency = ackImmediate
					}
				}
			case f.paths != nil && raw.Type == FramePathResponse:
				f.pathResponse([8]byte(p.Data), now)
			default:
				c.processFrame(&p, now, nil, c.AckMgr)
			}
			if raw.Type == FrameNewConnectionID && !c.closing() {
				if f.paths != nil {
					for _, p := range f.paths.known {
						if p != nil && p.hasPeer && c.RemoteCIDs.entry(p.peerSeq) == nil {
							p.hasPeer = false
						}
					}
					f.selectPathCID()
				} else if e := c.RemoteCIDs.entry(c.CIDRot.CurrentSeq()); e != nil {
					e.path = originalPathID
					f.setPeerCID(e.cid)
				}
			}
			if raw.Type == FrameHandshakeDone && c.confirmed {
				f.discardHandshake()
			}
		}
		if cl := c.Scheduler.close; cl != nil && c.State == ConnClosing && f.closing == nil {
			cl.trigger = uint64(raw.Type)
			f.retireLocalClose(now, nil)
		}
	}
	if c.State == ConnClosing {
		// A peer close in the unprocessed suffix can still retire our reply.
		if fr, ok := closingFrame(payload, true); ok {
			f.receivePeerClose(&fr, now)
		}
	}
	if f.err != nil {
		return f.err // a synchronous callback can abort the route
	}
	if cause, ok := c.closeCause.(TransportCloseError); ok && !cause.Remote {
		return cause
	}
	if !c.applicationClosed() {
		c.AckMgr.finishPacket(pn, urgency, now)
		f.tx.idle.received(now)
	}
	return nil
}

func (f *ApplicationFlight) resumeInput() error {
	if f.handshake != nil {
		return f.handshake.resumeInput()
	}
	return f.resumeApplicationInput()
}

func (f *ApplicationFlight) resumeApplicationInput() error {
	if e := &f.early; e.held() {
		n := e.n
		e.n = 0
		if e.idleWait {
			e.idleWait = false
			e.path = nil
			if f.expireIdle(e.at) {
				return f.err
			}
			return f.processInput(e.pn, e.buf[:n], e.origin, e.at)
		}
		path := e.path
		e.path = nil
		return f.frames(e.buf[:n], e.pn, e.origin, path, e.at, e.urgency)
	}
	return f.err
}
