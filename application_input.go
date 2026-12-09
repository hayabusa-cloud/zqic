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
	buf       []byte
	n         int
	pn        int64
	origin    packetOrigin
	path      *endpointPath
	at        time.Time
	eliciting bool
	idleWait  bool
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
func (f *ApplicationFlight) OpenPacket(dst, wire []byte, pnOffset int, now time.Time) error {
	if err := f.inputErr(); err != nil {
		return err
	}
	origin := packetOrigin{credit: receivedAllowance(uint64(len(wire)))}
	if ref := f.conn.route; ref.ep != nil {
		ep := ref.ep
		origin.addr = ep.slots[ref.slot].path
		if pnOffset != 1+ep.cidLength || len(wire) < pnOffset {
			return ErrPacketHeader
		}
		cid, _ := NewConnID(wire[1:pnOffset])
		route, ok := ep.routes[cid]
		if !ok || route.slot != ref.slot {
			if f.matchReset(wire, origin.addr.Peer, now) {
				return ErrStatelessReset
			}
			return ErrPacketHeader
		}
		origin.localSeq = route.sequence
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
			return true, f.protocolError(ProtocolViolation, now)
		case ErrKeyUpdate:
			return true, f.protocolError(KeyUpdateError, now)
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
			c.receiveClose(&ParsedFrame{ErrorCode: fr.ErrorCode, Reason: fr.ReasonPhrase})
			f.beginRetirement(now, TransportError(fr.ErrorCode))
		} else {
			cl.heard(now)
		}
		return nil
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
		return f.protocolError(ProtocolViolation, now)
	}
	var path *endpointPath
	if f.conn.initiator == StreamInitServer && !f.conn.closing() {
		path = f.observePath(origin, pn, payload, now)
	}
	return f.frames(payload, pn, origin, path, now, false)
}

func (f *ApplicationFlight) protocolError(code TransportError, now time.Time) error {
	f.conn.closeWithTransportError(code)
	f.beginRetirement(now, 0)
	return TransportCloseError{Code: code}
}

func (f *ApplicationFlight) acknowledge(ack *AckFrame, now time.Time) error {
	c := f.conn
	if ack.LargestAcked >= c.nextPN || f.tx.phase != 0 && AckContains(ack, f.draft.pn) {
		return f.protocolError(ProtocolViolation, now)
	}
	for _, r := range ack.RangesView() {
		if f.skipped.overlaps(r.Smallest, r.Largest) {
			return f.protocolError(ProtocolViolation, now)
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
	return nil
}

func (f *ApplicationFlight) frames(payload []byte, pn int64, origin packetOrigin, path *endpointPath, now time.Time, eliciting bool) error {
	c := f.conn
	var localErr error
	for len(payload) > 0 && c.serviceErr() == nil {
		if payload[0] == 0 {
			payload = payload[1:]
			continue
		}
		raw, n, err := ParseFrame(payload)
		if err != nil {
			return f.protocolError(FrameEncodingError, now)
		}
		if c.State == ConnClosing && raw.Type != FrameConnectionClose && raw.Type != FrameApplicationClose {
			payload = payload[n:]
			continue
		}
		p, err := raw.ParsedFrameWithAckStorage(f.ranges)
		if err != nil {
			return f.protocolError(FrameEncodingError, now)
		}
		ack := p.ackFrame()
		if ack != nil && ack.RangeCount > len(ack.ranges) {
			f.ranges = ack.Ranges
		}
		if raw.Type > FrameHandshakeDone && raw.Type != FrameDatagram && raw.Type != FrameDatagramLen &&
			!(raw.Type == FrameResetStreamAt && f.receiveResetAt) {
			localErr = f.protocolError(FrameEncodingError, now)
			payload = payload[n:]
			continue
		}
		retire := raw.Type == FrameRetireConnectionID
		pendingCID := retire && p.Sequence != origin.localSeq && p.Sequence > f.sentCID && p.Sequence <= f.draft.largestCID
		pendingResponse := raw.Type == FramePathResponse && f.paths != nil && f.checkPending([8]byte(p.Data))
		if f.tx.phase == datagramPublished && (pendingCID || pendingResponse || ack != nil && AckContains(ack, f.draft.pn) || f.draft.permits(c, &p)) {
			e := &f.early
			e.n = copy(e.buf, payload)
			e.pn, e.origin, e.path, e.at, e.eliciting = pn, origin, path, now, eliciting
			return nil
		}
		if ack != nil {
			localErr = f.acknowledge(ack, now)
		} else {
			if retire && (p.Sequence == origin.localSeq || p.Sequence > f.sentCID) ||
				raw.Type == FrameNewConnectionID && f.peer.Len() == 0 {
				localErr = f.protocolError(ProtocolViolation, now)
				payload = payload[n:]
				continue
			}
			if retire && c.route.ep != nil {
				if cid, active := c.LocalCIDs.Find(p.Sequence); active {
					delete(c.route.ep.routes, cid)
				}
			}
			switch {
			case f.paths != nil && raw.Type == FramePathChallenge:
				if path != nil && f.paths.contains(path) {
					c.Scheduler.enqueuePathResponse(p.Data, path.id, nil)
					if path == f.paths.active {
						c.AckMgr.OnImmediateACK()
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
					e.path = 1
					f.setPeerCID(e.cid)
				}
			}
			if raw.Type == FrameHandshakeDone && c.confirmed {
				f.discardHandshake()
			}
			if raw.Type != FrameConnectionClose && raw.Type != FrameApplicationClose {
				eliciting = true
			}
		}
		if c.State == ConnClosed {
			return f.err // a synchronous application callback can abort the route
		}
		if c.closing() {
			f.beginRetirement(now, TransportError(p.ErrorCode))
			if c.State == ConnDraining {
				return localErr
			}
			if cl := c.Scheduler.close; cl != nil && !cl.application {
				localErr = TransportCloseError{Code: TransportError(cl.errorCode)}
			}
		}
		payload = payload[n:]
	}
	if !c.applicationClosed() {
		c.AckMgr.OnPacketReceived(pn, eliciting, now)
		f.tx.idle.received(now)
	}
	return localErr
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
		return f.frames(e.buf[:n], e.pn, e.origin, path, e.at, e.eliciting)
	}
	return f.err
}
