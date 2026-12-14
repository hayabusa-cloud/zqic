// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"bytes"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"time"

	"code.hybscloud.com/iox"
)

func (o *tlsOpening) advance(now time.Time) {
	if o.ref.ep.stopErr != nil {
		return
	}
	if o.h == nil {
		if o.cfg.Role == ServerRole {
			return
		}
		client, server, err := InitialPacketKeys(o.original.Bytes())
		if err == nil {
			err = o.start(client, server, now)
		}
		if err != nil && err != iox.ErrWouldBlock {
			if o.h == nil {
				o.retire(err)
				return
			}
			o.handle(err)
		}
	}
	if o.expire(now) {
		return
	}
	h := o.h
	if h.application == nil {
		h.Service(now)
	}
	if h.err != nil && h.application == nil {
		o.retire(h.err)
		return
	}
	o.handle(o.drive(now))
}

// urex can deliver a packet before the due timer on the same owner turn.
func (o *tlsOpening) expire(now time.Time) bool {
	if o.until.IsZero() || now.Before(o.until) || o.h.State() != ConnHandshake {
		return false
	}
	o.retire(ErrIdleTimeout)
	return true
}

func (o *tlsOpening) retire(err error) {
	if o.ref.Abort(err) == nil {
		o.notify(err)
	}
}

func (o *tlsOpening) deadline(writable bool) (time.Time, bool) {
	if o == nil || o.h == nil {
		return time.Time{}, false
	}
	h := o.h
	if h.closing != nil {
		return h.closing.until, true
	}
	at := o.until
	if t, ok := h.nextDeadline(writable); ok && (at.IsZero() || t.Before(at)) {
		at = t
	}
	return at, !at.IsZero()
}

func (o *tlsOpening) notify(err error) {
	if !o.reported && o.ref.ep != nil {
		o.reported = true
		if report := o.ref.ep.openError; report != nil {
			report(o.ref, err)
		}
	}
}

func (o *tlsOpening) handle(err error) {
	if err == nil || err == iox.ErrWouldBlock || err == errOpeningWithdrawn {
		return
	}
	h := o.h
	if h != nil && h.application == nil && h.err != nil {
		o.retire(h.err)
		return
	}
	if h != nil && h.err == nil && h.closing == nil && h.State() < ConnDraining {
		code := InternalError
		var transport TransportCloseError
		var alert tls.AlertError
		switch {
		case errors.As(err, &transport):
			code = transport.Code
		case errors.As(err, &alert):
			code = TLSAlertCode(uint8(alert))
		case err == ErrTransportParam:
			code = TransportParameterError
		}
		// Verification can take several PTOs after packet receipt. The local
		// closing period starts when the owner decides to send the alert.
		_ = h.CloseTransport(code, time.Now())
	}
	o.closeTLS()
	o.notify(err)
}

func matchesOpeningPath(bound, incoming DatagramPath) bool {
	return bound.Local == incoming.Local && bound.Peer == incoming.Peer && (bound.Interface == 0 || bound.Interface == incoming.Interface)
}

// acceptQueue keeps waiting servers in registration order. Link zero anchors
// both ends. The first accept fits inline, regardless of its endpoint slot.
type acceptQueue struct {
	links     []acceptLink
	inline    [2]acceptLink // anchor and first reservation
	free      int           // withdrawn links, chained through next
	candidate int           // first link after the prefix already scanned, or zero at the end
	prefixMax uint64        // upper bound on the receive limits in that prefix
	match     int           // earlier match within the prefix
	before    uint64        // upper bound on limits before that match
}

type acceptLink struct {
	prev, next int
	slot       int
	limit      uint64 // the opening's fixed receive limit while armed
}

func (q *acceptQueue) push(o *tlsOpening) {
	if q.links == nil {
		q.links = q.inline[:1]
	}
	i := q.free
	if i != 0 {
		q.free = q.links[i].next
	} else {
		i = len(q.links)
		q.links = append(q.links, acceptLink{})
	}
	o.waitLink = i
	last := q.links[0].prev
	q.links[i] = acceptLink{prev: last, slot: o.ref.slot, limit: o.localParams.MaxUDPPayloadSize}
	q.links[last].next = i
	q.links[0].prev = i
	if q.candidate == 0 {
		q.candidate = i
	}
}

func (q *acceptQueue) remove(o *tlsOpening) {
	i := o.waitLink
	link := q.links[i]
	q.links[link.prev].next = link.next
	q.links[link.next].prev = link.prev
	q.links[i] = acceptLink{next: q.free}
	q.free = i
	o.waitLink = 0
	if q.candidate == i {
		q.candidate = link.next
	}
	if q.match == i {
		q.match = 0
	}
}

func (q *acceptQueue) firstLink() int {
	if len(q.links) == 0 {
		return 0
	}
	return q.links[0].next
}

func (q *acceptQueue) slots(yield func(int) bool) {
	for i := q.firstLink(); i != 0; i = q.links[i].next {
		if !yield(q.links[i].slot) {
			return
		}
	}
}

// scan returns the first fit in [i, end) and the largest limit passed,
// including the incoming bound.
func (q *acceptQueue) scan(i, end int, size, bound uint64) (int, uint64) {
	for i != end && size > q.links[i].limit {
		bound = max(bound, q.links[i].limit)
		i = q.links[i].next
	}
	return i, bound
}

// Larger datagrams can skip the scanned prefix. Within it, a saved match
// stays first while every predecessor is too small. Withdrawing a predecessor
// preserves both bounds, and new accepts always join at the tail.
func (q *acceptQueue) firstFit(size int) int {
	n := uint64(size)
	if n <= q.prefixMax {
		i, bound := q.firstLink(), uint64(0)
		if q.match != 0 && q.before < n {
			match := q.links[q.match]
			if n <= match.limit {
				return match.slot
			}
			// Every predecessor and the match itself are too small.
			i, bound = match.next, match.limit
		}
		i, bound = q.scan(i, q.candidate, n, bound)
		if i != q.candidate {
			q.match, q.before = i, bound
			return q.links[i].slot
		}
		q.prefixMax = bound
	}
	q.candidate, q.prefixMax = q.scan(q.candidate, 0, n, q.prefixMax)
	if q.candidate == 0 {
		return -1
	}
	return q.links[q.candidate].slot
}

// openingDatagram handles long headers on active openings and assigns the
// first authenticated client Initial to an armed accept. Established short
// headers continue through the endpoint's ordinary CID and path checks.
func (e *Endpoint) openingDatagram(dst, wire []byte, path DatagramPath, now time.Time) bool {
	if len(wire) < 7 || !IsLongHeader(wire[0]) {
		return false
	}
	var header PacketHeader
	if _, err := header.readConnectionIDs(wire, 20); err != nil {
		return false
	}
	path, ok := path.canonical()
	if !ok {
		return true
	}
	if r, ok := e.routes.lookup(header.DCID); ok {
		s := &e.slots[r.slot]
		o := s.opening
		if o == nil || s.flight != nil && o.h.SpaceDiscarded(PNSpaceHandshake) {
			return false
		}
		if s.path.Local.IsValid() {
			if matchesOpeningPath(s.path, path) && len(wire) <= int(o.localParams.MaxUDPPayloadSize) {
				o.input(dst, wire, path, now)
				o.ref.wake()
			}
			return true
		}
	}
	if binary.BigEndian.Uint32(wire[1:5]) != Version1 || len(header.DCID) < 8 {
		return false
	}
	dest, _ := NewConnID(header.DCID)
	// Before receiving the server's reply, a client can also send 0-RTT
	// packets to the original destination. Scope that ID to the bound path.
	key := initialRoute{path, dest}
	if o := e.initials[key]; o != nil {
		if !o.h.SpaceDiscarded(PNSpaceInitial) && len(wire) <= int(o.localParams.MaxUDPPayloadSize) {
			o.input(dst, wire, path, now)
			o.ref.wake()
		}
		return true
	}
	if len(wire) < MaxDatagramSize {
		return false
	}
	slot := e.waiting.firstFit(len(wire))
	if slot < 0 {
		return false
	}
	d := coalescedDatagram{remaining: wire, shortCIDLen: e.cidLength}
	var client, server *PacketKeys
	for h, part := range d.clientInitials {
		if client == nil {
			var err error
			client, server, err = InitialPacketKeys(h.DCID)
			if err != nil {
				return true
			}
		}
		payload, pn, err := client.OpenTo(dst, part, h.PacketNumOff, -1)
		if err != nil {
			continue
		}
		accept := e.slots[slot].opening
		e.waiting.remove(accept)
		accept.original = dest
		accept.peer, _ = NewConnID(h.SCID)
		e.slots[slot].path = path
		e.activate(slot)
		if e.initials == nil {
			e.initials = make(map[initialRoute]*tlsOpening)
		}
		e.initials[key] = accept
		err = accept.start(client, server, now)
		if err == nil || err == iox.ErrWouldBlock {
			accept.creditDatagram(wire)
			accept.largest[0] = pn
			err = accept.h.Receive(PNSpaceInitial, pn, payload, now)
			if err == nil {
				err = accept.drive(now)
			}
		}
		accept.handle(err)
		if accept.q != nil && len(d.remaining) != 0 {
			accept.inputPackets(dst, d, path, now, len(wire))
		}
		accept.ref.wake()
		return true
	}
	return true
}

func (o *tlsOpening) creditDatagram(wire []byte) {
	if !o.h.amp.IsValidated() {
		_, _, received := coalescedPayload(wire, o.local.Len())
		o.h.RecordReceived(uint64(received))
	}
}

func (o *tlsOpening) input(dst, wire []byte, path DatagramPath, now time.Time) {
	if o.h == nil || o.expire(now) {
		return
	}
	o.creditDatagram(wire)
	if o.cfg.Role == ClientRole {
		version := binary.BigEndian.Uint32(wire[1:5])
		switch {
		case version == 0:
			o.handle(o.h.ReceiveVersionNegotiation(wire))
			return
		case version == Version1 && wire[0]&0xf0 == 0xf0:
			if o.retry == nil {
				return
			}
			cid, key, err := o.h.ReceiveRetry(wire, o.retry)
			if key != nil {
				o.peer, o.retrySource, o.read[0] = cid, cid.Bytes(), key
				o.retry = nil
			}
			o.handle(err)
			return
		}
	}
	d := coalescedDatagram{remaining: wire, shortCIDLen: o.local.Len()}
	o.inputPackets(dst, d, path, now, len(wire))
}

func (o *tlsOpening) inputPackets(dst []byte, d coalescedDatagram, path DatagramPath, now time.Time, udpSize int) {
	for h, part := range d.packets {
		if h.Form == HeaderShort {
			if o.h.application != nil {
				ref, err := o.ref.ep.OpenPacket(dst, part, path, now)
				if ref == o.ref {
					o.handle(err)
				}
			}
			return
		}
		if h.Version != Version1 {
			continue
		}
		initial := h.Type == PacketInitial
		if !initial && h.Type != PacketHandshake {
			continue
		}
		if !bytes.Equal(h.DCID, o.local.Bytes()) && !(initial && o.cfg.Role == ServerRole && bytes.Equal(h.DCID, o.original.Bytes())) {
			continue
		}
		if initial && o.cfg.Role == ServerRole && udpSize < MaxDatagramSize {
			continue
		}
		space := PNSpaceHandshake
		if initial {
			space = PNSpaceInitial
		}
		if o.read[space] == nil || o.h.SpaceDiscarded(space) {
			continue
		}
		if o.cfg.Role == ServerRole || o.largest[0] >= 0 {
			if !bytes.Equal(h.SCID, o.peer.Bytes()) {
				continue
			}
		}
		plain, pn, err := o.read[space].OpenTo(dst, part, h.PacketNumOff, o.largest[space])
		switch err {
		case nil:
		case ErrReservedBits:
			o.handle(TransportCloseError{Code: ProtocolViolation})
			return
		case ErrKeyLimit:
			o.handle(TransportCloseError{Code: AEADLimitReached})
			return
		default:
			continue
		}
		if initial && o.cfg.Role == ClientRole && o.largest[0] < 0 {
			o.peer, _ = NewConnID(h.SCID)
			o.h.SetPeerCID(o.peer)
			o.retry = nil
		}
		o.largest[space] = max(o.largest[space], pn)
		err = o.h.Receive(space, pn, plain, now)
		if err == nil {
			err = o.drive(now)
		}
		o.handle(err)
		if o.ref.ep.slots[o.ref.slot].opening != o || o.ref.ep.stopErr != nil {
			return
		}
	}
}
