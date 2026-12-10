// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"crypto/rand"
	"net/netip"
	"time"
)

const originalPathID = 1 // additional paths use the introducing packet number plus two

// The selected destination, the last verified address and the preceding
// path can all differ. A sealed send retains its own record across eviction.
type endpointPaths struct {
	known          [3]*endpointPath
	active, stable *endpointPath
}

type endpointPath struct {
	addr       DatagramPath
	id         uint64
	peerSeq    uint64
	hasPeer    bool
	localSeq   uint64
	lastPN     int64
	amp        AmplificationLimiter
	mtu        bool
	reuseUntil time.Time
	check      *pathCheck
}

type pathCheck struct {
	interval      time.Duration
	next, expires time.Time
	sent          [3]sentChallenge
	n             int
}

type sentChallenge struct {
	token [8]byte
	full  bool
}

func (f *ApplicationFlight) adoptPath(addr DatagramPath) {
	// A receive callback can adopt the flight while later frames still refer to p.
	p := f.handoffPath
	f.handoffPath = nil
	p.addr, p.peerSeq, p.lastPN = addr, f.conn.CIDRot.CurrentSeq(), f.conn.PNState.LargestRecv
	p.amp.Validate()
	f.paths = &endpointPaths{active: p, stable: p, known: [3]*endpointPath{p}}
	if f.early.idleWait {
		f.early.origin.addr = addr
	}
	s := &f.conn.Scheduler
	for i := range s.nPathResponses {
		s.pathResponses[i].path = p.id
	}
	if f.tx.phase != 0 {
		f.draft.path = p
		if f.draft.hasResponse {
			f.draft.response.path = p.id
		}
	}
}

// A leading ordinary frame decides the common case without parsing the
// remaining frames. A probing prefix must be delimited to inspect its suffix.
func nonProbingPacket(b []byte) bool {
	for len(b) > 0 {
		if b[0] == 0 {
			b = b[1:]
			continue
		}
		ft, n := ConsumeVarint(b)
		if n == 0 {
			return false
		}
		switch FrameType(ft) {
		case FramePadding:
			b = b[n:]
		case FramePathChallenge, FramePathResponse, FrameNewConnectionID:
			_, size, err := ParseFrame(b)
			if err != nil {
				return false
			}
			b = b[size:]
		default:
			return true
		}
	}
	return false
}

func (f *ApplicationFlight) startCheck(p *endpointPath, now time.Time) {
	interval := max(f.basePTO(), initialRTT*3+f.conn.peerMaxAckDelay)
	p.check = &pathCheck{interval: interval, next: now, expires: threePTOsAfter(now, interval)}
}

func (r *endpointPaths) contains(p *endpointPath) bool {
	for _, v := range r.known {
		if v == p && v != nil {
			return true
		}
	}
	return false
}

func (r *endpointPaths) expiry(p *endpointPath) (time.Time, bool) {
	if p.check != nil {
		return p.check.expires, true
	}
	return p.reuseUntil, p.mtu && p != r.active && p != r.stable
}

// The original CID remains usable on an apparent NAT rebinding with the
// same incoming destination CID (RFC 9000 §9.5). A changed CID uses a fresh
// peer ID. Remember every reservation until that ID is retired.
func (f *ApplicationFlight) pathCID(p *endpointPath) *connIDEntry {
	ids := &f.conn.RemoteCIDs
	if p.hasPeer {
		if e := ids.entry(p.peerSeq); e != nil {
			return e
		}
	}
	for i := range ids.count {
		e := &ids.ids[i]
		if e.active && (e.path == 0 || e.path == p.id) {
			return e
		}
	}
	return nil
}

func (p *endpointPath) useCID(e *connIDEntry) {
	if e.path == 0 {
		e.path = p.id
	}
	p.peerSeq, p.hasPeer = e.seqNum, true
}

func (f *ApplicationFlight) selectPathCID() {
	p := f.paths.active
	if e := f.pathCID(p); e != nil {
		p.useCID(e)
		f.conn.CIDRot.SetActiveSeq(e.seqNum)
		f.setPeerCID(e.cid)
	} else {
		p.hasPeer = false
	}
}

func (f *ApplicationFlight) dropPath(p *endpointPath, now time.Time) {
	r, c := f.paths, f.conn
	for i, v := range r.known {
		if v == p {
			r.known[i] = nil
		}
	}
	for i := 0; i < c.Scheduler.nPathResponses; {
		if c.Scheduler.pathResponses[i].path == p.id {
			c.Scheduler.removePathResponse(i)
		} else {
			i++
		}
	}
	for i := range c.RemoteCIDs.count {
		e := &c.RemoteCIDs.ids[i]
		if !e.active || e.path != p.id {
			continue
		}
		for _, other := range r.known {
			if other != nil && other.hasPeer && other.peerSeq == e.seqNum {
				e.path = other.id
				break
			}
		}
		if e.path == p.id {
			c.RemoteCIDs.Retire(e.seqNum)
			if !c.queueRemoteRetireConnectionID(e.seqNum) {
				f.protocolError(ConnectionIDLimitError, 0, now)
				return
			}
		}
	}
}

func (r *endpointPaths) byPeer(peer netip.AddrPort) *endpointPath {
	for _, p := range r.known {
		if p != nil && p.addr.Peer == peer {
			return p
		}
	}
	return nil
}

// A physical receipt adds allowance even when its 1-RTT input is skipped.
// A fresh authenticated packet can establish a new path after the old one expires.
func (r *endpointPaths) creditKnown(peer netip.AddrPort, credit amplificationBalance, now time.Time) bool {
	if r == nil {
		return false
	}
	p := r.byPeer(peer)
	if p == nil || p.amp.IsValidated() || p.check != nil && !now.Before(p.check.expires) {
		return false
	}
	p.amp.add(credit)
	return true
}

func (f *ApplicationFlight) receivingPath(addr DatagramPath, pn int64, move bool, now time.Time) *endpointPath {
	r := f.paths
	if p := r.byPeer(addr.Peer); p != nil {
		return p
	}
	slot := -1
	for i, p := range r.known {
		if p == nil {
			slot = i
			break
		}
		if p != r.stable && p != r.active && (move || p.check == nil) {
			slot = i
		}
	}
	if slot < 0 {
		return nil
	}
	if old := r.known[slot]; old != nil {
		f.dropPath(old, now)
		if f.conn.closing() {
			return nil
		}
	}
	p := &endpointPath{addr: addr, id: uint64(pn) + 2, lastPN: -1}
	r.known[slot] = p
	// Probing-only paths need a bounded lifetime even before the peer moves.
	f.startCheck(p, now)
	return p
}

func (f *ApplicationFlight) observePath(origin packetOrigin, pn int64, payload []byte, now time.Time) *endpointPath {
	move := pn > f.nonProbingPN && nonProbingPacket(payload)
	if move {
		f.nonProbingPN = pn
	}
	r := f.paths
	if r == nil {
		return f.handoffPath
	}
	f.servicePaths(now)
	if f.conn.closing() {
		return nil
	}
	p := f.receivingPath(origin.addr, pn, move, now)
	if p == nil {
		return nil
	}
	p.amp.add(origin.credit)
	if pn > p.lastPN {
		if !p.hasPeer {
			from := r.active
			if from == p {
				from = r.stable
			}
			if from != p && from.hasPeer && from.localSeq == origin.localSeq {
				p.peerSeq, p.hasPeer = from.peerSeq, true
				if p == r.active {
					f.selectPathCID()
				}
			}
		}
		p.localSeq, p.lastPN = origin.localSeq, pn
	}
	if move && p != r.active {
		previous := r.active
		r.active = p
		if previous.check == nil {
			f.startCheck(previous, now)
		}
		if p.mtu {
			r.stable = p
		} else if p.check == nil {
			f.startCheck(p, now)
		}
		f.selectPathCID()
	}
	return p
}

func (f *ApplicationFlight) servicePaths(now time.Time) {
	r := f.paths
	for _, p := range r.known {
		if p == nil {
			continue
		}
		if expiry, on := r.expiry(p); !on || now.Before(expiry) {
			continue
		}
		p.check = nil
		if p == r.stable {
			continue
		}
		if p == r.active {
			r.active = r.stable
		}
		f.dropPath(p, now)
		if f.conn.closing() {
			return
		}
		f.selectPathCID()
	}
}

// A response validates the sending path regardless of its arrival address.
// A short challenge proves reachability. The full-size check remains due.
func (f *ApplicationFlight) pathResponse(token [8]byte, now time.Time) {
	for _, p := range f.paths.known {
		if p == nil || p.check == nil {
			continue
		}
		check := p.check
		for _, sent := range check.sent[:check.n] {
			if sent.token != token {
				continue
			}
			if sent.full {
				p.amp.Validate()
				p.mtu, p.check = true, nil
				p.reuseUntil = threePTOsAfter(now, check.interval)
				if p == f.paths.active {
					f.paths.stable = p
				}
			} else if !p.amp.IsValidated() {
				p.amp.Validate()
				// Only full-size challenges can now add evidence. Keep
				// their tokens and the identity of any pending host send.
				n := 0
				for _, other := range check.sent[:check.n] {
					if other.full {
						check.sent[n] = other
						n++
					}
				}
				check.n = n
				if n == 0 {
					check.next = now
				}
				check.expires = threePTOsAfter(now, check.interval)
			}
			return
		}
	}
}

func (f *ApplicationFlight) checkPending(token [8]byte) bool {
	d := &f.draft
	return f.tx.phase == datagramPublished && d.check != nil && d.path.check == d.check &&
		f.paths.contains(d.path) && d.challenge == token &&
		(f.tx.size >= MaxDatagramSize || !d.path.amp.IsValidated())
}

// Answer eligible challenges in arrival order before initiating more probes.
func (f *ApplicationFlight) pathControls(capacity int, now time.Time, d *applicationDraft) int {
	r, s := f.paths, &f.conn.Scheduler
	for i := range s.nPathResponses {
		q := &s.pathResponses[i]
		for _, p := range r.known {
			if p != nil && p.id == q.path {
				if n := f.pathControl(p, capacity, now, q, d); n != 0 {
					return n
				}
				break
			}
		}
	}
	if n := f.pathControl(r.active, capacity, now, nil, d); n != 0 {
		return n
	}
	for _, p := range r.known {
		if p != nil && p != r.active {
			if n := f.pathControl(p, capacity, now, nil, d); n != 0 {
				return n
			}
		}
	}
	return 0
}

// One addressed control packet can carry both a challenge and a response.
// Short output is permitted only when amplification forbids a full datagram.
func (f *ApplicationFlight) pathControl(p *endpointPath, capacity int, now time.Time, response *queuedPathResponse, d *applicationDraft) int {
	c := f.conn
	check := p.check
	challenge := check != nil && check.n < len(check.sent) && !now.Before(check.next)
	if (!challenge && response == nil) || !c.Tracker.canTrack() {
		return 0
	}
	e := f.pathCID(p)
	if e == nil {
		return 0
	}
	h := applicationOverhead(e.cid)
	budget := min(capacity, c.Congestion.CongestionWindow()-c.Congestion.BytesInFlight())
	size := MaxDatagramSize
	if !p.amp.CanSend(MaxDatagramSize) {
		size = h + 9
		if challenge && response != nil {
			if p.amp.CanSend(uint64(size+9)) && budget >= size+9 {
				size += 9
			} else {
				challenge = false
			}
		}
	}
	if size > budget || !p.amp.CanSend(uint64(size)) {
		return 0
	}
	if d != nil {
		p.useCID(e)
		d.path, d.peer, d.eliciting, d.control = p, e.cid, true, true
		if response != nil {
			d.response, d.hasResponse = *response, true
		}
		if challenge {
			d.check, d.hasChallenge = check, true
			for {
				rand.Read(d.challenge[:])
				if !f.paths.hasToken(d.challenge) {
					break
				}
			}
		}
	}
	return size
}

func (r *endpointPaths) hasToken(token [8]byte) bool {
	for _, p := range r.known {
		if p != nil && p.check != nil {
			for _, sent := range p.check.sent[:p.check.n] {
				if token == sent.token {
					return true
				}
			}
		}
	}
	return false
}
