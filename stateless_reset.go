// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"crypto/subtle"
	"net/netip"
	"slices"
	"time"
)

// A v1 reset includes five header bytes and the 16-byte token (RFC 9000 §10.3).
const minStatelessResetSize = 21

// Each connection retains its three most recently used peer addresses, the
// same bound as endpointPaths. Sequence plus one leaves zero for an empty cell.
// Retired IDs cease to match immediately, including across CID set compaction.
type resetHistory struct {
	paths [3]resetPath
}

// Keep candidates in registration order. A retiring route already owns
// its entry, so it can leave without searching or shifting its peers.
type resetPaths struct {
	first, last *resetPath
}

type resetPath struct {
	prev, next *resetPath
	flight     *ApplicationFlight
	peer       netip.AddrPort
	used       [8]uint64
	pending    uint64
	heard      bool
	rank       uint8 // zero for unused, len(paths) for most recently used
	arrival    time.Time
}

func (p *resetPath) link(e *Endpoint) {
	if e.resetPeers == nil {
		e.resetPeers = make(map[netip.AddrPort]resetPaths)
	}
	paths := e.resetPeers[p.peer]
	p.prev = paths.last
	if p.prev == nil {
		paths.first = p
	} else {
		p.prev.next = p
	}
	paths.last = p
	e.resetPeers[p.peer] = paths
}

func (p *resetPath) unlink(e *Endpoint) {
	paths := e.resetPeers[p.peer]
	if p.prev == nil {
		paths.first = p.next
	} else {
		p.prev.next = p.next
	}
	if p.next == nil {
		paths.last = p.prev
	} else {
		p.next.prev = p.prev
	}
	p.prev, p.next = nil, nil
	if paths.first == nil {
		delete(e.resetPeers, p.peer)
	} else {
		e.resetPeers[p.peer] = paths
	}
}

// Only relative order affects eviction. Keep the cells in place because
// both the peer list and a published send can hold their addresses.
func (r *resetHistory) touch(p *resetPath) *resetPath {
	const newest = uint8(len(r.paths))
	if p.rank != newest {
		for i := range r.paths {
			if r.paths[i].rank > p.rank {
				r.paths[i].rank--
			}
		}
		p.rank = newest
	}
	return p
}

func (f *ApplicationFlight) resetPath(peer netip.AddrPort) *resetPath {
	if f.resets == nil {
		f.resets = new(resetHistory)
	}
	r := f.resets
	oldest := &r.paths[0]
	for i := range r.paths {
		p := &r.paths[i]
		if p.flight != nil && p.peer == peer {
			return r.touch(p)
		}
		if p.rank < oldest.rank {
			oldest = p
		}
	}
	e := f.conn.route.ep
	if oldest.flight != nil && e != nil {
		oldest.unlink(e)
	}
	*oldest = resetPath{flight: f, peer: peer}
	if e != nil {
		oldest.link(e)
	}
	return r.touch(oldest)
}

func (f *ApplicationFlight) resetID(cid ConnID) *connIDEntry {
	ids := &f.conn.RemoteCIDs
	for i := range ids.count {
		e := &ids.ids[i]
		if e.active && e.resetTokenActive && e.cid == cid {
			return e
		}
	}
	return nil
}

func (p *resetPath) remember(seq uint64) {
	ids := &p.flight.conn.RemoteCIDs
	for i, id := range p.used {
		if id == seq {
			return
		}
		if id == 0 || ids.entry(id-1) == nil {
			p.used[i] = seq
			return
		}
	}
}

// Only a successful physical send establishes first use. A matching arrival
// while that result is pending is kept privately until the outcome is known.
func (t *datagramPublication) trackReset() {
	var f *ApplicationFlight
	var cid ConnID
	var peer netip.AddrPort
	switch owner := t.owner.(type) {
	case *ApplicationFlight:
		f, cid = owner, owner.draft.peer
		if owner.draft.path != nil {
			peer = owner.draft.path.addr.Peer
		}
	case *HandshakeFlight:
		f, cid = owner.application, owner.output.peer
	}
	if f == nil {
		return
	}
	id := f.resetID(cid)
	if id == nil {
		return
	}
	ref := f.conn.route
	if !peer.IsValid() && ref.ep != nil {
		peer = ref.ep.slots[ref.slot].path.Peer
	}
	p := f.resetPath(peer)
	seq := id.seqNum + 1
	if !slices.Contains(p.used[:], seq) {
		p.pending, p.heard = seq, false
		t.reset = p
	}
}

func (t *datagramPublication) settleReset(sent bool) {
	p := t.reset
	if p == nil {
		return
	}
	t.reset = nil
	seq, heard, at := p.pending, p.heard, p.arrival
	p.pending, p.heard = 0, false
	if sent {
		p.remember(seq)
		if heard && p.flight.conn.RemoteCIDs.entry(seq-1) != nil {
			p.flight.statelessReset(at)
		}
	}
}

func (p *resetPath) match(token []byte, now time.Time) bool {
	f := p.flight
	if f.State() == ConnClosed || f.State() == ConnDraining {
		return false
	}
	ids := &f.conn.RemoteCIDs
	for _, seq := range p.used {
		if seq != 0 {
			e := ids.entry(seq - 1)
			if e != nil && subtle.ConstantTimeCompare(token, e.resetToken[:]) == 1 {
				f.statelessReset(now)
				return true
			}
		}
	}
	if p.pending != 0 && !p.heard {
		e := ids.entry(p.pending - 1)
		if e != nil && subtle.ConstantTimeCompare(token, e.resetToken[:]) == 1 {
			p.heard, p.arrival = true, now
		}
	}
	return false
}

func (f *ApplicationFlight) statelessReset(now time.Time) {
	if f.State() == ConnDraining || f.State() == ConnClosed {
		return
	}
	f.err = ErrStatelessReset
	f.drain(now, ErrStatelessReset, 0, nil)
}

func (f *ApplicationFlight) matchReset(wire []byte, peer netip.AddrPort, now time.Time) bool {
	if f.resets != nil && len(wire) >= minStatelessResetSize {
		for i := range f.resets.paths {
			p := &f.resets.paths[i]
			if p.flight != nil && p.peer == peer {
				return p.match(wire[len(wire)-16:], now)
			}
		}
	}
	return false
}

func (e *Endpoint) detectReset(wire []byte, peer netip.AddrPort, now time.Time) (ConnRef, error) {
	if len(wire) >= minStatelessResetSize && len(e.resetPeers) != 0 {
		peer = netip.AddrPortFrom(peer.Addr().Unmap(), peer.Port())
		token := wire[len(wire)-16:]
		for p := e.resetPeers[peer].first; p != nil; p = p.next {
			ref := p.flight.conn.route
			if p.match(token, now) {
				return ref, ErrStatelessReset
			}
		}
	}
	return ConnRef{}, nil
}
