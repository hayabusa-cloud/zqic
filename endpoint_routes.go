// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"bytes"
	"hash/maphash"
	"math/bits"
)

// A slot supplies the first record even before it has a flight. Additional
// records belong to the connection. Their addresses and sequence numbers
// stay fixed when the local CID set compacts. The link points to the
// field holding this record. A nil link marks a free record.
type cidRoute struct {
	cid ConnID
	endpointRoute
	next *cidRoute
	link **cidRoute
}

type routeTable struct {
	seed maphash.Seed
	head []*cidRoute
}

func newRouteTable(capacity int) routeTable {
	// At most one registration per bucket on average, even when every
	// connection has issued its full set of IDs.
	return routeTable{seed: maphash.MakeSeed(), head: make([]*cidRoute, len(ConnIDSet{}.ids)*capacity)}
}

func (t *routeTable) bucket(id []byte) int {
	h := maphash.Bytes(t.seed, id)
	b, _ := bits.Mul64(h, uint64(len(t.head)))
	return int(b)
}

// No callbacks or withdrawals intervene between checking for a duplicate
// and using the empty link. Several IDs in one adoption may share a link.
func (ref ConnRef) addRoute(link **cidRoute, cid ConnID, seq uint64) {
	s := &ref.ep.slots[ref.slot]
	r := &s.route
	for i := 0; r.link != nil; i++ {
		r = &s.flight.conn.extraRoutes[i]
	}
	*r = cidRoute{cid, endpointRoute{ref.slot, seq}, *link, link}
	if r.next != nil {
		r.next.link = &r.next
	}
	*link = r
}

func (r *cidRoute) unlink() {
	if r.link == nil {
		return
	}
	*r.link = r.next
	if r.next != nil {
		r.next.link = r.link
	}
	*r = cidRoute{}
}

// A retirement names a local sequence, even when its ID shares a bucket
// with other connections. Only this slot's registrations can match.
func (ref ConnRef) retireRoute(seq uint64) {
	s := &ref.ep.slots[ref.slot]
	if r := &s.route; r.link != nil && r.sequence == seq {
		r.unlink()
		return
	}
	extra := &s.flight.conn.extraRoutes
	for i := range extra {
		if r := &extra[i]; r.link != nil && r.sequence == seq {
			r.unlink()
			return
		}
	}
}

// Find the link to this exact ID, or the empty link at the end of its chain.
func (t *routeTable) link(id []byte) **cidRoute {
	link := &t.head[t.bucket(id)]
	for r := *link; r != nil; r = *link {
		if bytes.Equal(r.cid.b[:r.cid.len], id) {
			break
		}
		link = &r.next
	}
	return link
}

func (t *routeTable) lookup(id []byte) (endpointRoute, bool) {
	if r := *t.link(id); r != nil {
		return r.endpointRoute, true
	}
	return endpointRoute{}, false
}
