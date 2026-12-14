// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"
	"net/netip"
	"time"

	"code.hybscloud.com/iox"
)

// DatagramPath names both ends of a UDP path. Use concrete, zone-free
// addresses and carry an IPv6 scope in Interface. A zero Interface on adoption
// accepts input on any interface with that exact local address and port.
type DatagramPath struct {
	Local, Peer netip.AddrPort
	Interface   uint32
}

func (p DatagramPath) canonical() (DatagramPath, bool) {
	local, peer := p.Local.Addr().Unmap(), p.Peer.Addr().Unmap()
	if !local.IsValid() || !peer.IsValid() || local.BitLen() != peer.BitLen() ||
		local.IsUnspecified() || peer.IsUnspecified() || local.IsMulticast() || peer.IsMulticast() ||
		local.Zone() != "" || peer.Zone() != "" || p.Local.Port() == 0 || p.Peer.Port() == 0 {
		return DatagramPath{}, false
	}
	p.Local, p.Peer = netip.AddrPortFrom(local, p.Local.Port()), netip.AddrPortFrom(peer, p.Peer.Port())
	return p, true
}

// EndpointConfig bounds the connections on one host. Locally issued
// connection IDs must have the same nonzero length for short-header routing.
type EndpointConfig struct {
	Capacity, LocalCIDLength int
}

// Endpoint routes established connections and validates changes of client UDP
// port. One owner serializes admission, ingress, service and host completion.
// Construct it with NewEndpoint and do not copy it.
type Endpoint struct {
	slots      []endpointSlot
	vacancies  slotSet
	active     slotSet // flights and openings that need service
	activeEnd  int     // one past the last active slot
	offers     slotSet // parked for service, still eligible for preparation
	idle       idleQueue
	sendTimers sendQueue
	deferred   int // elapsed sends at the far end of sendTimers
	routes     routeTable
	resetPeers map[netip.AddrPort]resetPaths
	cidLength  int
	next       int
	wakeOwner  func() error
	openError  func(ConnRef, error)
	waiting    acceptQueue
	initials   map[initialRoute]*tlsOpening
	stopErr    error // closes native admission before published sends settle

	// A stream can regain space independently of its application's OnWritable.
	readyAppend *streamWrite
}

type endpointSlot struct {
	flight  *ApplicationFlight
	opening *tlsOpening
	route   cidRoute
	path    DatagramPath
	gen     uint64
}

type endpointRoute struct {
	slot     int
	sequence uint64
}

type initialRoute struct {
	path        DatagramPath
	destination ConnID
}

// ConnRef identifies one connection incarnation. It is comparable and safe
// to retain across route retirement and reuse of an endpoint slot.
type ConnRef struct {
	ep   *Endpoint
	slot int
	gen  uint64
}

// Locally queued work requests a later turn from the service that owns it.
// A caller-driven endpoint has no driver to wake.
func (r ConnRef) wake() {
	r.resume()
	if r.ep != nil && r.ep.wakeOwner != nil {
		_ = r.ep.wakeOwner()
	}
}

// NewEndpoint provisions a CID table and round-robin scheduler for a shared UDP host.
func NewEndpoint(cfg EndpointConfig) (*Endpoint, error) {
	if cfg.Capacity <= 0 || cfg.LocalCIDLength < 1 || cfg.LocalCIDLength > 20 {
		return nil, ErrTransportParam
	}
	// Every parked flight has a service clock and at most one earlier
	// send timer. Both orders refer to the same clocks.
	clocks := make([]*idleClock, 2*cfg.Capacity)
	return &Endpoint{
		slots:      make([]endpointSlot, cfg.Capacity),
		vacancies:  newSlotSet(cfg.Capacity, true),
		active:     newSlotSet(cfg.Capacity, false),
		offers:     newSlotSet(cfg.Capacity, false),
		idle:       clocks[:0:cfg.Capacity],
		sendTimers: clocks[cfg.Capacity:cfg.Capacity],
		routes:     newRouteTable(cfg.Capacity),
		cidLength:  cfg.LocalCIDLength,
	}, nil
}

// Adopt registers a TLS-authenticated flight and its validated path. Supply
// fresh keys and fresh local CIDs of the endpoint's length for each incarnation.
// An error leaves the flight with the caller. Capacity pressure returns
// iox.ErrWouldBlock.
func (e *Endpoint) Adopt(path DatagramPath, flight *ApplicationFlight) (ConnRef, error) {
	path, ok := path.canonical()
	if !ok {
		return ConnRef{}, ErrDatagramPath
	}
	if flight == nil || flight.conn == nil || flight.conn.route.ep != nil || flight.State() != ConnEstablished {
		return ConnRef{}, ErrInvalidTransition
	}
	ids := &flight.conn.LocalCIDs
	entries := ids.ids[:ids.count]
	hasRoute := false
	var links [len(ids.ids)]**cidRoute
	for i, entry := range entries {
		if !entry.active {
			continue
		}
		if entry.cid.Len() != e.cidLength {
			return ConnRef{}, ErrTransportParam
		}
		links[i] = e.routes.link(entry.cid.Bytes())
		if *links[i] != nil {
			return ConnRef{}, ErrInvalidTransition
		}
		hasRoute = true
	}
	if !hasRoute {
		return ConnRef{}, ErrTransportParam
	}
	ref, err := e.reserveSlot(path)
	if err != nil {
		return ConnRef{}, err
	}
	e.attach(ref, flight)
	for i, entry := range entries {
		if entry.active {
			ref.addRoute(links[i], entry.cid, entry.seqNum)
		}
	}
	ref.wake()
	return ref, nil
}

func (e *Endpoint) attach(ref ConnRef, flight *ApplicationFlight) {
	s := &e.slots[ref.slot]
	s.flight, flight.conn.route = flight, ref
	if r := flight.resets; r != nil {
		for i := range r.paths {
			p := &r.paths[i]
			if p.flight != nil {
				p.peer = s.path.Peer
				p.link(e)
			}
		}
	}
	if flight.conn.initiator == StreamInitServer {
		flight.adoptPath(s.path)
	}
}

func (e *Endpoint) reserve(path DatagramPath, cid ConnID) (ConnRef, error) {
	link := e.routes.link(cid.b[:cid.len])
	if *link != nil {
		return ConnRef{}, ErrInvalidTransition
	}
	ref, err := e.reserveSlot(path)
	if err == nil {
		ref.addRoute(link, cid, 0)
	}
	return ref, err
}

func (e *Endpoint) reserveSlot(path DatagramPath) (ConnRef, error) {
	if e.vacancies.root == 0 {
		return ConnRef{}, iox.ErrWouldBlock
	}
	i := e.vacancies.takeFirst()
	s := &e.slots[i]
	*s = endpointSlot{path: path, gen: s.gen + 1}
	if path.Local.IsValid() {
		e.activate(i)
	}
	return ConnRef{e, i, s.gen}, nil
}

// A server accept needs service once an Initial binds it, or shutdown retires it.
func (e *Endpoint) activate(i int) {
	e.active.put(i)
	e.activeEnd = max(e.activeEnd, i+1)
}

func (e *Endpoint) deactivate(i int) bool {
	if !e.active.remove(i) {
		return false
	}
	if i+1 == e.activeEnd {
		e.activeEnd = e.active.end()
	}
	return true
}

// Flight returns the original flight while the connection is registered.
func (r ConnRef) Flight() (*ApplicationFlight, bool) {
	if r.ep == nil {
		return nil, false
	}
	s := &r.ep.slots[r.slot]
	if s.gen != r.gen || s.flight == nil {
		return nil, false
	}
	return s.flight, true
}

// A direct opening keeps its TLS state after the application flight takes over.
func (r ConnRef) pendingOpening() *tlsOpening {
	if r.ep == nil {
		return nil
	}
	s := &r.ep.slots[r.slot]
	if s.gen != r.gen || s.flight != nil {
		return nil
	}
	return s.opening
}

// IssueCID registers a fresh local connection ID and queues its reliable
// NEW_CONNECTION_ID advertisement. Supply a unique, unpredictable reset token.
// The peer can use any registered ID to address this connection.
// At the peer's active ID limit or the local eight-ID limit, it returns
// iox.ErrWouldBlock. A refusal consumes no sequence number.
func (r ConnRef) IssueCID(cid ConnID, token [16]byte) (uint64, error) {
	f, ok := r.Flight()
	if !ok || f.State() != ConnEstablished || r.ep.stopErr != nil {
		return 0, ErrInvalidTransition
	}
	if cid.Len() != r.ep.cidLength {
		return 0, ErrTransportParam
	}
	link := r.ep.routes.link(cid.b[:cid.len])
	if *link != nil {
		return 0, ErrInvalidTransition
	}
	c := f.conn
	for _, entry := range c.LocalCIDs.ids[:c.LocalCIDs.count] {
		if entry.active && entry.resetTokenActive && entry.resetToken == token {
			return 0, ErrInvalidTransition
		}
	}
	if uint64(c.LocalCIDs.Active()) >= min(f.peerCIDLimit, uint64(len(c.LocalCIDs.ids))) {
		return 0, iox.ErrWouldBlock
	}
	seq, err := c.advertiseCID(cid, token)
	if err != nil {
		return 0, err
	}
	r.addRoute(link, cid, seq)
	r.wake()
	return seq, nil
}

func (e *Endpoint) remove(i int) {
	s := &e.slots[i]
	ref := ConnRef{e, i, s.gen}
	s.route.unlink()
	if o := s.opening; o != nil {
		if !s.path.Local.IsValid() {
			e.waiting.remove(o)
		} else if o.cfg.Role == ServerRole {
			delete(e.initials, initialRoute{s.path, o.original})
		}
		o.closeTLS()
	}
	if f := s.flight; f != nil {
		// Abort detaches the route before stopping the flight.
		ref.resume()
		f.conn.wakeAppends()
		if r := f.resets; r != nil {
			for i := range r.paths {
				if p := &r.paths[i]; p.flight != nil {
					p.unlink(e)
				}
			}
		}
		for i := range f.conn.extraRoutes {
			f.conn.extraRoutes[i].unlink()
		}
		f.conn.route = ConnRef{}
	}
	*s = endpointSlot{gen: s.gen}
	if s.gen < math.MaxUint64 {
		e.vacancies.put(i)
	}
	if e.deactivate(i) {
		ref.wake()
	}
}

// nextActive returns the first slot needing service in [start, end), or end.
func (e *Endpoint) nextActive(start, end int) int {
	if start >= end || start >= e.activeEnd {
		return end
	}
	return min(end, e.active.firstFrom(start))
}

func (e *Endpoint) canPrepare() bool { return e.activeEnd != 0 || e.offers.root != 0 }

// Both sets use physical slots. A saved offer can precede the next
// serviceable flight, even if a callback just changed either set.
func (e *Endpoint) nextOffer(start, end int) int {
	i := e.nextActive(start, end)
	if start < i && start < e.offers.end() {
		return min(i, e.offers.firstFrom(start))
	}
	return i
}

// A service callback can change any slot, so look again after each visit.
func (e *Endpoint) activeSlots(yield func(int) bool) {
	for i := 0; i < e.activeEnd; i++ {
		i = e.active.firstFrom(i)
		if !yield(i) {
			return
		}
	}
}

// Abort removes all routes for the connection and stops it with the supplied
// local cause. Use it for a host failure or forced teardown. For orderly application
// close call ApplicationFlight.Close and service the retirement deadline.
// The host must still return every outstanding physical target.
func (r ConnRef) Abort(cause error) error {
	if r.ep == nil || cause == nil {
		return ErrInvalidTransition
	}
	s := &r.ep.slots[r.slot]
	f := s.flight
	if s.gen != r.gen || f == nil && s.opening == nil {
		return ErrInvalidTransition
	}
	if f == nil && s.opening.h != nil {
		s.opening.h.fail(cause)
	}
	r.ep.remove(r.slot)
	if f != nil && f.State() != ConnClosed {
		f.stop(cause)
	}
	return nil
}

// OpenPacket routes one complete short-header packet on its receiving path.
// Pass writable scratch of at least len(packet)-16 bytes. On a nil error,
// a nonzero reference identifies the flight that opened the packet. Unknown
// routes, unmatched paths and skipped packets return a zero reference.
// A connection-specific error carries the affected flight's reference.
// ErrStatelessReset identifies the connection whose token matched, even if
// the header named a different connection. Return truncated datagrams to the host.
// Supply each arrival once. A scratch-size error leaves it available to retry.
func (e *Endpoint) OpenPacket(dst, packet []byte, path DatagramPath, now time.Time) (ConnRef, error) {
	var ref ConnRef
	var cause error
	if h, _, err := ParseShortHeader(packet, e.cidLength); err == nil && packet[0]&0x40 != 0 {
		var handled bool
		ref, handled, cause = e.receiveDatagram(dst, packet, h.DCID, path, now, len(packet), len(packet))
		if handled {
			return ref, cause
		}
	}
	if reset, err := e.detectReset(packet, path.Peer, now); err != nil {
		return reset, err
	}
	return ref, cause
}

// Opening spaces have retired. Their packets can still add to the first
// destination's allowance, even if no 1-RTT packet is present.
func (e *Endpoint) openDatagram(dst, wire []byte, path DatagramPath, now time.Time) (ConnRef, error) {
	if len(wire) == 0 || !IsLongHeader(wire[0]) {
		return e.OpenPacket(dst, wire, path, now)
	}
	firstCID, short, received := coalescedPayload(wire, e.cidLength)
	if received == 0 || len(firstCID) != e.cidLength {
		return ConnRef{}, nil
	}
	// The service already checked the complete long-header datagram for a reset.
	ref, _, err := e.receiveDatagram(dst, short, firstCID, path, now, len(wire), received)
	return ref, err
}

// The first long header identifies the destination. Count complete packets
// for that ID even when their keys are unavailable.
func coalescedPayload(wire []byte, shortCIDLen int) (firstCID, short []byte, received int) {
	d := coalescedDatagram{remaining: wire, shortCIDLen: shortCIDLen}
	for h, part := range d.packets {
		received += len(part)
		if h.Form == HeaderShort {
			short = part
		}
	}
	return d.destination, short, received
}

// udpSize checks the negotiated receive limit. received counts only bytes
// attributed to this destination. packet is its 1-RTT packet, if any. A
// processed packet or a caller scratch retry completes routing. Otherwise
// the datagram can still carry a reset for any connection at the peer.
func (e *Endpoint) receiveDatagram(dst, packet, dcid []byte, path DatagramPath, now time.Time, udpSize, received int) (ConnRef, bool, error) {
	route, ok := e.routes.lookup(dcid)
	if !ok {
		return ConnRef{}, false, nil
	}
	s := &e.slots[route.slot]
	f := s.flight
	path, ok = path.canonical()
	if !ok {
		return ConnRef{}, false, nil
	}
	if f == nil {
		// A short-header arrival on the bound server path can fund opening
		// output before 1-RTT keys exist. A recognized reset belongs to
		// the flight whose token matched.
		if o := s.opening; o != nil && o.h != nil && !o.h.amp.IsValidated() &&
			matchesOpeningPath(s.path, path) && udpSize <= int(o.localParams.MaxUDPPayloadSize) {
			if reset, err := e.detectReset(packet, path.Peer, now); err != nil {
				return reset, true, err
			}
			if !o.expire(now) {
				o.h.RecordReceived(uint64(received))
				o.ref.wake()
			}
			return ConnRef{}, true, nil
		}
		return ConnRef{}, false, nil
	}
	if s.path.Local != path.Local || s.path.Peer.Addr() != path.Peer.Addr() ||
		f.paths == nil && s.path.Peer != path.Peer ||
		s.path.Interface != 0 && s.path.Interface != path.Interface || udpSize > len(f.early.buf) {
		return ConnRef{}, false, nil
	}
	if !f.canOpenPacket(now) {
		return ConnRef{}, false, nil
	}
	ref := ConnRef{e, route.slot, s.gen}
	off := 1 + e.cidLength
	canOpen := len(packet)-off >= 20
	if canOpen && len(dst) < len(packet)-16 {
		return ref, true, ErrPacketTruncated
	}
	origin := packetOrigin{localSeq: route.sequence, addr: path, credit: receivedAllowance(uint64(received))}
	credited := f.paths.creditKnown(path.Peer, origin.credit, now)
	if credited {
		origin.credit = amplificationBalance{}
	} else if e := &f.early; f.paths != nil && e.idleWait && e.origin.addr.Peer == path.Peer && e.origin.credit != (amplificationBalance{}) {
		// The authenticated packet introducing this port still awaits the
		// host's send result. Its allowance becomes usable on admission.
		e.origin.credit.add(origin.credit)
	}
	if canOpen {
		opened, err := f.openPacket(dst, packet, off, origin, now)
		if opened || f.err != nil {
			return ref, opened, err
		}
	}
	if credited {
		ref.wake()
	}
	return ConnRef{}, false, nil
}

// OutboundDatagram retains the chosen destination and issuing connection
// alongside its send handle. The sealed bytes occupy dst[:Size] in Prepare.
type OutboundDatagram struct {
	PreparedDatagram
	Conn ConnRef
	Path DatagramPath
	Size int
}

// Prepare takes one round-robin turn across registered flights. It includes any
// remaining Handshake output. A blocked connection yields to the next one.
// On iox.ErrWouldBlock no preparation is held. Other errors identify their
// connection in the result. A submitted target always settles its original flight.
func (e *Endpoint) Prepare(dst []byte, now time.Time) (OutboundDatagram, error) {
	e.resumeDue(now, true)
	if !e.canPrepare() {
		// An empty revolution leaves the physical cursor where it started.
		return OutboundDatagram{}, iox.ErrWouldBlock
	}
	// An earlier connection's callback can stop the owner mid-turn.
	for left := len(e.slots); left > 0 && e.stopErr == nil; {
		// Skipped positions count against the same physical revolution.
		end := e.next + min(left, len(e.slots)-e.next)
		i := e.nextOffer(e.next, end)
		next := min(i+1, end)
		left -= next - e.next
		e.next = next
		if e.next == len(e.slots) {
			e.next = 0
		}
		if i == end {
			continue
		}
		s := &e.slots[i]
		f := s.flight
		if f == nil {
			if o := s.opening; o != nil && o.h != nil && (o.h.State() == ConnHandshake || o.h.State() == ConnClosing) {
				p, n, err := o.h.prepare(dst, now)
				if err != iox.ErrWouldBlock {
					return OutboundDatagram{p, o.ref, s.path, n}, err
				}
			}
			continue
		}
		f.Service(now)
		if s.flight != f {
			continue
		}
		if f.State() == ConnClosed {
			e.remove(i)
			continue
		}
		if f.State() == ConnDraining {
			continue
		}
		var p PreparedDatagram
		var size int
		var err error
		ref, path := ConnRef{e, i, s.gen}, s.path
		if h := f.handshake; h != nil && (!h.space[PNSpaceInitial].discarded || !h.space[PNSpaceHandshake].discarded) {
			p, size, err = h.prepare(dst, now)
		}
		if size == 0 && (err == nil || err == iox.ErrWouldBlock) {
			p, size, err = f.prepare(dst, now)
			if size > 0 && f.draft.path != nil {
				path = f.draft.path.addr
			}
		}
		if err != iox.ErrWouldBlock {
			return OutboundDatagram{p, ref, path, size}, err
		}
		// A steady receiver can finish every turn with no output. Wait for
		// a gap in its input before moving it to the idle queue.
		if clock := f.tx.idle; clock.recent {
			clock.recent = false
		} else if s.quiet() {
			e.park(i, now)
		}
	}
	return OutboundDatagram{}, iox.ErrWouldBlock
}

// Service advances every registered flight and removes terminal routes. It
// returns the earliest remaining deadline after service callbacks finish.
// Pass writable=false while waiting for host capacity so due ACKs and pacing
// wakes can wait. Service again on capacity, input or a send result. Keep
// reaping targets after route removal.
func (e *Endpoint) Service(now time.Time, writable bool) (time.Time, bool) {
	e.advance(now, writable)
	return e.nextDeadline(now, writable)
}

func (e *Endpoint) advance(now time.Time, writable bool) {
	e.resumeDue(now, writable)
	if e.activeEnd == 0 {
		return
	}
	for i := range e.activeSlots {
		s := &e.slots[i]
		if f := s.flight; !writable && f != nil && f.tx.idle.position != 0 {
			// Still parked at our turn. Only the report can change.
			// Its publication waits for capacity just like a due ACK.
			e.deactivate(i)
			if e.stopErr == nil {
				f.serviceIdle(now, true)
			}
			continue
		}
		if o := s.opening; o != nil {
			o.advance(now)
		}
		f := s.flight
		if f == nil {
			continue
		}
		f.Service(now)
		if f.State() == ConnClosed && e.slots[i].flight == f {
			e.remove(i)
		}
	}
}

func (e *Endpoint) nextDeadline(now time.Time, writable bool) (time.Time, bool) {
	// A later callback may have changed the deadline or incarnation of an
	// earlier flight. Choose the wake from the connections that remain.
	var deadline flightDeadline
	if len(e.idle) != 0 && e.idle[0].timed {
		deadline.include(e.idle[0].held)
	}
	if writable && len(e.sendTimers) != 0 {
		deadline.include(e.sendTimers[0].flight.sendAt)
	}
	if writable && e.offers.root != 0 {
		// A writable clock query can precede the next preparation.
		for i, end := 0, e.offers.end(); i < end; i++ {
			i = e.offers.firstFrom(i)
			if at, ok := e.slots[i].flight.nextDeadline(now, true); ok {
				deadline.include(at)
			}
		}
	}
	if e.activeEnd == 0 {
		return deadline.at, deadline.armed
	}
	for i := range e.activeSlots {
		s := &e.slots[i]
		f := s.flight
		if f == nil {
			if at, ok := s.opening.deadline(writable); ok {
				deadline.include(at)
			}
			continue
		}
		if f.State() == ConnClosed {
			e.remove(i)
			continue
		}
		at, ok := f.nextDeadline(now, writable)
		if ok {
			deadline.include(at)
		}
		if !writable && (!ok || now.Before(at)) {
			e.parkOffer(i, at, ok)
		}
	}
	return deadline.at, deadline.armed
}
