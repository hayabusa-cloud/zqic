// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package zqic

import (
	"net/netip"
	"time"

	"code.hybscloud.com/iofd"
	"code.hybscloud.com/iox"
	"code.hybscloud.com/sock"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zcall"
)

// ServiceConfig bounds a QUIC endpoint on one urex UDP socket.
// MaxPacket is the receive capacity per slot and defaults to 65527 bytes.
// Receives defaults to the urex receive count.
//
// PendingAppends limits outstanding [Service.Append] requests across all
// connections, including requests with a nil grant. It defaults to Capacity.
// The service preallocates min(Capacity, PendingAppends) shared slots and
// grows the table as needed. Each slot is free for reuse before done runs.
type ServiceConfig struct {
	EndpointConfig
	Receives, MaxPacket, PendingAppends int
	// OnError receives a connection reference for a protocol or send error.
	// A pending direct opening reports its failure or the service's shutdown
	// cause once. Explicit cancellation by ConnRef.Abort is silent. A zero
	// reference reports a terminal host error. Normal shutdown never
	// reports a zero reference. The callback runs on the owner.
	OnError func(ConnRef, error)
}

// Service opens and drives QUIC connections on a urex runtime owner.
// Mount Middleware before creating the runtime, then BindFD and Dial, Accept or Adopt.
// Serialize all calls, including authorized writes and Wake, on that owner.
// Use the pointer returned by NewService throughout its lifetime.
type Service struct {
	endpoint *Endpoint
	host     *urex.Datagrams
	driver   *urex.Driver
	scratch  []byte
	onError  func(ConnRef, error)
	ipv4     bool
	scope    uint32

	out     OutboundDatagram
	packet  urex.Packet
	target  urex.PacketAttempt
	attempt DatagramAttempt
	wait    urex.PacketWait
	version struct {
		wire [525]byte
		size int
		path DatagramPath
	}

	appends     []serviceAppend
	guarded     int // appends[:guarded] have a grant and have blocked at least once
	limit       int
	checkGrants bool
}

// NewService provisions the packet host and the QUIC driver. One output
// record suffices for the host's single published send.
func NewService(cfg ServiceConfig) (*Service, error) {
	if cfg.MaxPacket == 0 {
		cfg.MaxPacket = 65527
	}
	if cfg.MaxPacket < MaxDatagramSize || cfg.MaxPacket > 65535 || cfg.PendingAppends < 0 {
		return nil, ErrTransportParam
	}
	ep, err := NewEndpoint(cfg.EndpointConfig)
	if err != nil {
		return nil, err
	}
	if cfg.PendingAppends == 0 {
		cfg.PendingAppends = cfg.Capacity
	}
	s := &Service{
		endpoint: ep, onError: cfg.OnError, limit: cfg.PendingAppends,
		appends: make([]serviceAppend, 0, min(cfg.Capacity, cfg.PendingAppends)),
	}
	s.host, err = urex.NewDatagrams(urex.DatagramOptions{
		Attempts: true, Receives: cfg.Receives, Records: 1, MaxPacket: cfg.MaxPacket,
		OnPacket: s.input, OnError: s.stop,
		OnAttempt:  func(urex.PacketAttempt) { _ = s.driver.Wake() },
		OnWritable: s.writable,
	})
	if err != nil {
		return nil, err
	}
	s.scratch = make([]byte, cfg.MaxPacket)
	s.driver, err = urex.NewDriver(urex.DriverOptions{Step: s.step, Stop: s.Close})
	if err != nil {
		return nil, err
	}
	ep.wakeOwner = s.driver.Wake
	ep.openError = s.report
	return s, nil
}

// Middleware mounts both the addressed host and its owner-driven service.
func (s *Service) Middleware() urex.Middleware {
	return urex.Chain(s.host.Middleware(), s.driver.Middleware())
}

// BindFD takes ownership of a bound UDP descriptor on success.
func (s *Service) BindFD(fd int32) error {
	if err := s.Err(); err != nil {
		return err
	}
	// Read the path constraints before transferring descriptor ownership.
	f := iofd.FD(fd)
	address, err := sock.GetSockname(&f)
	if err != nil {
		return err
	}
	var ipv4 bool
	var scope uint32
	switch a := address.(type) {
	case *sock.SockaddrInet4:
		ipv4 = true
	case *sock.SockaddrInet6:
		only, err := sock.GetIPv6Only(&f)
		if err != nil {
			return err
		}
		ipv4, scope = !only, a.ScopeID()
	default:
		return urex.ErrInvalidParam
	}
	if err := s.host.BindFD(fd); err != nil {
		return err
	}
	s.ipv4, s.scope = ipv4, scope
	_ = s.driver.Wake()
	return nil
}

// LocalAddr returns the socket's bound address, including its port.
func (s *Service) LocalAddr() netip.AddrPort { return s.host.LocalAddr() }

// Adopt attaches an authenticated flight after its opening packet spaces
// and any previous host reservation have retired. The validated local path
// must match this socket and its receive size must cover the flight's grant.
// A refusal leaves the flight with the caller.
func (s *Service) Adopt(path DatagramPath, f *ApplicationFlight) (ConnRef, error) {
	if err := s.Err(); err != nil {
		return ConnRef{}, err
	}
	path, err := s.boundPath(path)
	if err != nil {
		return ConnRef{}, err
	}
	if f == nil || f.conn == nil || f.outputHeld() || f.inputHeld() {
		return ConnRef{}, ErrInvalidTransition
	}
	if h := f.handshake; h != nil && (!h.space[PNSpaceInitial].discarded || !h.space[PNSpaceHandshake].discarded) {
		return ConnRef{}, ErrInvalidTransition
	}
	if len(f.early.buf) > len(s.scratch) {
		return ConnRef{}, ErrTransportParam
	}
	return s.endpoint.Adopt(path, f)
}

func (s *Service) boundPath(path DatagramPath) (DatagramPath, error) {
	local := s.LocalAddr()
	bound, ip := local.Addr().WithZone("").Unmap(), path.Local.Addr().Unmap()
	if !local.IsValid() || local.Port() != path.Local.Port() || ip.Is4() && !s.ipv4 ||
		bound.Is4() && ip.Is6() || !bound.IsUnspecified() && bound != ip {
		return DatagramPath{}, ErrDatagramPath
	}
	if s.scope != 0 {
		if path.Interface != 0 && path.Interface != s.scope {
			return DatagramPath{}, ErrDatagramPath
		}
		path.Interface = s.scope
	}
	path, ok := path.canonical()
	if !ok {
		return DatagramPath{}, ErrDatagramPath
	}
	return path, nil
}

// Dial starts a prepared client on this bound socket. The returned reference
// can cancel the opening immediately. Flight becomes available on authentication.
// A refused admission leaves the preparation with the caller.
func (s *Service) Dial(path DatagramPath, p *PreparedOpening) (ConnRef, error) {
	if err := s.Err(); err != nil {
		return ConnRef{}, err
	}
	path, err := s.boundPath(path)
	if err != nil {
		return ConnRef{}, err
	}
	return s.admitOpening(ClientRole, path, p)
}

// Accept arms a prepared server for one incoming connection on this bound
// socket. Each outstanding accept reserves one capacity slot. An opened
// client Initial binds the earliest accept whose UDP limit covers the datagram.
// The opening timeout starts when that accept binds to its peer.
// Cancel a waiting accept with ConnRef.Abort or arm another with Accept.
func (s *Service) Accept(p *PreparedOpening) (ConnRef, error) {
	if err := s.Err(); err != nil {
		return ConnRef{}, err
	}
	if !s.LocalAddr().IsValid() {
		return ConnRef{}, ErrDatagramPath
	}
	return s.admitOpening(ServerRole, DatagramPath{}, p)
}

func (s *Service) admitOpening(role Role, path DatagramPath, p *PreparedOpening) (ConnRef, error) {
	if p == nil || p.permit == nil || p.permit.state == nil {
		return ConnRef{}, ErrInvalidTransition
	}
	o := p.permit.state
	if o.cfg.Role != role {
		return ConnRef{}, ErrInvalidTransition
	}
	if o.local.Len() != s.endpoint.cidLength || !o.defaultParams && int(o.localParams.MaxUDPPayloadSize) > len(s.scratch) {
		return ConnRef{}, ErrTransportParam
	}
	ref, err := s.endpoint.reserve(path, o.local)
	if err != nil {
		return ConnRef{}, err
	}
	p.permit.state = nil
	o.ref = ref
	if o.defaultParams {
		o.localParams.MaxUDPPayloadSize = uint64(min(len(s.scratch), 65527))
	}
	s.endpoint.slots[ref.slot].opening = o
	if role == ServerRole {
		s.endpoint.waiting.push(o)
	} else {
		ref.wake()
	}
	return ref, nil
}

// Wake schedules a check of all pending grants on the next owner turn.
// Queuing transport output on an adopted connection wakes its owner directly.
func (s *Service) Wake() error {
	if err := s.Err(); err != nil {
		return err
	}
	s.checkGrants = true
	return s.driver.Wake()
}

// Err returns the terminal host error, or urex.ErrClosed after Close.
func (s *Service) Err() error {
	if s.endpoint == nil {
		return nil
	}
	return s.endpoint.stopErr
}

// Close stops new application work and delivery of peer data on every connection.
// The current callback can finish. The owner reports connection closure,
// completes pending appends and reaps sends already published to the host.
func (s *Service) Close() { s.stop(urex.ErrClosed) }

func (s *Service) stop(err error) {
	if s.Err() != nil {
		return
	}
	s.endpoint.stopErr = err
	s.host.Close()
	_ = s.driver.Wake()
	// A callback can stop the runtime before the driver receives Stop.
	// Host admission already returns ErrClosed during that interval.
	if err != urex.ErrClosed {
		s.report(ConnRef{}, err)
	}
}

func (s *Service) report(ref ConnRef, err error) {
	if s.onError != nil {
		s.onError(ref, err)
	}
}

func (s *Service) input(v urex.PacketView) {
	info := v.Info()
	if s.Err() != nil || info.Truncated || info.ControlTruncated || !info.LocalKnown {
		return
	}
	path := DatagramPath{Local: netip.AddrPortFrom(info.Local, s.LocalAddr().Port()), Peer: info.Peer, Interface: info.Interface}
	wire := v.Bytes()
	if len(wire) != 0 && IsLongHeader(wire[0]) {
		if ref, err := s.endpoint.detectReset(wire, path.Peer, info.ObservedAt); err != nil {
			s.report(ref, err)
			return
		}
	}
	if s.endpoint.openingDatagram(s.scratch, wire, path, info.ObservedAt) {
		return
	}
	if s.endpoint.waiting.firstLink() != 0 && s.version.size == 0 {
		if reply, _ := WriteVersionNegotiation(s.version.wire[:], wire); len(reply) > 0 {
			s.version.size, s.version.path = len(reply), path
			_ = s.driver.Wake()
			return
		}
	}
	ref, err := s.endpoint.openDatagram(s.scratch, v.Bytes(), path, info.ObservedAt)
	if ref != (ConnRef{}) {
		if err != nil {
			s.report(ref, err)
		}
		_ = s.driver.Wake()
	}
}

func (s *Service) writable(w urex.PacketWait, err error) {
	if w != s.wait {
		return
	}
	s.wait = urex.PacketWait{}
	if err != nil {
		s.stop(err)
		return
	}
	_ = s.driver.Wake()
}

func (s *Service) park(kind urex.PacketWaitKind) {
	w, err := s.host.WaitWritable(kind)
	if err != nil {
		s.stop(err)
		return
	}
	s.wait = w
}

func (s *Service) canSend() bool {
	return s.target == (urex.PacketAttempt{}) && s.wait == (urex.PacketWait{})
}

func (s *Service) step(now time.Time, stopping bool) urex.DriverState {
	if stopping {
		s.Close()
	}
	if s.Err() == nil {
		s.reap(now)
		s.endpoint.advance(now, s.canSend())
	}
	s.advanceAppends()
	if s.Err() == nil && s.LocalAddr().IsValid() && s.canSend() {
		s.send(now)
	}
	if err := s.Err(); err != nil {
		// Shutdown owes every waiting accept a result in physical slot order.
		s.endpoint.resumeAll()
		for i := range s.endpoint.waiting.slots {
			s.endpoint.activate(i)
		}
		for i := range s.endpoint.activeSlots {
			slot := &s.endpoint.slots[i]
			if slot.flight == nil {
				slot.opening.retire(err)
			} else {
				_ = (ConnRef{s.endpoint, i, slot.gen}).Abort(err)
			}
		}
		s.endpoint.waiting = acceptQueue{}
		// Returning a published target can resume input. Retire the flights first.
		s.reap(now)
		if s.wait != (urex.PacketWait{}) {
			_ = s.wait.Cancel()
			s.wait = urex.PacketWait{}
		}
		if s.packet != (urex.Packet{}) {
			s.abandon()
		}
		return urex.DriverState{Ready: len(s.appends) != 0, Retired: len(s.appends) == 0 && s.target == (urex.PacketAttempt{})}
	}
	at, _ := s.endpoint.nextDeadline(now, s.canSend())
	return urex.DriverState{Deadline: at}
}

func (s *Service) abandon() {
	if s.out.Conn.ep != nil {
		_ = s.out.Abandon()
	}
	_ = s.packet.Return()
	s.out, s.packet = OutboundDatagram{}, urex.Packet{}
}

// A non-retryable local send error belongs to the connection that prepared it.
func (s *Service) sendError(ref ConnRef, err error) {
	if o := ref.pendingOpening(); o != nil {
		o.retire(err)
	} else if ref.ep != nil {
		_ = ref.Abort(err)
		s.report(ref, err)
	}
	_ = s.driver.Wake()
}

func (s *Service) send(now time.Time) {
	if s.packet == (urex.Packet{}) {
		if !s.endpoint.canPrepare() && s.version.size == 0 {
			return
		}
		d, err := s.host.Borrow(MaxDatagramSize)
		if iox.IsWouldBlock(err) {
			s.park(urex.PacketWaitStorage)
			return
		}
		if err != nil {
			s.stop(err)
			return
		}
		out, err := s.endpoint.Prepare(d.Bytes(), now)
		if iox.IsWouldBlock(err) && s.version.size != 0 {
			n := copy(d.Bytes(), s.version.wire[:s.version.size])
			out, err = OutboundDatagram{Path: s.version.path, Size: n}, nil
			s.version.size = 0
		}
		if err != nil {
			_ = d.Abort()
			if !iox.IsWouldBlock(err) {
				s.sendError(out.Conn, err)
			}
			return
		}
		path := out.Path
		packet, err := d.Commit(out.Size, urex.DatagramPath{Peer: path.Peer, Local: path.Local.Addr(), Interface: path.Interface})
		if err != nil {
			if out.Conn.ep != nil {
				_ = out.Abandon()
			}
			_ = d.Abort()
			s.sendError(out.Conn, err)
			return
		}
		s.out, s.packet = out, packet
	}
	if s.out.Conn.ep != nil && !s.out.EligibleAt(now) || s.Err() != nil {
		s.abandon()
		_ = s.driver.Wake()
		return
	}
	target, err := s.host.TrySubmit(s.packet)
	if iox.IsWouldBlock(err) {
		s.park(urex.PacketWaitSubmit)
		return
	}
	if err != nil {
		ref := s.out.Conn
		s.abandon()
		if err == urex.ErrClosed {
			s.Close()
		} else {
			s.sendError(ref, err)
		}
		return
	}
	s.target, s.packet = target, urex.Packet{}
	// A stateless version reply carries no packet number.
	if s.out.Conn.ep == nil {
		return
	}
	result, _ := target.Observe()
	s.attempt, err = s.out.Published(result.PublishedAt)
	if err != nil {
		s.stop(err)
	}
}

func targetOutcome(r urex.PacketAttemptResult, size int) DatagramOutcome {
	switch {
	case r.TargetErr == nil && r.Written == size:
		return DatagramSent
	case r.Written == 0 && (r.TargetErr == zcall.EAGAIN || r.TargetErr == zcall.EINTR):
		return DatagramUnsent
	default:
		return DatagramIndeterminate
	}
}

func (s *Service) reap(now time.Time) {
	if s.target == (urex.PacketAttempt{}) {
		return
	}
	result, ok := s.target.Observe()
	if !ok || !result.Released {
		return
	}
	target, ref := s.target, s.out.Conn
	s.target = urex.PacketAttempt{}
	if ref.ep == nil {
		_ = target.Return()
		s.out = OutboundDatagram{}
		return
	}
	attempt := s.attempt
	retry, err := attempt.Release(targetOutcome(result, s.out.Size), result.Written)
	s.attempt = DatagramAttempt{}
	if retry.current() && s.Err() == nil && retry.EligibleAt(now) {
		s.packet, err = target.Recover()
		if err == nil {
			s.out.PreparedDatagram = retry
		}
	}
	if s.packet == (urex.Packet{}) {
		if retry.current() {
			_ = retry.Abandon()
		}
		_ = target.Return()
		s.out = OutboundDatagram{}
	}
	if err != nil && s.Err() == nil {
		if h, ok := attempt.tx.owner.(*HandshakeFlight); ok && h.application == nil {
			// An ACK can defer the rest of its packet until this send settles.
			// Dispatch its result to the same opening, even while it drains.
			if o := ref.pendingOpening(); o != nil {
				o.handle(err)
			}
		} else if _, live := ref.Flight(); live {
			// Release also returns the old cause after Abort. The host
			// still owned the packet, but that connection has retired.
			s.report(ref, err)
		}
	}
	if result.TargetErr == zcall.EAGAIN && s.Err() == nil {
		s.park(urex.PacketWaitSubmit)
	}
}
