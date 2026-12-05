// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package zqic

import (
	"bytes"
	"net/netip"
	"time"

	"code.hybscloud.com/iofd"
	"code.hybscloud.com/iox"
	"code.hybscloud.com/sock"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zcall"
)

// ServiceConfig bounds an established QUIC endpoint on one urex UDP socket.
// MaxPacket is the receive capacity per slot and defaults to 65527 bytes.
// Receives defaults to the urex receive count. PendingAppends limits outstanding
// guarded writes across the socket and defaults to the connection capacity.
type ServiceConfig struct {
	EndpointConfig
	Receives, MaxPacket, PendingAppends int
	// OnError receives a connection reference for a protocol or send error.
	// A zero reference reports a terminal host error. It runs on the owner.
	OnError func(ConnRef, error)
}

// Service drives authenticated QUIC connections on a urex runtime owner.
// Mount Middleware before creating the runtime, then BindFD and Adopt.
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

	appends []*serviceAppend
	limit   int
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
	s := &Service{endpoint: ep, onError: cfg.OnError, limit: cfg.PendingAppends}
	s.host, err = urex.NewDatagrams(urex.DatagramOptions{
		Attempts: true, Receives: cfg.Receives, Records: 1, MaxPacket: cfg.MaxPacket,
		OnPacket: s.input, OnError: s.fail,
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
	local := s.LocalAddr()
	bound, ip := local.Addr().WithZone("").Unmap(), path.Local.Addr().Unmap()
	if !local.IsValid() || local.Port() != path.Local.Port() || ip.Is4() && !s.ipv4 ||
		bound.Is4() && ip.Is6() || !bound.IsUnspecified() && bound != ip {
		return ConnRef{}, ErrDatagramPath
	}
	if s.scope != 0 {
		if path.Interface != 0 && path.Interface != s.scope {
			return ConnRef{}, ErrDatagramPath
		}
		path.Interface = s.scope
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

// Wake schedules an owner turn after the application changes an append grant.
// Queuing transport output on an adopted connection wakes its owner directly.
func (s *Service) Wake() error {
	if err := s.Err(); err != nil {
		return err
	}
	return s.driver.Wake()
}

// Err returns the terminal host error, or urex.ErrClosed after Close.
func (s *Service) Err() error {
	if s.endpoint == nil {
		return nil
	}
	return s.endpoint.stopErr
}

// Close stops application admission on every adopted connection immediately.
// The owner completes pending appends and reaps sends already published to the host.
func (s *Service) Close() { s.stop(urex.ErrClosed) }

func (s *Service) stop(err error) {
	if s.Err() == nil {
		s.endpoint.stopErr = err
		s.host.Close()
		_ = s.driver.Wake()
	}
}

func (s *Service) fail(err error) {
	if s.Err() == nil {
		s.stop(err)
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
	udpSize := len(wire)
	var firstCID []byte
	// A peer may coalesce a packet from a retired space before its 1-RTT packet.
	for len(wire) != 0 && IsLongHeader(wire[0]) {
		h, packet, err := ParseProtectedPacket(wire, s.endpoint.cidLength)
		if err != nil {
			return
		}
		if len(wire) == udpSize {
			firstCID = h.DCID
		}
		wire = wire[len(packet):]
	}
	if len(wire) == 0 {
		return
	}
	// RFC 9000 §12.2 uses the first packet's destination for the whole datagram.
	if len(wire) != udpSize && (len(firstCID) != s.endpoint.cidLength || !bytes.HasPrefix(wire[1:], firstCID)) {
		return
	}
	ref, err := s.endpoint.openPacket(s.scratch, wire, path, info.ObservedAt, udpSize)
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
		s.fail(err)
	}
	_ = s.driver.Wake()
}

func (s *Service) park(kind urex.PacketWaitKind) {
	w, err := s.host.WaitWritable(kind)
	if err != nil {
		s.fail(err)
		return
	}
	s.wait = w
}

func (s *Service) step(now time.Time, stopping bool) urex.DriverState {
	if stopping {
		s.Close()
	}
	s.reap(now)
	if s.Err() == nil {
		s.endpoint.advance(now)
	}
	s.advanceAppends()
	if s.Err() == nil && s.LocalAddr().IsValid() && s.target == (urex.PacketAttempt{}) && s.wait == (urex.PacketWait{}) {
		s.send(now)
	}
	if err := s.Err(); err != nil {
		for i := range s.endpoint.registered {
			ref := ConnRef{s.endpoint, i, s.endpoint.slots[i].gen}
			_ = ref.Abort(err)
		}
		if s.wait != (urex.PacketWait{}) {
			_ = s.wait.Cancel()
			s.wait = urex.PacketWait{}
		}
		if s.packet != (urex.Packet{}) {
			s.abandon()
		}
		return urex.DriverState{Ready: len(s.appends) != 0, Retired: len(s.appends) == 0 && s.target == (urex.PacketAttempt{})}
	}
	at, _ := s.endpoint.nextDeadline(now, s.target == (urex.PacketAttempt{}) && s.wait == (urex.PacketWait{}))
	return urex.DriverState{Deadline: at}
}

func (s *Service) abandon() {
	_ = s.out.Abandon()
	_ = s.packet.Return()
	s.out, s.packet = OutboundDatagram{}, urex.Packet{}
}

// A non-retryable local send error belongs to the connection that prepared it.
func (s *Service) sendError(ref ConnRef, err error) {
	_ = ref.Abort(err)
	s.report(ref, err)
	_ = s.driver.Wake()
}

func (s *Service) send(now time.Time) {
	if s.packet == (urex.Packet{}) {
		d, err := s.host.Borrow(MaxDatagramSize)
		if iox.IsWouldBlock(err) {
			s.park(urex.PacketWaitStorage)
			return
		}
		if err != nil {
			s.fail(err)
			return
		}
		out, err := s.endpoint.Prepare(d.Bytes(), now)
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
			_ = out.Abandon()
			_ = d.Abort()
			s.sendError(out.Conn, err)
			return
		}
		s.out, s.packet = out, packet
	}
	if !s.out.EligibleAt(now) || s.Err() != nil {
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
	result, _ := target.Observe()
	s.attempt, err = s.out.Published(result.PublishedAt)
	if err != nil {
		s.fail(err)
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
	retry, err := s.attempt.Release(targetOutcome(result, s.out.Size), result.Written)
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
		s.report(ref, err)
	}
	if result.TargetErr == zcall.EAGAIN && s.Err() == nil {
		s.park(urex.PacketWaitSubmit)
	}
}
