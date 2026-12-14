// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"bytes"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"slices"
	"time"

	"code.hybscloud.com/iox"
)

// ErrOwnerTLS formerly indicated that TLS opening was unavailable.
//
// Deprecated: [PrepareOpening] handles TLS setup directly.
var ErrOwnerTLS = errors.New("zqic: owner-driven TLS unavailable")

// OpeningConfig describes one client or server opening. TLS supplies static
// credentials, in-memory trust and ALPN. A client also supplies ServerName.
// The service uses TLS 1.3 and disables tickets and early data. Verification
// uses TLS.Time when supplied, or the urex owner's current observation.
// Direct opening requires FIPS 140 mode to be disabled.
//
// LocalCIDLength defaults to 8 and must match EndpointConfig. CryptoBufferSize
// and StreamBufferSize are powers of two and default to 16384 and 4096 bytes.
// Each opening space receives at least 4096 CRYPTO bytes even with a smaller
// send window, as required by RFC 9000 section 7.5.
// Timeout bounds the opening from the first owner turn for a client or the first
// admitted Initial for a server. Zero uses ten seconds. If the owner observes
// a packet at or after that deadline while opening, it reports ErrIdleTimeout.
//
// With nil Params the service advertises its socket receive size, allows 16
// streams in each direction and grants 64 KiB of connection credit. Supply
// Params to select other limits or enable DATAGRAM. The default client offers
// QUIC v1 in Version Information. A server sends its configured Version
// Information only when the client includes the parameter. The opening supplies
// the handshake connection IDs. OnEstablished runs after local TLS completion,
// when the reference owns the flight and exposes the negotiated ALPN and peer
// identity. A client can write here before the server accepts its certificate.
// A client observes server confirmation through [ApplicationFlight.HandshakeConfirmed].
// The service releases the callback on notification or failure.
type OpeningConfig struct {
	Role                                                                     Role
	TLS                                                                      *tls.Config
	Params                                                                   *TransportParams
	LocalCIDLength, CryptoBufferSize, StreamBufferSize, StreamSendBufferSize int
	Timeout                                                                  time.Duration
	Handler                                                                  Handler
	OnReadable                                                               func(StreamReader)
	OnWritable                                                               func(StreamWriter)
	OnEstablished                                                            func(ConnRef, PeerState)
}

// PreparedOpening holds the resources for one handshake. Copies alias the
// same admission. Prepare it before handing it to the urex owner.
type PreparedOpening struct{ permit *openingPermit }

// Copies of the public handle share the permit. On transfer it releases its
// reference to the active connection, even if the caller keeps a copy.
type openingPermit struct{ state *tlsOpening }

type tlsOpening struct {
	cfg                                OpeningConfig
	q                                  *openingTLS
	waitLink                           int // nonzero while queued for a client Initial
	local, original, peer              ConnID
	retrySource                        []byte
	retry                              *RetryIntegrity
	localParams, peerParams            TransportParams
	read                               [2]*PacketKeys
	largest                            [2]int64
	secrets                            [2][]byte
	suite                              uint16
	hasParams, defaultParams, reported bool
	out                                []byte
	outLevel                           tls.QUICEncryptionLevel
	h                                  *HandshakeFlight
	ref                                ConnRef
	now, until                         time.Time
}

// PrepareOpening obtains fresh connection IDs, ephemeral keys and TLS
// randomness synchronously. The urex owner drives the prepared TLS exchange.
// A preparation can be admitted once by Service.Dial or Service.Accept.
func PrepareOpening(cfg OpeningConfig) (*PreparedOpening, error) {
	if cfg.TLS == nil || cfg.Role != ClientRole && cfg.Role != ServerRole {
		return nil, ErrTransportParam
	}
	if cfg.LocalCIDLength == 0 {
		cfg.LocalCIDLength = 8
	}
	if cfg.CryptoBufferSize == 0 {
		cfg.CryptoBufferSize = 16384
	}
	if cfg.StreamBufferSize == 0 {
		cfg.StreamBufferSize = 4096
	}
	if cfg.StreamSendBufferSize == 0 {
		cfg.StreamSendBufferSize = cfg.StreamBufferSize
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.LocalCIDLength < 1 || cfg.LocalCIDLength > 20 || cfg.Timeout < 0 {
		return nil, ErrTransportParam
	}
	for _, n := range [...]int{cfg.CryptoBufferSize, cfg.StreamBufferSize, cfg.StreamSendBufferSize} {
		if n < 1 || n&(n-1) != 0 {
			return nil, ErrTransportParam
		}
	}
	p := DefaultTransportParams()
	p.InitialMaxData = 65536
	p.ChosenVersion, p.CompatibleVersions = Version1, []uint32{Version1}
	p.InitialMaxStreamsBidi, p.InitialMaxStreamsUni = 16, 16
	win := uint64(cfg.StreamBufferSize)
	p.InitialMaxStreamDataBL, p.InitialMaxStreamDataBR, p.InitialMaxStreamDataUni = win, win, win
	if cfg.Params != nil {
		p = *cfg.Params
	}
	if p.InitialSourceCID != nil || p.OrigDestCID != nil || p.RetrySourceCID != nil || p.preferredAddress.bytes() != nil ||
		p.ActiveCIDLimit < 2 || p.ActiveCIDLimit > 8 || p.MaxUDPPayloadSize < MaxDatagramSize || p.MaxUDPPayloadSize > 65527 ||
		max(p.InitialMaxStreamDataBL, p.InitialMaxStreamDataBR, p.InitialMaxStreamDataUni) > win ||
		p.hasPathLimit() || cfg.Role == ClientRole && p.HasStatelessResetToken {
		return nil, ErrTransportParam
	}
	p.CompatibleVersions = slices.Clone(p.CompatibleVersions)
	if p.ChosenVersion != 0 && (p.ChosenVersion != Version1 || cfg.Role == ClientRole && !slices.Contains(p.CompatibleVersions, Version1)) {
		return nil, ErrTransportParam
	}
	// Round-trip the caller's wire values before reserving owner resources.
	wire, err := openingParams(&p)
	if err != nil {
		return nil, err
	}
	if _, err = ParseTransportParams(wire); err != nil {
		return nil, err
	}
	tc := cfg.TLS.Clone()
	if tc.MinVersion > tls.VersionTLS13 || tc.MaxVersion != 0 && tc.MaxVersion < tls.VersionTLS13 {
		return nil, ErrTransportParam
	}
	tc.MinVersion, tc.SessionTicketsDisabled = tls.VersionTLS13, true
	o := &tlsOpening{localParams: p, largest: [2]int64{-1, -1}, defaultParams: cfg.Params == nil}
	if tc.Time == nil {
		tc.Time = func() time.Time { return o.now }
	}
	q, err := prepareTLS(cfg.Role, tc)
	if err != nil {
		return nil, err
	}
	cfg.TLS, cfg.Params = nil, nil
	o.cfg, o.q = cfg, q
	o.local.len = uint8(cfg.LocalCIDLength)
	rand.Read(o.local.b[:o.local.len])
	o.localParams.InitialSourceCID = o.local.Bytes()
	if cfg.Role == ClientRole {
		o.original.len = uint8(max(8, cfg.LocalCIDLength))
		rand.Read(o.original.b[:o.original.len])
		o.peer = o.original
		o.retry, err = NewRetryIntegrity(Version1, make([]byte, 1+20+int(p.MaxUDPPayloadSize)))
		if err != nil {
			q.close()
			return nil, err
		}
	}
	return &PreparedOpening{permit: &openingPermit{state: o}}, nil
}

func openingParams(p *TransportParams) ([]byte, error) {
	n := MarshalTransportParamsSize(p)
	if n <= 0 {
		return nil, ErrTransportParam
	}
	b := make([]byte, n)
	if MarshalTransportParams(p, b) != n {
		return nil, ErrTransportParam
	}
	return b, nil
}

// Close releases an unused preparation. After admission use ConnRef.Abort.
func (p *PreparedOpening) Close() error {
	if p == nil || p.permit == nil || p.permit.state == nil {
		return ErrInvalidTransition
	}
	o := p.permit.state
	p.permit.state = nil
	o.closeTLS()
	return nil
}

func (o *tlsOpening) closeTLS() {
	if o.q == nil {
		return
	}
	o.q.close()
	o.q, o.out = nil, nil
	o.cfg = OpeningConfig{Role: o.cfg.Role}
	for i := range o.secrets {
		clear(o.secrets[i])
		o.secrets[i] = nil
	}
}

// start binds a prepared TLS exchange to the chosen IDs and Initial keys.
func (o *tlsOpening) start(client, server *PacketKeys, now time.Time) error {
	h, err := newHandshakeFlight(o.cfg.Role, o.local, o.peer, o.cfg.CryptoBufferSize, max(4096, o.cfg.CryptoBufferSize))
	if err != nil {
		return err
	}
	o.h, o.now, o.until = h, now, now.Add(o.cfg.Timeout)
	write, read := client, server
	var offer []byte
	if o.cfg.Role == ServerRole {
		write, read = server, client
		o.localParams.OrigDestCID = o.original.Bytes()
	} else {
		offer, err = openingParams(&o.localParams)
		if err != nil {
			return err
		}
	}
	o.read[PNSpaceInitial] = read
	if err = h.SetWriteKey(PNSpaceInitial, write); err != nil {
		return err
	}
	if err = o.q.start(offer); err != nil {
		return err
	}
	return o.events(now)
}

// events drains each TLS-owned view before advancing to the next TLS event.
func (o *tlsOpening) events(now time.Time) error {
	for {
		if len(o.out) != 0 {
			var n int
			var err error
			switch o.outLevel {
			case tls.QUICEncryptionLevelInitial:
				n, err = o.h.WriteCrypto(PNSpaceInitial, o.out)
			case tls.QUICEncryptionLevelHandshake:
				n, err = o.h.WriteCrypto(PNSpaceHandshake, o.out)
			case tls.QUICEncryptionLevelApplication:
				if o.h.application == nil {
					return ErrInvalidTransition
				}
				n, err = o.h.application.WriteCrypto(o.out)
			default:
				return ErrInvalidTransition
			}
			o.out = o.out[n:]
			if err != nil {
				return err
			}
			o.out = nil
		}
		e := o.q.nextEvent()
		switch e.Kind {
		case tls.QUICNoEvent:
			return nil
		case tls.QUICWriteData:
			o.out, o.outLevel = e.Data, e.Level
		case tls.QUICSetReadSecret, tls.QUICSetWriteSecret:
			err := o.secret(e)
			clear(e.Data)
			if err != nil {
				return err
			}
		case tls.QUICTransportParameters:
			p, err := ParseTransportParams(e.Data)
			if err != nil {
				return TransportCloseError{Code: TransportParameterError}
			}
			o.peerParams, o.hasParams = p, true
		case tls.QUICTransportParametersRequired:
			if o.peerParams.ChosenVersion == 0 {
				o.localParams.ChosenVersion, o.localParams.CompatibleVersions = 0, nil
			}
			reply, err := openingParams(&o.localParams)
			if err != nil {
				return err
			}
			if err := o.q.serverFlight(reply); err != nil {
				return err
			}
		case tls.QUICHandshakeDone:
			return o.install(now)
		default:
			return ErrInvalidTransition
		}
	}
}

func (o *tlsOpening) secret(e tls.QUICEvent) error {
	read := e.Kind == tls.QUICSetReadSecret
	switch e.Level {
	case tls.QUICEncryptionLevelHandshake:
		k, err := NewPacketKeys(e.Data, e.Suite)
		if err != nil {
			return err
		}
		if read {
			o.read[PNSpaceHandshake] = k
			return nil
		}
		return o.h.SetWriteKey(PNSpaceHandshake, k)
	case tls.QUICEncryptionLevelApplication:
		if o.suite != 0 && o.suite != e.Suite {
			return ErrInvalidTransition
		}
		i := 1
		if read {
			i = 0
		}
		o.secrets[i], o.suite = bytes.Clone(e.Data), e.Suite
		return nil
	}
	return ErrInvalidTransition
}

func (o *tlsOpening) install(now time.Time) error {
	state := o.q.state
	if o.q.phase != tlsEstablished || state.NegotiatedProtocol == "" {
		return TransportCloseError{Code: TLSAlertCode(120)}
	}
	o.q.state = PeerState{}
	role := ClientRole
	if o.cfg.Role == ClientRole {
		role = ServerRole
	}
	if !o.hasParams || o.peerParams.ValidatePeer(role, o.peer.Bytes(), o.original.Bytes(), o.retrySource) != nil {
		return TransportCloseError{Code: TransportParameterError}
	}
	keys, err := NewApplicationKeys(o.secrets[0], o.secrets[1], o.suite)
	if err != nil {
		return err
	}
	for i := range o.secrets {
		clear(o.secrets[i])
		o.secrets[i] = nil
	}
	f, err := NewApplicationFlight(ApplicationConfig{Role: o.cfg.Role, PeerCID: o.peer, Keys: keys, Handshake: o.h, Local: &o.localParams, Peer: &o.peerParams,
		StreamBufferSize: o.cfg.StreamBufferSize, StreamSendBufferSize: o.cfg.StreamSendBufferSize, OnReadable: o.cfg.OnReadable, OnWritable: o.cfg.OnWritable, EstablishedAt: now})
	if err != nil {
		return err
	}
	ref := o.ref
	ref.ep.attach(ref, f)
	o.until = time.Time{}
	f.conn.handler = o.cfg.Handler
	ready := o.cfg.OnEstablished
	// The flight owns its handlers. Only the role is needed for later packets.
	o.cfg = OpeningConfig{Role: o.cfg.Role}
	if f.conn.handler != nil {
		f.conn.handler.OnConnection(&f.conn.State)
	}
	if ready != nil && ref.ep.slots[ref.slot].opening == o && ref.ep.stopErr == nil && f.State() == ConnEstablished {
		ready(ref, state)
	}
	return nil
}

func (o *tlsOpening) active() bool { return o.q != nil && o.ref.ep.stopErr == nil }

// drive runs after input and host settlement. A full send window suspends
// both TLS input delivery and NextEvent until the borrowed output is copied.
func (o *tlsOpening) drive(now time.Time) error {
	if o.h == nil || !o.active() || o.h.State() >= ConnDraining {
		return nil
	}
	o.now = now
	if f := o.h.application; f != nil && o.h.SpaceDiscarded(PNSpaceHandshake) && len(o.out) == 0 {
		o.read = [2]*PacketKeys{}
		data := f.ReadCrypto()
		if len(data) == 0 {
			return nil
		}
		if err := o.q.handleData(tls.QUICEncryptionLevelApplication, data, o.active); err != nil {
			return err
		}
	}
	for {
		err := o.events(now)
		if err == iox.ErrWouldBlock {
			return nil
		}
		if err != nil || !o.active() || o.h.State() >= ConnDraining {
			return err
		}
		var data []byte
		var level tls.QUICEncryptionLevel
		var input *handshakeSpace
		for i, l := range [...]tls.QUICEncryptionLevel{tls.QUICEncryptionLevelInitial, tls.QUICEncryptionLevelHandshake} {
			space := PacketNumberSpace(i)
			if o.h.SpaceDiscarded(space) {
				o.read[i] = nil
				continue
			}
			if data = o.h.ReadCrypto(space); len(data) != 0 {
				level = l
				input = &o.h.space[space]
				break
			}
		}
		if len(data) == 0 && o.h.application != nil {
			data = o.h.application.ReadCrypto()
			level = tls.QUICEncryptionLevelApplication
		}
		if len(data) == 0 {
			return nil
		}
		if err = o.q.handleData(level, data, o.active); err != nil {
			return err
		}
		// A server can derive application secrets while still waiting for
		// the client's Finished. Only the TLS reader decides the boundary.
		if input != nil && o.active() && o.q.inputLevel() != level {
			if err := input.finishInput(); err != nil {
				return err
			}
		}
	}
}
