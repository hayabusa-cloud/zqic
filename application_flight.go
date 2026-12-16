// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"net/netip"
	"slices"
	"time"

	"code.hybscloud.com/iox"
)

// ApplicationConfig describes an authenticated QUIC v1 connection on one
// validated path. Local and Peer are the transport parameters from the handshake.
// StreamBufferSize is the power-of-two receive capacity for each stream.
// Pass the opening HandshakeFlight to carry its path budgets and outstanding
// host reservation into 1-RTT. Omit it for an independently established path.
// EstablishedAt supplies the idle clock origin if the opening has no recorded
// activity. With a zero value, the first timed owner operation sets the origin.
type ApplicationConfig struct {
	Role             Role
	PeerCID          ConnID
	Keys             *ApplicationKeys
	Handshake        *HandshakeFlight
	Local, Peer      *TransportParams
	StreamBufferSize int
	// StreamSendBufferSize is the byte capacity allocated when a stream first
	// acquires a writer. Zero uses StreamBufferSize. Use a power of two.
	StreamSendBufferSize int
	Handler              Handler
	// OnReadable selects application-controlled stream consumption for this
	// flight. It replaces Handler.OnStreamData and Handler.OnStreamReset.
	// Drain the reader, retain it to resume, or use StreamReader.Readable to
	// wait for a longer prefix on this owner.
	OnReadable func(StreamReader)
	// OnWritable runs when an acknowledgment frees space after Write or
	// Writable returned iox.ErrWouldBlock. The callback can write or finish
	// a stream on this owner. The Handler receives peer stop and close events.
	OnWritable    func(StreamWriter)
	EstablishedAt time.Time
	// PeerCIDUsed records a completed send to PeerCID on the supplied path
	// before an external handoff. A linked Handshake supplies its own evidence.
	PeerCIDUsed bool
}

// ApplicationFlight drives 1-RTT streams, DATAGRAMs, control frames and
// recovery for one endpoint role. The owner serializes its operations, supplies
// authenticated packet input and reports the physical result of each send.
type ApplicationFlight struct {
	conn           *Conn
	keys           *ApplicationKeys
	handshake      *HandshakeFlight
	peer           ConnID
	tx             datagramPublication
	draft          applicationDraft
	skipped        skippedNumbers
	early          applicationInput
	ranges         []ResolvedRange
	lastSent       time.Time
	cryptoEnd      uint64
	backoff        uint
	probeEpoch     uint64
	err            error
	probe          bool
	receiveResetAt bool
	receiveAckFreq bool
	closing        *flightClose
	paths          *endpointPaths
	handoffPath    *endpointPath // the server's original path until registered with an endpoint
	resets         *resetHistory
	nonProbingPN   int64
	peerCIDLimit   uint64
	sentCID        uint64 // greatest local sequence issued by the handshake or a completed send
	writeSize      int
	sendAt         time.Time // next send, or the remaining renewal while deferred
	sendIndex      int       // one-based position in the send heap or deferred suffix
}

// NewApplicationFlight installs fresh 1-RTT keys after TLS and peer parameter
// validation. A server queues HANDSHAKE_DONE. A client confirms on receiving it.
// The base v1 profile uses one ordinary destination at a time and sends UDP
// payloads up to 1200 bytes. An authenticated version conflict returns a
// TransportCloseError for the owner to send with HandshakeFlight.CloseTransport.
func NewApplicationFlight(cfg ApplicationConfig) (*ApplicationFlight, error) {
	writeSize := cfg.StreamSendBufferSize
	if writeSize == 0 {
		writeSize = cfg.StreamBufferSize
	}
	if cfg.Role != ClientRole && cfg.Role != ServerRole || cfg.Keys == nil || cfg.Keys.write == nil ||
		writeSize <= 0 || writeSize&(writeSize-1) != 0 ||
		cfg.Keys.owned || cfg.Keys.generation != 0 || cfg.Keys.write.sealed != 0 || cfg.Keys.largestRead >= 0 || cfg.Local == nil || cfg.Peer == nil ||
		cfg.Local.MaxUDPPayloadSize < 1200 || cfg.Peer.MaxUDPPayloadSize < 1200 ||
		cfg.Local.MaxIdleTimeout > MaxVarint || cfg.Peer.MaxIdleTimeout > MaxVarint ||
		cfg.Local.hasPathLimit() && cfg.Peer.hasPathLimit() {
		return nil, ErrTransportParam
	}
	h := cfg.Handshake
	if h != nil && (h.err != nil || h.closing != nil || h.version == versionAwaitingSend || h.application != nil || h.role != cfg.Role || h.peerCID != cfg.PeerCID || !h.amp.IsValidated()) {
		return nil, ErrInvalidTransition
	}
	if local := cfg.Local; local.ChosenVersion != 0 && (local.ChosenVersion != Version1 ||
		cfg.Role == ClientRole && !slices.Contains(local.CompatibleVersions, Version1)) {
		return nil, ErrTransportParam
	}
	if v := cfg.Peer.ChosenVersion; v != 0 && (v != Version1 || cfg.Role == ClientRole && cfg.Local.ChosenVersion == 0) {
		return nil, TransportCloseError{Code: VersionNegotiationError}
	}
	localID, err := NewConnID(cfg.Local.InitialSourceCID)
	if err != nil {
		return nil, err
	}
	if h != nil {
		if cfg.Local.InitialSourceCID != nil && localID != h.localCID {
			return nil, ErrTransportParam
		}
		localID = h.localCID
	}
	if cfg.Peer.InitialSourceCID != nil {
		remote, err := NewConnID(cfg.Peer.InitialSourceCID)
		if err != nil || remote != cfg.PeerCID {
			return nil, ErrTransportParam
		}
	}
	localPreferred, hasLocalPreferred := cfg.Local.PreferredAddressCID()
	if hasLocalPreferred && (cfg.Role != ServerRole || !cfg.Local.validPreferredCID(localID.Bytes()) || cfg.Peer.ActiveCIDLimit < 2) {
		return nil, ErrTransportParam
	}
	peerPreferred, hasPeerPreferred := cfg.Peer.PreferredAddressCID()
	if hasPeerPreferred && (cfg.Role != ClientRole || !cfg.Peer.validPreferredCID(cfg.PeerCID.Bytes())) {
		return nil, ErrTransportParam
	}
	c, err := NewConnWithParams(cfg.Handler, cfg.Local, cfg.Peer, cfg.StreamBufferSize)
	if err != nil {
		return nil, err
	}
	c.State = ConnEstablished
	c.ownsStreamState = true
	c.LocalCIDs.add(localID, cfg.Local.StatelessResetToken, cfg.Local.HasStatelessResetToken)
	var sentCID uint64
	if hasLocalPreferred {
		sentCID, _ = c.LocalCIDs.add(localPreferred, cfg.Local.preferredAddress.resetToken(), true)
	}
	c.RemoteCIDs.add(cfg.PeerCID, cfg.Peer.StatelessResetToken, cfg.Peer.HasStatelessResetToken)
	initial := c.RemoteCIDs.entry(0)
	initial.path = originalPathID
	if hasPeerPreferred {
		c.RemoteCIDs.add(peerPreferred, cfg.Peer.preferredAddress.resetToken(), true)
	}
	c.CIDRot = NewCIDRotator(&c.LocalCIDs, &c.RemoteCIDs)
	c.confirmed = cfg.Role == ServerRole
	c.onReadable, c.onWritable = cfg.OnReadable, cfg.OnWritable
	c.Scheduler.handshakeDone = c.confirmed
	if cfg.Role == ClientRole {
		c.initiator = StreamInitClient
	}
	maxInput := int(min(cfg.Local.MaxUDPPayloadSize, 65527))
	f := &ApplicationFlight{conn: c, keys: cfg.Keys, peer: cfg.PeerCID, handshake: h,
		receiveResetAt: cfg.Local.ReliableResetEnabled, receiveAckFreq: cfg.Local.hasMinAckDelay(),
		writeSize: writeSize, peerCIDLimit: cfg.Peer.ActiveCIDLimit, sentCID: sentCID, nonProbingPN: -1}
	if cfg.Role == ServerRole {
		f.handoffPath = &endpointPath{id: originalPathID, hasPeer: true, mtu: true}
	}
	f.tx.owner = f
	if h != nil {
		f.tx.idle = h.tx.idle
	} else {
		f.tx.idle = new(idleClock)
	}
	i := f.tx.idle
	i.millis = cfg.Local.MaxIdleTimeout
	if peer := cfg.Peer.MaxIdleTimeout; i.millis == 0 || peer != 0 && peer < i.millis {
		i.millis = peer
	}
	i.flight = f
	if !cfg.EstablishedAt.IsZero() {
		i.start(cfg.EstablishedAt)
	}
	f.early.buf = make([]byte, maxInput)
	cfg.Keys.owned = true
	if h != nil {
		c.Congestion, c.Loss = h.cc, *h.loss
		h.loss, h.application = &c.Loss, f
		h.version = versionFinished
		if c.confirmed {
			f.discardHandshake()
		}
	}
	if initial.resetTokenActive && (h == nil && cfg.PeerCIDUsed || h != nil && h.sentPeer && h.lastPeer == cfg.PeerCID) {
		f.resetPath(netip.AddrPort{}).remember(1)
	}
	if h != nil && h.tx.phase == datagramPublished {
		h.tx.trackReset()
	}
	if cfg.Handler != nil {
		cfg.Handler.OnConnection(&c.State)
	}
	return f, nil
}

func (f *ApplicationFlight) discardHandshake() {
	if h := f.handshake; h != nil {
		h.DiscardSpace(PNSpaceInitial)
		h.DiscardSpace(PNSpaceHandshake)
	}
}

// State returns the connection's transport state.
func (f *ApplicationFlight) State() ConnState { return f.conn.State }

// Err reports a failure that stops flight processing, such as [ErrIdleTimeout],
// [ErrStatelessReset] or a failure from the opening handshake. An orderly
// close alone leaves Err nil. See [ApplicationFlight.CloseCause].
func (f *ApplicationFlight) Err() error { return f.err }

// CloseCause reports the connection's first close cause, including inside
// OnConnectionClose and after retirement. See [Conn.CloseCause].
func (f *ApplicationFlight) CloseCause() error { return f.conn.CloseCause() }

// HandshakeConfirmed reports server handshake completion or receipt of HANDSHAKE_DONE by a client.
func (f *ApplicationFlight) HandshakeConfirmed() bool { return f.conn.confirmed }

// PeerSupportsReliableReset reports whether the authenticated peer advertised
// support for receiving RESET_STREAM_AT. Local permission to receive the
// frame is independent. This query neither opens a stream nor sends a reset.
func (f *ApplicationFlight) PeerSupportsReliableReset() bool { return f.conn.peerReliableReset }

// BytesInFlight returns protected bytes charged to the congestion window.
func (f *ApplicationFlight) BytesInFlight() int { return f.conn.Congestion.BytesInFlight() }

// SetPeerCID selects a live peer-issued destination for subsequent seals on the same path.
// Changing the destination wakes the owning service to reconsider queued output.
// Queued best-effort messages too large for the new header are discarded once
// the current reservation settles.
func (f *ApplicationFlight) SetPeerCID(peer ConnID) error {
	c := f.conn
	if c.applicationClosed() {
		return ErrInvalidTransition
	}
	e := c.RemoteCIDs.byCID(peer)
	if e == nil {
		return ErrInvalidTransition
	}
	var changed bool
	if r := f.paths; r != nil {
		p := r.active
		if e.path != 0 && e.path != p.id && !(p.hasPeer && p.peerSeq == e.seqNum) {
			return ErrDatagramPath
		}
		changed = !p.hasPeer || p.peerSeq != e.seqNum
		p.useCID(e)
	} else {
		changed = f.peer != peer
		e.path = originalPathID
	}
	c.CIDRot.SetActiveSeq(e.seqNum)
	f.setPeerCID(peer)
	// A shorter header can make a packet fit the existing congestion window.
	if changed {
		c.route.wake()
	}
	return nil
}

func (f *ApplicationFlight) setPeerCID(peer ConnID) {
	if f.peer == peer {
		return
	}
	f.peer = peer
	if f.handshake != nil {
		f.handshake.peerCID = peer
	}
	if f.tx.phase == 0 {
		f.trimDatagrams()
	}
}

func (f *ApplicationFlight) trimDatagrams() {
	s := &f.conn.Scheduler
	limit, _ := f.MaxDatagramPayload()
	keep := 0
	for i := range s.nDatagram {
		if len(s.datagrams[i]) <= limit {
			s.datagrams[i], s.datagrams[keep] = s.datagrams[keep], s.datagrams[i]
			keep++
		}
	}
	s.keepDatagrams(keep)
}

// OpenStream opens a locally initiated bidirectional stream. On [ErrStreamLimit]
// use [ApplicationFlight.StreamAvailable] with [StreamBidi] to wait for credit.
// The flight maintains the returned stream's fields. Treat them as read-only.
func (f *ApplicationFlight) OpenStream() (*Stream, error) { return f.conn.OpenStream() }

// OpenUniStream opens a locally initiated send-only stream without reserving
// a receive window. On [ErrStreamLimit] use [ApplicationFlight.StreamAvailable]
// with [StreamUni] to wait for credit. Treat the stream's fields as read-only.
func (f *ApplicationFlight) OpenUniStream() (*Stream, error) { return f.conn.OpenUniStream() }

// SendStream copies the entire offered range and optional FIN on success.
// Refusal leaves the range and its flow credit with the caller.
func (f *ApplicationFlight) SendStream(id StreamID, offset uint64, data []byte, fin bool) bool {
	return f.conn.SendStream(uint64(id), offset, data, fin)
}

// ReadCrypto takes contiguous 1-RTT CRYPTO bytes for the TLS owner. The view
// borrows the receive buffer until its next read or write.
func (f *ApplicationFlight) ReadCrypto() []byte {
	if f.conn.applicationClosed() {
		return nil
	}
	return f.conn.CryptoSt.Read()
}

// WriteCrypto copies a prefix of post-handshake TLS output at the next
// Application CRYPTO offset. On iox.ErrWouldBlock the caller retains the suffix.
func (f *ApplicationFlight) WriteCrypto(data []byte) (int, error) {
	c := f.conn
	if c.applicationClosed() {
		return 0, ErrInvalidTransition
	}
	if uint64(len(data)) > MaxVarint-f.cryptoEnd {
		return 0, ErrVarintTooLarge
	}
	n := min(len(data), len(c.CryptoSt.ring.buf))
	if n > 0 {
		if !c.Scheduler.EnqueueCrypto(f.cryptoEnd, data[:n]) {
			return 0, iox.ErrWouldBlock
		}
		f.cryptoEnd += uint64(n)
		c.route.wake()
	}
	if n < len(data) {
		return n, iox.ErrWouldBlock
	}
	return n, nil
}

// MaxDatagramPayload returns the largest whole DATAGRAM payload on this path,
// taking the current destination ID, protection and peer grant into account.
func (f *ApplicationFlight) MaxDatagramPayload() (int, bool) {
	n, ok := f.conn.MaxDatagramPayload()
	return min(n, MaxDatagramSize-applicationOverhead(f.peer)-1), ok
}

// QueueDatagram copies one best-effort message. The queue retains its place
// across refused or known-unsent attempts. Network loss never queues a retry.
func (f *ApplicationFlight) QueueDatagram(data []byte) error {
	if f.conn.applicationClosed() {
		return ErrInvalidTransition
	}
	if n, ok := f.MaxDatagramPayload(); ok && len(data) > n {
		return ErrDatagramTooLarge
	}
	return f.conn.QueueDatagram(data)
}

// Close starts local closing with an application error code and optional reason.
// If the reason exceeds the capacity of a full 1-RTT packet, the close frame
// carries the code with an empty reason.
func (f *ApplicationFlight) Close(code uint64, reason []byte, now time.Time) error {
	return f.closeLocal(schedClose{application: true, errorCode: code, reason: reason}, now)
}

// InitiateKeyUpdate advances the write generation when handshake confirmation
// and acknowledgment of the preceding generation permit it.
func (f *ApplicationFlight) InitiateKeyUpdate(now time.Time) error {
	if err := f.checkActive(now); err != nil {
		return err
	}
	if err := f.keys.InitiateUpdate(f.conn.confirmed, now); err != nil {
		return err
	}
	// A new read generation replaces the previous retirement timer.
	f.conn.route.resume()
	return nil
}

func (f *ApplicationFlight) checkActive(now time.Time) error {
	if f.conn.applicationClosed() {
		return ErrInvalidTransition
	}
	if f.expireIdle(now) {
		return f.err
	}
	return nil
}

func (f *ApplicationFlight) inputHeld() bool {
	if f.handshake != nil {
		return f.handshake.inputHeld()
	}
	return f.early.held()
}

func (f *ApplicationFlight) outputHeld() bool {
	return f.tx.phase != 0 || f.handshake != nil && f.handshake.tx.phase != 0
}
