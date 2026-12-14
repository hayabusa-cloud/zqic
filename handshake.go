// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"time"

	"code.hybscloud.com/iox"
)

// HandshakeFlight carries QUIC v1 Initial and Handshake CRYPTO on one addressed
// path. One owner supplies TLS bytes and keys, authenticated input, time and UDP
// target results. Each space has independent packet numbers and byte offsets.
// The path shares congestion and amplification budgets. Do not copy a flight.
type HandshakeFlight struct {
	role              Role
	localCID, peerCID ConnID
	originalDCID      ConnID // destination in the client's first numbered Initial
	lastPeer          ConnID // destination of the last fully sent opening datagram
	sentPeer          bool
	version           versionEvidence
	retryToken        []byte // owned until the Initial space is discarded
	space             [2]handshakeSpace
	amp               AmplificationLimiter
	cc                *NewReno
	loss              *LossDetector
	backoff           uint
	validationAt      time.Time
	started           bool
	peerValidated     bool
	err               error
	closing           *flightClose
	application       *ApplicationFlight

	tx        datagramPublication
	output    handshakeOutput
	early     pendingHandshakeInput
	ackRanges [MaxDatagramSize / 2]ResolvedRange
}

type handshakeSpace struct {
	key           *PacketKeys
	discarded     bool
	inputDone     bool // TLS moved on, but packet keys can still be live
	pn            PNState
	recoveryStart int64 // first packet number whose send or ACK can advance recovery
	ack           AckManager
	ackEpoch      uint64
	recv          *CryptoState

	// Buffer positions are absolute CRYPTO offsets modulo capacity. Zero
	// means due, a positive value names the latest carrier plus one, and
	// -1 means that a retained carrier was acknowledged. Even the original
	// and post-Retry Initial keys together stay below the signed stamp limit.
	data       []byte
	carrier    []int32
	base, end  uint64
	nextDue    uint64 // earliest unsent or reopened offset worth examining
	receipts   []handshakeReceipt
	inFlight   int // number of receipts still charged to congestion control
	skipped    skippedNumbers
	probe      bool
	probeEpoch uint64
	lastSent   time.Time
}

type handshakeReceipt struct {
	SentPacket
	lo, hi uint64
	valid  bool
	flight bool
}

type pendingHandshakeInput struct {
	space       PacketNumberSpace
	pn          int64
	at          time.Time
	eliciting   bool
	wholePacket bool // replay from the first frame, including an empty payload
	data        []byte
	inline      [MaxDatagramSize]byte
}

// NewHandshakeFlight provisions independent send and receive buffers of
// cryptoCapacity bytes in each space. The capacity must be a power of two.
// local and peer are the source and destination IDs for outbound packets.
// The owner routes ingress and counts eligible UDP datagrams on this path.
func NewHandshakeFlight(role Role, local, peer ConnID, cryptoCapacity int) (*HandshakeFlight, error) {
	return newHandshakeFlight(role, local, peer, cryptoCapacity, cryptoCapacity)
}

func newHandshakeFlight(role Role, local, peer ConnID, cryptoCapacity, receiveCapacity int) (*HandshakeFlight, error) {
	if role != ClientRole && role != ServerRole || cryptoCapacity <= 0 || cryptoCapacity&(cryptoCapacity-1) != 0 {
		return nil, ErrTransportParam
	}
	f := &HandshakeFlight{role: role, localCID: local, peerCID: peer, cc: NewNewReno(), loss: NewLossDetector()}
	f.tx.owner = f
	f.early.data = f.early.inline[:0]
	f.tx.idle = new(idleClock)
	if role == ClientRole {
		f.amp.Validate()
	} else {
		f.version = versionFinished
	}
	for i := range f.space {
		s := &f.space[i]
		s.pn, s.ack = NewPNState(), *NewAckManager()
		s.recv = NewCryptoState(receiveCapacity)
		s.data, s.carrier = make([]byte, cryptoCapacity), make([]int32, cryptoCapacity)
		s.receipts = make([]handshakeReceipt, maxTrackedPackets)
	}
	return f, nil
}

// SetWriteKey installs the first directional key in a space. ReceiveRetry
// replaces the client's Initial key when the server requests a new Initial.
// Read keys stay with the owner authenticating the inbound packet.
func (f *HandshakeFlight) SetWriteKey(space PacketNumberSpace, key *PacketKeys) error {
	if space > PNSpaceHandshake || key == nil || key.aead == nil || key.sealed != 0 || f.err != nil || f.closing != nil {
		return ErrInvalidTransition
	}
	s := &f.space[space]
	if s.discarded || s.key != nil || f.space[1-space].key == key {
		return ErrInvalidTransition
	}
	s.key = key
	return nil
}

// SetPeerCID selects the destination ID for subsequent sends. A sealed
// datagram for a different destination must be abandoned before rebuilding.
// After handoff only a live peer-issued ID can be selected.
func (f *HandshakeFlight) SetPeerCID(peer ConnID) {
	if f.application != nil {
		f.application.SetPeerCID(peer)
		return
	}
	if f.closing == nil && f.err == nil {
		f.peerCID = peer
	}
}

// RecordReceived credits the entire eligible UDP datagram once on this path.
// A coalesced datagram contributes its size once across all packet spaces.
func (f *HandshakeFlight) RecordReceived(n uint64) { f.amp.RecordReceived(n) }

// ValidateAddress lifts the amplification limit after the owner validates
// this path. An authenticated Handshake packet also validates a server path.
func (f *HandshakeFlight) ValidateAddress() { f.amp.Validate() }

// BytesInFlight returns protected bytes charged to congestion control.
func (f *HandshakeFlight) BytesInFlight() int { return f.cc.BytesInFlight() }

// WriteCrypto copies the admitted prefix of data at the next TLS offset in
// space. When space fills, the caller retains the suffix and receives
// iox.ErrWouldBlock until acknowledgment releases space.
func (f *HandshakeFlight) WriteCrypto(space PacketNumberSpace, data []byte) (int, error) {
	if f.err != nil {
		return 0, f.err
	}
	if f.closing != nil {
		return 0, f.closing.cause
	}
	if space > PNSpaceHandshake || f.space[space].discarded {
		return 0, ErrInvalidTransition
	}
	s := &f.space[space]
	if uint64(len(data)) > MaxVarint-s.end {
		return 0, ErrVarintTooLarge
	}
	n := min(len(data), len(s.data)-int(s.end-s.base))
	i := s.index(s.end)
	k := copy(s.data[i:], data[:n])
	copy(s.data, data[k:n])
	clear(s.carrier[i : i+k])
	clear(s.carrier[:n-k])
	s.end += uint64(n)
	if n < len(data) {
		return n, iox.ErrWouldBlock
	}
	return n, nil
}

func (s *handshakeSpace) index(offset uint64) int { return int(offset & uint64(len(s.data)-1)) }

// ReadCrypto takes contiguous authenticated CRYPTO bytes from one space.
// The returned view borrows the receive buffer until its next read or write.
func (f *HandshakeFlight) ReadCrypto(space PacketNumberSpace) []byte {
	if space > PNSpaceHandshake || f.space[space].discarded || f.err != nil || f.closing != nil {
		return nil
	}
	return f.space[space].recv.Read()
}

// TLS consumed the last message at this level. Even bytes beyond a gap
// would extend the flow (RFC 9001 §4.1.3). Retain the old bytes for
// overlap checks until the packet space is discarded.
func (s *handshakeSpace) finishInput() error {
	r := s.recv.ring
	if r.readOff != r.highOff {
		return TransportCloseError{Code: ProtocolViolation}
	}
	s.inputDone = true
	r.scratch, r.holes = nil, nil
	return nil
}

// SpaceDiscarded reports whether the flight has retired an Initial or Handshake
// packet number space. The opening owner can then release its corresponding
// read key. Other packet number spaces return false.
func (f *HandshakeFlight) SpaceDiscarded(space PacketNumberSpace) bool {
	return space <= PNSpaceHandshake && f.space[space].discarded
}

// DiscardSpace retires the level's keys, CRYPTO obligations and congestion
// charge. A live host attempt still needs its target result and buffer return.
func (f *HandshakeFlight) DiscardSpace(space PacketNumberSpace) {
	if space > PNSpaceHandshake || f.space[space].discarded {
		return
	}
	s := &f.space[space]
	s.retireCrypto(f.cc)
	*s = handshakeSpace{discarded: true}
	if f.space[0].discarded && f.space[1].discarded {
		f.tx.paceWait = false
	}
	if c := f.closing; c != nil {
		bit := uint8(1 << space)
		c.levels &^= bit
		c.due &^= bit
		c.covered &^= bit
	}
	if space == PNSpaceInitial {
		f.retryToken = nil
		f.version = versionFinished
	}
	if f.early.space == space {
		f.early.data = f.early.inline[:0]
		f.early.wholePacket = false
	}
	f.backoff = 0
	if space == PNSpaceHandshake {
		f.peerValidated = true
	}
}

func (s *handshakeSpace) retireCrypto(cc *NewReno) {
	for i := range s.receipts {
		if r := &s.receipts[i]; r.flight {
			cc.bytesInFlight -= r.Size
		}
	}
	cc.limitedFlight = min(cc.limitedFlight, cc.bytesInFlight)
	clear(s.data)
	*s = handshakeSpace{key: s.key, discarded: s.discarded, pn: s.pn, recoveryStart: s.recoveryStart}
}

func (f *HandshakeFlight) fail(err error) error {
	if f.err == nil {
		f.err = err
		f.DiscardSpace(PNSpaceInitial)
		f.DiscardSpace(PNSpaceHandshake)
		if f.application != nil {
			f.application.stop(err)
		}
	}
	return f.err
}

// Receive processes one authenticated Initial or Handshake payload. The owner
// checks the connection, path, datagram size and packet protection first.
// When a packet or version reply must await a local send result, subsequent
// packets are dropped. The input buffer can be reused immediately on every
// return. The flight copies the pending packet or its unprocessed suffix,
// including payloads larger than the default send size.
func (f *HandshakeFlight) Receive(space PacketNumberSpace, pn int64, payload []byte, now time.Time) error {
	if f.closing != nil {
		f.Service(now)
	}
	if f.err != nil {
		return f.err
	}
	if space > PNSpaceHandshake || pn < 0 || pn > MaxVarint || len(payload) > maxProtectedPacketSize-16 {
		return ErrPacketHeader
	}
	if f.application != nil && f.application.expireIdle(now) {
		return ErrIdleTimeout
	}
	s := &f.space[space]
	if f.inputHeld() || s.discarded || !s.pn.RecordRecv(pn) {
		return nil
	}
	f.version = versionFinished
	// A full first Handshake send retires Initial. A proven zero leaves
	// this packet admissible, even if it carries the peer's close.
	waitForKeys := space == PNSpaceInitial && f.tx.phase == datagramPublished && f.sendsClientHandshake()
	if waitForKeys || f.closing == nil && f.tx.idle.needsResult(now) {
		e := &f.early
		e.space, e.pn, e.at, e.wholePacket = space, pn, now, true
		e.data = append(e.data[:0], payload...)
		return nil
	}
	return f.processInput(space, pn, payload, now)
}

func (f *HandshakeFlight) inputHeld() bool {
	return f.version == versionAwaitingSend || len(f.early.data) != 0 || f.early.wholePacket || f.application != nil && f.application.early.held()
}

func (f *HandshakeFlight) processInput(space PacketNumberSpace, pn int64, payload []byte, now time.Time) error {
	if c := f.closing; c != nil {
		if c.draining {
			return c.cause
		}
		if fr, ok := closingFrame(payload, false); ok {
			return f.receiveClose(&fr, now)
		}
		if space == PNSpaceHandshake {
			f.amp.Validate()
			if f.role == ServerRole {
				f.DiscardSpace(PNSpaceInitial)
			}
		}
		c.heard(now)
		return nil
	}
	if len(payload) == 0 {
		return f.reject(ProtocolViolation, payload, now)
	}
	if space == PNSpaceHandshake {
		f.amp.Validate()
	}
	return f.frames(space, pn, payload, now, false)
}

func (f *HandshakeFlight) frames(space PacketNumberSpace, pn int64, payload []byte, now time.Time, eliciting bool) error {
	s := &f.space[space]
	for len(payload) > 0 {
		if payload[0] == byte(FramePadding) {
			payload = payload[1:]
			continue
		}
		fr, n, err := ParseFrame(payload)
		if err != nil {
			return f.reject(FrameEncodingError, payload, now)
		}
		switch fr.Type {
		case FrameACK, FrameACKECN:
			af, err := fr.parsedACKFrame(f.ackRanges[:])
			if err != nil {
				return f.reject(FrameEncodingError, payload, now)
			}
			p := f.output.packet[space]
			if f.tx.phase == datagramPublished && p.size != 0 && AckContains(&af, p.pn) {
				e := &f.early
				e.space, e.pn, e.at, e.eliciting = space, pn, now, eliciting
				e.data = append(e.data[:0], payload...)
				return nil
			}
			if !f.acknowledge(space, &af, now) {
				return f.reject(ProtocolViolation, payload, now)
			}
		case FrameCrypto:
			if !streamDataRangeOK(fr.Offset, uint64(len(fr.Data))) {
				return f.reject(FrameEncodingError, payload, now)
			}
			if s.inputDone && len(fr.Data) != 0 && fr.Offset+uint64(len(fr.Data)) > s.recv.ReadOffset() {
				return f.reject(ProtocolViolation, payload, now)
			}
			if err := s.recv.Write(fr.Offset, fr.Data); err != nil {
				if err == ErrOverlap {
					return f.reject(ProtocolViolation, payload, now)
				}
				return f.reject(CryptoBufferExceeded, payload, now)
			}
			eliciting = true
		case FramePing:
			eliciting = true
		case FramePadding:
		case FrameConnectionClose:
			return f.receiveClose(&fr, now)
		default:
			return f.reject(ProtocolViolation, payload, now)
		}
		payload = payload[n:]
	}
	s.ack.OnPacketReceived(pn, eliciting, now)
	f.tx.idle.received(now)
	if eliciting {
		s.ackEpoch++
		s.ack.OnImmediateACK()
	}
	// A deferred ACK reaches this point only after its host send result.
	if space == PNSpaceHandshake && f.role == ServerRole {
		f.DiscardSpace(PNSpaceInitial)
	}
	return nil
}
