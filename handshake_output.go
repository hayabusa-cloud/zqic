// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"encoding/binary"
	"math"
	"time"

	"code.hybscloud.com/iox"
)

type handshakePacket struct {
	pn            int64
	size, padding int
	lo, hi        uint64
	ack           AckFrame
	ackEpoch      uint64
	hasACK, ping  bool
	probe         bool
	probeEpoch    uint64
}

func (p *handshakePacket) eliciting() bool { return p.hi > p.lo || p.ping }
func (p *handshakePacket) inFlight() bool  { return p.eliciting() || p.padding > 0 }
func (p *handshakePacket) ordinary() bool  { return p.inFlight() && !p.probe }

type handshakeOutput struct {
	packet [2]handshakePacket
	peer   ConnID
	size   int
}

// PreparedHandshake names the shared sealed-datagram handle for a handshake flight.
type PreparedHandshake = PreparedDatagram

// HandshakeAttempt names the host attempt for a handshake flight.
type HandshakeAttempt = DatagramAttempt

// Prepare seals at most one Initial and one Handshake packet directly into dst.
// On success dst[:n] is one immutable UDP datagram. Refusal leaves source bytes
// pending. Supply at least 1200 bytes for any Initial that requires padding.
// Client Initials carry the accepted Retry token. If the token and header
// leave no room for the next due CRYPTO byte in 1200 bytes, Prepare returns
// ErrDatagramTooLarge.
func (f *HandshakeFlight) Prepare(dst []byte, now time.Time) (PreparedHandshake, int, error) {
	f.Service(now)
	return f.prepare(dst, now)
}

func (f *HandshakeFlight) prepare(dst []byte, now time.Time) (PreparedHandshake, int, error) {
	if f.err != nil {
		return PreparedHandshake{}, 0, f.err
	}
	if f.tx.phase != 0 || f.application != nil && f.application.tx.phase != 0 {
		return PreparedHandshake{}, 0, iox.ErrWouldBlock
	}
	capacity := int(min(uint64(MaxDatagramSize), f.amp.available()))
	room := min(len(dst), capacity)
	f.tx.paceWait = false
	var o handshakeOutput
	if c := f.closing; c != nil {
		if c.draining {
			return PreparedHandshake{}, 0, c.cause
		}
		o = f.planClose(room)
	} else {
		var err error
		o, err = f.planOutput(room, true)
		if err != nil {
			return PreparedHandshake{}, 0, err
		}
		paced := f.cc.deferSend(now)
		if paced && o.inFlight() {
			// Unpadded ACKs and an armed PTO can still use this datagram.
			o, err = f.planOutput(room, false)
			if err != nil {
				return PreparedHandshake{}, 0, err
			}
			f.tx.paceWait = !o.inFlight()
		} else if paced && room < capacity {
			// A fresh draft at the pacing deadline can fit more, including
			// an Initial with mandatory padding. Keep the path allowance.
			full, err := f.planOutput(capacity, true)
			if err != nil {
				return PreparedHandshake{}, 0, err
			}
			f.tx.paceWait = full.packet[0].ordinary() || full.packet[1].ordinary()
		}
	}
	if o.size == 0 {
		return PreparedHandshake{}, 0, iox.ErrWouldBlock
	}
	if f.tx.id == math.MaxUint64 {
		return PreparedHandshake{}, 0, f.fail(TransportCloseError{Code: InternalError})
	}
	at := 0
	for i := range o.packet {
		p := &o.packet[i]
		if p.size == 0 {
			continue
		}
		end := at + p.size
		if err := f.seal(PacketNumberSpace(i), p, dst[at:end:end]); err != nil {
			return PreparedHandshake{}, 0, f.fail(err)
		}
		at = end
	}
	f.output = o
	f.tx.closing, f.tx.levels = f.closing, o.levels()
	return f.tx.prepare(o.size, o.packet[0].eliciting() || o.packet[1].eliciting(), now), o.size, nil
}

func (o *handshakeOutput) inFlight() bool { return o.packet[0].inFlight() || o.packet[1].inFlight() }

func (o *handshakeOutput) levels() uint8 {
	var mask uint8
	for i := range o.packet {
		if o.packet[i].size != 0 {
			mask |= 1 << i
		}
	}
	return mask
}

func (f *HandshakeFlight) planClose(room int) handshakeOutput {
	o := handshakeOutput{peer: f.peerCID}
	c := f.closing
	body := closeFrameHeaderSize(uint64(c.transportCode()), VarintLen(c.trigger), 0)
	// Give the strongest available level first claim on the budget.
	for _, space := range [...]PacketNumberSpace{PNSpaceHandshake, PNSpaceInitial} {
		if c.due&(1<<space) == 0 {
			continue
		}
		size := f.overhead(space) + body
		padding := 0
		if space == PNSpaceInitial && f.role == ClientRole {
			padding = max(0, MaxDatagramSize-o.size-size)
		}
		if o.size+size+padding > room {
			continue
		}
		o.packet[space] = handshakePacket{pn: f.space[space].pn.LargestSent, size: size + padding, padding: padding}
		o.size += size + padding
	}
	return o
}

func (f *HandshakeFlight) planOutput(room int, ordinary bool) (handshakeOutput, error) {
	window := f.cc.remainingWindow()
	o := handshakeOutput{peer: f.peerCID}
	initial := f.plan(PNSpaceInitial, room, window, ordinary || f.space[0].probe)
	if f.retryToken != nil && initial.hi == initial.lo && !f.initialByteFits(f.peerCID, len(f.retryToken), MaxVarint-1) {
		s := &f.space[PNSpaceInitial]
		if off, data := s.due(s.probe); len(data) > 0 && !f.initialByteFits(f.peerCID, len(f.retryToken), off) {
			return o, ErrDatagramTooLarge
		}
	}
	o.packet[0] = initial
	used := 0
	if initial.ordinary() {
		used = initial.size
	}
	allowHandshake := ordinary || f.space[1].probe
	o.packet[1] = f.plan(PNSpaceHandshake, room-initial.size, window-used, allowHandshake)
	o.size = initial.size + o.packet[1].size
	if initial.size > 0 && (f.role == ClientRole || initial.eliciting()) && o.size < MaxDatagramSize {
		pad := MaxDatagramSize - o.size
		charge := initial.size + pad
		if p := &o.packet[1]; p.ordinary() {
			charge += p.size
		}
		if room >= MaxDatagramSize && (initial.probe || ordinary && charge <= window && f.space[0].hasReceiptRoom()) {
			o.packet[0].size += pad
			o.packet[0].padding = pad
			o.size += pad
		} else {
			// A server can still send an unpadded Initial ACK. A Handshake
			// packet can travel alone when the Initial cannot be admitted.
			o.packet[0] = handshakePacket{}
			if f.role == ServerRole {
				o.packet[0] = f.plan(PNSpaceInitial, room, 0, false)
			}
			o.packet[1] = f.plan(PNSpaceHandshake, room-o.packet[0].size, window, allowHandshake)
			o.size = o.packet[0].size + o.packet[1].size
		}
	}
	return o, nil
}

// The four-byte packet number supplies the complete header protection sample
// even for an ACK-only payload. Length uses a legal two-byte varint.
func (f *HandshakeFlight) overhead(space PacketNumberSpace) int {
	return openingOverhead(space, f.peerCID, f.localCID, len(f.retryToken))
}

func openingOverhead(space PacketNumberSpace, peer, local ConnID, tokenLen int) int {
	n := 1 + 4 + 1 + peer.Len() + 1 + local.Len() + 2 + 4 + 16
	if space == PNSpaceInitial {
		n += VarintLen(uint64(tokenLen)) + tokenLen
	}
	return n
}

func (f *HandshakeFlight) plan(space PacketNumberSpace, room, window int, allowData bool) handshakePacket {
	s := &f.space[space]
	header := f.overhead(space)
	if s.key == nil || room <= header {
		return handshakePacket{}
	}
	p := handshakePacket{pn: s.pn.LargestSent}
	if s.ack.pending > 0 {
		af := s.ack.AckFrame(0)
		if n := AckFrameSize(af); n > 0 && header+n <= room {
			p.ack, p.ackEpoch, p.hasACK, p.size = af, s.ackEpoch, true, header+n
		}
	}
	if !allowData || !s.probe && !s.hasReceiptRoom() {
		return p
	}
	if !s.probe {
		room = min(room, window)
	}
	body := room - max(header, p.size)
	if body <= 0 {
		return p
	}
	lo, data := s.due(s.probe)
	n := cryptoPayloadFit(lo, len(data), body)
	if n > 0 {
		p.lo, p.hi = lo, lo+uint64(n)
		p.size = max(header, p.size) + CryptoFrameSize(lo, n)
	} else if s.probe {
		p.ping = true
		p.size = max(header, p.size) + 1
	}
	p.probe = s.probe && p.eliciting()
	p.probeEpoch = s.probeEpoch
	return p
}

func (s *handshakeSpace) due(probe bool) (uint64, []byte) {
	start := max(s.base, s.nextDue)
	if probe {
		start = s.base
	}
	for off := start; off < s.end; off++ {
		i := s.index(off)
		if s.carrier[i] != 0 && (!probe || s.carrier[i] < 0) {
			continue
		}
		n := 1
		limit := min(len(s.data)-i, int(s.end-off), MaxDatagramSize)
		for n < limit && (s.carrier[i+n] == 0 || probe && s.carrier[i+n] > 0) {
			n++
		}
		if !probe {
			s.nextDue = off
		}
		return off, s.data[i : i+n]
	}
	if !probe {
		s.nextDue = s.end
	}
	return 0, nil
}

func writeOpeningHeader(dst []byte, space PacketNumberSpace, peer, local ConnID, token []byte) int {
	first := byte(0xc3)
	if space == PNSpaceHandshake {
		first = 0xe3
	}
	b := append(dst[:0], first, 0, 0, 0, 1, byte(peer.Len()))
	b = append(b, peer.b[:peer.len]...)
	b = append(b, byte(local.Len()))
	b = append(b, local.b[:local.len]...)
	if space == PNSpaceInitial {
		b = AppendVarint(b, uint64(len(token)))
		b = append(b, token...)
	}
	off := len(b) + 2
	binary.BigEndian.PutUint16(dst[len(b):], uint16(len(dst)-off)|0x4000)
	return off
}

func (f *HandshakeFlight) seal(space PacketNumberSpace, p *handshakePacket, dst []byte) error {
	off := writeOpeningHeader(dst, space, f.peerCID, f.localCID, f.retryToken)
	pos := off + 4
	if c := f.closing; c != nil {
		body := dst[pos : len(dst)-16]
		pb := PacketBuilder{buf: body, maxSize: len(body)}
		if !pb.writeTransportClose(uint64(c.transportCode()), c.trigger, nil) {
			return ErrInvalidTransition
		}
		pos += pb.Written()
	}
	if p.hasACK {
		pos += EncodeAckFrame(dst[pos:], p.ack)
	}
	s := &f.space[space]
	if p.hi > p.lo {
		i := s.index(p.lo)
		pos += EncodeCryptoFrame(dst[pos:], p.lo, s.data[i:i+int(p.hi-p.lo)])
	}
	if p.ping {
		dst[pos] = byte(FramePing)
		pos++
	}
	clear(dst[pos : len(dst)-16])
	if _, err := s.key.Seal(dst[:len(dst)-16], off, uint64(p.pn)); err != nil {
		return err
	}
	if space == PNSpaceInitial && p.pn == 0 && f.role == ClientRole {
		f.originalDCID = f.peerCID
	}
	s.pn.NextSend()
	return nil
}

func (f *HandshakeFlight) sendEligible() bool {
	if f.err != nil || f.output.peer != f.peerCID || !f.amp.CanSend(uint64(f.output.size)) {
		return false
	}
	if c := f.closing; c != nil {
		return f.tx.closing == c && f.tx.levels&c.due == f.tx.levels
	}
	charge := 0
	for i := range f.output.packet {
		part := &f.output.packet[i]
		s := &f.space[i]
		if part.size != 0 && (s.discarded || part.pn < s.recoveryStart) {
			return false
		}
		currentProbe := part.probe && s.probe && part.probeEpoch == s.probeEpoch
		if part.inFlight() && !currentProbe {
			if !s.hasReceiptRoom() {
				return false
			}
			charge += part.size
		}
	}
	return charge == 0 || !f.cc.deferSend(f.tx.at) && charge <= f.cc.remainingWindow()
}

func (f *HandshakeFlight) sendInterval(size int) time.Duration {
	if f.closing != nil || !f.output.inFlight() {
		return 0
	}
	return f.cc.sendInterval(f.loss, size)
}

func (f *HandshakeFlight) abandonSend() {
	for i := range f.output.packet {
		part := &f.output.packet[i]
		if part.size > 0 && f.closing == nil && !f.space[i].discarded {
			f.space[i].skipped.add(part.pn)
		}
	}
	f.output = handshakeOutput{}
}

func (f *HandshakeFlight) sendsClientHandshake() bool {
	p := &f.output.packet[PNSpaceHandshake]
	return f.role == ClientRole && p.size > 0 && p.pn >= f.space[PNSpaceHandshake].recoveryStart
}

func (f *HandshakeFlight) commitSend(at time.Time, written int) {
	f.lastPeer, f.sentPeer = f.output.peer, true
	f.amp.RecordSent(uint64(written))
	if f.version == versionAwaitingSend {
		f.fail(ErrNoCompatibleVersion)
	}
	// RFC 9001 §4.9.1 ties client Initial key discard to a Handshake
	// packet actually sent. Publication alone can still resolve as unsent.
	if f.sendsClientHandshake() {
		f.DiscardSpace(PNSpaceInitial)
	}
	if f.closing != nil || f.err != nil {
		f.output = handshakeOutput{}
		return
	}
	if f.version == versionUnsent && f.output.packet[PNSpaceInitial].size > 0 && f.output.peer == f.originalDCID {
		f.version = versionSent
	}
	f.cc.paceSent(at, f.tx.interval)
	for i := range f.output.packet {
		s := &f.space[i]
		if p := &f.output.packet[i]; p.size > 0 && !s.discarded && p.pn >= s.recoveryStart {
			f.commit(PacketNumberSpace(i), p, at)
		}
	}
	f.output = handshakeOutput{}
}

func (f *HandshakeFlight) resumeInput() error {
	if f.version == versionAwaitingSend {
		// Only a proven zero can still have a provisional reply at this point.
		f.version = versionUnsent
	}
	if e := &f.early; len(e.data) > 0 || e.wholePacket {
		data := e.data
		e.data = e.data[:0]
		if e.wholePacket {
			e.wholePacket = false
			if f.application != nil && f.application.expireIdle(e.at) {
				return ErrIdleTimeout
			}
			return f.processInput(e.space, e.pn, data, e.at)
		}
		if err := f.frames(e.space, e.pn, data, e.at, e.eliciting); err != nil {
			return err
		}
	}
	if f.application != nil {
		return f.application.resumeApplicationInput()
	}
	return f.err
}

func (f *HandshakeFlight) failSend() error {
	f.output = handshakeOutput{}
	return f.fail(TransportCloseError{Code: InternalError})
}
