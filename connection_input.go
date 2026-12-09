// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"encoding/binary"
	"net/netip"
	"slices"
	"time"
)

// OnPacketReceived processes an incoming QUIC packet's frames.
// It updates stream state, flow control, and ACK tracking.
func (c *Conn) OnPacketReceived(pn int64, frames []ParsedFrame, now time.Time) {
	c.OnPathPacketReceived(0, pn, frames, now)
}

// OnPathPacketReceived dispatches an authenticated, eligible Application packet
// in the receiving path's number space. The path named by a PATH_ACK may differ.
func (c *Conn) OnPathPacketReceived(pathID uint64, pn int64, frames []ParsedFrame, now time.Time) {
	if c.State == ConnDraining || c.State == ConnClosed {
		return
	}
	state, ack := &c.PNState, c.AckMgr
	p := c.managedPath(pathID)
	if p == nil && (pathID != 0 || c.PathMgr != nil) {
		return
	}
	if pathID != 0 {
		state, ack = &p.pn, &p.ack
	}
	if c.State == ConnClosing {
		if f := peerCloseFrame(frames); f != nil && state.RecordRecv(pn) {
			c.receivePeerClose(f.Type, f.ErrorCode, f.Reason)
		}
		return
	}
	if !state.RecordRecv(pn) {
		return
	}
	if pathID == 0 && ack != nil && ack.remoteSeq == 0 {
		// An owner may install a fresh manager after parameter negotiation.
		ack.maxAckDelay = c.localMaxAckDelay
	}

	ackEliciting := false
	for i := range frames {
		f := &frames[i]
		ft := f.Type
		// RFC 9000 §13.2: ACK, PADDING, CONNECTION_CLOSE, APPLICATION_CLOSE are not ack-eliciting
		if ft != FrameACK && ft != FrameACKECN && ft != FramePathACK && ft != FramePathACKECN && ft != FramePadding && ft != FrameConnectionClose && ft != FrameApplicationClose {
			ackEliciting = true
		}
		c.processFrame(f, now, p, ack)
		if c.closing() {
			if cl := c.Scheduler.close; cl != nil && c.closeCause == nil {
				// A caller-supplied projection can lack a representable wire type.
				if ft <= MaxVarint {
					cl.trigger = uint64(ft)
				}
				c.notifyClose(TransportCloseError{Code: TransportError(cl.errorCode)}, cl.errorCode, nil)
			}
			if c.State == ConnClosing {
				if peer := peerCloseFrame(frames[i+1:]); peer != nil {
					c.receivePeerClose(peer.Type, peer.ErrorCode, peer.Reason)
				}
			}
			return
		}
	}
	if ack != nil {
		ack.OnPacketReceived(pn, ackEliciting, now)
		if p != nil && p.Status == PathAbandoned {
			ack.OnImmediateACK()
		}
	}
}

func peerCloseFrame(frames []ParsedFrame) *ParsedFrame {
	for i := range frames {
		f := &frames[i]
		if f.Err == nil && (f.Type == FrameConnectionClose || f.Type == FrameApplicationClose) {
			return f
		}
	}
	return nil
}

func (c *Conn) receivePeerClose(typ FrameType, code uint64, reason []byte) {
	if c.enterDraining() {
		c.notifyClose(wireCloseError(code, typ == FrameApplicationClose, true), code, reason)
	}
}

func (c *Conn) enterDraining() bool {
	state, err := ConnTransition(c.State, EventClose)
	if err != nil {
		return false
	}
	c.State = state
	c.Scheduler.discardOutput()
	return true
}

func (c *Conn) notifyClose(cause error, code uint64, reason []byte) {
	if c.closeCause != nil {
		return
	}
	c.closeCause = cause
	if c.handler != nil {
		c.handler.OnConnectionClose(&c.State, code, slices.Clip(reason))
	}
}

// ParsedFrame holds a parsed frame type and its data for Conn processing.
type ParsedFrame struct {
	Type     FrameType
	StreamID uint64
	Offset   uint64
	Data     []byte
	Fin      bool
	// DatagramHeaderLen counts the encoded type and optional Length. Zero
	// selects their shortest encoding for a caller-constructed DATAGRAM.
	DatagramHeaderLen uint8
	Err               error

	// ACK-specific
	AckFrame      *AckFrame
	AckFrameValue AckFrame
	HasAckFrame   bool

	// Flow control
	MaxData       uint64
	MaxStreamData uint64

	// RESET_STREAM / STOP_SENDING / RESET_STREAM_AT
	ErrorCode uint64
	FinalSize uint64
	Reason    []byte

	// ACK frequency extension
	AckFreq      *AckFreqFrame
	AckFreqValue AckFreqFrame
	HasAckFreq   bool

	// Connection ID management
	Sequence    uint64
	RetirePrior uint64
	ResetToken  [16]byte
}

func (f *ParsedFrame) ackFrame() *AckFrame {
	if f.AckFrame != nil {
		return f.AckFrame
	}
	if f.HasAckFrame {
		return &f.AckFrameValue
	}
	return nil
}

func (f *ParsedFrame) ackFrequency() *AckFreqFrame {
	if f.AckFreq != nil {
		return f.AckFreq
	}
	if f.HasAckFreq {
		return &f.AckFreqValue
	}
	return nil
}

func (c *Conn) processFrame(f *ParsedFrame, now time.Time, receiving *Path, ack *AckManager) {
	if f.Err != nil {
		c.closeWithTransportError(FrameEncodingError)
		return
	}

	switch {
	case f.Type == FrameACK || f.Type == FrameACKECN:
		if af := f.ackFrame(); af != nil {
			if p := c.initialPath(); p != nil || c.PathMgr == nil {
				c.onACK(af, now, p)
			}
		}

	case f.Type == FrameStream || f.Type == FrameStream+1 ||
		f.Type == FrameStream+2 || f.Type == FrameStream+3 ||
		f.Type == FrameStream+4 || f.Type == FrameStream+5 ||
		f.Type == FrameStream+6 || f.Type == FrameStream+7:
		c.onStreamData(f)

	case f.Type == FrameResetStream:
		// Peer aborted the stream — mark as reset, notify H3 layer.
		sid := StreamID(f.StreamID)
		st := c.recvStream(sid)
		if st == nil {
			return
		}
		if !c.acceptResetFields(st, f.FinalSize, f.ErrorCode) || !c.introduceStream(st) {
			return
		}
		if c.receiveSettled(st) {
			break // already closed/reset — ignore duplicate
		}
		st.FinalSize = f.FinalSize
		c.resetRecvStream(st, f.ErrorCode)

	case f.Type == FrameResetStreamAt:
		// draft-ietf-quic-reliable-stream-reset: data up to ReliableSize must
		// be delivered before the reset takes effect. Offset carries ReliableSize.
		sid := StreamID(f.StreamID)
		if f.Offset > f.FinalSize {
			c.closeWithTransportError(FrameEncodingError)
			return
		}
		st := c.recvStream(sid)
		if st == nil {
			return
		}
		if !c.acceptResetFields(st, f.FinalSize, f.ErrorCode) || !c.introduceStream(st) {
			return
		}
		if c.receiveSettled(st) {
			break // already closed/reset — ignore duplicate
		}
		if st.ReliableSizeKnown && f.Offset > st.ReliableSize {
			break // reliable size increases are ignored
		}
		st.FinalSize = f.FinalSize
		st.ReliableSize = f.Offset // Offset carries ReliableSize
		st.ReliableSizeKnown = true
		st.ResetErrorKnown = true
		st.ResetErrorCode = f.ErrorCode
		if st.RecvState < StreamRecvSizeKnown {
			st.RecvState = StreamRecvSizeKnown
		}
		c.deliverStreamData(sid, st)

	case f.Type == FrameStopSending:
		if f.StreamID > MaxVarint || f.ErrorCode > MaxVarint {
			c.closeWithTransportError(FrameEncodingError)
			return
		}
		st := c.sendControlStream(StreamID(f.StreamID))
		if st == nil || st.stopReceived {
			return
		}
		st.stopReceived = true
		c.resetSend(st, f.ErrorCode)
		if c.handler != nil && !st.h3Rejected {
			c.handler.OnStopSending(&c.State, StreamID(f.StreamID), f.ErrorCode)
		}

	case f.Type == FrameMaxData:
		c.SendFlowCtrl.Update(max(c.SendFlowCtrl.MaxData(), f.MaxData))

	case f.Type == FrameMaxStreamData:
		if st := c.sendControlStream(StreamID(f.StreamID)); st != nil {
			st.SendMaxData = max(st.SendMaxData, f.MaxStreamData)
			st.SendMaxDataKnown = true
		}

	case f.Type == FrameConnectionClose || f.Type == FrameApplicationClose:
		c.receivePeerClose(f.Type, f.ErrorCode, f.Reason)

	case f.Type == FrameHandshakeDone || f.Type == FrameNewToken:
		// RFC 9000 §§19.7, 19.20: these frames are server-to-client only.
		if c.initiator == StreamInitServer {
			c.closeWithTransportError(ProtocolViolation)
		} else if f.Type == FrameHandshakeDone {
			c.confirmed = true
		} else if len(f.Data) == 0 {
			c.closeWithTransportError(FrameEncodingError)
		} else {
			c.Token = append(c.Token[:0], f.Data...)
		}

	case f.Type == FrameCrypto:
		dataLen := uint64(len(f.Data))
		if dataLen > MaxVarint || f.Offset > MaxVarint-dataLen {
			c.closeWithTransportError(FrameEncodingError)
			return
		}
		if err := c.CryptoSt.Write(f.Offset, f.Data); err != nil {
			c.closeForCryptoWriteError(err)
			return
		}

	case f.Type == FramePing:
		// ACK-eliciting; handled by ACK scheduling below

	case f.Type == FrameNewConnectionID:
		if f.RetirePrior > f.Sequence {
			c.closeWithTransportError(FrameEncodingError)
			return
		}
		cid, err := NewConnID(f.Data)
		if err != nil || cid.Len() == 0 {
			c.closeWithTransportError(FrameEncodingError)
			return
		}
		var retired [8]uint64
		nRetired, err := c.RemoteCIDs.receive(f.Sequence, f.RetirePrior, cid, f.ResetToken, c.localActiveCIDLimit, &retired)
		if err != nil {
			switch err {
			case ErrCIDSetFull:
				c.closeWithTransportError(ConnectionIDLimitError)
			case errCIDSequenceConflict:
				c.closeWithTransportError(ProtocolViolation)
			default:
				c.closeWithTransportError(InternalError)
			}
			return
		}
		if !c.queueRemoteRetireConnectionIDs(&retired, nRetired) ||
			c.RemoteCIDs.retired.contains(f.Sequence) && !c.queueRemoteRetireConnectionID(f.Sequence) {
			c.closeWithTransportError(ConnectionIDLimitError)
			return
		}

		if c.CIDRot != nil && c.RemoteCIDs.retired.contains(c.CIDRot.CurrentSeq()) {
			c.CIDRot.Rotate()
		}

	case f.Type == FrameRetireConnectionID:
		if !c.LocalCIDs.issued(f.Sequence) {
			c.closeWithTransportError(ProtocolViolation)
			return
		}
		// RFC 9000 §19.16: retire the local CID with this sequence number.
		retired := c.LocalCIDs.Retire(f.Sequence)
		if retired {
			c.Scheduler.forgetLocalCID(f.Sequence)
			c.issueReplacementCID()
		}
		// Trigger CID rotation if the retired CID was active.
		if retired && c.CIDRot != nil && c.CIDRot.NeedsRotation() {
			if !c.rotateCIDAndRetireOld() {
				return
			}
		}

	case f.Type == FramePathChallenge:
		// RFC 9000 §19.17: respond with PATH_RESPONSE echoing the 8-byte data.
		// CVE-2023-49295: bound outstanding PATH_RESPONSE to prevent DoS.
		if len(f.Data) >= 8 {
			var id uint64
			owner := c.Migration
			if receiving != nil {
				id = receiving.PathID
			}
			if id != 0 {
				owner = nil
			}
			if receiving == nil || receiving.Status != PathAbandoned {
				c.Scheduler.enqueuePathResponse(f.Data[:8], id, owner)
			}
		}

	case f.Type == FramePathResponse:
		// RFC 9000 §19.18: validate against pending challenge
		if len(f.Data) >= 8 {
			if receiving != nil && receiving.PathID != 0 {
				receiving.OnPathResponse([8]byte(f.Data), now)
			} else {
				c.validatePathResponse(f.Data[:8])
			}
		}

	case f.Type == FrameDatagram || f.Type == FrameDatagramLen:
		header := max(int(f.DatagramHeaderLen), datagramHeaderSize(f.Type, len(f.Data)))
		if uint64(header)+uint64(len(f.Data)) > c.localDatagramLimit {
			c.closeWithTransportError(ProtocolViolation)
			return
		}
		if c.handler != nil {
			c.handler.OnDatagram(&c.State, slices.Clip(f.Data))
		}

	case f.Type == FramePathAbandon:
		if c.PathMgr != nil {
			c.abandonPath(f.StreamID, now)
		}

	case f.Type == FramePathStatusAvailable || f.Type == FramePathStatusBackup:
		if c.PathMgr != nil {
			p := c.peerFeedbackPath(f.StreamID)
			if p != nil {
				p.updateStatus(f.Sequence, f.Type == FramePathStatusAvailable)
			}
		}

	case f.Type == FrameMaxStreamsBidi:
		// RFC 9000 §19.11: peer raises bidirectional stream limit.
		if f.StreamID > MaxStreamsLimit {
			c.closeWithTransportError(FrameEncodingError)
			return
		}
		c.Streams.SetMaxBidi(f.StreamID)

	case f.Type == FrameMaxStreamsUni:
		// RFC 9000 §19.11: peer raises unidirectional stream limit.
		if f.StreamID > MaxStreamsLimit {
			c.closeWithTransportError(FrameEncodingError)
			return
		}
		c.Streams.SetMaxUni(f.StreamID)

	case f.Type == FrameStreamsBlockedBidi || f.Type == FrameStreamsBlockedUni:
		// A blocked report can request more streams at the issued limit.
		if f.StreamID > MaxStreamsLimit {
			c.closeWithTransportError(FrameEncodingError)
			return
		}
		if f.StreamID == MaxStreamsLimit {
			return
		}
		limit := min(f.StreamID+16, MaxStreamsLimit)
		if f.Type == FrameStreamsBlockedBidi && f.StreamID == c.localMaxStreamsBidi {
			c.Scheduler.EnqueueMaxStreamsBidi(limit)
		} else if f.Type == FrameStreamsBlockedUni && f.StreamID == c.localMaxStreamsUni {
			c.Scheduler.EnqueueMaxStreamsUni(limit)
		}

	case f.Type == FrameDataBlocked:
		if f.MaxData >= c.FlowCtrl.MaxData() {
			c.updateConnCredit(true)
		}

	case f.Type == FrameStreamDataBlocked:
		if st := c.recvStream(StreamID(f.StreamID)); st != nil && c.introduceStream(st) {
			if f.MaxData >= st.RecvMaxData {
				c.updateStreamCredit(st, true)
			}
		}

	case f.Type == FrameMaxPathID:
		if f.MaxData > MaxPathIDLimit || f.MaxData < c.initialPeerPathID {
			c.closeWithTransportError(ProtocolViolation)
			return
		}
		c.peerMaxPathID = max(c.peerMaxPathID, f.MaxData)

	case f.Type == FramePathsBlocked:
		if f.MaxData > MaxPathIDLimit {
			c.closeWithTransportError(ProtocolViolation)
			return
		}
		if f.MaxData == c.localMaxPathID && f.MaxData < MaxPathIDLimit {
			c.Scheduler.EnqueueMaxPathID(min(f.MaxData+4, uint64(MaxPathIDLimit)))
		}

	case f.Type == FramePathACK || f.Type == FramePathACKECN:
		if p := c.peerFeedbackPath(f.StreamID); p != nil {
			if af := f.ackFrame(); af != nil {
				c.onPathACK(p, af, now)
			}
		}

	case f.Type == FrameACKFrequency:
		if af := f.ackFrequency(); ack != nil && af != nil {
			if _, code := ack.onAckFrequency(*af); code != 0 {
				c.closeWithTransportError(code)
			}
		}

	case f.Type == FrameImmediateACK:
		if ack != nil {
			ack.OnImmediateACK()
		}

	case f.Type == FrameObservedAddressIPv4 || f.Type == FrameObservedAddressIPv6:
		if c.AddrObs != nil && len(f.Data) > 0 {
			isIPv6 := f.Type == FrameObservedAddressIPv6
			var oa ObservedAddress
			oa.Sequence = f.Sequence
			if isIPv6 && len(f.Data) >= 18 {
				addr := netip.AddrFrom16([16]byte(f.Data[:16]))
				port := binary.BigEndian.Uint16(f.Data[16:18])
				oa.Addr = netip.AddrPortFrom(addr, port)
				c.AddrObs.OnObservedAddress(oa)
			} else if !isIPv6 && len(f.Data) >= 6 {
				addr := netip.AddrFrom4([4]byte(f.Data[:4]))
				port := binary.BigEndian.Uint16(f.Data[4:6])
				oa.Addr = netip.AddrPortFrom(addr, port)
				c.AddrObs.OnObservedAddress(oa)
			}
		}
	}
}

func (c *Conn) closeForCryptoWriteError(err error) {
	switch err {
	case ErrOutOfWindow, ErrGapOverflow:
		c.closeWithTransportError(CryptoBufferExceeded)
	case ErrOverlap:
		c.closeWithTransportError(ProtocolViolation)
	default:
		c.closeWithTransportError(InternalError)
	}
}
