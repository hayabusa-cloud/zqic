// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"
	"slices"
	"time"
)

// ACK and PATH_ACK(0) cover both Tick output and owner-built path-zero packets.
func (c *Conn) onACK(af *AckFrame, now time.Time, p *Path) bool {
	if af.LargestAcked >= c.nextPN {
		c.closeWithTransportError(ProtocolViolation)
		return false
	}
	writers := c.Scheduler.recovery.acknowledge(0, af, c)
	ack := c.Tracker.settleACK(af, c.pathFirstPN, now, c.Congestion, c.oldPathLoss, p)
	if p != nil && p.sent != nil {
		extra := p.sent.settleACK(af, c.pathFirstPN, now, p.cc, c.oldPathLoss, p)
		if extra.largest {
			ack.at, ack.largest = extra.at, true
		}
		ack.eliciting = ack.eliciting || extra.eliciting
	}
	c.largestAckedPN = max(c.largestAckedPN, af.LargestAcked)
	c.PNState.RecordAck(af.LargestAcked)
	if p != nil {
		p.pn.RecordAck(af.LargestAcked)
	}

	// Update RTT from the largest newly-acked packet (RFC 9002 §5.3)
	if ack.largest && ack.eliciting && !now.Before(ack.at) {
		c.Loss.UpdateRTT(c.peerACKDelay(af.AckDelay), now.Sub(ack.at))
		c.Congestion.OnRTTUpdate(c.Loss.SmoothedRTT(), c.Loss.MinRTT())
		if p != nil {
			p.smoothedRTT, p.minRTT = c.Loss.SmoothedRTT(), c.Loss.MinRTT()
			if p.cc != nil && p.cc != c.Congestion {
				p.cc.OnRTTUpdate(p.smoothedRTT, p.minRTT)
			}
		}
	}

	c.detectLoss(now)
	notifyStreamWriters(writers)
	return ack.eliciting
}

func (c *Conn) peerACKDelay(encoded int64) time.Duration {
	limit := time.Duration(math.MaxInt64)
	// A server confirms when TLS completes. An established client can still
	// be waiting for HANDSHAKE_DONE when it receives a 1-RTT ACK.
	if c.confirmed || c.initiator == StreamInitServer && c.State == ConnEstablished {
		limit = c.peerMaxAckDelay
	}
	return decodeACKDelay(encoded, c.peerAckExponent, limit)
}

func decodeACKDelay(encoded int64, exponent uint8, limit time.Duration) time.Duration {
	unit := time.Microsecond << exponent
	if encoded > int64(limit/unit) {
		return limit
	}
	return time.Duration(encoded) * unit
}

func (c *Conn) detectLoss(now time.Time) {
	p := c.initialPath()
	lostPNs, deadline, armed := c.Loss.detectLoss(c.Tracker.Pending(), c.largestAckedPN, now, c.oldPathLoss)
	c.nextLoss, c.lossArmed = deadline, armed
	if len(lostPNs) > 0 {
		c.Tracker.settleLost(lostPNs, c.pathFirstPN, now, c.Congestion, c.oldPathLoss, p)
		c.lostInformation(0, lostPNs)
	}
	if p != nil && p.sent != nil && p.sent.Len() > 0 {
		lost, deadline, armed := c.Loss.detectLoss(p.sent.Pending(), c.largestAckedPN, now, c.oldPathLoss)
		p.sent.settleLost(lost, c.pathFirstPN, now, p.cc, c.oldPathLoss, p)
		if armed && (!c.lossArmed || deadline.Before(c.nextLoss)) {
			c.nextLoss, c.lossArmed = deadline, true
		}
	}
}

func (c *Conn) lostInformation(path uint64, lost []int64) {
	slices.Sort(lost)
	c.Scheduler.recovery.lost(path, lost)
	c.retryLostCredit(path, lost)
}

func packetWasLost(lost []int64, pn int64) bool {
	if pn < 0 {
		return false
	}
	_, found := slices.BinarySearch(lost, pn)
	return found
}

// SetACKDelayExponents installs the local and peer transport parameter values.
// Both default to three. Values above twenty are rejected together.
func (c *Conn) SetACKDelayExponents(local, peer uint64) bool {
	if local > 20 || peer > 20 {
		return false
	}
	c.localAckExponent, c.peerAckExponent = uint8(local), uint8(peer)
	return true
}

// SetPeerMaxACKDelay installs the peer's max_ack_delay transport parameter
// in milliseconds. It defaults to 25 and applies after handshake confirmation.
func (c *Conn) SetPeerMaxACKDelay(milliseconds uint64) bool {
	if milliseconds >= 1<<14 {
		return false
	}
	c.peerMaxAckDelay = time.Duration(milliseconds) * time.Millisecond
	return true
}

// ScheduleACK enqueues an ACK with delay already in encoded wire units.
func (c *Conn) ScheduleACK(largest int64, delay int64) {
	if c.closing() {
		return
	}
	af := AckFrame{
		LargestAcked:  largest,
		AckDelay:      delay,
		FirstAckRange: 0,
	}
	af.setRange(0, ResolvedRange{Largest: largest, Smallest: largest})
	c.Scheduler.EnqueueACK(af)
}
