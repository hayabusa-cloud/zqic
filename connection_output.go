// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "time"

// Tick builds and returns an outgoing packet if there is data pending.
// Returns the packet bytes and the packet number, or nil if nothing to send.
// ACK-only output may proceed at a full congestion window. Returned bytes
// borrow the connection's buffer until the next Tick. Construction commits
// the written frames; the caller owns publication and any retry of this output.
func (c *Conn) Tick(now time.Time) ([]byte, int64) {
	return c.TickPath(0, now)
}

// TickPath services connection timers and builds plaintext output on the chosen
// path. Before validation, only a queued PATH_RESPONSE can be sent there.
// The owner enforces the path amplification limit and datagram padding.
// Tick is shorthand for path zero. Both calls borrow the same output buffer.
func (c *Conn) TickPath(pathID uint64, now time.Time) ([]byte, int64) {
	return c.TickPathWithLimit(pathID, now, MaxDatagramSize)
}

// TickPathWithLimit is TickPath with a maximum plaintext payload size in
// bytes, including all frames. The packet owner reserves header and protection
// overhead before calling. A nonpositive limit services due timers without
// numbering a packet. Positive limits are capped at MaxDatagramSize.
func (c *Conn) TickPathWithLimit(pathID uint64, now time.Time, maxPayload int) ([]byte, int64) {
	if c.State == ConnDraining || c.State == ConnClosed {
		return nil, -1
	}
	if c.State != ConnClosing {
		c.serviceLossTimers(now)
	}
	limit := min(maxPayload, MaxDatagramSize)
	if limit <= 0 {
		return nil, -1
	}
	p := c.managedPath(pathID)
	if p == nil && (pathID != 0 || c.PathMgr != nil) {
		return nil, -1
	}
	pn, tracker := c.nextPN, &c.Tracker
	var cc CongestionController = c.Congestion
	if pathID != 0 {
		pn, tracker, cc = p.pn.LargestSent, p.sent, p.cc
	}
	if pn > MaxVarint {
		return nil, -1
	}
	c.builder.Reset()
	c.builder.maxSize = limit
	if c.State == ConnClosing {
		if p != nil && p.Status == PathAbandoned && c.PathMgr.Active() != nil {
			return nil, -1
		}
		if c.Scheduler.buildConnectionClose(&c.builder) == 0 {
			return nil, -1
		}
		return c.builder.Bytes(), c.nextPacketNumber(p)
	}
	if p != nil && p.Status == PathAbandoned || cc == nil || tracker == nil {
		return nil, -1
	}

	c.builder.carrier = packetCarrier{pathID, pn + 1}
	budget := min(limit, cc.CongestionWindow()-flightBytes(cc, tracker))
	var ackEliciting bool
	if p != nil && !p.IsValidated() {
		c.builder.maxSize = budget
		if !tracker.canTrack() || !c.Scheduler.writePathResponse(&c.builder) {
			return nil, -1
		}
		ackEliciting = true
	} else {
		ackEliciting = c.buildValidatedPayload(pathID, now, budget, tracker.canTrack())
		if c.builder.Written() == 0 {
			return nil, -1
		}
	}
	c.nextPacketNumber(p)
	if ackEliciting {
		size := c.builder.Written()
		tracker.trackSent(SentPacket{PacketNumber: pn, TimeSent: now, Size: size, AckEliciting: true, Space: PNSpaceApplication}, cc)
	} else {
		tracker.recordACKOnly(pn, now)
		if pathID == 0 && p != nil && p.sent != nil {
			p.sent.recordACKOnly(pn, now)
		}
	}
	c.flushStreamCredit()
	return c.builder.Bytes(), pn
}

// buildValidatedPayload reports whether the frames written elicit an ACK.
func (c *Conn) buildValidatedPayload(pathID uint64, now time.Time, budget int, canTrack bool) bool {
	c.Streams.gc(c)
	c.flushStreamCredit()
	c.writeDueACKs(pathID, now)
	if !c.Scheduler.Pending() {
		return false
	}
	ack := &c.Scheduler.ack
	if budget <= c.builder.Written() || !canTrack || ack.pending && AckFrameSize(ack.frame) > budget-c.builder.Written() {
		c.Scheduler.buildACK(&c.builder)
		return false
	}
	c.builder.maxSize = budget
	if r := c.Scheduler.recovery; r.retries > 0 && r.retryFirst {
		r.retryFirst = false
		if r.writeRetries(&c.builder, c) > 0 {
			return true
		}
	}
	_, ackEliciting := c.Scheduler.buildPacket(&c.builder, c)
	return ackEliciting
}

func flightBytes(cc CongestionController, tracker *SentPacketTracker) int {
	if meter, ok := cc.(interface{ BytesInFlight() int }); ok {
		return meter.BytesInFlight()
	}
	bytes := 0
	for _, sp := range tracker.Pending() {
		bytes += sp.Size
	}
	return bytes
}

func (c *Conn) nextPacketNumber(p *Path) int64 {
	if p != nil && p.PathID != 0 {
		return p.pn.NextSend()
	}
	pn := c.nextPN
	c.nextPN++
	c.PNState.LargestSent = c.nextPN
	if p != nil {
		p.pn.LargestSent = c.nextPN
	}
	return pn
}
