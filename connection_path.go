// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"slices"
	"time"
)

type duePathACK struct {
	index int
	by    time.Time
}

func (c *Conn) pathAckManager(p *Path) *AckManager {
	if p.PathID == 0 {
		return c.AckMgr
	}
	return &p.ack
}

func (c *Conn) writeDueACKs(carrier uint64, now time.Time) {
	pm := c.PathMgr
	if pm == nil {
		if c.AckMgr != nil && c.AckMgr.ShouldACK(now) {
			c.writeAutoACK(c.AckMgr, 0, false, now)
		}
		return
	}
	// Eligibility can be immediate. Rank eligible epochs by the last time
	// they can be serviced within their advertised maximum delay.
	due := pm.ackOrder[:0]
	for step := range pm.paths {
		i := (pm.ackStart + step) % len(pm.paths)
		if am := c.pathAckManager(pm.paths[i]); am != nil && am.ShouldACK(now) {
			due = append(due, duePathACK{i, am.epochStart.Add(am.maxAckDelay)})
		}
	}
	slices.SortStableFunc(due, func(a, b duePathACK) int { return a.by.Compare(b.by) })
	for _, d := range due {
		p := pm.paths[d.index]
		pathACK := p.PathID != 0 || carrier != 0 || pm.grants == c
		if c.writeAutoACK(c.pathAckManager(p), p.PathID, pathACK, now) {
			pm.ackStart = d.index + 1
		}
	}
}

func (c *Conn) writeAutoACK(am *AckManager, subject uint64, pathACK bool, now time.Time) bool {
	af := am.ackFrame(now, c.localAckExponent)
	if pathACK {
		if !c.builder.WritePathACK(subject, af) {
			return false
		}
	} else {
		// The current automatic ACK supersedes a queued ordinary snapshot.
		if c.builder.draft == nil {
			c.Scheduler.ack.pending = false
		}
		if !c.builder.WriteACK(af) {
			return false
		}
	}
	if d := c.builder.draft; d != nil {
		d.autoACK, d.ackEpoch, d.ackLargest = true, am.revision, af.LargestAcked
	} else {
		am.ACKSent(now)
	}
	return true
}

func (c *Conn) managedPath(id uint64) *Path {
	if id == 0 {
		return c.initialPath()
	}
	if c.PathMgr == nil {
		return nil
	}
	p := c.PathMgr.Get(id)
	if p != nil && p.conn != c {
		p.conn = c
		p.ack.maxAckDelay = c.localMaxAckDelay
	}
	return p
}

func (c *Conn) peerFeedbackPath(id uint64) *Path {
	if c.PathMgr != nil && c.PathMgr.grants == c && id > c.localMaxPathID {
		c.closeWithTransportError(ProtocolViolation)
		return nil
	}
	return c.managedPath(id)
}

func (c *Conn) onPathACK(p *Path, af *AckFrame, now time.Time) {
	if p.PathID == 0 {
		c.onACK(af, now, p)
		return
	}
	if af.LargestAcked >= p.pn.LargestSent {
		c.closeWithTransportError(ProtocolViolation)
		return
	}
	writers := c.Scheduler.recovery.acknowledge(p.PathID, af, c)
	p.onACK(af, now, c.peerACKDelay(af.AckDelay))
	notifyStreamWriters(writers)
}

// Tick and owner-built packets share the initial path's number space.
func (c *Conn) initialPath() *Path {
	if c.PathMgr == nil {
		return nil
	}
	p := c.PathMgr.Get(0)
	if p != nil && p.conn != c {
		c.nextPN = max(c.nextPN, p.pn.LargestSent)
		p.pn.LargestSent, c.PNState.LargestSent = c.nextPN, c.nextPN
		c.largestAckedPN = max(c.largestAckedPN, p.pn.LargestAcked)
		c.PNState.RecordAck(c.largestAckedPN)
		if p.lossArmed && (!c.lossArmed || p.lossAt.Before(c.nextLoss)) {
			c.nextLoss, c.lossArmed = p.lossAt, true
		}
		p.lossAt, p.lossArmed = time.Time{}, false
		if c.Loss.firstRTT && !p.loss.firstRTT {
			c.Loss = *p.loss
		}
		p.conn, p.loss = c, &c.Loss
	}
	return p
}

// LossDeadline returns the earliest armed loss or path-retirement deadline.
// Either Tick or TickPath services all due paths, including when no output is ready.
func (c *Conn) LossDeadline() (time.Time, bool) {
	return c.nextDeadline(time.Time{}, false)
}

// NextDeadline returns the earliest time to service an Application-space ACK,
// time-threshold loss or path retirement. Supply the owner's current time.
// Work already due returns now. The boolean is false when no such timer is armed.
// Query again after receiving packets or building output. A due ACK needs a
// validated sending path with enough plaintext space. While waiting for output
// capacity, use LossDeadline to keep servicing loss and retirement.
func (c *Conn) NextDeadline(now time.Time) (time.Time, bool) {
	at, armed := c.nextDeadline(now, true)
	if armed && at.Before(now) {
		return now, true
	}
	return at, armed
}

func (c *Conn) nextDeadline(now time.Time, includeACK bool) (time.Time, bool) {
	if c.closing() {
		return time.Time{}, false
	}
	next, armed := c.nextLoss, c.lossArmed
	consider := func(at time.Time, active bool) {
		if active && (!armed || at.Before(next)) {
			next, armed = at, true
		}
	}
	if c.PathMgr == nil {
		if includeACK && c.AckMgr != nil {
			consider(c.AckMgr.deadline(now))
		}
		return next, armed
	}
	for _, p := range c.PathMgr.paths {
		consider(p.lossAt, p.lossArmed)
		consider(p.retireAt, p.retiring)
		if includeACK {
			if ack := c.pathAckManager(p); ack != nil {
				consider(ack.deadline(now))
			}
		}
	}
	return next, armed
}

func (c *Conn) serviceLossTimers(now time.Time) {
	if c.lossArmed && !now.Before(c.nextLoss) {
		c.detectLoss(now)
	}
	if c.PathMgr == nil {
		return
	}
	for i := 0; i < len(c.PathMgr.paths); {
		p := c.PathMgr.paths[i]
		if p.lossArmed && !now.Before(p.lossAt) {
			p.detectLoss(now)
		}
		if p.retiring && !now.Before(p.retireAt) {
			c.retirePathFlight(p, now)
			c.PathMgr.remove(p.PathID)
			continue
		}
		i++
	}
}

func (c *Conn) retirePathFlight(p *Path, now time.Time) {
	discharge := func(t *SentPacketTracker, cc CongestionController, first int64, old map[int64]time.Time) {
		if t == nil {
			return
		}
		lost := p.loss.lost[:0]
		for _, sp := range t.Pending() {
			lost = append(lost, sp.PacketNumber)
		}
		t.settleLost(lost, first, now, cc, old, nil)
		if len(lost) != 0 {
			c.lostInformation(p.PathID, lost)
		}
	}
	if p.PathID == 0 {
		discharge(&c.Tracker, c.Congestion, c.pathFirstPN, c.oldPathLoss)
		discharge(p.sent, p.cc, c.pathFirstPN, c.oldPathLoss)
		c.nextLoss, c.lossArmed = time.Time{}, false
	} else {
		discharge(p.sent, p.cc, 0, nil)
	}
}

func (c *Conn) abandonPath(id uint64, now time.Time) {
	pm := c.PathMgr
	if pm.retired.contains(id) {
		return
	}
	p := c.managedPath(id)
	if p == nil {
		if id > c.localMaxPathID {
			c.closeWithTransportError(ProtocolViolation)
			return
		}
		p = pm.add(id, nil) // the peer can abandon an unused ID
	}
	pm.retired.add(id, id+1)
	p.Abandon()
	p.retiring = true
	// The peer's negotiated delay is below 2^14 milliseconds.
	p.retireAt = threePTOsAfter(now, p.loss.PTO()).Add(3 * c.peerMaxAckDelay)
	for i := 0; i < c.Scheduler.nPathResponses; {
		response := c.Scheduler.pathResponses[i]
		if response.path != id {
			i++
			continue
		}
		if response.owner != nil {
			response.owner.ResponseSent()
		}
		c.Scheduler.removePathResponse(i)
	}
	if id == 0 {
		c.Scheduler.pathChPending = false
		if c.AckMgr != nil {
			c.AckMgr.OnImmediateACK()
		}
	} else {
		p.ack.OnImmediateACK()
	}
	if pm.activeID == id {
		var backup *Path
		for _, other := range pm.paths {
			if !other.IsValidated() {
				continue
			}
			backup = other
			if other.Status == PathAvailable {
				break
			}
		}
		if backup == nil {
			c.retirePathFlight(p, now)
			c.closeWithTransportError(NoViablePath)
			return
		}
		pm.activeID = backup.PathID
	}
	if c.Scheduler.abandonTail == nil {
		c.Scheduler.abandonHead = p
	} else {
		c.Scheduler.abandonTail.abandonNext = p
	}
	c.Scheduler.abandonTail = p
}

// PathIDLimits returns the current locally issued and peer-issued grants, in order.
func (c *Conn) PathIDLimits() (local, peer uint64) { return c.localMaxPathID, c.peerMaxPathID }

// SendPathChallenge initiates path validation by sending PATH_CHALLENGE data.
func (c *Conn) SendPathChallenge(data [8]byte) {
	if c.closing() {
		return
	}
	c.pathChallenge = data
	c.pathPending = true
	c.pathValidated = false
	c.Scheduler.EnqueuePathChallenge(data)
}

// PathValidated returns true if the last PATH_CHALLENGE was answered correctly.
func (c *Conn) PathValidated() bool {
	return c.pathValidated
}

func (c *Conn) validatePathResponse(data []byte) {
	if !c.pathPending || len(data) < 8 {
		return
	}
	if [8]byte(data[:8]) == c.pathChallenge {
		c.pathValidated = true
		c.pathPending = false
		if c.Migration != nil && c.Migration.OnPathResponse(c.pathChallenge) {
			// BeginProbe identified a new path. A plain validation keeps the active path.
			c.freezePathDeadlines(&c.Tracker)
			if p := c.initialPath(); p != nil {
				if p.sent != nil {
					c.freezePathDeadlines(p.sent)
				}
				p.validationRTT, p.minValidationRTT = 0, 0
				p.olia = oliaHistory{}
				if cc, ok := p.cc.(*NewReno); ok && cc != c.Congestion {
					cc.Reset()
				}
			}
			c.pathFirstPN = c.nextPN
			packetThreshold, timeThreshold := c.Loss.PacketThreshold, c.Loss.TimeThreshold
			c.Loss = *NewLossDetector()
			c.Loss.PacketThreshold, c.Loss.TimeThreshold = packetThreshold, timeThreshold
			c.Congestion.Reset()
			if c.CIDRot != nil {
				c.rotateCIDAndRetireOld()
			}
		}
	}
}

func (c *Conn) freezePathDeadlines(tracker *SentPacketTracker) {
	for _, sp := range tracker.Pending() {
		if sp.PacketNumber >= c.pathFirstPN {
			if c.oldPathLoss == nil {
				c.oldPathLoss = make(map[int64]time.Time)
			}
			c.oldPathLoss[sp.PacketNumber] = sp.TimeSent.Add(c.Loss.LossDelay())
		}
	}
}
