// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// FlowController tracks per-stream or per-connection flow control
// credits per RFC 9000 §4.
type FlowController struct {
	maxData   uint64
	consumed  uint64
	highWater float64
}

// NewFlowController creates a flow controller with the given byte limit.
// A high-water mark strictly between zero and one sets the update threshold.
// All other values, including NaN, use 0.5.
func NewFlowController(maxData uint64, highWater float64) FlowController {
	if !(highWater > 0 && highWater < 1) {
		highWater = 0.5
	}
	return FlowController{
		maxData:   maxData,
		highWater: highWater,
	}
}

// Consume records n bytes consumed. Returns ErrFlowControl if the
// limit would be exceeded.
func (fc *FlowController) Consume(n uint64) error {
	if n > ^uint64(0)-fc.consumed {
		return ErrFlowControl
	}
	next := fc.consumed + n
	if next > fc.maxData {
		return ErrFlowControl
	}
	fc.consumed = next
	return nil
}

// ConsumeTo records the maximum received offset. It is idempotent for
// duplicate or reordered data whose end offset is below the current maximum.
func (fc *FlowController) ConsumeTo(offset uint64) error {
	if offset <= fc.consumed {
		return nil
	}
	if offset > fc.maxData {
		return ErrFlowControl
	}
	fc.consumed = offset
	return nil
}

// Available returns the remaining flow control window.
func (fc *FlowController) Available() uint64 {
	if fc.consumed >= fc.maxData {
		return 0
	}
	return fc.maxData - fc.consumed
}

// ShouldUpdate reports whether consumption has reached the high-water mark
// for the current byte limit. The hint uses float64 precision.
func (fc *FlowController) ShouldUpdate() bool {
	return float64(fc.consumed) >= float64(fc.maxData)*fc.highWater
}

// Update sets the controller's current limit. A connection queues receive
// grants through its scheduler and applies them when it numbers their frames.
func (fc *FlowController) Update(newMax uint64) uint64 {
	fc.maxData = newMax
	return fc.maxData
}

// MaxData returns the current max data limit.
func (fc *FlowController) MaxData() uint64 {
	return fc.maxData
}

// Consumed returns the current consumed byte count.
func (fc *FlowController) Consumed() uint64 {
	return fc.consumed
}

// ErrFlowControl indicates a flow control violation.
var ErrFlowControl = &connError{"zqic: flow control limit exceeded"}

// Slide a fixed receive window when at least half its capacity has been
// returned. A blocked peer can use a smaller increase immediately.
func creditDue(current, target, window uint64, force bool) bool {
	return target > current && (force || target-current >= max(1, window/2))
}

func (c *Conn) updateConnCredit(force bool) {
	window := min(c.recvWindow, uint64(MaxVarint))
	target := window + min(c.recvReleased, MaxVarint-window)
	if creditDue(c.FlowCtrl.MaxData(), target, window, force || c.Scheduler.maxDataPending || c.FlowCtrl.Available() == 0) {
		c.Scheduler.EnqueueMaxData(target)
	}
}

func (c *Conn) updateStreamCredit(st *Stream, force bool) {
	if st.RecvState != StreamRecvRecv || st.readStop != 0 {
		st.creditPending = false
		return
	}
	window := st.recvWindow
	target := min(uint64(MaxVarint), st.RecvRing.ReadOffset()+window)
	if !st.creditPending && !creditDue(st.RecvMaxData, target, window, force || st.RecvCredit >= st.RecvMaxData) {
		return
	}
	limit := max(st.RecvMaxData, target)
	st.creditPending = true
	if !c.Scheduler.EnqueueMaxStreamData(uint64(st.ID), limit) {
		c.creditQueueFull = true
	}
}

func (c *Conn) flushStreamCredit() {
	if !c.creditQueueFull || c.Scheduler.nMaxStreamData == len(c.Scheduler.maxStreamData) {
		return
	}
	c.creditQueueFull = false
	for _, st := range c.Streams.streams {
		if st.creditPending {
			c.updateStreamCredit(st, true)
		}
	}
}

// Provision an implicitly opened receive direction only when the owner asks
// to grant it credit. Each absolute grant must fit the unread ring window.
func (c *Conn) prepareStreamGrant(sid StreamID, limit uint64) bool {
	if c.closing() || sid.Type() == StreamUni && sid.Initiator() == c.initiator {
		return false
	}
	if st := c.Streams.Get(sid); st != nil {
		return st.RecvState == StreamRecvRecv && st.readStop == 0 && st.RecvRing != nil &&
			limit <= st.RecvRing.ReadOffset()+uint64(len(st.RecvRing.buf))
	}
	if c.Streams.isClosed(sid) || limit > uint64(c.recvBufferSize) {
		return false
	}
	if sid.Initiator() != c.initiator {
		opened := c.peerOpenedBidi
		if sid.Type() == StreamUni {
			opened = c.peerOpenedUni
		}
		if uint64(sid>>2) >= opened {
			return false
		}
	} else if !c.Streams.localOpened(sid) {
		return false
	}
	c.materializeStream(sid)
	return true
}

func (c *Conn) retryLostCredit(path uint64, packets []int64) {
	if c.maxDataCarrier.lostOn(path, packets) {
		c.Scheduler.EnqueueMaxData(c.FlowCtrl.MaxData())
	}
	if c.pathLimitCarrier.lostOn(path, packets) {
		c.Scheduler.EnqueueMaxPathID(c.localMaxPathID)
	}
	if c.bidiCarrier.lostOn(path, packets) {
		c.Scheduler.EnqueueMaxStreamsBidi(c.localMaxStreamsBidi)
	}
	if c.uniCarrier.lostOn(path, packets) {
		c.Scheduler.EnqueueMaxStreamsUni(c.localMaxStreamsUni)
	}
	for _, st := range c.Streams.streams {
		if st.creditCarrier.lostOn(path, packets) {
			st.creditPending = true
			c.updateStreamCredit(st, true)
		}
	}
}
