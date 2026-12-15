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

// RaiseReceiveWindow lets the peer send up to window bytes beyond the
// connection's released byte count. A larger window queues MAX_DATA.
// Smaller or equal requests leave the window unchanged. A window above
// [MaxVarint] returns [ErrVarintTooLarge]. A closing connection returns
// [ErrInvalidTransition].
func (f *ApplicationFlight) RaiseReceiveWindow(window uint64) error {
	c := f.conn
	if c.applicationClosed() {
		return ErrInvalidTransition
	}
	if window > MaxVarint {
		return ErrVarintTooLarge
	}
	if window > c.recvWindow {
		c.recvWindow = window
		c.updateConnCredit(true)
		c.route.wake()
	}
	return nil
}

// RaiseStreamReceiveWindow increases an open receive window relative to
// the stream's read offset. An owner can call it from OnStream, including
// for an earlier stream implicitly opened by the same peer. A larger window
// queues MAX_STREAM_DATA even when the initial window was zero.
// An increase from zero reserves the configured receive capacity.
// With positive initial credit, the first increase on a peer stream
// reserves that capacity if it precedes any payload, FIN or reset.
// Smaller or equal requests have no effect. An unavailable direction returns
// [ErrInvalidTransition]. A window above [ApplicationConfig.StreamBufferSize]
// returns [ErrOutOfWindow].
func (f *ApplicationFlight) RaiseStreamReceiveWindow(id StreamID, window uint64) error {
	c := f.conn
	st, ok := c.lookupReceive(id)
	if !ok || st != nil && !st.canGrantCredit() {
		return ErrInvalidTransition
	}
	if window > uint64(c.recvBufferSize) {
		return ErrOutOfWindow
	}
	if st == nil {
		if window <= c.initialReceiveWindow(id) {
			return nil
		}
		st = c.materializeStream(id)
	}
	if window > st.recvWindow {
		if st.recvMode == recvPending || st.recvWindow == 0 {
			c.reserveStreamReceive(st, c.recvBufferSize)
			st.recvMode = recvNormal
		}
		st.recvWindow = window
		c.updateStreamCredit(st, true)
		c.route.wake()
	}
	return nil
}

// Slide a fixed receive window when at least half its capacity has been
// returned. A blocked peer can use a smaller increase immediately.
func creditDue(current, target, window uint64, force bool) bool {
	return target > current && (force || target-current >= max(1, window/2))
}

func (c *Conn) nextConnLimit() uint64 {
	return c.recvWindow + min(c.recvReleased, MaxVarint-c.recvWindow)
}

func (c *Conn) updateConnCredit(force bool) {
	target := c.nextConnLimit()
	if creditDue(c.FlowCtrl.MaxData(), target, c.recvWindow, force || c.Scheduler.maxDataPending || c.FlowCtrl.Available() == 0) {
		c.Scheduler.EnqueueMaxData(target)
	}
}

func (st *Stream) canGrantCredit() bool {
	return st != nil && st.RecvState == StreamRecvRecv && (st.recvMode == recvNormal || st.recvMode == recvPending)
}

func (st *Stream) nextStreamLimit() uint64 {
	return min(uint64(MaxVarint), st.RecvRing.ReadOffset()+st.recvWindow)
}

func (c *Conn) updateStreamCredit(st *Stream, force bool) {
	if !st.canGrantCredit() || !c.Scheduler.acceptsFrames() {
		return
	}
	target := st.nextStreamLimit()
	if c.Scheduler.hasStreamGrant(st) || creditDue(st.RecvMaxData, target, st.recvWindow, force || st.RecvCredit >= st.RecvMaxData) {
		c.Scheduler.queueStreamGrant(st, target)
	}
}

// Provision an implicitly opened receive direction only when the owner asks
// to grant it credit. Each absolute grant must fit the unread ring window.
func (c *Conn) prepareStreamGrant(sid StreamID, limit uint64) *Stream {
	st, ok := c.lookupReceive(sid)
	if !ok {
		return nil
	}
	if st != nil {
		if !st.canGrantCredit() || st.RecvRing == nil || limit > st.RecvRing.ReadOffset()+uint64(len(st.RecvRing.buf)) {
			return nil
		}
		return st
	}
	if limit > uint64(c.recvBufferSize) {
		return nil
	}
	return c.materializeStream(sid)
}

func (c *Conn) retryLostCredit(path uint64, packets []int64) {
	if c.maxDataCarrier.lostOn(path, packets) {
		// A replacement is already due. Include small returns whether
		// they preceded the loss report or followed it.
		c.Scheduler.EnqueueMaxData(max(c.FlowCtrl.MaxData(), c.nextConnLimit()))
	}
	if c.pathLimitCarrier.lostOn(path, packets) {
		c.Scheduler.EnqueueMaxPathID(c.localMaxPathID)
	}
	for i, carrier := range c.streamCountCarrier {
		if carrier.lostOn(path, packets) && c.Scheduler.acceptsFrames() {
			g := &c.Scheduler.maxStreams[i]
			g.lost = true
			g.enqueue(c.localMaxStreams[i])
		}
	}
}
