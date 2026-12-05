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
