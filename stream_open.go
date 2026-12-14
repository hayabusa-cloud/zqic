// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"code.hybscloud.com/iox"
	"code.hybscloud.com/tempo"
)

// SetPeerStreamWindow sets how many peer-initiated streams of kind may
// remain open at once. Call it on the owner with [StreamBidi] or [StreamUni].
// The first call replaces automatic increases on STREAMS_BLOCKED for that
// direction. Retiring a stream makes room for another within the window.
//
// Increasing the window queues any new credit immediately. Reducing it,
// even to zero, preserves credit already advertised or successfully sent
// by an outstanding host attempt. To start closed, also set the matching
// initial stream count to zero in the local transport parameters.
//
// A window above [MaxStreamsLimit] returns [ErrStreamLimit]. An invalid kind
// or a closing connection returns [ErrInvalidTransition].
func (f *ApplicationFlight) SetPeerStreamWindow(kind StreamType, window uint64) error {
	c := f.conn
	if kind > StreamUni || c.applicationClosed() {
		return ErrInvalidTransition
	}
	if window > MaxStreamsLimit {
		return ErrStreamLimit
	}
	g := &c.Scheduler.maxStreams[kind]
	limit, pending := g.limit, g.pending
	g.managed, g.window = true, window
	g.resize(c.localMaxStreams[kind])
	if pending != g.pending || g.pending && limit != g.limit {
		c.route.wake()
	}
	return nil
}

// StreamAvailable checks credit for [ApplicationFlight.OpenStream] with
// [StreamBidi] or [ApplicationFlight.OpenUniStream] with [StreamUni].
// It returns nil when credit is available and reserves no stream ID.
//
// At the peer's limit it returns [iox.ErrWouldBlock]. A non-nil wake asks
// the peer for credit and runs once on this owner when the limit increases.
// It can open a stream and register again. Each type has one callback.
// Calling again replaces it. A nil wake withdraws it and any pending request.
// Connection close retires both waits without calling them.
//
// Exhausting the stream ID space returns [ErrStreamLimit]. An invalid type
// or a closing connection returns [ErrInvalidTransition].
func (f *ApplicationFlight) StreamAvailable(kind StreamType, wake func()) error {
	c := f.conn
	if kind > StreamUni || c.applicationClosed() {
		return ErrInvalidTransition
	}
	count := c.Streams.local[kind]
	if count.next < count.limit {
		return nil
	}
	if count.next == MaxStreamsLimit {
		return ErrStreamLimit
	}
	r := c.Scheduler.recovery
	w := &r.open[kind]
	if wake == nil {
		// This report may be the only reason for a parked pacing wake.
		if w.due() {
			c.route.resume()
		}
		r.takeStreamWait(kind)
		return iox.ErrWouldBlock
	}
	first := w.wake == nil
	w.wake = wake
	if first {
		c.route.wake()
	}
	return iox.ErrWouldBlock
}

func (m *StreamMap) raiseLimit(kind StreamType, limit uint64) {
	count := &m.local[kind]
	if limit <= count.limit {
		return
	}
	count.limit = limit
	if c := m.conn; c != nil {
		if wake := c.Scheduler.recovery.takeStreamWait(kind); wake != nil {
			wake()
		}
	}
}

// A wait lasts for one value of the peer's limit. The flight has one draft
// and one packet number space for these reports. An ACK leaves the wait live.
type streamWait struct {
	wake   func()
	report streamReport
}

func (w *streamWait) due() bool { return w.wake != nil && w.report.Observe() }

func (r *packetRecovery) reportsDue() bool {
	return r.open[StreamBidi].due() || r.open[StreamUni].due()
}

// Zero means due. Selection starts a new report history. A full host send
// gives the report a carrier, encoded as the packet number plus one.
type streamReport int64

const selectedReport streamReport = -1

type reportFeedback struct{ from, to streamReport }

func (r streamReport) Observe() bool { return r == 0 }

func (r streamReport) Step(e reportFeedback) streamReport {
	if r == e.from {
		return e.to
	}
	return r
}

func (r *packetRecovery) takeStreamWait(kind StreamType) func() {
	w := &r.open[kind]
	if w.wake == nil {
		return nil
	}
	r.retireReport(&w.report)
	wake := w.wake
	w.wake = nil
	return wake
}

func (r *packetRecovery) writeBlockedStreams(pb *PacketBuilder, m *StreamMap) int {
	n := 0
	for i := range r.open {
		w := &r.open[i]
		if w.due() && pb.writeLimit(FrameStreamsBlockedBidi+FrameType(i), m.local[i].limit) {
			w.report = selectedReport
			n++
		}
	}
	return n
}

func (r *packetRecovery) retireReport(report *streamReport) {
	if *report == selectedReport {
		r.withdrawn = true
	}
	*report = 0
}

// A grant can retire one selection and its callback can already be waiting
// again. Settle only the surviving selections, restoring them on abandonment.
func (r *packetRecovery) settleReports(from, to streamReport) {
	e := reportFeedback{from, to}
	r.dataReport = r.dataReport.Step(e)
	bidi, uni := &r.open[StreamBidi].report, &r.open[StreamUni].report
	if *bidi != from && *uni != from {
		return
	}
	*bidi, *uni = tempo.Both(*bidi, *uni).Step(e).Parts()
}
