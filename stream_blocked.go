// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// DATA_BLOCKED belongs to the connection. A second writer can sustain
// the same report after the first resets. Once the last writer leaves,
// new demand at the same limit must have its own report.
func (r *packetRecovery) finishDemand() {
	r.waiting--
	if r.waiting == 0 {
		r.retireReport(&r.dataReport)
	}
}

func (s *Scheduler) dataBlocked() bool {
	return s.recovery.waiting != 0 && s.conn.SendFlowCtrl.Available() == 0
}

func (s *Scheduler) byteReportsDue() bool {
	r := s.recovery
	return r.blocked.head != nil || s.dataBlocked() && r.dataReport.Observe()
}

func (s *Scheduler) renewByteReport() {
	r := s.recovery
	if s.dataBlocked() {
		r.dataReport = 0
	} else {
		// Successful publication rotates this writer to the back.
		r.reported.head.move(&r.blocked)
	}
}

// Each blocked writer lends its runnable links to exactly one queue.
// Selection moves only the prefix that fits. A change of stream limit or
// a reset can withdraw any member while the host owns the packet.
func (s *Scheduler) writeByteReports(pb *PacketBuilder) int {
	r := s.recovery
	n := 0
	if s.dataBlocked() && r.dataReport.Observe() && pb.writeLimit(FrameDataBlocked, s.conn.SendFlowCtrl.MaxData()) {
		r.dataReport = selectedReport
		n++
	}
	for w := r.blocked.head; w != nil; w = r.blocked.head {
		st := w.stream
		if !pb.writeStreamControl(FrameStreamDataBlocked, uint64(st.ID), st.SendMaxData) {
			break
		}
		w.move(&r.selected)
		n++
	}
	return n
}

// A full send covers surviving selections. Abandonment returns those
// writers to the front, ahead of later arrivals, in their original order.
func (r *packetRecovery) settleBlockedWriters(limits *sentLimits) {
	if limits == nil {
		r.blocked.prepend(&r.selected)
		return
	}
	for w := r.selected.head; w != nil; w = r.selected.head {
		w.move(&r.reported)
		limits.add(w.stream, &w.report)
	}
}

func (q *writerQueue) prepend(src *writerQueue) {
	if src.head == nil {
		return
	}
	for w := src.head; w != nil; w = w.links[allWriters].next {
		w.queue = q
	}
	if q.head != nil {
		q.head.links[allWriters].prev = src.tail
		src.tail.links[allWriters].next = q.head
	} else {
		q.tail = src.tail
	}
	q.head, *src = src.head, writerQueue{}
}
