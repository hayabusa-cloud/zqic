// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package zqic

import (
	"errors"
	"io"

	"code.hybscloud.com/cove"
	"code.hybscloud.com/iox"
	"code.hybscloud.com/kont"
	"code.hybscloud.com/takt"
	"code.hybscloud.com/tempo"
)

// ErrAppendDenied means the current grant refused the unaccepted suffix.
var ErrAppendDenied = errors.New("zqic: stream append denied")

// Append queues data for writing on the service owner. The owner checks grant
// before each write attempt. A nil grant permits the write. Keep data valid
// and immutable until done runs.
//
// The service retries a blocked suffix when an acknowledgment frees space.
// Call [Service.Wake] when an external grant changes. Append leaves any
// OnWritable request from [StreamWriter.Write] or [StreamWriter.Writable] unchanged.
//
// done receives the number of bytes accepted from data and the final error.
// If grant returns false while the service and writer are open, done receives
// [ErrAppendDenied]. Bytes accepted by this or earlier writes keep their offsets.
// Closing or resetting the writer settles its suffix with io.ErrClosedPipe.
// Closing the connection settles a parked append with its [ApplicationFlight.CloseCause].
// A service that stops before completion supplies its own error.
//
// A refusal to enqueue returns immediately without taking data or calling done.
// If the service has reached its append limit or any copy of w has a pending
// request, Append returns iox.ErrWouldBlock. The callback can append to w again.
// Serialize other writes to that stream if this append must remain contiguous.
func (s *Service) Append(w StreamWriter, data []byte, grant cove.Req[StreamWriter], done func(int, error)) error {
	if err := s.Err(); err != nil {
		return err
	}
	if done == nil || w.state == nil || w.state.conn.route.ep != s.endpoint {
		return ErrInvalidTransition
	}
	if err := w.state.checkWrite(len(data)); err != nil {
		return err
	}
	if len(s.appends) >= s.limit || w.state.appendSlot != 0 {
		return iox.ErrWouldBlock
	}
	if err := s.driver.Wake(); err != nil {
		return err
	}
	s.appends = append(s.appends, serviceAppend{writer: w, data: data, grant: grant, done: done})
	w.state.appendSlot = len(s.appends)
	s.endpoint.queueAppend(w.state)
	return nil
}

type tryAppend struct{ kont.Phantom[error] }

// The accepted count is the only write history needed to locate the suffix.
type appendOffset int

func (o appendOffset) Step(n int) appendOffset { return o + appendOffset(n) }
func (o appendOffset) Observe() int            { return int(o) }

var _ tempo.Residual[appendOffset, int, int] = appendOffset(0)

type serviceAppend struct {
	writer StreamWriter
	data   []byte
	grant  cove.Req[StreamWriter]
	offset appendOffset
	done   func(int, error)
}

// The first offer is already queued. Only a blocked request needs its
// grant checked on Wake. Keep it in the prefix until completion.
func (s *Service) watchGrant(i int) {
	j := s.guarded
	if i != j {
		s.appends[i], s.appends[j] = s.appends[j], s.appends[i]
		s.appends[i].writer.state.appendSlot = i + 1
		s.appends[j].writer.state.appendSlot = j + 1
	}
	s.guarded++
}

// Fill a vacant slot and repair the writer's index before the next callback.
func (s *Service) moveAppend(to, from int) {
	if to != from {
		s.appends[to] = s.appends[from]
		s.appends[to].writer.state.appendSlot = to + 1
	}
}

func (s *Service) removeAppend(i int) {
	s.appends[i].writer.state.appendSlot = 0
	if i < s.guarded {
		s.guarded--
		s.moveAppend(i, s.guarded)
		i = s.guarded
	}
	last := len(s.appends) - 1
	s.moveAppend(i, last)
	s.appends[last] = serviceAppend{}
	s.appends = s.appends[:last]
}

func (a *serviceAppend) Dispatch(kont.Operation) (kont.Resumed, error) {
	// One ring write always returns on this turn. Its error tells the owner
	// whether the logical append must wait for another offer.
	n, err := a.writer.state.write(a.data[a.offset.Observe():])
	if n > 0 {
		a.writer.state.conn.route.resume()
	}
	a.offset = a.offset.Step(n)
	return err, nil
}

func (s *Service) appendCause(w *streamWrite) error {
	if err := s.Err(); err != nil {
		return err
	}
	// A writer stays with its original connection. Reusing an endpoint
	// slot attaches a different connection and leaves this one closed.
	if w.conn.State == ConnEstablished && w.conn.route.ep == s.endpoint {
		if w.sendClosed() {
			return io.ErrClosedPipe
		}
		return nil
	}
	if err := w.conn.CloseCause(); err != nil {
		return err
	}
	return ErrInvalidTransition
}

func (s *Service) advanceAppend(i int) (accepted int, err error, parked bool) {
	a := &s.appends[i]
	w := a.writer.state
	if cause := s.appendCause(w); cause != nil {
		return a.offset.Observe(), cause, false
	}
	if a.grant != nil {
		allowed := cove.Need(a.writer, a.grant)
		// A grant can enqueue more writers and move the slice, or close this writer.
		a = &s.appends[i]
		if cause := s.appendCause(w); cause != nil {
			return a.offset.Observe(), cause, false
		}
		if !allowed {
			return a.offset.Observe(), ErrAppendDenied, false
		}
	}
	err = takt.ExecExpr(a, kont.ExprPerform(tryAppend{}))
	return a.offset.Observe(), err, iox.IsWouldBlock(err)
}

func (s *Service) advanceAppends() {
	ep := s.endpoint
	// A full writer without a grant waits for its own release or close.
	// Shutdown owes a reply to every request.
	var n int
	if s.Err() != nil {
		n = len(s.appends)
	} else if s.checkGrants {
		n = s.guarded
		s.checkGrants = false
	}
	for i := range n {
		s.appends[i].writer.state.readyAppend()
	}
	// Detach this batch. A callback may move the table or admit another
	// request, including on a writer that has just completed.
	head := ep.readyAppend
	ep.readyAppend = nil
	for head != nil {
		w := head
		i := w.appendSlot - 1
		n, err, parked := s.advanceAppend(i)
		head, w.nextAppend = w.nextAppend, nil
		if parked {
			if i >= s.guarded && s.appends[i].grant != nil {
				s.watchGrant(i)
			}
			w.parkAppend()
			continue
		}
		done := s.appends[i].done
		s.removeAppend(i)
		done(n, err)
	}
}
