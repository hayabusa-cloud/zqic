// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package zqic

import (
	"errors"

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
// done receives the number of bytes accepted from data and the final error.
// If grant returns false while the service and writer are open, done receives
// [ErrAppendDenied]. Bytes accepted by this or earlier writes keep their offsets.
// Closing or resetting the writer settles its suffix with io.ErrClosedPipe.
// Aborting the connection wakes parked appends and supplies their terminal
// cause. A service that stops before completion supplies its own error.
//
// A refusal to enqueue returns immediately without taking data or calling done.
// If the service has reached its append limit or any copy of w has a pending
// request, Append returns iox.ErrWouldBlock. The callback can append to w again.
// Serialize other writes to that stream if this append must remain contiguous.
func (s *Service) Append(w StreamWriter, data []byte, grant cove.Req[StreamWriter], done func(int, error)) error {
	if err := s.Err(); err != nil {
		return err
	}
	if done == nil || w.state == nil || w.state.flight.conn.route.ep != s.endpoint {
		return ErrInvalidTransition
	}
	if err := w.state.checkWrite(len(data)); err != nil {
		return err
	}
	if len(s.appends) >= s.limit || w.state.appendPending {
		return iox.ErrWouldBlock
	}
	if err := s.driver.Wake(); err != nil {
		return err
	}
	_, pending := takt.Step(kont.ExprPerform(appendBytes{}))
	s.appends = append(s.appends, &serviceAppend{
		writer: w, ref: w.state.flight.conn.route, data: data,
		grant: grant, pending: pending, done: done,
	})
	w.state.appendPending = true
	return nil
}

type appendBytes struct{ kont.Phantom[struct{}] }

// The accepted count is the only write history needed to locate the suffix.
type appendOffset int

func (o appendOffset) Step(n int) appendOffset { return o + appendOffset(n) }
func (o appendOffset) Observe() int            { return int(o) }

var _ tempo.Residual[appendOffset, int, int] = appendOffset(0)

type serviceAppend struct {
	writer  StreamWriter
	ref     ConnRef
	data    []byte
	grant   cove.Req[StreamWriter]
	pending *kont.Suspension[struct{}]
	offset  appendOffset
	done    func(int, error)
}

func (a *serviceAppend) Dispatch(kont.Operation) (kont.Resumed, error) {
	// This owner turn already services output after dispatching appends.
	n, err := a.writer.state.write(a.data[a.offset.Observe():])
	a.offset = a.offset.Step(n)
	return struct{}{}, err
}

func (s *Service) appendCause(a *serviceAppend) error {
	if err := s.Err(); err != nil {
		return err
	}
	f := a.writer.state.flight
	if f.conn.route == a.ref && f.State() == ConnEstablished {
		return a.writer.state.checkWrite(0)
	}
	if err := f.Err(); err != nil {
		return err
	}
	return ErrInvalidTransition
}

func (s *Service) advanceAppend(a *serviceAppend) (accepted int, err error, parked bool) {
	if cause := s.appendCause(a); cause != nil {
		return a.offset.Observe(), cause, false
	}
	view, allowed := cove.CheckSuspension(a.writer, a.pending, a.grant)
	// Application code in the grant can end the writer, connection or service.
	if cause := s.appendCause(a); cause != nil {
		return a.offset.Observe(), cause, false
	}
	if !allowed {
		return a.offset.Observe(), ErrAppendDenied, false
	}
	_, next, err := takt.AdvanceSuspension(a, view)
	a.pending = next.Suspension
	return a.offset.Observe(), err, iox.IsWouldBlock(err)
}

func (s *Service) advanceAppends() {
	// Each entry present at the start gets at most one offer. Remove it before
	// its callback so the callback can enqueue another write on the same stream.
	for i := len(s.appends) - 1; i >= 0; i-- {
		a := s.appends[i]
		n, err, parked := s.advanceAppend(a)
		if parked {
			continue
		}
		if a.pending != nil {
			a.pending.Discard()
		}
		last := len(s.appends) - 1
		s.appends[i], s.appends[last] = s.appends[last], nil
		s.appends = s.appends[:last]
		a.writer.state.appendPending = false
		a.done(n, err)
	}
}
