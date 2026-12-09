// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "time"

// TLSAlertCode maps a TLS alert description to its QUIC CRYPTO_ERROR.
func TLSAlertCode(alert uint8) TransportError { return 0x100 + TransportError(alert) }

// Both flights share one physical target. A positive result covers only the
// levels published after their latest request. Repeated input during closing
// can renew a reply at most once per PTO, up to the original deadline.
type flightClose struct {
	cause                error
	trigger              uint64
	draining             bool
	levels, due, covered uint8
	until, nextReply     time.Time
	interval             time.Duration
}

func newFlightClose(now time.Time, pto time.Duration) *flightClose {
	return &flightClose{until: threePTOsAfter(now, pto), nextReply: now.Add(pto), interval: pto}
}

func (c *flightClose) heard(now time.Time) {
	if !c.draining && !now.Before(c.nextReply) && now.Before(c.until) {
		c.due, c.covered = c.levels, 0
		c.nextReply = now.Add(c.interval)
	}
}

func (c *flightClose) drain(cause error) {
	c.cause, c.draining = cause, true
	c.levels, c.due, c.covered = 0, 0, 0
}

// Initial and Handshake packets carry only transport codes (RFC 9000 §10.2.3).
func (c *flightClose) transportCode() TransportError {
	if e, ok := c.cause.(TransportCloseError); ok {
		return e.Code
	}
	return ApplicationError
}

// State returns the opening state, or the connection state after handoff.
func (f *HandshakeFlight) State() ConnState {
	if f.application != nil {
		return f.application.State()
	}
	if f.err != nil {
		return ConnClosed
	}
	if c := f.closing; c != nil {
		if c.draining {
			return ConnDraining
		}
		return ConnClosing
	}
	return ConnHandshake
}

// CloseTransport starts local closing. A TLS owner passes TLSAlertCode(alert)
// for a fatal alert. Drive Prepare and NextDeadline until the flight retires.
func (f *HandshakeFlight) CloseTransport(code TransportError, now time.Time) error {
	return f.closeTransport(code, 0, now)
}

func (f *HandshakeFlight) closeTransport(code TransportError, trigger uint64, now time.Time) error {
	if f.application != nil {
		return f.application.closeLocal(schedClose{errorCode: uint64(code), trigger: trigger}, now)
	}
	if code > MaxVarint || f.err != nil || f.closing != nil {
		return ErrInvalidTransition
	}
	c := newFlightClose(now, backedOffPTO(f.loss.PTO(), f.backoff))
	c.cause = TransportCloseError{Code: code}
	c.trigger = trigger
	f.startClosing(c)
	return nil
}

// CloseTransport starts local closing with a QUIC transport error code.
func (f *ApplicationFlight) CloseTransport(code TransportError, now time.Time) error {
	return f.closeLocal(schedClose{errorCode: uint64(code)}, now)
}

func (f *ApplicationFlight) closeLocal(frame schedClose, now time.Time) error {
	if err := f.checkActive(now); err != nil {
		return err
	}
	if !f.conn.Scheduler.enqueueClose(frame) {
		return ErrInvalidTransition
	}
	f.retireLocalClose(now, frame.reason)
	return nil
}

func (f *ApplicationFlight) retireLocalClose(now time.Time, reason []byte) {
	cl := f.conn.Scheduler.close
	f.beginRetirement(now, wireCloseError(cl.errorCode, cl.application, false), cl.errorCode, reason)
}

func (f *HandshakeFlight) startClosing(c *flightClose) {
	f.closing = c
	f.version = versionFinished
	f.early.data, f.early.wholePacket = f.early.inline[:0], false
	for i := range f.space {
		s := &f.space[i]
		s.retireCrypto(f.cc)
		if s.key == nil || c.draining {
			continue
		}
		if i == int(PNSpaceInitial) && f.role == ClientRole && f.space[PNSpaceHandshake].key != nil {
			continue
		}
		c.levels |= 1 << i
	}
	c.due = c.levels
}

func (f *HandshakeFlight) reject(code TransportError, payload []byte, now time.Time) error {
	trigger, _ := ConsumeVarint(payload)
	if err := f.closeTransport(code, trigger, now); err != nil {
		return err
	}
	return TransportCloseError{Code: code}
}

func (f *ApplicationFlight) receivePeerClose(fr *Frame, now time.Time) error {
	cause := wireCloseError(fr.ErrorCode, fr.Type == FrameApplicationClose, true)
	f.drain(now, cause, fr.ErrorCode, fr.ReasonPhrase)
	return cause
}

func (f *ApplicationFlight) drain(now time.Time, cause error, code uint64, reason []byte) {
	if f.conn.enterDraining() {
		f.beginRetirement(now, cause, code, reason)
	}
}

func (f *HandshakeFlight) receiveClose(fr *Frame, now time.Time) error {
	if a := f.application; a != nil {
		return a.receivePeerClose(fr, now)
	}
	if f.closing == nil {
		f.closing = newFlightClose(now, backedOffPTO(f.loss.PTO(), f.backoff))
	}
	cause := TransportCloseError{Code: TransportError(fr.ErrorCode), Remote: true}
	f.closing.drain(cause)
	f.DiscardSpace(PNSpaceInitial)
	f.DiscardSpace(PNSpaceHandshake)
	return cause
}

// During local closing only a peer close can change the transport state.
func closingFrame(payload []byte, application bool) (Frame, bool) {
	for len(payload) > 0 {
		if payload[0] == byte(FramePadding) {
			payload = payload[1:]
			continue
		}
		fr, n, err := ParseFrame(payload)
		if err != nil {
			break
		}
		if fr.Type == FrameConnectionClose || application && fr.Type == FrameApplicationClose {
			return fr, true
		}
		payload = payload[n:]
	}
	return Frame{}, false
}
