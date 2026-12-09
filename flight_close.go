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
	cause                TransportCloseError
	trigger              uint64
	levels, due, covered uint8
	until, nextReply     time.Time
	interval             time.Duration
}

func newFlightClose(now time.Time, pto time.Duration) *flightClose {
	return &flightClose{until: threePTOsAfter(now, pto), nextReply: now.Add(pto), interval: pto}
}

func (c *flightClose) heard(now time.Time) {
	if !c.cause.Remote && !now.Before(c.nextReply) && now.Before(c.until) {
		c.due, c.covered = c.levels, 0
		c.nextReply = now.Add(c.interval)
	}
}

func (c *flightClose) drain(code TransportError) {
	c.cause = TransportCloseError{Code: code, Remote: true}
	c.levels, c.due, c.covered = 0, 0, 0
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
		if c.cause.Remote {
			return ConnDraining
		}
		return ConnClosing
	}
	return ConnHandshake
}

// CloseTransport starts local closing. A TLS owner passes TLSAlertCode(alert)
// for a fatal alert. Drive Prepare and NextDeadline until the flight retires.
func (f *HandshakeFlight) CloseTransport(code TransportError, now time.Time) error {
	if f.application != nil {
		return f.application.CloseTransport(code, now)
	}
	if code > MaxVarint || f.err != nil || f.closing != nil {
		return ErrInvalidTransition
	}
	c := newFlightClose(now, backedOffPTO(f.loss.PTO(), f.backoff))
	c.cause = TransportCloseError{Code: code}
	f.startClosing(c)
	return nil
}

// CloseTransport starts local closing with a QUIC transport error code.
func (f *ApplicationFlight) CloseTransport(code TransportError, now time.Time) error {
	if err := f.checkActive(now); err != nil {
		return err
	}
	if code > MaxVarint {
		return ErrInvalidTransition
	}
	f.conn.closeWithTransportError(code)
	f.beginRetirement(now, 0)
	return nil
}

func (f *HandshakeFlight) startClosing(c *flightClose) {
	f.closing = c
	f.version = versionFinished
	f.early.data, f.early.wholePacket = f.early.inline[:0], false
	for i := range f.space {
		s := &f.space[i]
		s.retireCrypto(f.cc)
		if s.key == nil || c.cause.Remote {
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
	if err := f.CloseTransport(code, now); err != nil {
		return err
	}
	if cl := f.closing; cl != nil {
		cl.trigger, _ = ConsumeVarint(payload)
		if a := f.application; a != nil && a.conn.Scheduler.close != nil {
			a.conn.Scheduler.close.trigger = cl.trigger
		}
	}
	return TransportCloseError{Code: code}
}

func (f *HandshakeFlight) receiveClose(fr *Frame, now time.Time) error {
	code := TransportError(fr.ErrorCode)
	if a := f.application; a != nil {
		a.conn.receiveClose(&ParsedFrame{ErrorCode: fr.ErrorCode, Reason: fr.ReasonPhrase})
		a.beginRetirement(now, code)
	} else {
		if f.closing == nil {
			f.closing = newFlightClose(now, backedOffPTO(f.loss.PTO(), f.backoff))
		}
		f.closing.drain(code)
		f.DiscardSpace(PNSpaceInitial)
		f.DiscardSpace(PNSpaceHandshake)
	}
	return TransportCloseError{Code: code, Remote: true}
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
