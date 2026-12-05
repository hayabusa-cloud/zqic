// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// ConnState represents the QUIC connection lifecycle per RFC 9000 §10.
type ConnState uint8

const (
	ConnIdle        ConnState = iota
	ConnHandshake             // crypto frames exchanged
	ConnEstablished           // application data flows
	ConnDraining              // silent retirement
	ConnClosed                // resources freed
	ConnClosing               // local close, only CONNECTION_CLOSE may be sent
)

// ConnTransition applies an event to a connection state. Returns the
// new state or an error if the transition is invalid.
func ConnTransition(state ConnState, event ConnEvent) (ConnState, error) {
	switch state {
	case ConnIdle:
		switch event {
		case EventRecvInitial:
			return ConnHandshake, nil
		case EventClose:
			return ConnDraining, nil
		case EventError:
			return ConnClosing, nil
		}
	case ConnHandshake, ConnEstablished:
		switch event {
		case EventHandshakeComplete:
			if state == ConnHandshake {
				return ConnEstablished, nil
			}
		case EventError:
			return ConnClosing, nil
		case EventClose, EventTimeout:
			return ConnDraining, nil
		}
	case ConnClosing:
		switch event {
		case EventClose:
			return ConnDraining, nil
		case EventDrainComplete:
			return ConnClosed, nil
		}
	case ConnDraining:
		if event == EventDrainComplete {
			return ConnClosed, nil
		}
	case ConnClosed:
		// Terminal state.
	}
	return state, ErrInvalidTransition
}

// ConnEvent represents events that trigger connection state transitions.
type ConnEvent uint8

const (
	EventRecvInitial ConnEvent = iota
	EventHandshakeComplete
	EventClose   // authenticated peer CONNECTION_CLOSE
	EventTimeout // owner starts silent retirement
	EventError   // local transport error
	EventDrainComplete
)

// ErrInvalidTransition is returned when an event does not apply to
// the current connection state.
var ErrInvalidTransition = errInvalidTransition

var errInvalidTransition = &connError{"zqic: invalid state transition"}

type connError struct {
	msg string
}

func (e *connError) Error() string { return e.msg }
