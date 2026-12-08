// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"io"
	"time"

	"code.hybscloud.com/iox"
)

type retryRefusal struct {
	listener      *RetryListener
	claim         retryClaim
	key           *PacketKeys
	client, retry ConnID
	code          TransportError
	trigger       uint64
}

func (l *RetryListener) canRefuse(claim retryClaim) bool {
	_, used := l.claimed[claim.tag]
	return !used && l.retired.before(claim)
}

func (r retryRefusal) report(code TransportError, trigger uint64) (RetryOpening, error) {
	err := TransportCloseError{Code: code}
	if !r.listener.canRefuse(r.claim) {
		return RetryOpening{}, err
	}
	r.code, r.trigger = code, trigger
	return RetryOpening{refusal: &r}, err
}

// WriteRefusal seals one server Initial containing the local transport error
// reported by Accept. Send the returned bytes on the path passed to Accept.
// The packet borrows dst, which can reuse the receive storage. A nil packet
// and nil error mean that this opening has no provably unused reply.
//
// Copies of the opening share the decision with each other and with admission.
// A short dst returns io.ErrShortBuffer without claiming the reply. If the
// listener must retain a live refusal and all slots are occupied, it returns
// iox.ErrWouldBlock and sets RetryAt to the earliest resident expiry. Retry at
// that time with the same opening. A sealed packet can be kept for a host retry.
func (o *RetryOpening) WriteRefusal(dst []byte, now time.Time) ([]byte, error) {
	r := o.refusal
	if r == nil {
		return nil, nil
	}
	l := r.listener
	if err := l.advance(now); err != nil {
		return nil, err
	}
	o.RetryAt = time.Time{}
	if !l.canRefuse(r.claim) {
		return nil, nil
	}
	first := l.slots[0]
	if first.until > l.tick && r.claim.until > first.until {
		o.RetryAt = now.Add(time.Duration(first.until - l.tick))
		return nil, iox.ErrWouldBlock
	}
	size := openingOverhead(PNSpaceInitial, r.client, r.retry, 0) + closeFrameHeaderSize(uint64(r.code), VarintLen(r.trigger), 0)
	if len(dst) < size {
		return nil, io.ErrShortBuffer
	}
	wire := dst[:size:size]
	off := writeOpeningHeader(wire, PNSpaceInitial, r.client, r.retry, nil)
	body := wire[off+4 : size-16]
	b := PacketBuilder{buf: body, maxSize: len(body)}
	if !b.writeTransportClose(uint64(r.code), r.trigger, nil) {
		return nil, ErrInvalidTransition
	}
	if _, err := r.key.Seal(wire[:size-16], off, 0); err != nil {
		return nil, err
	}
	if first.until <= l.tick && first.before(r.claim) {
		l.remember(r.claim)
	} else {
		// Every ticket newly covered expires by the time a slot can admit it.
		l.forget(r.claim)
	}
	o.refusal = nil
	return wire, nil
}
