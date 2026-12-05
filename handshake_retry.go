// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"bytes"
	"io"
	"time"
)

// ReceiveRetry checks one complete v1 Retry on the opening path. On acceptance
// it returns the Retry source CID and the replacement server Initial read key.
// Keep the CID for TransportParams.ValidatePeer and use the key for subsequent
// server Initials. The flight copies the token and installs its own write key.
//
// A nil key and nil error mean discard. A short verifier workspace returns
// io.ErrShortBuffer. A token that leaves too little room for the first
// replayed CRYPTO byte in 1200 bytes returns ErrDatagramTooLarge. Neither changes
// the opening. A superseded host target still requires its release. Abandon
// its ineligible draft when it is unpublished or returned as known unsent.
func (f *HandshakeFlight) ReceiveRetry(packet []byte, integrity *RetryIntegrity) (ConnID, *PacketKeys, error) {
	if f.err != nil {
		return ConnID{}, nil, f.err
	}
	s := &f.space[PNSpaceInitial]
	if f.version == versionFinished || f.version == versionAwaitingSend || s.pn.LargestSent == 0 {
		return ConnID{}, nil, nil
	}
	if integrity == nil || integrity.version != Version1 || integrity.aead == nil {
		return ConnID{}, nil, ErrInvalidTransition
	}
	h, err := integrity.Verify(packet, f.originalDCID, f.localCID)
	if err == io.ErrShortBuffer {
		return ConnID{}, nil, err
	}
	if err != nil {
		return ConnID{}, nil, nil
	}
	peer, _ := NewConnID(h.SCID) // Verify checked the length.
	if len(h.Token) > MaxDatagramSize || !f.initialByteFits(peer, len(h.Token), s.base) {
		return ConnID{}, nil, ErrDatagramTooLarge
	}
	write, read, err := InitialPacketKeys(h.SCID)
	if err != nil {
		return ConnID{}, nil, err
	}

	f.peerCID, f.retryToken, s.key = peer, bytes.Clone(h.Token), write
	f.version = versionFinished
	f.cc.Reset()
	f.tx.paceWait, f.tx.interval = false, 0
	*f.loss = *NewLossDetector()
	f.backoff, f.started, f.validationAt = 0, false, time.Time{}
	for i := range f.space {
		level := &f.space[i]
		clear(level.receipts)
		level.inFlight = 0
		clear(level.carrier)
		level.recoveryStart = level.pn.LargestSent
		level.nextDue, level.probe, level.lastSent = level.base, false, time.Time{}
	}
	return peer, read, nil
}

func (f *HandshakeFlight) initialByteFits(peer ConnID, tokenLen int, offset uint64) bool {
	return CryptoFrameSize(offset, 1) <= MaxDatagramSize-openingOverhead(PNSpaceInitial, peer, f.localCID, tokenLen)
}
