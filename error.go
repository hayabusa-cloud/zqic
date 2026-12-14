// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"errors"
	"strconv"
)

// TransportCloseError identifies the transport code and whether the peer
// supplied it in a CONNECTION_CLOSE frame.
type TransportCloseError struct {
	Code   TransportError
	Remote bool
}

func (e TransportCloseError) Error() string {
	if e.Remote {
		return "zqic: peer transport close 0x" + strconv.FormatUint(uint64(e.Code), 16)
	}
	return "zqic: local transport close 0x" + strconv.FormatUint(uint64(e.Code), 16)
}

// ApplicationCloseError carries the application protocol's connection close
// code. Remote is true when the peer sent the close.
type ApplicationCloseError struct {
	Code   uint64
	Remote bool
}

func (e ApplicationCloseError) Error() string {
	if e.Remote {
		return "zqic: peer application close 0x" + strconv.FormatUint(e.Code, 16)
	}
	return "zqic: local application close 0x" + strconv.FormatUint(e.Code, 16)
}

func wireCloseError(code uint64, application, remote bool) error {
	if application {
		return ApplicationCloseError{Code: code, Remote: remote}
	}
	return TransportCloseError{Code: TransportError(code), Remote: remote}
}

// StreamResetError carries the application error code from a peer's stream reset.
type StreamResetError struct{ Code uint64 }

func (e StreamResetError) Error() string {
	return "zqic: peer stream reset 0x" + strconv.FormatUint(e.Code, 16)
}

// Protocol and wire format errors.
var (
	ErrVarintTooLarge      = errors.New("zqic: varint exceeds 62-bit range")
	ErrVarintIncomplete    = errors.New("zqic: varint encoding truncated")
	ErrFrameTruncated      = errors.New("zqic: frame truncated")
	ErrFrameEncoding       = errors.New("zqic: frame encoding invalid")
	ErrFrameType           = errors.New("zqic: unknown frame type")
	ErrPacketTruncated     = errors.New("zqic: packet header truncated")
	ErrPacketVersion       = errors.New("zqic: unsupported version")
	ErrNoCompatibleVersion = errors.New("zqic: peer offered no compatible QUIC version")
	ErrCIDLength           = errors.New("zqic: connection ID exceeds 20 bytes")
	ErrCIDSetFull          = errors.New("zqic: connection ID set full")
	ErrStreamData          = errors.New("zqic: STREAM frame data exceeds packet")
	ErrTransportParam      = errors.New("zqic: invalid transport parameter value")
	ErrDatagramUnsupported = errors.New("zqic: peer did not enable DATAGRAM")
	ErrDatagramTooLarge    = errors.New("zqic: DATAGRAM payload exceeds send limit")
	ErrIdleTimeout         = errors.New("zqic: idle timeout")
	ErrStatelessReset      = errors.New("zqic: peer sent a stateless reset")
	ErrDatagramPath        = errors.New("zqic: invalid UDP path")
	ErrH3SettingsReserved  = errors.New("zqic: reserved HTTP/2 setting in HTTP/3 SETTINGS")
)

// ErrReliableResetUnsupported means the peer did not advertise support for RESET_STREAM_AT.
var ErrReliableResetUnsupported = errors.New("zqic: peer did not enable reliable stream reset")

var errCIDSequenceConflict = errors.New("zqic: connection ID sequence conflict")
var errCIDEntropy = errors.New("zqic: connection ID issuer needs an entropy source")
