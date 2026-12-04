// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"errors"
)

// Protocol and wire format errors.
var (
	ErrFrameTruncated  = errors.New("zqic: frame truncated")
	ErrFrameEncoding   = errors.New("zqic: frame encoding invalid")
	ErrFrameType       = errors.New("zqic: unknown frame type")
	ErrPacketTruncated = errors.New("zqic: packet header truncated")
	ErrPacketVersion   = errors.New("zqic: unsupported version")
	ErrCIDLength       = errors.New("zqic: connection ID exceeds 20 bytes")
	ErrTransportParam  = errors.New("zqic: invalid transport parameter value")
)
