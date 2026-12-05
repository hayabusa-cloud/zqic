// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package zqic

import (
	"io"
	"testing"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/zcall"
)

func TestServicePhysicalSendResult(t *testing.T) {
	for _, tc := range []struct {
		written int
		target  error
		want    DatagramOutcome
	}{
		{1200, nil, DatagramSent}, {0, zcall.EAGAIN, DatagramUnsent},
		{0, zcall.EINTR, DatagramUnsent}, {1, io.ErrShortWrite, DatagramIndeterminate},
		{0, nil, DatagramIndeterminate}, {0, zcall.EIO, DatagramIndeterminate},
		{35, zcall.EAGAIN, DatagramIndeterminate},
	} {
		for _, logical := range []error{nil, urex.ErrClosed} {
			result := urex.PacketAttemptResult{DatagramResult: urex.DatagramResult{Done: true, Released: true, Written: tc.written, Err: logical}, TargetErr: tc.target}
			if got := targetOutcome(result, 1200); got != tc.want {
				t.Errorf("written %d, target %v, logical %v: got %v, want %v", tc.written, tc.target, logical, got, tc.want)
			}
		}
	}
}
