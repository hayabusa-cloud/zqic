// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package zqic

import (
	"encoding/binary"
	"fmt"
	"io"
	"net/netip"
	"testing"
	"time"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/zcall"
)

// ExhaustInitialWriteKeyForTest advances a live opening to the AES sealing limit.
func ExhaustInitialWriteKeyForTest(ref ConnRef) {
	ref.ep.slots[ref.slot].opening.h.space[PNSpaceInitial].key.sealed = aesSealLimit
}

// PeerOpeningVersionForTest reads the peer's authenticated parameters at handoff.
func PeerOpeningVersionForTest(ref ConnRef) (uint32, []uint32) {
	p := &ref.ep.slots[ref.slot].opening.peerParams
	return p.ChosenVersion, p.CompatibleVersions
}

// OpeningCloseTimerForTest returns the deadline and PTO at the first local refusal.
func OpeningCloseTimerForTest(ref ConnRef) (time.Time, time.Duration) {
	c := ref.pendingOpening().h.closing
	return c.until, c.interval
}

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

func BenchmarkServiceAcceptQueue(b *testing.B) {
	const small, large = 1300, 1500
	path := DatagramPath{Local: netip.MustParseAddrPort("127.0.0.1:3000"), Peer: netip.MustParseAddrPort("127.0.0.1:3001")}
	// A 0-RTT packet ahead of its Initial goes through selection without
	// consuming the eligible accept. Its Length covers the whole datagram.
	earlyData := func(size int) []byte {
		wire := make([]byte, size)
		copy(wire, []byte{0xd0, 0, 0, 0, 1, 8, 'o', 'r', 'i', 'g', 'i', 'n', 'a', 'l', 0})
		binary.BigEndian.PutUint16(wire[15:], 0x4000|uint16(size-17))
		return wire
	}
	packets := [2][]byte{earlyData(large), earlyData(small)}
	for _, pending := range []int{1, 64, 1024} {
		for _, op := range []string{"cancel-oldest", "cancel-newest", "select-first", "select-last", "select-alternating"} {
			b.Run(fmt.Sprintf("pending=%d/%s", pending, op), func(b *testing.B) {
				s, err := NewService(ServiceConfig{
					EndpointConfig: EndpointConfig{Capacity: pending, LocalCIDLength: 2},
					MaxPacket:      large, Receives: 1,
				})
				if err != nil {
					b.Fatal(err)
				}
				// Only the prepared reservation is needed for this owner operation.
				arm := func(o *tlsOpening) {
					p := PreparedOpening{permit: &openingPermit{state: o}}
					if _, err := s.admitOpening(ServerRole, DatagramPath{}, &p); err != nil {
						b.Fatal(err)
					}
				}
				openings := make([]*tlsOpening, pending)
				for i := range openings {
					o := &tlsOpening{cfg: OpeningConfig{Role: ServerRole}}
					o.local, _ = NewConnID([]byte{byte(i >> 8), byte(i)})
					o.localParams.MaxUDPPayloadSize = large
					if (op == "select-last" || op == "select-alternating") && i+1 < pending {
						o.localParams.MaxUDPPayloadSize = MaxDatagramSize
						if op == "select-alternating" && i == 1 {
							o.localParams.MaxUDPPayloadSize = small
						}
					}
					arm(o)
					openings[i] = o
				}
				b.ReportAllocs()
				if op == "select-first" || op == "select-last" || op == "select-alternating" {
					i := 0
					for b.Loop() {
						if !s.endpoint.openingDatagram(s.scratch, packets[i], path, time.Time{}) {
							b.Fatal("expected an eligible accept")
						}
						if op == "select-alternating" {
							i = 1 - i
						}
					}
					return
				}
				i := pending - 1
				if op == "cancel-oldest" {
					i = 0
				}
				for b.Loop() {
					o := openings[i]
					if err := o.ref.Abort(ErrIdleTimeout); err != nil {
						b.Fatal(err)
					}
					arm(o)
					if op == "cancel-oldest" {
						i++
						if i == pending {
							i = 0
						}
					}
				}
			})
		}
	}
}
