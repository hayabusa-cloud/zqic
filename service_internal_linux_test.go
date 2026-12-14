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

// Make the armed deadline due between queueing a real UDP reply and polling
// its completion. The next owner turn still has to detect and report expiry.
func ReachOpeningDeadlineForTest(t testing.TB, ref ConnRef) {
	t.Helper()
	o := ref.pendingOpening()
	if o == nil || o.until.IsZero() || !o.now.Before(o.until) {
		t.Fatal("expected a live opening with a future deadline")
	}
	o.until = time.Now()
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

// Keep endpoint capacity fixed to measure the cost of provisioning writes.
func BenchmarkServiceAppendStorage(b *testing.B) {
	const capacity = 1024
	for _, limit := range []int{1, capacity} {
		b.Run(fmt.Sprintf("limit=%d", limit), func(b *testing.B) {
			cfg := ServiceConfig{
				EndpointConfig: EndpointConfig{Capacity: capacity, LocalCIDLength: 2},
				PendingAppends: limit, MaxPacket: MaxDatagramSize, Receives: 1,
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := NewService(cfg); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Fill each four-byte window and leave one byte outstanding. Reserve a
// spare writer and request for measuring turnover with a full cohort.
func parkedAppends(b *testing.B, parked, guarded int) (*Service, *ApplicationFlight, *int) {
	b.Helper()
	s, err := NewService(ServiceConfig{
		EndpointConfig: EndpointConfig{Capacity: 2, LocalCIDLength: 2},
		PendingAppends: parked + 1, MaxPacket: MaxDatagramSize, Receives: 1,
	})
	if err != nil {
		b.Fatal(err)
	}
	path := DatagramPath{Local: netip.MustParseAddrPort("127.0.0.1:3000"), Peer: netip.MustParseAddrPort("127.0.0.1:3001")}
	ref, err := s.endpoint.reserveSlot(path)
	if err != nil {
		b.Fatal(err)
	}
	c := NewConn(nil, 0, 0, uint64(parked+1))
	c.State, c.initiator = ConnEstablished, StreamInitClient
	f := &ApplicationFlight{conn: c, writeSize: 4}
	s.endpoint.attach(ref, f)
	checks := 0
	allow := func(StreamWriter) bool { checks++; return true }
	for i := range parked {
		st, err := f.OpenUniStream()
		if err != nil {
			b.Fatal(err)
		}
		w, err := f.StreamWriter(st.ID)
		if err != nil {
			b.Fatal(err)
		}
		var grant func(StreamWriter) bool
		if i < guarded {
			grant = allow
		}
		if err := s.Append(w, []byte("abcde"), grant, func(int, error) { b.Fatal("unexpected reply") }); err != nil {
			b.Fatal(err)
		}
	}
	s.advanceAppends()
	if checks != guarded || len(s.appends) != parked {
		b.Fatal("initial offers", checks, len(s.appends))
	}
	return s, f, &checks
}

func BenchmarkServiceAppendWake(b *testing.B) {
	for _, guarded := range []int{0, 1, 1024} {
		b.Run(fmt.Sprintf("grants=%d", guarded), func(b *testing.B) {
			s, _, checks := parkedAppends(b, 1024, guarded)
			b.ReportAllocs()
			for b.Loop() {
				if err := s.Wake(); err != nil {
					b.Fatal(err)
				}
				s.advanceAppends()
			}
			if *checks != (b.N+1)*guarded {
				b.Fatal("grant calls", *checks)
			}
		})
	}
}

func BenchmarkServiceAppendTurnover(b *testing.B) {
	benchmarkAppendTurnover(b, false)
}

func BenchmarkServiceAppendStall(b *testing.B) {
	benchmarkAppendTurnover(b, true)
}

func benchmarkAppendTurnover(b *testing.B, stall bool) {
	for _, parked := range []int{0, 1024} {
		b.Run(fmt.Sprintf("parked=%d", parked), func(b *testing.B) {
			s, f, _ := parkedAppends(b, parked, 0)
			st, err := f.OpenUniStream()
			if err != nil {
				b.Fatal(err)
			}
			w, err := f.StreamWriter(st.ID)
			if err != nil {
				b.Fatal(err)
			}
			if stall {
				if n, err := w.Write([]byte("full")); err != nil || n != 4 {
					b.Fatal(n, err)
				}
			}
			var allow bool
			grant := func(StreamWriter) bool { return allow }
			done := func(n int, err error) {
				if n != 0 || err != ErrAppendDenied {
					b.Fatal(n, err)
				}
			}
			data := []byte("x")
			b.ReportAllocs()
			for b.Loop() {
				allow = stall
				if err := s.Append(w, data, grant, done); err != nil {
					b.Fatal(err)
				}
				s.advanceAppends()
				if stall {
					allow = false
					if err := s.Wake(); err != nil {
						b.Fatal(err)
					}
					s.advanceAppends()
				}
			}
		})
	}
}

// Isolate slot turnover and the following append pass from TLS, packet I/O
// and flight construction. Only the surviving connection has pending writes.
func BenchmarkServiceAppendRetirement(b *testing.B) {
	path := DatagramPath{Local: netip.MustParseAddrPort("127.0.0.1:3000"), Peer: netip.MustParseAddrPort("127.0.0.1:3001")}
	for _, parked := range []int{0, 64, 1024} {
		b.Run(fmt.Sprintf("parked=%d", parked), func(b *testing.B) {
			s, _, _ := parkedAppends(b, parked, 0)
			ep := s.endpoint
			closed := &ApplicationFlight{conn: &Conn{State: ConnClosed}}
			b.ReportAllocs()
			for b.Loop() {
				ref, err := ep.reserveSlot(path)
				if err != nil {
					b.Fatal(err)
				}
				ep.attach(ref, closed)
				ep.remove(ref.slot)
				s.advanceAppends()
			}
		})
	}
}

func BenchmarkServiceFirstAccept(b *testing.B) {
	const capacity = 1 << 16
	for _, slot := range []int{0, capacity - 1} {
		b.Run(fmt.Sprintf("slot=%d", slot), func(b *testing.B) {
			s, err := NewService(ServiceConfig{
				EndpointConfig: EndpointConfig{Capacity: capacity, LocalCIDLength: 2},
				MaxPacket:      MaxDatagramSize, Receives: 1,
			})
			if err != nil {
				b.Fatal(err)
			}
			for i := range slot {
				cid, _ := NewConnID([]byte{byte(i >> 8), byte(i)})
				if _, err := s.endpoint.reserve(DatagramPath{}, cid); err != nil {
					b.Fatal(err)
				}
			}
			o := &tlsOpening{cfg: OpeningConfig{Role: ServerRole}}
			o.local, _ = NewConnID([]byte{0xff, 0xff})
			o.localParams.MaxUDPPayloadSize = MaxDatagramSize
			b.ReportAllocs()
			for b.Loop() {
				// Begin each sample with a fresh listener on the same CID registry.
				s.endpoint.waiting = acceptQueue{}
				s.endpoint.initials = nil
				p := PreparedOpening{permit: &openingPermit{state: o}}
				ref, err := s.admitOpening(ServerRole, DatagramPath{}, &p)
				if err != nil || ref.slot != slot {
					b.Fatal("first accept", ref.slot, err)
				}
				if err := ref.Abort(ErrIdleTimeout); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkServiceAcceptQueue(b *testing.B) {
	const small, medium, large = 1300, 1400, 1500
	path := DatagramPath{Local: netip.MustParseAddrPort("127.0.0.1:3000"), Peer: netip.MustParseAddrPort("127.0.0.1:3001")}
	// A 0-RTT packet ahead of its Initial goes through selection without
	// consuming the eligible accept. Its Length covers the whole datagram.
	earlyData := func(size int) []byte {
		wire := make([]byte, size)
		copy(wire, []byte{0xd0, 0, 0, 0, 1, 8, 'o', 'r', 'i', 'g', 'i', 'n', 'a', 'l', 0})
		binary.BigEndian.PutUint16(wire[15:], 0x4000|uint16(size-17))
		return wire
	}
	packets := [...][]byte{earlyData(large), earlyData(small), earlyData(medium)}
	for _, pending := range []int{1, 64, 1024} {
		for _, op := range []string{"cancel-oldest", "cancel-newest", "select-first", "select-last", "select-alternating", "select-three-sizes"} {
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
					if (op == "select-last" || op == "select-alternating" || op == "select-three-sizes") && i+1 < pending {
						o.localParams.MaxUDPPayloadSize = MaxDatagramSize
						if op == "select-alternating" && i == 1 {
							o.localParams.MaxUDPPayloadSize = small
						}
						if op == "select-three-sizes" {
							switch i {
							case pending / 3:
								o.localParams.MaxUDPPayloadSize = small
							case 2 * pending / 3:
								o.localParams.MaxUDPPayloadSize = medium
							}
						}
					}
					arm(o)
					openings[i] = o
				}
				b.ReportAllocs()
				if op != "cancel-oldest" && op != "cancel-newest" {
					i := 0
					for b.Loop() {
						if !s.endpoint.openingDatagram(s.scratch, packets[i], path, time.Time{}) {
							b.Fatal("expected an eligible accept")
						}
						if op == "select-alternating" {
							i = 1 - i
						} else if op == "select-three-sizes" {
							i = (i + 1) % len(packets)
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
