// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"io"
	"strconv"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func TestStreamReceiveDirection(t *testing.T) {
	for _, role := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
		local, peer := appParams(), appParams()
		peer.InitialMaxStreamDataUni = 1
		cfg := appConfig(t, role, local, peer, nil)
		var inbound zqic.StreamReader
		cfg.OnReadable = func(r zqic.StreamReader) { inbound = r }
		f, err := zqic.NewApplicationFlight(cfg)
		if err != nil {
			t.Fatal(err)
		}
		s, err := f.OpenUniStream()
		if err != nil {
			t.Fatal(err)
		}
		if s.RecvMaxData != 0 || s.RecvRing == nil || s.RecvRing.Available() != 0 || s.RecvRing.Peek() != nil {
			t.Fatalf("send-only stream %d has receive limit %d or invalid ring", s.ID, s.RecvMaxData)
		}
		if _, err := s.RecvRing.NextMessage(); err != iox.ErrWouldBlock {
			t.Fatal("send-only ring", err)
		}
		if _, err := f.StreamReader(s.ID); err != zqic.ErrInvalidTransition || f.StopRead(s.ID, 0) != zqic.ErrInvalidTransition {
			t.Fatal("send-only reader", err)
		}
		if !s.SendMaxDataKnown || s.SendMaxData != 1 {
			t.Fatal("initial send limit", s.SendMaxData)
		}
		var buf [32]byte
		b := zqic.NewPacketBuilder(buf[:], len(buf))
		if !b.WriteMaxStreamData(uint64(s.ID), 2) || !b.WriteStream(uint64(s.ID^1), 0, []byte("in"), true) {
			t.Fatal("frame fixture")
		}
		if err := f.Receive(0, b.Bytes(), time.Unix(42, 0)); err != nil {
			t.Fatal(err)
		}
		a, tail, err := inbound.Peek()
		if err != nil || inbound.ID() != s.ID^1 || string(a) != "in" || len(tail) != 0 || inbound.Consume(2) != nil {
			t.Fatal("peer direction", inbound.ID(), err)
		}
		if s.SendMaxData != 2 || !f.SendStream(s.ID, 0, []byte("ok"), true) {
			t.Fatal("local direction", s.SendMaxData)
		}
	}
}

func TestStreamReceiveZeroWindow(t *testing.T) {
	const data = "abcdefghijklmnopqr"
	for _, role := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
		local := appParams()
		local.InitialMaxStreamDataBL = 0
		wakes := 0
		f, s, r := stopFlight(t, role, local, func(zqic.StreamReader) { wakes++ })
		ring := s.RecvRing
		if ring == nil || ring.Peek() != nil || r.Readable(len(data)) != iox.ErrWouldBlock {
			t.Fatal("cannot wait before the first grant", role)
		}
		if r.Readable(129) != zqic.ErrOutOfWindow || f.RaiseStreamReceiveWindow(s.ID, 0) != nil {
			t.Fatal("invalid wait or unchanged grant", role)
		}
		if err := f.RaiseStreamReceiveWindow(s.ID, uint64(len(data))); err != nil {
			t.Fatal(err)
		}
		now := time.Unix(42, 0)
		var buf [1200]byte
		p, wire := appPrepare(t, f, buf[:], now)
		a := appPublish(t, p, now)
		receive := func(pn int64, off int, part string) {
			t.Helper()
			if err := f.Receive(pn, appStream(uint64(s.ID), uint64(off), part, false), now); err != nil {
				t.Fatal(role, pn, err)
			}
		}
		receive(0, 1, data[1:2])
		if s.RecvMaxData != 0 || ring.WriteOffset() != 0 {
			t.Fatal("input advanced before the send result")
		}
		appSent(t, a, len(wire))
		// Nine holes exceed the inline gap table. Increasing the window
		// must preserve these bytes and the original reader's wait.
		for i := 3; i < len(data); i += 2 {
			receive(int64(i/2), i, data[i:i+1])
		}
		if err := f.RaiseStreamReceiveWindow(s.ID, 128); err != nil {
			t.Fatal(err)
		}
		receive(9, 0, data[:16])
		if wakes != 0 || string(ring.Peek()) != data[:16] {
			t.Fatal("short prefix", wakes, string(ring.Peek()))
		}
		receive(10, 16, data[16:17])
		first, second, err := r.Peek()
		if err != nil || wakes != 1 || ring != s.RecvRing || string(first) != data || len(second) != 0 {
			t.Fatal("completed prefix", role, wakes, string(first), err)
		}
	}
}

func TestStreamReceiveZeroWindowAllocations(t *testing.T) {
	// Both directions need a stream record and an empty ring. Compare
	// the second open on fresh flights so map growth is the same.
	local := appParams()
	local.InitialMaxStreamDataBL = 0
	allocs := func(open func() (*zqic.Stream, error)) float64 {
		return testing.AllocsPerRun(1, func() {
			if _, err := open(); err != nil {
				t.Fatal(err)
			}
		})
	}
	a := appFlight(t, zqic.ClientRole, local, appParams(), nil)
	b := appFlight(t, zqic.ClientRole, local, appParams(), nil)
	if got, want := allocs(a.OpenStream), allocs(b.OpenUniStream); got != want {
		t.Fatalf("zero window allocated %g times, send-only allocated %g", got, want)
	}
}

func TestStreamReceiveViewAllocations(t *testing.T) {
	for _, role := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
		for _, initial := range []uint64{0, 64} {
			local := appParams()
			local.InitialMaxStreamDataBL, local.InitialMaxStreamDataBR = initial, initial
			f, s, _ := stopFlight(t, role, local, func(zqic.StreamReader) {})
			// Open two peer streams implicitly. Both measurements now
			// create one bidi stream per call in the same small map.
			id := s.ID ^ 1
			if err := f.Receive(0, appStream(uint64(id+8), 0, "", false), time.Unix(1, 0)); err != nil {
				t.Fatal(err)
			}
			grant := func(id zqic.StreamID) {
				if err := f.RaiseStreamReceiveWindow(id, 64); err != nil {
					t.Fatal(err)
				}
			}
			opened := testing.AllocsPerRun(1, func() {
				st, err := f.OpenStream()
				if err != nil {
					t.Fatal(err)
				}
				grant(st.ID)
			})
			received := testing.AllocsPerRun(1, func() {
				if _, err := f.StreamReader(id); err != nil {
					t.Fatal(err)
				}
				grant(id)
				id += 4
			})
			if received+1 != opened {
				t.Fatalf("role %v, initial %d: peer %g allocations, local %g, want one fewer on peer", role, initial, received, opened)
			}
		}
	}
}

func TestStreamReceiveViews(t *testing.T) {
	const body = "abcdefgh"
	now := time.Unix(1, 0)
	for _, initial := range []uint64{0, 8} {
		local := appParams()
		local.InitialMaxStreamDataBL, local.InitialMaxStreamDataBR, local.InitialMaxStreamDataUni = initial, initial, initial
		cfg := appConfig(t, zqic.ClientRole, local, appParams(), nil)
		cfg.StreamBufferSize = len(body)
		cfg.OnReadable = func(zqic.StreamReader) {}
		f, err := zqic.NewApplicationFlight(cfg)
		if err != nil {
			t.Fatal(err)
		}
		s, err := f.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		var pn int64
		receive := func(id zqic.StreamID, offset uint64, data string) {
			t.Helper()
			if err := f.Receive(pn, appStream(uint64(id), offset, data, false), now); err != nil {
				t.Fatal(id, offset, err)
			}
			pn++
		}
		publish := func() {
			var buf [1200]byte
			p, wire := appPrepare(t, f, buf[:], now)
			appSent(t, appPublish(t, p, now), len(wire))
		}
		for _, id := range []zqic.StreamID{s.ID, s.ID ^ 1, s.ID ^ 3} {
			if id != s.ID {
				receive(id, 0, "")
			}
			r, err := f.StreamReader(id)
			if err != nil {
				t.Fatal(err)
			}
			if initial == 0 {
				if err := f.RaiseStreamReceiveWindow(id, 8); err != nil {
					t.Fatal(err)
				}
				publish()
			}
			receive(id, 0, "123456")
			if err := r.Consume(6); err != nil {
				t.Fatal(err)
			}
			publish()
			receive(id, 6, body)
			a, b, err := r.Peek()
			if err != nil || string(a) != body[:2] || string(b) != body[2:] {
				t.Fatalf("stream %d: wrapped read %q %q, %v", id, a, b, err)
			}
			if id == s.ID && string(s.RecvRing.Peek()) != body {
				t.Fatal("local ring lost the single-slice view")
			}
		}
	}
}

func TestStreamReceiveStandalonePeek(t *testing.T) {
	local := appParams()
	local.InitialMaxStreamDataBL, local.InitialMaxStreamDataBR, local.InitialMaxStreamDataUni = 8, 8, 8
	h := &closingStreamHandler{}
	c, err := zqic.NewConnWithParams(h, &local, &local, 8)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1, 0)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream, Data: []byte("123456")}}, now)
	c.Tick(now)
	// The stream map exposes the peer ring during eager delivery.
	var got string
	h.onData = func() { got = string(c.Streams.Get(0).RecvRing.Peek()) }
	c.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FrameStream, Offset: 6, Data: []byte("abcdefgh")}}, now)
	if got != "abcdefgh" {
		t.Fatalf("standalone ring returned %q", got)
	}
}

func TestStreamReceiveEndWithOpenWriter(t *testing.T) {
	for _, end := range []string{"FIN", "reset", "reliable reset"} {
		t.Run(end, func(t *testing.T) {
			local := appParams()
			local.ReliableResetEnabled = true
			f, s, r := stopFlight(t, zqic.ClientRole, local, func(zqic.StreamReader) {})
			ring := s.RecvRing
			id := uint64(s.ID)
			now := time.Unix(42, 0)
			if err := f.Receive(0, appStream(id, 0, "abcd", true), now); err != nil {
				t.Fatal(err)
			}
			if string(ring.Peek()) != "abcd" || r.Consume(1) != nil {
				t.Fatal("unread FIN")
			}
			want, terminal := uint64(4), io.EOF
			switch end {
			case "reset":
				want, terminal = 1, zqic.StreamResetError{Code: 7}
				if err := f.Receive(1, []byte{4, byte(id), 7, 4}, now); err != nil {
					t.Fatal(err)
				}
			case "reliable reset":
				want, terminal = 2, zqic.StreamResetError{Code: 7}
				var buf [32]byte
				b := zqic.NewPacketBuilder(buf[:], len(buf))
				if !b.WriteResetStreamAt(zqic.ResetStreamAtFrame{StreamID: id, ErrorCode: 7, FinalSize: 4, ReliableSize: want}) {
					t.Fatal("reset fixture")
				}
				if err := f.Receive(1, b.Bytes(), now); err != nil {
					t.Fatal(err)
				}
			}
			if want > 1 {
				first, second, err := r.Peek()
				if err != nil || string(first) != "abcd"[1:want] || len(second) != 0 || r.Consume(int(want-1)) != nil {
					t.Fatal("remaining prefix", err)
				}
			}
			if _, _, err := r.Peek(); err != terminal || r.StopRead(1) != terminal {
				t.Fatal("terminal result", err)
			}
			if err := f.Receive(2, appStream(id, 0, "abcd", true), now); err != nil {
				t.Fatal("duplicate FIN", err)
			}
			if ring != s.RecvRing || ring.ReadOffset() != want || ring.WriteOffset() != 4 || s.FinalSize != 4 || s.RecvCredit != 4 {
				t.Fatal("lost receive offsets", ring.ReadOffset(), ring.WriteOffset(), s.FinalSize, s.RecvCredit)
			}
			if ring.Peek() != nil || ring.Available() != 0 {
				t.Fatal("receive ring still exposes abandoned bytes")
			}
			if s.IsTerminal() || !f.SendStream(s.ID, 0, []byte("reply"), true) {
				t.Fatal("receive end closed the writer")
			}
			_ = f.Receive(3, appStream(id, 4, "e", false), now)
			if f.CloseCause() != (zqic.TransportCloseError{Code: zqic.FinalSizeError}) {
				t.Fatal("data beyond final size", f.CloseCause())
			}
		})
	}
}

// Open streams with no reply credit. Include the first byte grant in
// the second case to account for provisioning the full receive window.
func BenchmarkZeroWindowOpen(b *testing.B) {
	const count = 64
	for _, capacity := range []int{128, 65536} {
		for _, grant := range []bool{false, true} {
			state := "waiting"
			if grant {
				state = "granted"
			}
			b.Run(strconv.Itoa(capacity)+"/"+state, func(b *testing.B) {
				local, peer := appParams(), appParams()
				local.InitialMaxStreamDataBL = 0
				peer.InitialMaxStreamsBidi = count
				var f *zqic.ApplicationFlight
				var left int
				b.ReportAllocs()
				for b.Loop() {
					if left == 0 {
						b.StopTimer()
						cfg := appConfig(b, zqic.ClientRole, local, peer, nil)
						cfg.StreamBufferSize = capacity
						var err error
						f, err = zqic.NewApplicationFlight(cfg)
						if err != nil {
							b.Fatal(err)
						}
						left = count
						b.StartTimer()
					}
					s, err := f.OpenStream()
					if err != nil {
						b.Fatal(err)
					}
					if grant {
						if err := f.RaiseStreamReceiveWindow(s.ID, 1); err != nil {
							b.Fatal(err)
						}
					}
					left--
				}
			})
		}
	}
}

// Receive the first frame on each peer stream. With zero initial credit,
// include the owner's first grant. Exclude setup of the flight and frames.
func BenchmarkPeerStreamReceive(b *testing.B) {
	const count = 64
	for _, capacity := range []int{128, 65536} {
		for _, mode := range []string{"initial", "first-grant"} {
			b.Run(strconv.Itoa(capacity)+"/"+mode, func(b *testing.B) {
				local := appParams()
				local.InitialMaxStreamsUni = count
				payload := "x"
				if mode == "first-grant" {
					local.InitialMaxStreamDataUni = 0
					payload = ""
				}
				var frames [count][]byte
				for i := range frames {
					frames[i] = appStream(uint64(3+4*i), 0, payload, false)
				}
				var f *zqic.ApplicationFlight
				now := time.Unix(1, 0)
				i := count
				b.ReportAllocs()
				for b.Loop() {
					if i == count {
						b.StopTimer()
						cfg := appConfig(b, zqic.ClientRole, local, appParams(), nil)
						cfg.StreamBufferSize = capacity
						var err error
						f, err = zqic.NewApplicationFlight(cfg)
						if err != nil {
							b.Fatal(err)
						}
						i = 0
						b.StartTimer()
					}
					if err := f.Receive(int64(i), frames[i], now); err != nil {
						b.Fatal(err)
					}
					if mode == "first-grant" {
						if err := f.RaiseStreamReceiveWindow(zqic.StreamID(3+4*i), 64); err != nil {
							b.Fatal(err)
						}
					}
					i++
				}
			})
		}
	}
}

// Each batch starts with 64 implicitly opened streams and a 64-byte
// grant on each. Measure the first StopRead, including stream setup.
func BenchmarkImplicitStopRead(b *testing.B) {
	const count = 64
	for _, capacity := range []int{128, 65536} {
		b.Run(strconv.Itoa(capacity), func(b *testing.B) {
			local := appParams()
			local.InitialMaxStreamsUni = count + 1
			open := appStream(3+4*count, 0, "", false)
			var f *zqic.ApplicationFlight
			var id zqic.StreamID
			b.ReportAllocs()
			for b.Loop() {
				if f == nil || id == 3+4*count {
					b.StopTimer()
					cfg := appConfig(b, zqic.ClientRole, local, appParams(), nil)
					cfg.StreamBufferSize = capacity
					var err error
					f, err = zqic.NewApplicationFlight(cfg)
					if err != nil {
						b.Fatal(err)
					}
					if err := f.Receive(0, open, time.Unix(1, 0)); err != nil {
						b.Fatal(err)
					}
					id = 3
					b.StartTimer()
				}
				if err := f.StopRead(id, 7); err != nil {
					b.Fatal(err)
				}
				id += 4
			}
		})
	}
}

func BenchmarkOpenUniStream(b *testing.B) {
	for _, capacity := range []int{128, 65536} {
		b.Run(strconv.Itoa(capacity), func(b *testing.B) {
			p := appParams()
			p.InitialMaxStreamsUni = zqic.MaxStreamsLimit
			p.InitialMaxStreamDataUni = uint64(capacity)
			c, err := zqic.NewConnWithParams(nil, &p, &p, capacity)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				s, err := c.OpenUniStream()
				if err != nil {
					b.Fatal(err)
				}
				s.SendState = zqic.StreamSendDataRecvd
				c.Streams.Remove(s.ID)
			}
		})
	}
}
