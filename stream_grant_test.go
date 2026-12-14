// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"slices"
	"strconv"
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

// Each round loses one packet carrying eight MAX_STREAM_DATA frames and
// acknowledges the three DATAGRAMs behind it. The next round starts with
// those same grants. The other streams stay open throughout the run.
func grantLossRound(t testing.TB, streams int) func() {
	t.Helper()
	now := time.Unix(20, 0)
	local := appParams()
	local.InitialMaxStreamsBidi, local.InitialMaxStreamDataBR = uint64(streams), 4
	local.InitialMaxData = 1 << 24
	f, err := zqic.NewApplicationFlight(appConfig(t, zqic.ClientRole, local, appParams(), nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Receive(0, []byte{byte(zqic.FrameHandshakeDone)}, now); err != nil {
		t.Fatal(err)
	}
	for i := range streams {
		data := ""
		if i < 8 {
			data = "abcd"
		}
		if err := f.Receive(int64(i+1), appStream(uint64(i*4+1), 0, data, false), now); err != nil {
			t.Fatal(err)
		}
	}
	var packet [1200]byte
	var ack [32]byte
	in, sent := int64(streams+1), int64(0)
	return func() {
		for i := range 4 {
			if i > 0 {
				if err := f.QueueDatagram(nil); err != nil {
					t.Fatal(err)
				}
			}
			p, n, err := f.Prepare(packet[:], now)
			if err != nil {
				t.Fatal("prepare", i, err)
			}
			// After the initial ACK, only the eight three-byte grants
			// and 21 bytes of packet protection occupy the first packet.
			if i == 0 && sent != 0 && n != 21+8*3 {
				t.Fatalf("renewal occupied %d bytes", n)
			}
			a, err := p.Published(now)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := a.Release(zqic.DatagramSent, n); err != nil {
				t.Fatal(err)
			}
			sent++
			now = now.Add(time.Millisecond)
		}
		report := appSingleACK(ack[:], sent-1)
		report[len(report)-1] = 2 // first ACK range covers the three DATAGRAMs
		if err := f.Receive(in, report, now); err != nil {
			t.Fatal(err)
		}
		in++
	}
}

func TestStreamGrantLossAllocations(t *testing.T) {
	if got := testing.AllocsPerRun(100, grantLossRound(t, 16)); got != 0 {
		t.Fatalf("grant loss round allocated %g times", got)
	}
}

func BenchmarkStreamGrantLoss(b *testing.B) {
	for _, n := range []int{8, 1024, 16384} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			round := grantLossRound(b, n)
			b.ReportAllocs()
			for b.Loop() {
				round()
			}
		})
	}
}

func grantIDs(frames []zqic.Frame) []uint64 {
	var ids []uint64
	for _, f := range frames {
		if f.Type == zqic.FrameMaxStreamData {
			ids = append(ids, f.StreamID)
		}
	}
	return ids
}

func TestStreamGrantLossOrder(t *testing.T) {
	now := time.Unix(20, 0)
	// Give each packet a distinct nonzero three-bit loss pattern. Each
	// reader must reappear in exactly its latest packet's tests, in order.
	sends := [][]uint64{{8, 0, 4}, {16, 12, 20}, {24, 28}, {32, 36}, {4, 40}, {44, 8}, {48, 12}}
	live := [][]uint64{{0}, {16, 20}, {24, 28}, {32, 36}, {4, 40}, {44, 8}, {48, 12}}
	for _, bit := range []int{1, 2, 4} {
		local := zqic.DefaultTransportParams()
		local.InitialMaxData, local.InitialMaxStreamsBidi = 1024, 14
		c := ownerConn(t, local)
		c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: 52}}, now)
		for i, ids := range sends {
			for _, id := range ids {
				if !c.Scheduler.EnqueueMaxStreamData(id, 8) {
					t.Fatal("grant refused", id)
				}
			}
			out, pn := c.Tick(now)
			if pn != int64(i) || !slices.Equal(grantIDs(decodedFrames(t, out)), ids) {
				t.Fatalf("send %d = %d %x", i, pn, out)
			}
		}
		// ACK all other grants and the three trailing PINGs. Every
		// withheld packet now meets the packet threshold in one pass.
		for range 3 {
			c.Scheduler.EnqueuePing()
			c.Tick(now)
		}
		peer := zqic.NewAckManager()
		for pn := range len(sends) + 3 {
			if pn >= len(sends) || (pn+1)&bit == 0 {
				peer.OnPacketReceived(int64(pn), true, now)
			}
		}
		ack := peer.AckFrame(0)
		if !c.Scheduler.EnqueueMaxStreamData(52, 8) {
			t.Fatal("waiting grant refused")
		}
		c.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FrameACK, AckFrame: &ack}}, now)
		want := []uint64{52}
		for i, ids := range live {
			if (i+1)&bit != 0 {
				want = append(want, ids...)
			}
		}
		var got []uint64
		for range 2 {
			out, _ := c.Tick(now)
			got = append(got, grantIDs(decodedFrames(t, out))...)
		}
		if !slices.Equal(got, want) {
			t.Errorf("loss bit %d renewed %v, want %v", bit, got, want)
		}
	}
}

func TestStreamGrantPathRetirement(t *testing.T) {
	now := time.Unix(20, 0)
	c, _ := contractPaths(t, now)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: 12}}, now)
	send := func(path uint64, ids ...uint64) {
		t.Helper()
		for _, id := range ids {
			if !c.Scheduler.EnqueueMaxStreamData(id, 4096) {
				t.Fatal("grant refused", id)
			}
		}
		out, pn := c.TickPath(path, now)
		if pn != 0 || !slices.Equal(grantIDs(decodedFrames(t, out)), ids) {
			t.Fatalf("path %d packet %d = %x", path, pn, out)
		}
	}
	send(0, 12, 8, 0, 4)
	send(1, 12, 0)
	// Both sends used packet zero. ACK the replacement grants, then
	// discharge the old path with one of its two survivors already queued.
	c.OnPathPacketReceived(1, 0, []zqic.ParsedFrame{
		contractACK(1, 0, 0), {Type: zqic.FramePathAbandon, StreamID: 0},
	}, now)
	at, ok := c.LossDeadline()
	if !ok || !c.Scheduler.EnqueueMaxStreamData(4, 4096) {
		t.Fatal("missing deadline or waiting reader")
	}
	out, _ := c.TickPath(1, at)
	if ids := grantIDs(decodedFrames(t, out)); !slices.Equal(ids, []uint64{4, 8}) {
		t.Fatalf("retirement renewed %v", ids)
	}
}

func TestStreamGrantCompaction(t *testing.T) {
	now := time.Unix(20, 0)
	local := zqic.DefaultTransportParams()
	local.InitialMaxStreamsBidi = 3
	c := ownerConn(t, local)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: 8}}, now)
	ping := func() int64 {
		c.Scheduler.EnqueuePing()
		_, pn := c.Tick(now)
		return pn
	}
	// Start one slot into the ring. Leave an interior hole immediately
	// before the grant packet, then fill the span, including slot zero.
	ping()
	receiveACK(c, 1, 0, 0, now)
	ping()
	ping()
	for _, id := range []uint64{4, 0, 8} {
		if !c.Scheduler.EnqueueMaxStreamData(id, 8) {
			t.Fatal("grant refused", id)
		}
	}
	if _, pn := c.Tick(now); pn != 3 {
		t.Fatal("grant packet", pn)
	}
	receiveACK(c, 2, 2, 2, now)
	for i := int64(4); i <= 256; i++ {
		if pn := ping(); pn != i {
			t.Fatal("filling history", pn)
		}
	}
	// The next send moves the grant packet. Supersede its first reader
	// only after that move, then ACK the new send and lose the old one.
	if !c.Scheduler.EnqueueMaxStreamData(4, 8) {
		t.Fatal("replacement refused")
	}
	if _, pn := c.Tick(now); pn != 257 {
		t.Fatal("replacement packet", pn)
	}
	receiveACK(c, 3, 4, 257, now)
	out, _ := c.Tick(now)
	if ids := grantIDs(decodedFrames(t, out)); !slices.Equal(ids, []uint64{0, 8}) {
		t.Fatalf("compaction renewed %v", ids)
	}
}

func TestStreamGrantLossDuringSend(t *testing.T) {
	for _, result := range []string{"sent", "unsent"} {
		t.Run(result, func(t *testing.T) {
			now := time.Unix(20, 0)
			local := appParams()
			local.InitialMaxStreamDataBR = 4
			f := appFlight(t, zqic.ServerRole, local, appParams(), nil)
			keys := appConfig(t, zqic.ClientRole, appParams(), local, nil).Keys
			var buf [1200]byte
			var data []byte
			for _, id := range []uint64{8, 0, 4, 12} {
				data = append(data, appStream(id, 0, "abcd", false)...)
			}
			if err := f.Receive(0, data, now); err != nil {
				t.Fatal(err)
			}
			p, wire := appPrepare(t, f, buf[:], now)
			appSent(t, appPublish(t, p, now), len(wire))
			for range 3 {
				if err := f.QueueDatagram(nil); err != nil {
					t.Fatal(err)
				}
				p, wire = appPrepare(t, f, buf[:], now)
				appSent(t, appPublish(t, p, now), len(wire))
			}
			if err := f.Receive(1, appStream(4, 4, "efgh", false), now); err != nil {
				t.Fatal(err)
			}
			p, wire = appPrepare(t, f, buf[:], now)
			a := appPublish(t, p, now)
			if err := f.StopRead(0, 0); err != nil {
				t.Fatal(err)
			}
			if err := f.Receive(2, append(appSingleACK(nil, 3), appStream(12, 4, "", true)...), now); err != nil {
				t.Fatal(err)
			}
			want := []uint64{8}
			if result == "sent" {
				appSent(t, a, len(wire))
			} else {
				retry, err := a.Release(zqic.DatagramUnsent, 0)
				if err != nil || retry.Abandon() != nil {
					t.Fatal("abandon", err)
				}
				want = []uint64{4, 8}
			}
			p, wire = appPrepare(t, f, buf[:], now)
			_, frames := stopFrames(t, keys, wire, now)
			if got := grantIDs(frames); !slices.Equal(got, want) {
				t.Fatalf("renewed %v, want %v", got, want)
			}
			appSent(t, appPublish(t, p, now), len(wire))
		})
	}
}

func TestStreamGrantAfterFinalSize(t *testing.T) {
	now := time.Unix(20, 0)
	local := appParams()
	local.InitialMaxStreamDataBR, local.InitialMaxStreamsBidi, local.MaxAckDelay = 4, 9, 0
	f := appFlight(t, zqic.ClientRole, local, appParams(), nil)
	var input []byte
	for i := range 9 {
		input = append(input, appStream(uint64(i*4+1), 0, "abcd", false)...)
	}
	for i := range 8 {
		input = append(input, appStream(uint64(i*4+1), 4, "", true)...)
	}
	if err := f.Receive(0, input, now); err != nil {
		t.Fatal(err)
	}

	// Let the ACK use all the space in this packet. No further input or
	// timer is needed to send the sole surviving grant.
	keys := appConfig(t, zqic.ServerRole, appParams(), local, nil).Keys
	var buf [1200]byte
	const overhead = 21
	p, data := appPrepare(t, f, buf[:overhead+5], now)
	_, frames := stopFrames(t, keys, data, now)
	if len(frames) != 1 || frames[0].Type != zqic.FrameACK {
		t.Fatalf("first packet %v", frames)
	}
	appSent(t, appPublish(t, p, now), len(data))
	if at, ok := f.NextDeadline(now); ok {
		t.Fatalf("unexpected deadline %v", at)
	}
	p, data = appPrepare(t, f, buf[:], now)
	_, frames = stopFrames(t, keys, data, now)
	if len(frames) != 1 || frames[0].Type != zqic.FrameMaxStreamData || frames[0].StreamID != 33 || frames[0].Length != 8 {
		t.Fatalf("surviving grant %v", frames)
	}
	appSent(t, appPublish(t, p, now), len(data))
}

func TestStreamGrantShortPacket(t *testing.T) {
	now := time.Unix(20, 0)
	local := zqic.DefaultTransportParams()
	local.InitialMaxData, local.InitialMaxStreamDataBR, local.InitialMaxStreamsBidi = 1024, 4, 24
	c := ownerConn(t, local)
	var input []zqic.ParsedFrame
	for _, id := range []uint64{64, 68, 72, 76, 80, 84, 88, 92, 0} {
		input = append(input, zqic.ParsedFrame{Type: zqic.FrameStream, StreamID: id, Data: []byte("abcd")})
	}
	c.OnPacketReceived(0, input, now)
	out, _ := c.TickPathWithLimit(0, now, 3)
	frames := decodedFrames(t, out)
	if len(frames) != 1 || frames[0].Type != zqic.FrameMaxStreamData || frames[0].StreamID != 0 || frames[0].Length != 8 {
		t.Fatalf("three-byte grant %v", frames)
	}
	out, _ = c.Tick(now)
	frames = decodedFrames(t, out)
	if len(frames) != 8 || c.Scheduler.Pending() {
		t.Fatalf("remaining frames = %d, pending = %t", len(frames), c.Scheduler.Pending())
	}
	for i, fr := range frames {
		if fr.Type != zqic.FrameMaxStreamData || fr.StreamID != uint64(64+i*4) || fr.Length != 8 {
			t.Fatalf("grant %d = %v", i, fr)
		}
	}
}

func TestStreamGrantExplicit(t *testing.T) {
	now := time.Unix(20, 0)
	local := zqic.DefaultTransportParams()
	local.InitialMaxData, local.InitialMaxStreamsBidi = 1024, 9
	c := ownerConn(t, local)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStream, StreamID: 32}}, now)
	s := &c.Scheduler
	for i := range 9 {
		id := uint64(i * 4)
		if s.EnqueueMaxStreamData(id, 9) || !s.EnqueueMaxStreamData(id, 0) || !s.EnqueueMaxStreamData(id, 8) || !s.EnqueueMaxStreamData(id, 4) {
			t.Fatalf("backed grant for stream %d", id)
		}
	}
	s.Reset()
	for i := range 9 {
		out, _ := c.TickPathWithLimit(0, now, 3)
		fs := decodedFrames(t, out)
		if len(fs) != 1 || fs[0].Type != zqic.FrameMaxStreamData || fs[0].StreamID != uint64(i*4) || fs[0].Length != 8 {
			t.Fatalf("grant %d = %x", i, out)
		}
	}
	if s.Pending() {
		t.Fatal("duplicate grants pending")
	}
}

func TestStreamGrantSuccessors(t *testing.T) {
	now := time.Unix(20, 0)
	local := appParams()
	local.InitialMaxStreamDataBR, local.InitialMaxStreamsBidi = 4, 9
	var readers [9]zqic.StreamReader
	cfg := appConfig(t, zqic.ServerRole, local, appParams(), nil)
	cfg.OnReadable = func(r zqic.StreamReader) { readers[r.ID()>>2] = r }
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var input []byte
	for i := range readers {
		input = append(input, appStream(uint64(i*4), 0, "abcd", false)...)
	}
	if err = f.Receive(0, input, now); err != nil {
		t.Fatal(err)
	}
	for _, r := range readers {
		if err := r.Consume(2); err != nil {
			t.Fatal(err)
		}
	}
	keys := appConfig(t, zqic.ClientRole, appParams(), local, nil).Keys
	var buf [1200]byte
	prepare := func(limit uint64, want ...uint64) (zqic.PreparedDatagram, int) {
		t.Helper()
		p, data := appPrepare(t, f, buf[:], now)
		_, frames := stopFrames(t, keys, data, now)
		i := 0
		for _, fr := range frames {
			if fr.Type != zqic.FrameMaxStreamData {
				continue
			}
			expected := limit
			if fr.StreamID == 32 {
				expected = 6
			}
			if i >= len(want) || fr.StreamID != want[i] || fr.Length != expected {
				t.Fatalf("grant %d = (%d, %d), want streams %v with limit %d", i, fr.StreamID, fr.Length, want, expected)
			}
			i++
		}
		if i != len(want) {
			t.Fatalf("got %d grants, want %v", i, want)
		}
		return p, len(data)
	}
	p, n := prepare(6, 0, 4, 8, 12, 16, 20, 24, 28)
	a := appPublish(t, p, now)
	for _, r := range readers[:8] {
		if err := r.Consume(2); err != nil {
			t.Fatal(err)
		}
	}
	appSent(t, a, n)

	// The ninth reader was waiting before any of the eight new limits.
	// A confirmed zero and abandonment leave its turn intact.
	p, _ = prepare(8, 32, 0, 4, 8, 12, 16, 20, 24)
	retry, err := appPublish(t, p, now).Release(zqic.DatagramUnsent, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err = retry.Abandon(); err != nil {
		t.Fatal(err)
	}
	p, n = prepare(8, 32, 0, 4, 8, 12, 16, 20, 24)
	appSent(t, appPublish(t, p, now), n)
	p, n = prepare(8, 28)
	appSent(t, appPublish(t, p, now), n)
}
