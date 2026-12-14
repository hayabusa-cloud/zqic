// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"net/netip"
	"strconv"
	"testing"
	"time"

	"code.hybscloud.com/iox"
)

// Two packets can fill the reliable frame history while leaving plenty of
// packet numbers, flow credit and congestion window for another send.
func fullFrameHistory(t testing.TB, queued int) (*Endpoint, *ApplicationFlight, time.Time) {
	t.Helper()
	ep, err := NewEndpoint(EndpointConfig{Capacity: 1, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	path := DatagramPath{Local: netip.MustParseAddrPort("127.0.0.1:3000"), Peer: netip.MustParseAddrPort("127.0.0.1:3001")}
	peer := DefaultTransportParams()
	peer.InitialMaxStreamsUni = uint64(maxTrackedPackets + queued)
	peer.InitialMaxStreamDataUni, peer.InitialMaxData = 2, 2*peer.InitialMaxStreamsUni
	peer.MaxDatagramFrameSize = MaxDatagramSize
	f, _ := endpointClient(t, ep, path, []byte{0, 1}, 0, peer).Flight()
	now := time.Unix(500, 0)
	if err := f.Receive(0, []byte{byte(FrameHandshakeDone)}, now); err != nil {
		t.Fatal(err)
	}
	if err := f.QueueDatagram(nil); err != nil {
		t.Fatal(err)
	}
	sendFeedbackPacket(t, f, now)
	now = now.Add(100 * time.Millisecond)
	if err := f.Receive(1, []byte{byte(FrameACK), 0, 0, 0, 0}, now); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= maxTrackedPackets+queued; i++ {
		st, err := f.OpenUniStream()
		if err != nil {
			t.Fatal(i, err)
		}
		w, err := f.StreamWriter(st.ID)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := w.Write([]byte{1}); n != 1 || err != nil {
			t.Fatal(n, err)
		}
		if i == maxTrackedPackets/2 || i == maxTrackedPackets {
			now = f.conn.Congestion.ordinaryAt(now)
			sendFeedbackPacket(t, f, now)
		}
	}
	if len(f.conn.Scheduler.recovery.fragments) != maxTrackedPackets || !f.conn.Tracker.hasRoom() || !f.conn.Congestion.deferSend(now) {
		t.Fatal("expected a paced connection with a full frame history")
	}
	return ep, f, now
}

func TestEndpointFrameHistory(t *testing.T) {
	ep, f, now := fullFrameHistory(t, 1)
	dryTurns(t, ep, now)
	pto := now.Add(f.pto())
	if at, ok := ep.Service(now, true); !ok || !at.Equal(pto) {
		t.Errorf("writable wake %v, want probe at %v", at, pto)
	}
	if err := f.QueueDatagram(nil); err != nil {
		t.Fatal(err)
	}
	if at, ok := ep.Service(now, true); !ok || !at.Equal(f.conn.Congestion.nextSend) {
		t.Fatal("missing pacing wake for DATAGRAM", at)
	}
	var buf [MaxDatagramSize]byte
	now = f.conn.Congestion.nextSend
	out, err := ep.Prepare(buf[:], now)
	if err != nil || f.draft.datagrams == 0 {
		t.Fatal("datagram", err)
	}
	send, err := out.Published(now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := send.Release(DatagramSent, out.Size); err != nil {
		t.Fatal(err)
	}

	// Pacing has elapsed. Only feedback or a probe can advance this writer.
	now = f.conn.Congestion.nextSend
	dryTurns(t, ep, now)
	if ep.activeEnd != 0 || !f.conn.Scheduler.Pending() {
		t.Error("full history should park the flight and retain the writer")
	}
	if err := f.Receive(2, []byte{byte(FrameACK), 1, 0, 0, 0}, now); err != nil {
		t.Fatal(err)
	}
	out, err = ep.Prepare(buf[:], now)
	if err != nil || f.conn.Scheduler.hasWriter() {
		t.Fatal("writer after ACK", err)
	}
	// The older packet released the low slots. Reuse its first one.
	frames := f.conn.Scheduler.recovery.fragments
	if !frames[0].prepared || frames[1].live() || !frames[maxTrackedPackets/2].live() {
		t.Fatal("incorrect frame reuse")
	}
	if err := out.Abandon(); err != nil {
		t.Fatal(err)
	}
}

func TestEndpointFrameHistoryProbe(t *testing.T) {
	ep, f, now := fullFrameHistory(t, 1)
	dryTurns(t, ep, now)
	var buf [MaxDatagramSize]byte
	out, err := ep.Prepare(buf[:], now.Add(f.pto()))
	if err != nil || !f.draft.probe || !f.conn.Scheduler.recovery.fragments[0].prepared {
		t.Fatal("expected a probe of the oldest stream packet", err)
	}
	if !f.conn.Scheduler.hasWriter() {
		t.Fatal("probe consumed the waiting writer")
	}
	if err := out.Abandon(); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkEndpointFrameHistory(b *testing.B) {
	for _, n := range []int{1, 64, 256} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			ep, f, _ := fullFrameHistory(b, n)
			now := f.conn.Congestion.nextSend
			var buf [MaxDatagramSize]byte
			dryTurns(b, ep, now)
			b.ReportAllocs()
			for b.Loop() {
				if _, on := ep.Service(now, true); !on {
					b.Fatal("lost probe")
				}
				if _, err := ep.Prepare(buf[:], now); err != iox.ErrWouldBlock {
					b.Fatal(err)
				}
			}
		})
	}
}
