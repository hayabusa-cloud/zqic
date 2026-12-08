// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func checkOLIA(t *testing.T, pm *zqic.PathManager, id uint64, want float64, available bool) {
	t.Helper()
	if got, ok := pm.OLIAAdjustment(id); got != want || ok != available {
		t.Fatalf("path %d adjustment = (%g, %t), want (%g, %t)", id, got, ok, want, available)
	}
}

func TestOLIAPathSets(t *testing.T) {
	at := time.Unix(100, 0)
	window := func(size int) fixedCongestionWindow {
		return fixedCongestionWindow{CongestionController: zqic.NewNewReno(), window: size}
	}
	pm := zqic.NewPathManager(window(100))
	checkOLIA(t, pm, 0, 0, true)
	checkOLIA(t, pm, 7, 0, false)
	// Paths 0, 8 and 2 have the same score, with different byte counts and RTTs.
	// Paths 0, 7 and 9 tie for the largest window. Path 5 belongs to neither set.
	for _, s := range []struct {
		id            uint64
		window, bytes int
		rtt           time.Duration
	}{{0, 100, 10, 1}, {8, 40, 20, 4}, {5, 80, 1, 10}, {7, 100, 1, 3}, {2, 40, 30, 9}, {9, 100, 1, 2}} {
		p := pm.Get(s.id)
		if p == nil {
			p = pm.Add(s.id, window(s.window))
		}
		p.InitiateValidation([8]byte{}, at)
		if !p.OnPathResponse([8]byte{}, at.Add(s.rtt)) {
			t.Fatal("validate path", s.id)
		}
		pn, ok := p.RecordSent(s.bytes, true, at)
		if !ok {
			t.Fatal("send on path", s.id)
		}
		ack := zqic.AckFrame{LargestAcked: pn, Ranges: []zqic.ResolvedRange{{Smallest: pn, Largest: pn}}}
		p.OnACK(&ack, at.Add(s.rtt))
	}
	for _, id := range []uint64{0, 7, 9} {
		checkOLIA(t, pm, id, -1.0/18, true)
	}
	for _, id := range []uint64{8, 2} {
		checkOLIA(t, pm, id, 1.0/12, true)
	}
	checkOLIA(t, pm, 5, 0, true)
	if allocs := testing.AllocsPerRun(1000, func() {
		checkOLIA(t, pm, 8, 1.0/12, true)
	}); allocs != 0 {
		t.Fatalf("six-path adjustment allocated %g times per query", allocs)
	}
	pm.Get(8).SetStandby()
	checkOLIA(t, pm, 8, 0, false)
	checkOLIA(t, pm, 2, 1.0/5, true)
	if !pm.Remove(2) {
		t.Fatal("remove collected path")
	}
	checkOLIA(t, pm, 0, 0, true)
	pm.Get(8).SetAvailable()
	checkOLIA(t, pm, 8, 1.0/5, true)
}

func TestOLIAMissingMeasurements(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	p := pm.Add(9, fixedCongestionWindow{window: zqic.InitialWindow()})
	p.State = zqic.PathValidated
	checkOLIA(t, pm, 9, 0, true) // Equal windows give zero before any RTT sample.
	pm.Add(3, fixedCongestionWindow{window: 1}).State = zqic.PathValidated
	checkOLIA(t, pm, 9, 0, false)
	pm.Get(3).Abandon()
	for _, cc := range []zqic.CongestionController{nil, fixedCongestionWindow{window: -1}, fixedCongestionWindow{window: 0}} {
		other := zqic.NewPathManager(cc)
		other.Add(4, zqic.NewNewReno()).State = zqic.PathValidated
		checkOLIA(t, other, 4, 0, false)
		other.Active().SetStandby()
		checkOLIA(t, other, 4, 0, true)
	}
	pm.Active().SetStandby()
	p.SetStandby()
	checkOLIA(t, pm, 0, 0, false)
}

func TestOLIACrossPathFeedback(t *testing.T) {
	params := zqic.DefaultTransportParams()
	params.InitialMaxPathID = 1
	c := ownerConn(t, params)
	sent := time.Unix(200, 0)
	const rtt = 5 * time.Millisecond
	p0 := c.PathMgr.Get(0)
	p1 := c.PathMgr.Add(1, fixedCongestionWindow{CongestionController: zqic.NewNewReno(), window: 2 * zqic.InitialWindow()})
	p1.InitiateValidation([8]byte{1}, sent.Add(-rtt))
	if !p1.OnPathResponse([8]byte{1}, sent) {
		t.Fatal("validate path one")
	}
	c.Scheduler.EnqueuePing()
	out, low := c.Tick(sent)
	if len(out) == 0 || low != 0 {
		t.Fatal("connection send", low)
	}
	mid, ok := p0.RecordSent(80, true, sent)
	high, ok2 := p0.RecordSent(43, false, sent)
	subject, ok3 := p1.RecordSent(len(out)+80, true, sent)
	if !ok || !ok2 || !ok3 || mid != low+1 || high != mid+1 {
		t.Fatal("owner sends", mid, high, subject)
	}
	// ACK both sources of path-zero packets from path one. The two paths
	// now tie for the best score, so the narrower path zero gets +1/2.
	c.OnPathPacketReceived(0, 0, []zqic.ParsedFrame{contractACK(1, subject, subject)}, sent.Add(rtt))
	c.OnPathPacketReceived(1, 0, []zqic.ParsedFrame{contractACK(0, low, high)}, sent.Add(rtt))
	checkOLIA(t, c.PathMgr, 0, 0.5, true)
	checkOLIA(t, c.PathMgr, 1, -0.5, true)
	later := sent.Add(2 * rtt)
	subject, ok = p1.RecordSent(1, true, later)
	if !ok {
		t.Fatal("path one send")
	}
	c.OnPathPacketReceived(0, 1, []zqic.ParsedFrame{contractACK(1, subject, subject)}, later.Add(rtt))
	// An ACK-only packet and repeated feedback earn no additional bytes.
	c.OnPathPacketReceived(1, 1, []zqic.ParsedFrame{contractACK(0, low, high)}, later.Add(rtt))
	checkOLIA(t, c.PathMgr, 0, 0, true)
	checkOLIA(t, c.PathMgr, 1, 0, true)
}
