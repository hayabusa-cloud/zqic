// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"math"
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func TestMinRTTSchedulerBasic(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	p1 := pm.Add(1, zqic.NewNewReno())
	p2 := pm.Add(2, zqic.NewNewReno())

	// Validate both paths with different RTTs
	now := time.Now()
	c1 := [8]byte{1}
	p1.InitiateValidation(c1, now)
	p1.OnPathResponse(c1, now.Add(20*time.Millisecond)) // 20ms RTT

	c2 := [8]byte{2}
	p2.InitiateValidation(c2, now)
	p2.OnPathResponse(c2, now.Add(10*time.Millisecond)) // 10ms RTT

	var sched zqic.MinRTTScheduler
	paths := pm.ValidatedPaths()
	selected := sched.SelectPath(paths)
	if selected == nil {
		t.Fatal("expected a path")
	}
	// Path 2 has lower RTT
	if selected.PathID != 2 {
		t.Errorf("expected path 2 (10ms RTT), got path %d", selected.PathID)
	}
}

func TestMinRTTSchedulerEmpty(t *testing.T) {
	var sched zqic.MinRTTScheduler
	if sched.SelectPath(nil) != nil {
		t.Error("nil paths should return nil")
	}
}

func TestMinRTTSchedulerTieBreak(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	low := pm.Active()
	high := pm.Add(8, nil)
	high.State = zqic.PathValidated
	var sched zqic.MinRTTScheduler
	if got := sched.SelectPath([]*zqic.Path{high, low}); got != low {
		t.Errorf("unmeasured paths in descending order selected %v, want path zero", got)
	}
}

func TestMinRTTSchedulerSkipsStandby(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	p1 := pm.Add(1, zqic.NewNewReno())

	now := time.Now()
	c := [8]byte{1}
	p1.InitiateValidation(c, now)
	p1.OnPathResponse(c, now.Add(5*time.Millisecond))
	p1.SetStandby()

	var sched zqic.MinRTTScheduler
	paths := pm.ValidatedPaths()
	selected := sched.SelectPath(paths)
	// Standby paths are excluded from ValidatedPaths, so only path 0
	if selected == nil || selected.PathID != 0 {
		t.Errorf("expected path 0 (standby excluded), got %v", selected)
	}
}

func TestRoundRobinScheduler(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	p1 := pm.Add(1, zqic.NewNewReno())
	p2 := pm.Add(2, zqic.NewNewReno())

	now := time.Now()
	c1 := [8]byte{1}
	p1.InitiateValidation(c1, now)
	p1.OnPathResponse(c1, now.Add(10*time.Millisecond))

	c2 := [8]byte{2}
	p2.InitiateValidation(c2, now)
	p2.OnPathResponse(c2, now.Add(20*time.Millisecond))

	sched := &zqic.RoundRobinScheduler{}
	paths := pm.ValidatedPaths()

	// Should cycle through all 3 validated paths
	seen := make(map[uint64]int)
	for i := 0; i < 9; i++ {
		p := sched.SelectPath(paths)
		if p == nil {
			t.Fatalf("iteration %d: nil path", i)
		}
		seen[p.PathID]++
	}
	// Each path should be selected 3 times
	for _, pathID := range []uint64{0, 1, 2} {
		if seen[pathID] != 3 {
			t.Errorf("path %d: selected %d times, want 3", pathID, seen[pathID])
		}
	}
}

func TestRoundRobinSchedulerEmpty(t *testing.T) {
	sched := &zqic.RoundRobinScheduler{}
	if sched.SelectPath(nil) != nil {
		t.Error("nil paths should return nil")
	}
}

func TestRoundRobinSchedulerNoValidated(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	pm.Add(1, zqic.NewNewReno()) // unvalidated

	sched := &zqic.RoundRobinScheduler{}
	// Only path 0 is validated (ValidatedPaths returns available+validated)
	paths := pm.ValidatedPaths()
	p := sched.SelectPath(paths)
	if p == nil || p.PathID != 0 {
		t.Errorf("expected path 0, got %v", p)
	}
}

func TestMinRTTSchedulerEqualRTTTieBreak(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	p1 := pm.Add(1, zqic.NewNewReno())
	p2 := pm.Add(2, zqic.NewNewReno())
	now := time.Now()

	// Both paths have a 10 ms RTT.
	c1 := [8]byte{1}
	p1.InitiateValidation(c1, now)
	p1.OnPathResponse(c1, now.Add(10*time.Millisecond))

	c2 := [8]byte{2}
	p2.InitiateValidation(c2, now)
	p2.OnPathResponse(c2, now.Add(10*time.Millisecond))

	var sched zqic.MinRTTScheduler
	paths := []*zqic.Path{p2, p1, pm.Active()}
	selected := sched.SelectPath(paths)
	if selected == nil {
		t.Fatal("expected a path")
	}
	// Lowest ID wins on tie
	if selected.PathID != 1 {
		t.Errorf("tie break: expected path 1, got %d", selected.PathID)
	}
}

func TestMinRTTSchedulerAllUnmeasured(t *testing.T) {
	low := zqic.NewPath(3, nil)
	high := zqic.NewPath(8, nil)
	low.State, high.State = zqic.PathValidated, zqic.PathValidated
	var sched zqic.MinRTTScheduler
	for _, paths := range [][]*zqic.Path{{low, high}, {high, low}} {
		if got := sched.SelectPath(paths); got != low {
			t.Fatalf("selected %v, want path 3", got)
		}
	}
}

func TestRoundRobinSchedulerAllInvalid(t *testing.T) {
	pm := zqic.NewPathManager(nil)
	standby := pm.Active()
	standby.SetStandby()
	unvalidated := pm.Add(1, nil)
	abandoned := pm.Add(2, nil)
	abandoned.Abandon()
	paths := []*zqic.Path{nil, standby, unvalidated, abandoned}
	for _, sched := range []zqic.PathScheduler{zqic.MinRTTScheduler{}, &zqic.RoundRobinScheduler{}} {
		if got := sched.SelectPath(paths); got != nil {
			t.Errorf("%T selected %v from ineligible paths", sched, got)
		}
	}
}

// RoundRobin: wrap-around test
func TestRoundRobinWrapAround(t *testing.T) {
	rr := &zqic.RoundRobinScheduler{}
	cc0 := zqic.NewNewReno()
	cc1 := zqic.NewNewReno()
	p0 := zqic.NewPath(0, cc0)
	p1 := zqic.NewPath(1, cc1)

	// Validate both paths
	now := edgeTestNow
	p0.InitiateValidation([8]byte{1}, now)
	p0.OnPathResponse([8]byte{1}, now)
	p1.InitiateValidation([8]byte{2}, now)
	p1.OnPathResponse([8]byte{2}, now)

	paths := []*zqic.Path{p0, p1}

	// Call SelectPath 3 times to force wrap-around
	first := rr.SelectPath(paths)
	second := rr.SelectPath(paths)
	third := rr.SelectPath(paths)

	if first == nil || second == nil || third == nil {
		t.Fatal("should select paths")
	}
	// Should alternate between paths
	if first.PathID == second.PathID {
		t.Fatal("should alternate paths")
	}
	if first.PathID != third.PathID {
		t.Fatal("should wrap around to first")
	}
}

// MinRTT: all paths standby
func TestMinRTTAllStandby(t *testing.T) {
	sched := zqic.MinRTTScheduler{}
	cc := zqic.NewNewReno()
	p := zqic.NewPath(0, cc)
	p.InitiateValidation([8]byte{1}, edgeTestNow)
	p.OnPathResponse([8]byte{1}, edgeTestNow)
	p.SetStandby()

	result := sched.SelectPath([]*zqic.Path{p})
	if result != nil {
		t.Fatal("should return nil when all standby")
	}
}

// RoundRobin: single path
func TestRoundRobinSinglePath(t *testing.T) {
	rr := &zqic.RoundRobinScheduler{}
	cc := zqic.NewNewReno()
	p := zqic.NewPath(0, cc)
	p.InitiateValidation([8]byte{1}, edgeTestNow)
	p.OnPathResponse([8]byte{1}, edgeTestNow)

	// Should always return the same path
	for i := 0; i < 5; i++ {
		got := rr.SelectPath([]*zqic.Path{p})
		if got != p {
			t.Fatalf("iter %d: expected single path", i)
		}
	}
}

// RoundRobin with no valid paths
func TestRoundRobinNoValidPaths(t *testing.T) {
	rr := &zqic.RoundRobinScheduler{}
	cc := zqic.NewNewReno()
	p := zqic.NewPath(0, cc)
	// Path not validated
	got := rr.SelectPath([]*zqic.Path{p})
	if got != nil {
		t.Fatal("should return nil for unvalidated path")
	}
}

// MinRTT with empty paths
func TestMinRTTEmptyPaths(t *testing.T) {
	sched := zqic.MinRTTScheduler{}
	got := sched.SelectPath(nil)
	if got != nil {
		t.Fatal("should return nil for empty paths")
	}
}

func TestMinRTTSchedulerSkipZeroRTT(t *testing.T) {
	pm := zqic.NewPathManager(nil)
	measured := pm.Add(1, nil)
	measured.InitiateValidation([8]byte{1}, edgeTestNow)
	if !measured.OnPathResponse([8]byte{1}, edgeTestNow.Add(50*time.Millisecond)) {
		t.Fatal("path validation failed")
	}
	var sched zqic.MinRTTScheduler
	for _, paths := range [][]*zqic.Path{{pm.Active(), measured}, {measured, pm.Active()}} {
		if got := sched.SelectPath(paths); got != measured {
			t.Fatalf("selected %v, want the path with a measured RTT", got)
		}
	}
}

func TestRoundRobinSchedulerChangingPaths(t *testing.T) {
	pm := zqic.NewPathManager(nil)
	pm.Active().SetStandby()
	low := pm.Add(3, nil)
	middle := pm.Add(8, nil)
	high := pm.Add(zqic.MaxPathIDLimit, nil)
	low.State, middle.State, high.State = zqic.PathValidated, zqic.PathValidated, zqic.PathValidated
	var sched zqic.RoundRobinScheduler
	if got := sched.SelectPath([]*zqic.Path{middle, low}); got != low {
		t.Fatalf("first selection = %v, want path 3", got)
	}
	if got := sched.SelectPath([]*zqic.Path{low, middle}); got != middle {
		t.Fatalf("after reordering = %v, want path 8", got)
	}
	paths := pm.ValidatedPaths()
	low.SetStandby()
	middle.SetStandby()
	high.SetStandby()
	if got := sched.SelectPath(paths); got != nil {
		t.Fatalf("empty turn selected %v", got)
	}
	if !pm.Remove(middle.PathID) {
		t.Fatal("remove last selected path")
	}
	low.SetAvailable()
	high.SetAvailable()
	for _, want := range []*zqic.Path{high, low} {
		if got := sched.SelectPath(paths); got != want {
			t.Fatalf("after removal = %v, want path %d", got, want.PathID)
		}
	}
}

func TestAppendValidatedPaths(t *testing.T) {
	pm := zqic.NewPathManager(nil)
	zero := pm.Active()
	eight := pm.Add(8, nil)
	pm.Add(4, nil)
	three := pm.Add(3, nil)
	eight.State, three.State = zqic.PathValidated, zqic.PathValidated
	dst := make([]*zqic.Path, 1, 1+pm.Len())
	dst[0] = three
	paths := pm.AppendValidatedPaths(dst)
	if &paths[0] != &dst[0] || !slices.Equal(paths, []*zqic.Path{three, zero, eight, three}) {
		t.Fatal("append lost the prefix, backing storage or manager order")
	}
	owned := pm.ValidatedPaths()
	paths[1] = nil
	if !slices.Equal(owned, []*zqic.Path{zero, eight, three}) {
		t.Fatal("independent collection changed")
	}
	eight.SetStandby()
	three.Abandon()
	if got := pm.AppendValidatedPaths(paths[:0]); !slices.Equal(got, []*zqic.Path{zero}) {
		t.Fatal("refreshed collection", got)
	}
	zero.SetStandby()
	if got := pm.AppendValidatedPaths(dst); len(got) != 1 || got[0] != zero || pm.ValidatedPaths() != nil {
		t.Fatal("empty collection changed the prefix or the owned empty result")
	}
}

func TestPathSchedulerTickPath(t *testing.T) {
	params := zqic.DefaultTransportParams()
	params.InitialMaxPathID = 1
	c := ownerConn(t, params)
	now := edgeTestNow
	fastCC := zqic.NewNewReno()
	fast := c.PathMgr.Add(1, fastCC)
	fast.InitiateValidation([8]byte{1}, now.Add(-time.Millisecond))
	if !fast.OnPathResponse([8]byte{1}, now) {
		t.Fatal("validate path one")
	}
	paths := c.PathMgr.ValidatedPaths()
	var sched zqic.MinRTTScheduler
	selected := sched.SelectPath(paths)
	if selected != fast {
		t.Fatalf("selected %v, want path one", selected)
	}
	c.Scheduler.EnqueuePing()
	out, pn := c.TickPath(selected.PathID, now)
	frames := decodedFrames(t, out)
	if pn != 0 || len(frames) != 1 || frames[0].Type != zqic.FramePing ||
		fastCC.BytesInFlight() != len(out) || c.Congestion.BytesInFlight() != 0 {
		t.Fatal("path one output", pn, frames)
	}
	if _, ok := fast.RecordSent(fastCC.CongestionWindow()-fastCC.BytesInFlight(), true, now); !ok {
		t.Fatal("fill path one's congestion window")
	}
	c.Scheduler.EnqueuePing()
	if out, pn := c.TickPath(selected.PathID, now); len(out) != 0 || pn != -1 {
		t.Fatal("full path sent a PING", pn)
	}
	i := slices.Index(paths, selected)
	paths = slices.Delete(paths, i, i+1)
	selected = sched.SelectPath(paths)
	if selected != c.PathMgr.Get(0) {
		t.Fatalf("selected %v after excluding the full path for this turn, want path zero", selected)
	}
	out, pn = c.TickPath(selected.PathID, now)
	frames = decodedFrames(t, out)
	if pn != 0 || len(frames) != 1 || frames[0].Type != zqic.FramePing || c.Congestion.BytesInFlight() != len(out) {
		t.Fatal("path zero output after path one was blocked", pn, frames)
	}
	paths = c.PathMgr.AppendValidatedPaths(paths[:0])
	if sched.SelectPath(paths) != fast {
		t.Fatal("trying a different sending path changed the manager's next candidates")
	}
}

func TestPathSelectionAllocations(t *testing.T) {
	pm := zqic.NewPathManager(nil)
	pm.Add(3, nil).State = zqic.PathValidated
	pm.Add(8, nil).State = zqic.PathValidated
	paths := make([]*zqic.Path, 0, pm.Len())
	for _, sched := range []zqic.PathScheduler{zqic.MinRTTScheduler{}, &zqic.RoundRobinScheduler{}} {
		if allocs := testing.AllocsPerRun(1000, func() {
			paths = pm.AppendValidatedPaths(paths[:0])
			if sched.SelectPath(paths) == nil {
				t.Fatal("empty selection")
			}
		}); allocs != 0 {
			t.Errorf("%T collection and selection allocated %g times per run", sched, allocs)
		}
	}
}

func TestPathManagerCongestionStats(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	check := func(want int, wantRTT time.Duration) {
		t.Helper()
		if w, rtt := pm.CongestionStats(); w != want || rtt != wantRTT {
			t.Fatalf("got (%d, %v), want (%d, %v)", w, rtt, want, wantRTT)
		}
	}
	const id = 7
	path := pm.Add(id, zqic.NewNewReno())
	initial := zqic.InitialWindow()
	at := time.Unix(100, 0)
	challenge := [8]byte{id}
	path.InitiateValidation(challenge, at)
	check(initial, 0)
	if !path.OnPathResponse(challenge, at.Add(15*time.Millisecond)) {
		t.Fatal("path validation")
	}
	check(2*initial, 15*time.Millisecond)

	// Fill one path's window and acknowledge its packets with a new RTT sample.
	sent := at.Add(time.Second)
	var last int64
	for left := initial; left > 0; {
		size := min(left, zqic.MaxDatagramSize)
		pn, ok := path.RecordSent(size, true, sent)
		if !ok {
			t.Fatal("record send")
		}
		last = pn
		left -= size
	}
	check(2*initial, 15*time.Millisecond)
	ack := zqic.AckFrame{LargestAcked: last, Ranges: []zqic.ResolvedRange{{Smallest: 0, Largest: last}}}
	path.OnACK(&ack, sent.Add(5*time.Millisecond))
	check(3*initial, 5*time.Millisecond)
	path.OnACK(&ack, sent.Add(10*time.Millisecond))
	check(3*initial, 5*time.Millisecond)
	path.SetStandby()
	check(initial, 0)
	path.SetAvailable()
	check(3*initial, 5*time.Millisecond)
	if !pm.Remove(id) {
		t.Fatal("remove settled path")
	}
	check(initial, 0)
	pm.Active().SetStandby()
	check(0, 0)
}

type fixedCongestionWindow struct {
	zqic.CongestionController
	window int
}

func (c fixedCongestionWindow) CongestionWindow() int { return c.window }

func TestPathManagerCongestionStatsBounds(t *testing.T) {
	pm := zqic.NewPathManager(nil)
	at := time.Unix(200, 0)
	measure := func(p *zqic.Path, rtt time.Duration) {
		t.Helper()
		p.InitiateValidation([8]byte{1}, at)
		if !p.OnPathResponse([8]byte{1}, at.Add(rtt)) {
			t.Fatal("path validation")
		}
	}
	measure(pm.Active(), time.Millisecond)
	measure(pm.Add(9, fixedCongestionWindow{window: -1}), 2*time.Millisecond)
	if w, rtt := pm.CongestionStats(); w != 0 || rtt != time.Millisecond {
		t.Fatal("RTT from a path without a controller", w, rtt)
	}
	measure(pm.Add(2, fixedCongestionWindow{window: math.MaxInt - 1}), 3*time.Millisecond)
	measure(pm.Add(5, fixedCongestionWindow{window: 4}), 5*time.Millisecond)
	if allocs := testing.AllocsPerRun(1000, func() {
		if w, rtt := pm.CongestionStats(); w != math.MaxInt || rtt != time.Millisecond {
			t.Fatal("saturated window and minimum RTT", w, rtt)
		}
	}); allocs != 0 {
		t.Fatalf("path congestion observation allocated %g times per call", allocs)
	}
}
