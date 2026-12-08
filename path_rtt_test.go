// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func acknowledgePathBytes(t *testing.T, p *zqic.Path, size int, sent time.Time, rtt time.Duration) {
	t.Helper()
	pn, ok := p.RecordSent(size, true, sent)
	if !ok {
		t.Fatal("send on path", p.PathID)
	}
	ack := zqic.AckFrame{LargestAcked: pn, Ranges: []zqic.ResolvedRange{{Smallest: pn, Largest: pn}}}
	p.OnACK(&ack, sent.Add(rtt))
}

func TestPathValidationRTTFallback(t *testing.T) {
	var empty zqic.Path
	if empty.SmoothedRTT() != 0 || empty.MinRTT() != 0 {
		t.Fatal("zero-value path reported an RTT")
	}
	p := zqic.NewPath(1, zqic.NewNewReno())
	initial := p.Loss().SmoothedRTT()
	at := time.Unix(100, 0)
	for i, elapsed := range []time.Duration{8 * time.Millisecond, 3 * time.Millisecond, 12 * time.Millisecond, 0} {
		challenge := [8]byte{byte(i)}
		p.InitiateValidation(challenge, at)
		if !p.OnPathResponse(challenge, at.Add(elapsed)) {
			t.Fatal("validation", i)
		}
		at = at.Add(time.Second)
	}
	if got, minimum := p.SmoothedRTT(), p.MinRTT(); got != 12*time.Millisecond || minimum != 3*time.Millisecond {
		t.Errorf("validation RTTs = (%v, %v), want (12ms, 3ms)", got, minimum)
	}
	if p.Loss().SmoothedRTT() != initial || p.Loss().MinRTT() != 0 {
		t.Fatal("validation changed the recovery estimator")
	}
	acknowledgePathBytes(t, p, 100, at, 18*time.Millisecond)
	if got, minimum := p.SmoothedRTT(), p.MinRTT(); got != 18*time.Millisecond || minimum != got {
		t.Errorf("first ACK RTTs = (%v, %v), want (18ms, 18ms)", got, minimum)
	}
}

func TestPathRevalidationPreservesACKRTT(t *testing.T) {
	params := zqic.DefaultTransportParams()
	params.InitialMaxPathID = 1
	c := ownerConn(t, params)
	pm := c.PathMgr
	p1 := pm.Add(1, fixedCongestionWindow{CongestionController: zqic.NewNewReno(), window: zqic.InitialWindow() / 2})
	at := time.Unix(200, 0)
	validate := func(received int64, start time.Time, rtt time.Duration) {
		t.Helper()
		token := [8]byte{byte(received)}
		p1.InitiateValidation(token, start)
		c.OnPathPacketReceived(1, received, []zqic.ParsedFrame{{Type: zqic.FramePathResponse, Data: token[:]}}, start.Add(rtt))
		if !p1.IsValidated() {
			t.Fatal("validate path one")
		}
	}
	validate(0, at, 6*time.Millisecond)
	acknowledgePathBytes(t, pm.Active(), 200, at.Add(time.Second), 10*time.Millisecond)
	acknowledgePathBytes(t, p1, 100, at.Add(time.Second), 4*time.Millisecond)
	acknowledgePathBytes(t, p1, 100, at.Add(2*time.Second), 12*time.Millisecond)
	check := func() {
		t.Helper()
		if got, minimum := p1.SmoothedRTT(), p1.MinRTT(); got != 5*time.Millisecond || minimum != 4*time.Millisecond {
			t.Errorf("path RTTs = (%v, %v), want (5ms, 4ms)", got, minimum)
		}
		if _, rtt := pm.CongestionStats(); rtt != 5*time.Millisecond {
			t.Errorf("minimum smoothed RTT = %v, want 5ms", rtt)
		}
		if (zqic.MinRTTScheduler{}).SelectPath(pm.ValidatedPaths()) != p1 {
			t.Error("scheduler missed the faster path")
		}
		if alpha, ok := pm.OLIAAdjustment(1); !ok || alpha != 0.5 {
			t.Errorf("adjustment = (%g, %t), want (0.5, true)", alpha, ok)
		}
	}
	check()
	validate(1, at.Add(3*time.Second), 12*time.Millisecond)
	check()
	start := at.Add(4 * time.Second)
	p1.InitiateValidation([8]byte{2}, start)
	deadline := start.Add(15 * time.Millisecond)
	if p1.CheckTimeout(deadline.Add(-time.Nanosecond), time.Second) || !p1.CheckTimeout(deadline, time.Second) {
		t.Fatal("validation deadline did not use the 5ms smoothed RTT")
	}
}

func TestInitialPathInheritsMeasuredRTT(t *testing.T) {
	for _, provisional := range []time.Duration{0, 2 * time.Millisecond} {
		t.Run(provisional.String(), func(t *testing.T) {
			at := time.Unix(300, 0)
			c := zqic.NewConn(nil, 0, 0, 0)
			pn := sendPing(t, c, at)
			receiveACK(c, 0, pn, pn, at.Add(8*time.Millisecond))
			c.PathMgr = zqic.NewPathManager(c.Congestion)
			p := c.PathMgr.Active()
			if provisional > 0 {
				p.InitiateValidation([8]byte{1}, at)
				if !p.OnPathResponse([8]byte{1}, at.Add(provisional)) {
					t.Fatal("initial validation")
				}
			}
			c.Tick(at.Add(time.Second))
			if p.Loss() != &c.Loss || p.SmoothedRTT() != 8*time.Millisecond || p.MinRTT() != 8*time.Millisecond {
				t.Errorf("attached path RTTs = (%v, %v), want (8ms, 8ms)", p.SmoothedRTT(), p.MinRTT())
			}
			token := [8]byte{2}
			c.Migration = zqic.NewMigrationController()
			c.Migration.BeginProbe(token, time.Second, at.Add(2*time.Second))
			c.SendPathChallenge(token)
			c.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FramePathResponse, Data: token[:]}}, at.Add(3*time.Second))
			if !c.PathValidated() || p.SmoothedRTT() != 0 || p.MinRTT() != 0 {
				t.Fatal("replacement path retained an RTT", p.SmoothedRTT(), p.MinRTT())
			}
			acknowledgePathBytes(t, p, 100, at.Add(4*time.Second), 13*time.Millisecond)
			if p.SmoothedRTT() != 13*time.Millisecond || p.MinRTT() != 13*time.Millisecond {
				t.Fatal("first ACK on the replacement path", p.SmoothedRTT(), p.MinRTT())
			}
		})
	}
}
