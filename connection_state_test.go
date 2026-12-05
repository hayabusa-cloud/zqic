// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"math"
	"testing"

	"code.hybscloud.com/zqic"
)

// --- Connection state machine tests ---

func TestConnTransitionIdleToHandshake(t *testing.T) {
	s, err := zqic.ConnTransition(zqic.ConnIdle, zqic.EventRecvInitial)
	if err != nil || s != zqic.ConnHandshake {
		t.Fatalf("state=%d err=%v", s, err)
	}
}

func TestConnTransitionHandshakeToEstablished(t *testing.T) {
	s, err := zqic.ConnTransition(zqic.ConnHandshake, zqic.EventHandshakeComplete)
	if err != nil || s != zqic.ConnEstablished {
		t.Fatalf("state=%d err=%v", s, err)
	}
}

func TestConnTransitionShutdown(t *testing.T) {
	for _, from := range []zqic.ConnState{zqic.ConnHandshake, zqic.ConnEstablished} {
		for _, tc := range []struct {
			event zqic.ConnEvent
			want  zqic.ConnState
		}{
			{zqic.EventClose, zqic.ConnDraining},
			{zqic.EventTimeout, zqic.ConnDraining},
			{zqic.EventError, zqic.ConnClosing},
		} {
			s, err := zqic.ConnTransition(from, tc.event)
			if err != nil || s != tc.want {
				t.Fatalf("from=%d event=%d state=%d err=%v", from, tc.event, s, err)
			}
		}
	}
	if s, err := zqic.ConnTransition(zqic.ConnClosing, zqic.EventClose); s != zqic.ConnDraining || err != nil {
		t.Fatal(s, err)
	}
	if s, err := zqic.ConnTransition(zqic.ConnClosing, zqic.EventDrainComplete); s != zqic.ConnClosed || err != nil {
		t.Fatal(s, err)
	}
	if s, err := zqic.ConnTransition(zqic.ConnIdle, zqic.EventError); s != zqic.ConnClosing || err != nil {
		t.Fatal(s, err)
	}
}

func TestConnTransitionDrainingToClosed(t *testing.T) {
	s, err := zqic.ConnTransition(zqic.ConnDraining, zqic.EventDrainComplete)
	if err != nil || s != zqic.ConnClosed {
		t.Fatalf("state=%d err=%v", s, err)
	}
}

func TestConnTransitionInvalid(t *testing.T) {
	cases := []struct {
		state zqic.ConnState
		event zqic.ConnEvent
	}{
		{zqic.ConnIdle, zqic.EventDrainComplete},
		{zqic.ConnIdle, zqic.EventHandshakeComplete},
		{zqic.ConnHandshake, zqic.EventRecvInitial},
		{zqic.ConnEstablished, zqic.EventRecvInitial},
		{zqic.ConnDraining, zqic.EventClose},
		{zqic.ConnClosed, zqic.EventClose},
		{zqic.ConnClosed, zqic.EventRecvInitial},
	}
	for _, tc := range cases {
		_, err := zqic.ConnTransition(tc.state, tc.event)
		if err == nil {
			t.Fatalf("expected error for state=%d event=%d", tc.state, tc.event)
		}
	}
}

// --- FlowController tests ---

func TestFlowControllerConsume(t *testing.T) {
	fc := zqic.NewFlowController(100, 0.5)
	if err := fc.Consume(50); err != nil {
		t.Fatal(err)
	}
	if fc.Available() != 50 {
		t.Fatalf("available=%d", fc.Available())
	}
}

func TestFlowControllerExceed(t *testing.T) {
	fc := zqic.NewFlowController(100, 0.5)
	if err := fc.Consume(101); err == nil {
		t.Fatal("expected flow control error")
	}
}

func TestFlowControllerShouldUpdate(t *testing.T) {
	fc := zqic.NewFlowController(100, 0.5)
	fc.Consume(49)
	if fc.ShouldUpdate() {
		t.Fatal("should not trigger at 49%")
	}
	fc.Consume(1)
	if !fc.ShouldUpdate() {
		t.Fatal("should trigger at 50%")
	}
}

func TestFlowControllerUpdate(t *testing.T) {
	fc := zqic.NewFlowController(100, 0.5)
	fc.Consume(80)
	newMax := fc.Update(200)
	if newMax != 200 {
		t.Fatalf("new_max=%d", newMax)
	}
	if fc.MaxData() != 200 {
		t.Fatalf("max_data=%d", fc.MaxData())
	}
}

func TestFlowControllerConsumed(t *testing.T) {
	fc := zqic.NewFlowController(100, 0.5)
	fc.Consume(30)
	if fc.Consumed() != 30 {
		t.Fatalf("consumed=%d", fc.Consumed())
	}
}

func TestFlowControllerConsumeTo(t *testing.T) {
	fc := zqic.NewFlowController(100, 0.5)
	if err := fc.ConsumeTo(30); err != nil {
		t.Fatal(err)
	}
	if err := fc.ConsumeTo(20); err != nil {
		t.Fatalf("lower offset should be idempotent: %v", err)
	}
	if fc.Consumed() != 30 {
		t.Fatalf("consumed=%d", fc.Consumed())
	}
	if err := fc.ConsumeTo(101); err == nil {
		t.Fatal("expected flow control error")
	}
}

func TestFlowControllerInvalidHighWater(t *testing.T) {
	for _, mark := range []float64{math.Inf(-1), -0.5, 0, 1, 1.5, math.Inf(1), math.NaN()} {
		fc := zqic.NewFlowController(100, mark)
		if err := fc.Consume(49); err != nil || fc.ShouldUpdate() {
			t.Fatalf("high water %v at 49 bytes: update %t, err %v", mark, fc.ShouldUpdate(), err)
		}
		if err := fc.Consume(1); err != nil || !fc.ShouldUpdate() {
			t.Fatalf("high water %v at 50 bytes: update %t, err %v", mark, fc.ShouldUpdate(), err)
		}
	}
}

func TestFlowControllerAvailableExhausted(t *testing.T) {
	fc := zqic.NewFlowController(100, 0.5)
	fc.Consume(100)
	if fc.Available() != 0 {
		t.Fatalf("available=%d", fc.Available())
	}
}

func TestFlowControllerConsumeOverflow(t *testing.T) {
	fc := zqic.NewFlowController(^uint64(0), 0.5)
	// Consume nearly all capacity
	if err := fc.Consume(^uint64(0) - 10); err != nil {
		t.Fatal(err)
	}
	// Now consume amount that would cause uint64 wraparound
	if err := fc.Consume(20); err == nil {
		t.Fatal("expected ErrFlowControl for uint64 overflow")
	}
}
