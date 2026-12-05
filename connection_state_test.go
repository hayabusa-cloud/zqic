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

// --- Stream ID tests ---

func TestStreamIDClientBidi(t *testing.T) {
	id := zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamBidi, 0)
	if id.Initiator() != zqic.StreamInitClient {
		t.Fatal("expected client")
	}
	if id.Type() != zqic.StreamBidi {
		t.Fatal("expected bidi")
	}
}

func TestStreamIDServerUni(t *testing.T) {
	id := zqic.NewStreamID(zqic.StreamInitServer, zqic.StreamUni, 5)
	if id.Initiator() != zqic.StreamInitServer {
		t.Fatal("expected server")
	}
	if id.Type() != zqic.StreamUni {
		t.Fatal("expected uni")
	}
	if uint64(id) != 5<<2|2|1 {
		t.Fatalf("id=%d", id)
	}
}

// --- StreamMap tests ---

func TestStreamMapOpenBidi(t *testing.T) {
	m := zqic.NewStreamMap(10, 5)
	s, err := m.OpenBidi(zqic.StreamInitClient, 64)
	if err != nil {
		t.Fatal(err)
	}
	if s.ID.Type() != zqic.StreamBidi {
		t.Fatal("expected bidi")
	}
	if m.Len() != 1 {
		t.Fatalf("len=%d", m.Len())
	}
}

func TestStreamMapOpenUni(t *testing.T) {
	m := zqic.NewStreamMap(10, 5)
	s, err := m.OpenUni(zqic.StreamInitServer, 64)
	if err != nil {
		t.Fatal(err)
	}
	if s.ID.Type() != zqic.StreamUni {
		t.Fatal("expected uni")
	}
}

func TestStreamMapLimit(t *testing.T) {
	m := zqic.NewStreamMap(2, 1)
	m.OpenBidi(zqic.StreamInitClient, 64)
	m.OpenBidi(zqic.StreamInitClient, 64)
	_, err := m.OpenBidi(zqic.StreamInitClient, 64)
	if err == nil {
		t.Fatal("expected stream limit error")
	}
}

func TestStreamMapUniLimit(t *testing.T) {
	m := zqic.NewStreamMap(10, 1)
	m.OpenUni(zqic.StreamInitClient, 64)
	_, err := m.OpenUni(zqic.StreamInitClient, 64)
	if err == nil {
		t.Fatal("expected stream limit error")
	}
}

func TestStreamMapGetInsertRemove(t *testing.T) {
	m := zqic.NewStreamMap(10, 10)
	s, _ := m.OpenBidi(zqic.StreamInitClient, 64)
	id := s.ID

	got := m.Get(id)
	if got != s {
		t.Fatal("Get returned wrong stream")
	}

	m.Remove(id)
	if m.Get(id) != nil {
		t.Fatal("stream should be removed")
	}
}

func TestStreamMapInsertDuplicate(t *testing.T) {
	m := zqic.NewStreamMap(10, 10)
	s := zqic.NewStream(zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamBidi, 0), 64)
	if !m.Insert(s) {
		t.Fatal("first insert should succeed")
	}
	if m.Insert(s) {
		t.Fatal("duplicate insert should fail")
	}
}

func TestStreamMapRejectsUndefinedInitiator(t *testing.T) {
	m := zqic.NewStreamMap(1, 1)
	for _, open := range []func(zqic.StreamInitiator, int) (*zqic.Stream, error){m.OpenBidi, m.OpenUni} {
		if st, err := open(zqic.StreamInitiator(2), 64); st != nil || err != zqic.ErrInvalidTransition {
			t.Errorf("undefined initiator returned a stream: %t, error: %v", st != nil, err)
		}
		if _, err := open(zqic.StreamInitClient, 64); err != nil {
			t.Errorf("valid initiator after refusal: %v", err)
		}
	}
}

func TestStreamMapOpenPreservesRegisteredIDs(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind zqic.StreamType
		open func(*zqic.StreamMap, zqic.StreamInitiator, int) (*zqic.Stream, error)
	}{
		{"bidi", zqic.StreamBidi, (*zqic.StreamMap).OpenBidi},
		{"uni", zqic.StreamUni, (*zqic.StreamMap).OpenUni},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := zqic.NewStreamMap(2, 2)
			first := zqic.NewStreamID(zqic.StreamInitServer, tc.kind, 0)
			retired := zqic.NewStreamID(zqic.StreamInitServer, tc.kind, 1)
			st := zqic.NewStream(first, 64)
			if !m.Insert(st) || !m.Insert(zqic.NewStream(retired, 64)) {
				t.Fatal("could not register streams")
			}
			m.Remove(retired)
			if _, err := tc.open(m, zqic.StreamInitServer, 64); err != zqic.ErrStreamLimit {
				t.Errorf("open at the limit returned %v", err)
			}
			m.SetMaxBidi(5)
			m.SetMaxUni(5)
			later := zqic.NewStreamID(zqic.StreamInitServer, tc.kind, 4)
			if !m.Insert(zqic.NewStream(later, 64)) {
				t.Fatal("could not register a later ID")
			}
			next, err := tc.open(m, zqic.StreamInitServer, 64)
			if err != nil || next.ID != first+8 || m.Get(first) != st || m.Get(retired) != nil {
				t.Fatal("open must preserve the live stream, leave the retired ID empty and assign sequence 2")
			}
		})
	}
}

func TestStreamMapStopsAtLargestStreamID(t *testing.T) {
	c := newConnWithStreamCredit(nil, 64, zqic.MaxStreamsLimit, zqic.MaxStreamsLimit)
	c.Streams.SetMaxBidi(zqic.MaxStreamsLimit + 1)
	c.Streams.SetMaxUni(zqic.MaxStreamsLimit + 1)
	for _, kind := range []zqic.StreamType{zqic.StreamBidi, zqic.StreamUni} {
		last := zqic.NewStreamID(zqic.StreamInitServer, kind, zqic.MaxStreamsLimit-1)
		if !c.SendStream(uint64(last), 0, []byte("x"), true) {
			t.Fatalf("could not open final stream %d", last)
		}
		open := c.OpenStream
		if kind == zqic.StreamUni {
			open = c.OpenUniStream
		}
		if st, err := open(); st != nil || err != zqic.ErrStreamLimit {
			t.Errorf("open after stream %d returned a stream: %t, error: %v", last, st != nil, err)
		}
	}
}

func TestStreamMapSetLimits(t *testing.T) {
	m := zqic.NewStreamMap(0, 0)
	_, err := m.OpenBidi(zqic.StreamInitClient, 64)
	if err == nil {
		t.Fatal("expected limit error")
	}
	m.SetMaxBidi(5)
	_, err = m.OpenBidi(zqic.StreamInitClient, 64)
	if err != nil {
		t.Fatal(err)
	}

	_, err = m.OpenUni(zqic.StreamInitClient, 64)
	if err == nil {
		t.Fatal("expected limit error")
	}
	m.SetMaxUni(5)
	_, err = m.OpenUni(zqic.StreamInitClient, 64)
	if err != nil {
		t.Fatal(err)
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
