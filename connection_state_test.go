// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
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
