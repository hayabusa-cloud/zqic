// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"io"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

// The owner keeps one pending append for this stream.
type writeInterest struct {
	testHandler
	writer zqic.StreamWriter
	signal iox.Signal[struct{}]
	ready  iox.Ready[int64]
}

func (s *writeInterest) Arm(_ iox.Ticket, signal iox.Signal[struct{}]) error {
	s.signal = signal
	if s.writer.Writable() != iox.ErrWouldBlock {
		s.wake()
	}
	return nil
}

func (s *writeInterest) wake() {
	signal := s.signal
	s.signal = iox.Signal[struct{}]{}
	signal.Deliver(struct{}{})
}

func (s *writeInterest) onWritable(w zqic.StreamWriter) {
	if w == s.writer {
		s.wake()
	}
}

func (s *writeInterest) OnStopSending(_ *zqic.ConnState, id zqic.StreamID, _ uint64) {
	if id == s.writer.ID() {
		s.wake()
	}
}

func (s *writeInterest) OnConnectionClose(_ *zqic.ConnState, _ uint64, _ []byte) {
	s.wake()
}

func (s *writeInterest) register(t *testing.T, wait iox.Wait[int64]) {
	t.Helper()
	if err := wait.Arm(func(r iox.Ready[int64]) { s.ready = r }); err != nil {
		t.Fatal(err)
	}
}

func blockedWrite(t *testing.T, interest *writeInterest, received *testHandler, at time.Time) (*zqic.ApplicationFlight, *zqic.ApplicationFlight, iox.Wait[int64]) {
	t.Helper()
	cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), interest)
	cfg.StreamSendBufferSize, cfg.OnWritable = 4, interest.onWritable
	sender, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, interest.writer = openWriter(t, sender)
	peer := appFlight(t, zqic.ServerRole, appParams(), appParams(), received)
	step := iox.WriteStep(interest.writer, []byte("abcdef"), iox.Ticket{Demand: 1}, interest)
	obs, ok := step.Observation()
	_, _, wait := step.Next()
	if !ok || obs.N != 4 || obs.Err != iox.ErrWouldBlock || wait.IsZero() {
		t.Fatal("initial write", obs, wait.IsZero())
	}
	transferReadPacket(t, sender, peer, at)
	if string(received.streamData) != "abcd" {
		t.Fatalf("first delivery %q", received.streamData)
	}
	return sender, peer, wait
}

func TestStreamWriterWriteStep(t *testing.T) {
	for _, tc := range []struct {
		name     string
		armFirst bool
		withdraw bool
		wantErr  error
	}{
		{name: "ACK before registration"},
		{name: "ACK after registration", armFirst: true},
		{name: "withdraw before ACK", armFirst: true, withdraw: true},
		{name: "stop after registration", armFirst: true, wantErr: io.ErrClosedPipe},
		{name: "close before registration", wantErr: zqic.ErrInvalidTransition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var interest writeInterest
			received := new(testHandler)
			at := time.Unix(2020, 0)
			sender, peer, wait := blockedWrite(t, &interest, received, at)
			if tc.armFirst {
				interest.register(t, wait)
			}
			if tc.withdraw {
				if !wait.Withdraw() {
					t.Fatal("could not withdraw pending append")
				}
				interest.signal = iox.Signal[struct{}]{}
			}
			at = at.Add(50 * time.Millisecond)
			switch tc.wantErr {
			case io.ErrClosedPipe:
				stop := zqic.AppendVarint([]byte{byte(zqic.FrameStopSending)}, uint64(interest.writer.ID()))
				if err := sender.Receive(0, zqic.AppendVarint(stop, 7), at); err != nil {
					t.Fatal(err)
				}
			case zqic.ErrInvalidTransition:
				if err := sender.Close(0, nil, at); err != nil {
					t.Fatal(err)
				}
			default:
				transferReadPacket(t, peer, sender, at)
			}
			if !tc.armFirst {
				interest.register(t, wait)
			}
			end, resumed := interest.ready.TryResume()
			want := "abcd"
			if tc.withdraw {
				if resumed {
					t.Fatal("withdrawn write resumed")
				}
			} else {
				total, err, nextWait := end.Next()
				if tc.wantErr == nil {
					want = "abcdef"
				}
				if !resumed || !nextWait.IsZero() || total != int64(len(want)) || err != tc.wantErr {
					t.Fatal("resumed write", resumed, total, err, nextWait.IsZero())
				}
				if _, again := interest.ready.TryResume(); again {
					t.Fatal("resumed the same wake twice")
				}
			}
			if tc.wantErr == nil {
				if err := interest.writer.CloseWrite(); err != nil {
					t.Fatal(err)
				}
				transferReadPacket(t, sender, peer, at.Add(50*time.Millisecond))
				if string(received.streamData) != want || !received.streamFin {
					t.Fatalf("final delivery %q, FIN %t", received.streamData, received.streamFin)
				}
			}
		})
	}
}

func TestStreamWriterWriteStepAfterAnotherAppend(t *testing.T) {
	var interest writeInterest
	received := new(testHandler)
	at := time.Unix(2021, 0)
	sender, peer, wait := blockedWrite(t, &interest, received, at)
	interest.register(t, wait)
	transferReadPacket(t, peer, sender, at.Add(50*time.Millisecond))

	// The owner uses the available space before dispatching the queued retry.
	if n, err := interest.writer.Write([]byte("WXYZ")); n != 4 || err != nil {
		t.Fatal("intervening append", n, err)
	}
	retry, resumed := interest.ready.TryResume()
	obs, ok := retry.Observation()
	_, _, again := retry.Next()
	if !resumed || !ok || obs.N != 0 || obs.Err != iox.ErrWouldBlock || again.IsZero() {
		t.Fatal("full window on resume", resumed, obs, again.IsZero())
	}
	interest.register(t, again)
	transferReadPacket(t, sender, peer, at.Add(100*time.Millisecond))
	transferReadPacket(t, peer, sender, at.Add(150*time.Millisecond))
	end, resumed := interest.ready.TryResume()
	n, err, next := end.Next()
	if !resumed || n != 6 || err != nil || !next.IsZero() {
		t.Fatal("resumed suffix", resumed, n, err, next.IsZero())
	}
	if err := interest.writer.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	transferReadPacket(t, sender, peer, at.Add(200*time.Millisecond))
	if string(received.streamData) != "abcdWXYZef" || !received.streamFin {
		t.Fatalf("final delivery %q, FIN %t", received.streamData, received.streamFin)
	}
}
