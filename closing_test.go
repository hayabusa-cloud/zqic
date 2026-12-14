// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

type closeObserver struct {
	testHandler
	notify func(zqic.ConnState, uint64, []byte)
}

func (h *closeObserver) OnConnectionClose(state *zqic.ConnState, code uint64, reason []byte) {
	h.notify(*state, code, reason)
}

type closingStreamHandler struct {
	testHandler
	onOpen     func()
	onData     func()
	closeCalls int
}

func (h *closingStreamHandler) OnStream(_ *zqic.ConnState, _ zqic.StreamID) {
	if h.onOpen != nil {
		h.onOpen()
	}
}

func (h *closingStreamHandler) OnStreamData(state *zqic.ConnState, id zqic.StreamID, data []byte, fin bool) {
	h.testHandler.OnStreamData(state, id, data, fin)
	if h.onData != nil {
		h.onData()
	}
}

func (h *closingStreamHandler) OnConnectionClose(state *zqic.ConnState, code uint64, reason []byte) {
	h.closeCalls++
	h.testHandler.OnConnectionClose(state, code, reason)
}

func TestCloseDuringStreamIntroduction(t *testing.T) {
	now := time.Unix(40, 0)
	local := appParams()
	local.ReliableResetEnabled = true
	var reset [32]byte
	n := zqic.EncodeResetStreamAtFrame(reset[:], zqic.ResetStreamAtFrame{StreamID: 1, ErrorCode: 7})
	for _, tc := range []struct {
		name  string
		frame []byte
	}{
		{"data and FIN", appStream(1, 0, "hello", true)},
		{"empty FIN", appStream(1, 0, "", true)},
		{"reset", []byte{byte(zqic.FrameResetStream), 1, 7, 0}},
		{"reliable reset", reset[:n]},
		{"stop sending", []byte{byte(zqic.FrameStopSending), 1, 7}},
		{"grant", []byte{byte(zqic.FrameMaxStreamData), 1, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := new(closingStreamHandler)
			f := appFlight(t, zqic.ClientRole, local, appParams(), h)
			h.onOpen = func() {
				if err := f.Close(23, nil, now); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.Receive(0, tc.frame, now); err != nil || f.State() != zqic.ConnClosing || h.closeCode != 23 {
				t.Fatal("close during OnStream", err, f.State(), h.closeCode)
			}
			if len(h.streamData) != 0 || h.streamFin || h.resetCode != 0 || h.stopSendingSeen != 0 {
				t.Fatalf("delivered after close: data %q, FIN %t, reset %d, stop %d", h.streamData, h.streamFin, h.resetCode, h.stopSendingSeen)
			}
		})
	}
}

func TestStreamCreditCrossesOwnerClose(t *testing.T) {
	h := new(closingStreamHandler)
	const credit = 64
	c := newConnWithStreamCredit(h, credit, 1, 0)
	c.State = zqic.ConnEstablished
	h.onOpen = func() { c.Scheduler.EnqueueConnectionClose(23, nil) }
	c.OnPacketReceived(0, []zqic.ParsedFrame{
		{Type: zqic.FrameMaxStreamData, StreamID: 0, MaxStreamData: 128},
		{Type: zqic.FrameApplicationClose, ErrorCode: 7},
	}, time.Unix(42, 0))
	if c.State != zqic.ConnDraining || h.closeCode != 23 {
		t.Fatal("crossed close", c.State, h.closeCode)
	}
	st := c.Streams.Get(0)
	if st == nil {
		t.Fatal("missing peer stream")
	}
	if st.SendMaxData != credit {
		t.Fatalf("stream credit after local close was %d, want %d", st.SendMaxData, credit)
	}
}

func TestStreamCreditSpentBeforeOwnerClose(t *testing.T) {
	h := new(testHandler)
	c := zqic.NewConn(h, 3, 1, 0)
	c.State = zqic.ConnEstablished
	h.onStream = func(id zqic.StreamID) {
		if !c.SendStream(uint64(id), 0, []byte("abc"), true) {
			t.Fatal("grant unavailable during introduction")
		}
		c.Scheduler.EnqueueConnectionClose(23, nil)
	}
	c.OnPacketReceived(0, []zqic.ParsedFrame{
		{Type: zqic.FrameMaxStreamData, StreamID: 0, MaxStreamData: 4},
		{Type: zqic.FrameApplicationClose, ErrorCode: 7},
	}, time.Unix(42, 0))
	st := c.Streams.Get(0)
	if c.State != zqic.ConnDraining || h.closeCode != 23 || st == nil || st.SendMaxData != 4 || st.SendCredit != 3 {
		t.Fatal("spent grant across close", c.State, h.closeCode, st)
	}
}

func smallReceiveFlight(t *testing.T, h zqic.Handler) *zqic.ApplicationFlight {
	t.Helper()
	local := appParams()
	local.InitialSourceCID = []byte("rx")
	local.InitialMaxData = 8
	local.InitialMaxStreamDataBL, local.InitialMaxStreamDataBR, local.InitialMaxStreamDataUni = 8, 8, 8
	local.ReliableResetEnabled = true
	cfg := appConfig(t, zqic.ClientRole, local, appParams(), h)
	cfg.StreamBufferSize = 8
	f, err := zqic.NewApplicationFlight(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestAbortDuringWrappedStreamDelivery(t *testing.T) {
	now := time.Unix(41, 0)
	h := new(closingStreamHandler)
	f := smallReceiveFlight(t, h)
	ep, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := ep.Adopt(endpointPath(), f)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Receive(0, appStream(1, 0, "abcdef", false), now); err != nil {
		t.Fatal(err)
	}
	var wire [1200]byte
	p, data := appPrepare(t, f, wire[:], now)
	appSent(t, appPublish(t, p, now), len(data))
	n := zqic.EncodeResetStreamAtFrame(wire[:], zqic.ResetStreamAtFrame{StreamID: 1, ErrorCode: 7, FinalSize: 10, ReliableSize: 10})
	if err := f.Receive(1, wire[:n], now); err != nil || h.resetCode != 0 {
		t.Fatal("reset before the reliable prefix arrived", err, h.resetCode)
	}
	cause := errors.New("owner aborted during delivery")
	h.onData = func() {
		h.onData = nil
		if err := ref.Abort(cause); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Receive(2, appStream(1, 6, "ghij", false), now); err != cause || f.State() != zqic.ConnClosed || !h.connClosed {
		t.Fatal("abort during first span", err, f.State(), h.connClosed)
	}
	if string(h.streamData) != "abcdefgh" || h.resetCode != 0 {
		t.Fatalf("delivered through abort: data %q, reset %d", h.streamData, h.resetCode)
	}
}

func TestConnectionPeerDraining(t *testing.T) {
	for _, typ := range []zqic.FrameType{zqic.FrameConnectionClose, zqic.FrameApplicationClose} {
		var want error = zqic.TransportCloseError{Code: 7, Remote: true}
		if typ == zqic.FrameApplicationClose {
			want = zqic.ApplicationCloseError{Code: 7, Remote: true}
		}
		var c *zqic.Conn
		calls := 0
		h := &closeObserver{notify: func(state zqic.ConnState, code uint64, reason []byte) {
			calls++
			if state != zqic.ConnDraining || code != 7 || string(reason) != "bye" {
				t.Fatal("peer close notification", state, code, reason)
			}
			if got := c.CloseCause(); got != want {
				t.Fatalf("cause in handler = %v, want %v", got, want)
			}
			c.Scheduler.EnqueueConnectionClose(0, nil)
		}}
		c = datagramConn(t, h, 32, 32)
		if err := c.CloseCause(); err != nil {
			t.Fatal("open connection", err)
		}
		now := time.Unix(12, 0)
		if err := c.QueueDatagram([]byte("queued")); err != nil {
			t.Fatal(err)
		}
		closeFrame := zqic.ParsedFrame{Type: typ, ErrorCode: 7, Reason: []byte("bye")}
		frames := []zqic.ParsedFrame{closeFrame, {Type: zqic.FrameDatagram, Data: []byte("late")}}
		c.OnPacketReceived(0, frames, now)
		c.OnPacketReceived(0, frames, now)
		c.OnPacketReceived(1, frames, now)
		c.Scheduler.EnqueuePing()
		c.Scheduler.EnqueueConnectionClose(1, nil)
		if calls != 1 || len(h.datagramData) != 0 || c.Scheduler.EnqueueCrypto(0, []byte("x")) ||
			c.Scheduler.EnqueueRetireConnectionID(1) || c.QueueDatagram(nil) != zqic.ErrInvalidTransition ||
			c.Scheduler.Pending() {
			t.Fatal("draining admission or notification", calls)
		}
		var buf [64]byte
		pb := zqic.NewPacketBuilder(buf[:], len(buf))
		if n := c.Scheduler.BuildPacket(pb); n != 0 || pb.Written() != 0 {
			t.Fatal("scheduler wrote after peer close", n)
		}
		if b, pn := c.Tick(now); len(b) != 0 || pn != -1 || c.PNState.LargestSent != 0 {
			t.Fatal("draining send", b, pn)
		}
	}
}

func TestConnectionOwnerSuppliedPeerClose(t *testing.T) {
	h := new(testHandler)
	c := zqic.NewConn(h, 64, 1, 1)
	c.Scheduler.EnqueuePing()
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameConnectionClose, ErrorCode: 3}}, time.Time{})
	if b, pn := c.Tick(time.Time{}); !h.connClosed || h.closeCode != 3 || c.State != zqic.ConnDraining ||
		b != nil || pn != -1 || c.Scheduler.Pending() {
		t.Fatal("externally authenticated close", c.State, b, pn)
	}
}

func TestConnectionTransportCloseTrigger(t *testing.T) {
	now := time.Unix(42, 0)
	for _, tc := range []struct {
		name    string
		frame   zqic.ParsedFrame
		trigger zqic.FrameType
	}{
		{"wrong role", zqic.ParsedFrame{Type: zqic.FrameHandshakeDone}, zqic.FrameHandshakeDone},
		{"invalid projection", zqic.ParsedFrame{Type: zqic.FrameMaxPathID, Err: zqic.ErrFrameEncoding}, zqic.FrameMaxPathID},
		{"unencodable type", zqic.ParsedFrame{Type: zqic.MaxVarint + 1, Err: zqic.ErrFrameEncoding}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := new(closeObserver)
			c := datagramConn(t, h, 16, 16)
			calls := 0
			h.notify = func(_ zqic.ConnState, code uint64, _ []byte) {
				calls++
				b, _ := c.Tick(now)
				fr, n, err := zqic.ParseFrame(b)
				if err != nil || n != len(b) || fr.Type != zqic.FrameConnectionClose || fr.ErrorCode != code || fr.FrameTypeVal != uint64(tc.trigger) {
					t.Errorf("close body %x, want code %#x and frame %#x, err %v", b, code, tc.trigger, err)
				}
			}
			c.OnPacketReceived(0, []zqic.ParsedFrame{tc.frame}, now)
			if calls != 1 {
				t.Fatalf("close callbacks %d, want 1", calls)
			}
		})
	}
}

func TestConnectionLocalClosing(t *testing.T) {
	var now time.Time
	calls := 0
	h := &closeObserver{notify: func(state zqic.ConnState, code uint64, reason []byte) {
		calls++
		if state != zqic.ConnClosing || code != 7 || string(reason) != "bye" {
			t.Fatal("local close notification", state, code, reason)
		}
	}}
	c := datagramConn(t, h, 32, 32)
	reason := []byte("bye")
	c.Scheduler.EnqueueConnectionClose(7, reason)
	copy(reason, "new")
	c.Scheduler.EnqueueConnectionClose(9, reason)
	c.Scheduler.Reset()
	c.Scheduler.EnqueuePing()
	if b, pn := c.TickPathWithLimit(0, now, 6); len(b) != 0 || pn != -1 || !c.Scheduler.Pending() {
		t.Fatal("short close budget", b, pn)
	}
	b, pn := c.TickPathWithLimit(0, now, 7)
	fs := decodedFrames(t, b)
	if pn != 0 || len(fs) != 1 || fs[0].Type != zqic.FrameConnectionClose ||
		fs[0].ErrorCode != 7 || string(fs[0].ReasonPhrase) != "bye" || c.Scheduler.Pending() {
		t.Fatal("close output", pn, fs)
	}
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameDatagram, Data: []byte("late")}}, now)
	if c.State != zqic.ConnClosing || len(h.datagramData) != 0 {
		t.Fatal("ordinary frame during closing")
	}
	c.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FrameApplicationClose}}, now)
	if c.State != zqic.ConnDraining || calls != 1 || c.CloseCause() != (zqic.TransportCloseError{Code: 7}) {
		t.Fatal("crossed close", c.State, calls, c.CloseCause())
	}
}

func TestCloseCauseDuringCallbackAbort(t *testing.T) {
	ep, err := zqic.NewEndpoint(zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 2})
	if err != nil {
		t.Fatal(err)
	}
	var f *zqic.ApplicationFlight
	var ref zqic.ConnRef
	want := zqic.ApplicationCloseError{Code: 7, Remote: true}
	abort := errors.New("return the route")
	calls := 0
	h := &closeObserver{notify: func(state zqic.ConnState, _ uint64, _ []byte) {
		calls++
		if state != zqic.ConnDraining || f.CloseCause() != want {
			t.Fatal("before abort", state, f.CloseCause())
		}
		if err := ref.Abort(abort); err != nil {
			t.Fatal(err)
		}
	}}
	f = smallReceiveFlight(t, h)
	ref, err = ep.Adopt(endpointPath(), f)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Receive(0, []byte{0x1d, 7, 0}, time.Unix(100, 0)); err != abort {
		t.Fatal("receive after callback abort", err)
	}
	next := smallReceiveFlight(t, nil)
	if _, err := ep.Adopt(endpointPath(), next); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || f.Err() != abort || f.CloseCause() != want || next.CloseCause() != nil {
		t.Fatal("after route reuse", calls, f.Err(), f.CloseCause(), next.CloseCause())
	}
}

func TestConnectionCrossedCloseBeforeOutput(t *testing.T) {
	for _, samePacket := range []bool{false, true} {
		calls := 0
		h := &closeObserver{notify: func(state zqic.ConnState, code uint64, _ []byte) {
			calls++
			if state != zqic.ConnClosing || code != uint64(zqic.ProtocolViolation) {
				t.Fatal(state, code)
			}
		}}
		c := datagramConn(t, h, 16, 16)
		localError := zqic.ParsedFrame{Type: zqic.FrameHandshakeDone}
		peerClose := zqic.ParsedFrame{Type: zqic.FrameConnectionClose}
		var now time.Time
		if samePacket {
			c.OnPacketReceived(0, []zqic.ParsedFrame{localError, peerClose}, now)
		} else {
			c.OnPacketReceived(0, []zqic.ParsedFrame{localError}, now)
			if !c.Scheduler.Pending() {
				t.Fatal("local error lost close")
			}
			c.OnPathPacketReceived(4, 1, []zqic.ParsedFrame{peerClose}, now)
			c.OnPacketReceived(1, []zqic.ParsedFrame{{Type: zqic.FrameConnectionClose, Err: zqic.ErrFrameEncoding}}, now)
			if c.State != zqic.ConnClosing {
				t.Fatal("unaccepted close discarded pending output")
			}
			c.OnPacketReceived(2, []zqic.ParsedFrame{peerClose}, now)
		}
		if b, pn := c.Tick(now); c.State != zqic.ConnDraining || calls != 1 || b != nil || pn != -1 || c.Scheduler.Pending() {
			t.Fatal("peer close before local output", samePacket, c.State, calls, b, pn)
		}
	}
}

func TestStandaloneCloseOutput(t *testing.T) {
	var s zqic.Scheduler
	var raw [8]byte
	pb := zqic.NewPacketBuilder(raw[:], len(raw))
	s.EnqueuePing()
	s.EnqueueConnectionClose(zqic.MaxVarint+1, nil)
	if n := s.BuildPacket(pb); n != 1 || !bytes.Equal(pb.Bytes(), []byte{byte(zqic.FramePing)}) {
		t.Fatal("invalid close changed queued work")
	}
	s.EnqueueConnectionClose(1, []byte("bye"))
	s.EnqueuePing()
	if s.EnqueueDatagram(nil) || s.EnqueueCrypto(0, nil) || s.EnqueueStream(0, 0, nil, true) {
		t.Fatal("admitted data behind close")
	}
	pb.Reset()
	if n := s.BuildPacket(pb); n != 1 || len(decodedFrames(t, pb.Bytes())) != 1 || s.Pending() {
		t.Fatal("mixed close packet", n, pb.Bytes())
	}
	s.EnqueuePing()
	if !s.Pending() {
		t.Fatal("standalone scheduler failed to accept the next batch")
	}
}

func TestConnectionCloseReasonCapacity(t *testing.T) {
	// One type byte, a two-byte error code, the triggering frame type and
	// the two-byte reason length occupy six bytes.
	for _, n := range []int{zqic.MaxDatagramSize - 6, zqic.MaxDatagramSize - 5} {
		reason := bytes.Repeat([]byte{'r'}, n)
		calls := 0
		h := &closeObserver{notify: func(_ zqic.ConnState, code uint64, got []byte) {
			calls++
			if code != 64 || !bytes.Equal(got, reason) {
				t.Fatal("local reason", code, len(got))
			}
		}}
		c := datagramConn(t, h, 0, 0)
		c.Scheduler.EnqueueConnectionClose(64, reason)
		wire, pn := c.Tick(time.Time{})
		fs := decodedFrames(t, wire)
		if calls != 1 || pn != 0 || len(fs) != 1 || fs[0].ErrorCode != 64 {
			t.Fatal("local close", calls, pn, fs)
		}
		want := reason
		if n+6 > zqic.MaxDatagramSize {
			want = nil
		}
		if !bytes.Equal(fs[0].ReasonPhrase, want) {
			t.Fatal("wire reason", n, len(fs[0].ReasonPhrase))
		}
	}
}
