// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"crypto/tls"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func datagramConn(t *testing.T, h zqic.ServerHandler, recv, send uint64) *zqic.Conn {
	t.Helper()
	local := zqic.DefaultTransportParams()
	local.InitialMaxData, local.InitialMaxStreamsBidi, local.InitialMaxStreamsUni = 8, 1, 1
	local.InitialMaxStreamDataBL, local.InitialMaxStreamDataBR, local.InitialMaxStreamDataUni = 8, 8, 8
	peer := local
	local.MaxDatagramFrameSize, peer.MaxDatagramFrameSize = recv, send
	c, err := zqic.NewConnWithParams(h, &local, &peer, 8)
	if err != nil {
		t.Fatal(err)
	}
	c.State = zqic.ConnEstablished
	return c
}

func TestDatagramDirectionalAdmission(t *testing.T) {
	now := time.Unix(30, 0)
	for _, c := range []*zqic.Conn{zqic.NewConn(nil, 0, 0, 0), datagramConn(t, nil, 64, 0)} {
		if n, ok := c.MaxDatagramPayload(); n != 0 || ok || c.QueueDatagram(nil) != zqic.ErrDatagramUnsupported ||
			c.Scheduler.EnqueueDatagram(nil) || c.Scheduler.Pending() {
			t.Fatal("sent without peer permission")
		}
	}
	recvOnly := datagramConn(t, nil, 64, 0)
	if !recvOnly.SendStream(1, 0, []byte("claim"), true) {
		t.Fatal("absent DATAGRAM permission disabled a stream")
	}
	var receivedA, receivedB datagramObserver
	a := datagramConn(t, &receivedA, 3, 8)
	b := datagramConn(t, &receivedB, 8, 3)
	if a.QueueDatagram([]byte("update")) != nil || b.QueueDatagram([]byte("ok")) != nil {
		t.Fatal("two independently enabled directions")
	}
	for _, pair := range [][2]*zqic.Conn{{a, b}, {b, a}} {
		out, pn := pair[0].Tick(now)
		f, n, err := zqic.ParseFrame(out)
		if err != nil || n != len(out) {
			t.Fatal("directional output", err)
		}
		pair[1].OnPacketReceived(pn, []zqic.ParsedFrame{f.ParsedFrame()}, now)
	}
	if string(receivedA.datagramData) != "ok" || string(receivedB.datagramData) != "update" {
		t.Fatal("asymmetric bidirectional delivery")
	}
	c := datagramConn(t, nil, 0, 1)
	if n, ok := c.MaxDatagramPayload(); n != 0 || !ok || c.QueueDatagram([]byte{1}) != zqic.ErrDatagramTooLarge ||
		c.Scheduler.Pending() || c.QueueDatagram(nil) != nil {
		t.Fatal("one-byte peer grant")
	}
	out, _ := c.Tick(now)
	if !bytes.Equal(out, []byte{byte(zqic.FrameDatagram)}) || c.SendFlowCtrl.Consumed() != 0 {
		t.Fatal("empty terminal DATAGRAM", out)
	}
	c = datagramConn(t, nil, 0, zqic.MaxVarint)
	n, ok := c.MaxDatagramPayload()
	if !ok || n != zqic.MaxDatagramSize-1 || c.QueueDatagram(make([]byte, n+1)) != zqic.ErrDatagramTooLarge ||
		c.QueueDatagram(make([]byte, n)) != nil {
		t.Fatal("plaintext payload ceiling", n)
	}
	if out, _ = c.Tick(now); len(out) != zqic.MaxDatagramSize || out[0] != byte(zqic.FrameDatagram) {
		t.Fatal("packet-sized terminal frame", len(out))
	}
	valid := zqic.DefaultTransportParams()
	invalid := valid
	invalid.MaxDatagramFrameSize = zqic.MaxVarint + 1
	for _, pair := range [][2]*zqic.TransportParams{{&valid, &invalid}, {&invalid, &valid}} {
		if _, err := zqic.NewConnWithParams(nil, pair[0], pair[1], 8); err != zqic.ErrTransportParam {
			t.Fatal("unrepresentable DATAGRAM parameter", err)
		}
	}
}

type datagramObserver struct {
	testHandler
	calls int
}

func (h *datagramObserver) OnDatagram(c *zqic.ConnState, data []byte) {
	h.calls++
	h.testHandler.OnDatagram(c, data)
}

func TestDatagramReceiveWireSize(t *testing.T) {
	now := time.Unix(30, 0)
	for _, tc := range []struct {
		name    string
		frame   []byte
		payload string
	}{
		{"empty", []byte{0x30}, ""},
		{"no-length", []byte{0x30, 'x'}, "x"},
		{"explicit-length", []byte{0x31, 1, 'x'}, "x"},
		{"wide-length", []byte{0x31, 0x40, 1, 'x'}, "x"},
		{"eight-byte-length", []byte{0x31, 0xc0, 0, 0, 0, 0, 0, 0, 0}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, n, err := zqic.ParseFrame(tc.frame)
			if err != nil || n != len(tc.frame) {
				t.Fatal("DATAGRAM parse", n, err)
			}
			pf, err := f.ParsedFrameChecked()
			if err != nil {
				t.Fatal(err)
			}
			for _, fits := range []bool{true, false} {
				limit := uint64(n)
				if !fits {
					limit--
				}
				h := new(datagramObserver)
				c := datagramConn(t, h, limit, 0)
				packet := []zqic.ParsedFrame{pf, {Type: zqic.FramePing}}
				c.OnPacketReceived(0, packet, now)
				c.OnPacketReceived(0, packet, now)
				if fits {
					if c.State != zqic.ConnEstablished || h.calls != 1 || string(h.datagramData) != tc.payload || c.FlowCtrl.Consumed() != 0 {
						t.Fatal("in-limit delivery", h.calls, h.datagramData, c.State)
					}
				} else if h.calls != 0 || !h.connClosed || h.closeCode != uint64(zqic.ProtocolViolation) {
					t.Fatal("frame exceeded advertised receive limit", h.calls, h.closeCode)
				}
			}
		})
	}
	raw := []byte{0x31, 0x40, 2, 'x'}
	if _, n, err := zqic.ParseFrame(raw); n != 0 || err != iox.ErrWouldBlock {
		t.Fatal("incomplete payload", n, err)
	}
}

func TestDatagramPacketBoundaries(t *testing.T) {
	c := datagramConn(t, nil, 0, 65)
	for _, size := range []int{63, 64, 1} {
		if err := c.QueueDatagram(bytes.Repeat([]byte{byte(size)}, size)); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Unix(30, 0)
	out, _ := c.Tick(now)
	first, n, err := zqic.ParseFrame(out)
	if err != nil || first.Type != zqic.FrameDatagramLen || len(first.Data) != 63 || n != 65 {
		t.Fatal("length-bearing frame", n, err)
	}
	second, used, err := zqic.ParseFrame(out[n:])
	if err != nil || second.Type != zqic.FrameDatagram || len(second.Data) != 64 || n+used != len(out) {
		t.Fatal("lengthless frame must end the packet", used, err)
	}
	out, _ = c.Tick(now)
	if !bytes.Equal(out, []byte{0x31, 1, 1}) {
		t.Fatalf("queued successor %x", out)
	}
	var buf [16]byte
	pb := zqic.NewPacketBuilder(buf[:], 3)
	if err := c.QueueDatagram([]byte("ab")); err != nil || c.Scheduler.BuildPacket(pb) != 1 ||
		pb.WritePing() || !bytes.Equal(pb.Bytes(), []byte{0x30, 'a', 'b'}) {
		t.Fatal("terminal payload boundary", err)
	}
	pb.Reset()
	if pb.Remaining() != 3 || !pb.WritePing() {
		t.Fatal("builder failed to restore its configured capacity")
	}
}

func TestDatagramProtectedBudget(t *testing.T) {
	const header, tag = 5, 16 // short header, zero-length CID and four-byte packet number
	const budget = zqic.MaxDatagramSize - header - tag
	now := time.Unix(30, 0)
	c := datagramConn(t, nil, 0, zqic.MaxDatagramSize)
	pose := bytes.Repeat([]byte{7}, budget-2) // PING and final DATAGRAM each use one type byte
	c.Scheduler.EnqueuePing()
	if c.QueueDatagram(pose) != nil || c.QueueDatagram([]byte("next")) != nil {
		t.Fatal("queue")
	}
	for _, limit := range []int{0, -1} {
		if out, pn := c.TickPathWithLimit(0, now, limit); len(out) != 0 || pn != -1 {
			t.Fatal("numbered a packet without room")
		}
	}
	out, pn := c.TickPathWithLimit(0, now, budget)
	if len(out) != budget || pn != 0 || !c.Scheduler.Pending() {
		t.Fatal("plaintext budget", len(out), pn)
	}
	keys, err := zqic.NewPacketKeys(make([]byte, 32), tls.TLS_AES_128_GCM_SHA256)
	if err != nil {
		t.Fatal(err)
	}
	var packet [zqic.MaxDatagramSize]byte
	packet[0] = 0x43
	copy(packet[header:], out)
	wire, err := keys.Seal(packet[:header+len(out)], 1, uint64(pn))
	if err != nil || len(wire) != len(packet) {
		t.Fatal("protected packet size", len(wire), err)
	}
	body, received, err := keys.Open(wire, 1, -1)
	if err != nil || received != pn {
		t.Fatal("open", received, err)
	}
	fs := decodedFrames(t, body)
	if len(fs) != 2 || fs[0].Type != zqic.FramePing || fs[1].Type != zqic.FrameDatagram {
		t.Fatal("protected frame boundaries")
	}
	h := new(datagramObserver)
	r := datagramConn(t, h, zqic.MaxDatagramSize, 0)
	r.OnPacketReceived(received, []zqic.ParsedFrame{fs[0].ParsedFrame(), fs[1].ParsedFrame()}, now)
	if h.calls != 1 || !bytes.Equal(h.datagramData, pose) {
		t.Fatal("received payload")
	}
	if out, pn = c.TickPathWithLimit(0, now, 4); len(out) != 0 || pn != -1 {
		t.Fatal("fragmented a queued DATAGRAM")
	}
	out, pn = c.TickPathWithLimit(0, now, 5)
	if pn != 1 || !bytes.Equal(out, []byte{0x30, 'n', 'e', 'x', 't'}) {
		t.Fatal("queue after larger budget", pn, out)
	}
}

func TestDatagramBudgetControl(t *testing.T) {
	now := time.Unix(30, 0)
	c := datagramConn(t, nil, 0, 16)
	if err := c.QueueDatagram([]byte("pose")); err != nil {
		t.Fatal(err)
	}
	c.Tick(now)
	later := sendPing(t, c, now.Add(time.Millisecond))
	receiveACK(c, 0, later, later, now.Add(11*time.Millisecond))
	deadline, ok := c.LossDeadline()
	if !ok || c.Congestion.BytesInFlight() == 0 {
		t.Fatal("loss timer")
	}
	if out, pn := c.TickPathWithLimit(0, deadline, 0); len(out) != 0 || pn != -1 ||
		c.Congestion.BytesInFlight() != 0 || c.Scheduler.Pending() {
		t.Fatal("zero-budget timer service or DATAGRAM loss")
	}
	c.ScheduleACK(0, 0)
	if out, _ := c.TickPathWithLimit(0, deadline, 1); len(out) != 0 {
		t.Fatal("ACK exceeded budget")
	}
	out, pn := c.TickPathWithLimit(0, deadline, 5)
	if len(out) != 5 || out[0] != byte(zqic.FrameACK) || pn != later+1 {
		t.Fatal("pending ACK", pn, out)
	}
	c.Scheduler.EnqueueConnectionClose(0, nil)
	if c.State != zqic.ConnClosing {
		t.Fatal("local close did not enter closing")
	}
	if out, _ = c.TickPathWithLimit(0, deadline, 3); len(out) != 0 {
		t.Fatal("close exceeded budget")
	}
	out, pn = c.TickPathWithLimit(0, deadline, 4)
	if len(out) != 4 || out[0] != byte(zqic.FrameConnectionClose) || pn != later+2 {
		t.Fatal("pending close", pn, out)
	}
}

func TestDatagramSmallerFrameCanPass(t *testing.T) {
	c := datagramConn(t, nil, 0, 64)
	for _, data := range []string{"first", "x", "third"} {
		if err := c.QueueDatagram([]byte(data)); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Unix(30, 0)
	out, _ := c.TickPathWithLimit(0, now, 2)
	if !bytes.Equal(out, []byte{0x30, 'x'}) {
		t.Fatal("smaller payload could not use the path", out)
	}
	if err := c.QueueDatagram([]byte("fresh")); err != nil {
		t.Fatal(err)
	}
	out, _ = c.Tick(now)
	fs := decodedFrames(t, out)
	if len(fs) != 3 || string(fs[0].Data) != "first" || string(fs[1].Data) != "third" || string(fs[2].Data) != "fresh" {
		t.Fatal("reusing a free slot changed retained payloads", fs)
	}
}

func TestDatagramQueueOwnership(t *testing.T) {
	c := datagramConn(t, nil, 0, 2)
	var scratch [1]byte
	for i := range 8 {
		scratch[0] = byte(i)
		if !c.Scheduler.EnqueueDatagram(scratch[:]) {
			t.Fatal("queue", i)
		}
	}
	if c.QueueDatagram(nil) != iox.ErrWouldBlock || c.Scheduler.EnqueueDatagram(nil) {
		t.Fatal("full queue")
	}
	now := time.Unix(30, 0)
	for i := range 16 {
		out, _ := c.Tick(now)
		if !bytes.Equal(out, []byte{0x30, byte(i)}) {
			t.Fatal("queued payload changed", i, out)
		}
		if i < 8 {
			scratch[0] = byte(i + 8)
			if err := c.QueueDatagram(scratch[:]); err != nil {
				t.Fatal("freed slot", err)
			}
		}
	}
	if c.Scheduler.Pending() || c.QueueDatagram(scratch[:]) != nil {
		t.Fatal("queue did not drain")
	}
	c.Scheduler.Reset()
	if out, _ := c.Tick(now); len(out) != 0 {
		t.Fatal("reset retained an unsent DATAGRAM")
	}
	c.Scheduler.EnqueueConnectionClose(0, nil)
	if c.QueueDatagram(nil) != zqic.ErrInvalidTransition || c.Scheduler.EnqueueDatagram(nil) {
		t.Fatal("accepted a payload while closing")
	}
}

func TestDatagramQueueAllocations(t *testing.T) {
	c := datagramConn(t, nil, 0, 65)
	now := time.Unix(30, 0)
	ack := zqic.AckFrame{Ranges: []zqic.ResolvedRange{{}}}
	feedback := []zqic.ParsedFrame{{Type: zqic.FrameACK, AckFrame: &ack}}
	var incoming int64
	allocs := testing.AllocsPerRun(1000, func() {
		var data [64]byte
		data[0] = 7
		if c.QueueDatagram(data[:]) != nil {
			panic("queue")
		}
		data[0] = 9
		out, pn := c.Tick(now)
		if len(out) != 65 || out[1] != 7 {
			panic("payload")
		}
		ack.LargestAcked = pn
		ack.Ranges[0] = zqic.ResolvedRange{Smallest: pn, Largest: pn}
		c.OnPacketReceived(incoming, feedback, now)
		incoming++
	})
	if allocs != 0 {
		t.Fatalf("owned DATAGRAM, packet and ACK: %g allocations", allocs)
	}
}
