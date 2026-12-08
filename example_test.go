// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"fmt"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func ExampleRingBuffer_NextMessage() {
	ring := zqic.NewRingBuffer(8)
	// The payload arrives before its four-byte length prefix.
	if err := ring.Insert(4, []byte("ping")); err != nil {
		panic(err)
	}
	_, err := ring.NextMessage()
	fmt.Println("waiting for prefix:", err == iox.ErrWouldBlock, "offset:", ring.ReadOffset())

	if err := ring.Insert(0, []byte{0, 0, 0, 4}); err != nil {
		panic(err)
	}
	message, err := ring.NextMessage()
	if err != nil {
		panic(err)
	}
	// Read the borrowed message before the next ring operation reuses its bytes.
	fmt.Printf("message: %q, next offset: %d\n", message, ring.ReadOffset())

	// Output:
	// waiting for prefix: true offset: 0
	// message: "ping", next offset: 8
}

func ExampleConn_QueueDatagram() {
	local := zqic.DefaultTransportParams()
	peer := zqic.DefaultTransportParams()
	peer.MaxDatagramFrameSize = 5
	conn, err := zqic.NewConnWithParams(nil, &local, &peer, 8)
	if err != nil {
		panic(err)
	}
	// This plaintext example starts with the peer's authenticated parameters.
	conn.State = zqic.ConnEstablished
	data := []byte("ping")
	if err := conn.QueueDatagram(data); err != nil {
		panic(err)
	}
	data[1] = 'o' // The caller can reuse the input as soon as it is accepted.

	now := time.Unix(1, 0)
	packet, _ := conn.TickPathWithLimit(0, now, 4)
	fmt.Println("bytes with a four-byte packet budget:", len(packet))
	packet, pn := conn.TickPathWithLimit(0, now, 5)
	frame, _, err := zqic.ParseFrame(packet)
	if err != nil {
		panic(err)
	}
	fmt.Printf("packet %d carries %q\n", pn, frame.Data)

	// Output:
	// bytes with a four-byte packet budget: 0
	// packet 0 carries "ping"
}

func ExampleScheduler_EnqueueDatagram() {
	var scheduler zqic.Scheduler
	payload := []byte("ping")
	if !scheduler.EnqueueDatagram(payload) {
		panic("DATAGRAM queue full")
	}
	scheduler.EnqueuePing()

	var storage [6]byte
	small := zqic.NewPacketBuilder(storage[:], 1)
	scheduler.BuildPacket(small)
	fmt.Printf("first packet: %x, pending: %t\n", small.Bytes(), scheduler.Pending())

	// The standalone scheduler dropped the DATAGRAM and released its borrow.
	copy(payload, "pong")
	if !scheduler.EnqueueDatagram(payload) {
		panic("DATAGRAM queue full")
	}
	next := zqic.NewPacketBuilder(storage[:], len(storage))
	scheduler.BuildPacket(next)
	frame, _, err := zqic.ParseFrame(next.Bytes())
	if err != nil {
		panic(err)
	}
	fmt.Printf("next packet carries %q\n", frame.Data)

	// Output:
	// first packet: 01, pending: false
	// next packet carries "pong"
}
