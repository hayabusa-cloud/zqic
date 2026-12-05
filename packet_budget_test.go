// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func TestRetryWithSmallerBudget(t *testing.T) {
	for _, kind := range []string{"STREAM", "CRYPTO"} {
		t.Run(kind, func(t *testing.T) {
			now := time.Unix(10, 0)
			c := newConnWithStreamCredit(nil, 4096, 1, 1)
			data := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
			if kind == "STREAM" {
				if !c.SendStream(3, 0, data, true) {
					t.Fatal("stream admission")
				}
			} else if !c.Scheduler.EnqueueCrypto(0, data) {
				t.Fatal("crypto admission")
			}
			out, original := c.Tick(now)
			if frames := decodedFrames(t, out); len(frames) != 1 || !bytes.Equal(frames[0].Data, data) {
				t.Fatal("original interval", frames)
			}
			for range 3 {
				sendPing(t, c, now)
			}
			receiveACK(c, 0, original+1, original+3, now)
			var last int64
			for offset := 0; offset < len(data); {
				out, pn := c.TickPathWithLimit(0, now, 14)
				frames := decodedFrames(t, out)
				if len(out) > 14 || len(frames) != 1 {
					t.Fatal("missing retry", offset, frames)
				}
				f := frames[0]
				end := offset + len(f.Data)
				if f.Offset != uint64(offset) || end <= offset || end > len(data) || !bytes.Equal(f.Data, data[offset:end]) ||
					kind == "STREAM" && (!f.Type.IsStream() || f.Fin != (end == len(data))) ||
					kind == "CRYPTO" && f.Type != zqic.FrameCrypto {
					t.Fatal("retry interval", offset, f)
				}
				last, offset = pn, end
			}
			// A suffix ACK settles only its own retry. Losing the remaining
			// prefixes must never reproduce suffix bytes or its FIN.
			for range 3 {
				sendPing(t, c, now)
			}
			receiveACK(c, 1, last, last+3, now)
			out, _ = c.Tick(now)
			var prefixes []byte
			for _, f := range decodedFrames(t, out) {
				if f.Fin || f.Offset != uint64(len(prefixes)) {
					t.Fatal("suffix was retransmitted", f)
				}
				prefixes = append(prefixes, f.Data...)
			}
			if len(prefixes) == 0 || len(prefixes) >= len(data) || !bytes.Equal(prefixes, data[:len(prefixes)]) {
				t.Fatal("unacknowledged prefix", prefixes)
			}
			receiveACK(c, 2, original, original, now)
			out, _ = c.Tick(now)
			if len(out) != 0 || c.Scheduler.Pending() || kind == "STREAM" && c.Streams.Get(3) != nil {
				t.Fatal("original ACK did not settle every remaining byte", out)
			}
		})
	}
}

func TestRetrySplitAtCapacity(t *testing.T) {
	now := time.Unix(20, 0)
	c := newConnWithStreamCredit(nil, 4096, 1, 1)
	var data [8]byte
	var offset uint64
	for range 16 {
		for range 16 {
			if !c.SendStream(3, offset, data[:], false) {
				t.Fatal("admission", offset)
			}
			offset += uint64(len(data))
		}
		out, _ := c.Tick(now)
		if len(decodedFrames(t, out)) != 16 {
			t.Fatal("original frame count")
		}
	}
	for range 3 {
		sendPing(t, c, now)
	}
	receiveACK(c, 0, 16, 18, now)
	out, _ := c.TickPathWithLimit(0, now, 7)
	frames := decodedFrames(t, out)
	if len(frames) != 1 || frames[0].Offset != 0 || len(frames[0].Data) == 0 || len(frames[0].Data) >= len(data) {
		t.Fatal("full recovery table blocked a split", frames)
	}
	receiveACK(c, 1, 0, 15, now)
	if c.Scheduler.Pending() || !c.SendStream(3, offset, nil, true) {
		t.Fatal("late original ACKs did not release the split records")
	}
	out, _ = c.Tick(now)
	if frames = decodedFrames(t, out); len(frames) != 1 || !frames[0].Fin || frames[0].Offset != offset {
		t.Fatal("fresh send after settlement", frames)
	}
}

func TestAttachedStreamPriorityAndCredit(t *testing.T) {
	now := time.Unix(30, 0)
	c := newConnWithStreamCredit(nil, 4, 1, 2)
	h3 := zqic.NewH3ConnState(zqic.H3Settings{})
	c.H3State = &h3
	c.H3State.SetStreamPriority(3, zqic.H3Priority{Urgency: 0})
	if !c.Scheduler.EnqueueStream(3, 0, []byte("abc"), false) ||
		!c.Scheduler.EnqueueStreamWithPriority(7, 0, []byte("d"), false, 1) ||
		c.Scheduler.EnqueueStreamWithPriority(7, 1, []byte("e"), false, 0) {
		t.Fatal("attached scheduler did not enforce connection credit")
	}
	out, _ := c.Tick(now)
	frames := decodedFrames(t, out)
	if len(frames) != 2 || frames[0].StreamID != 7 || frames[1].StreamID != 3 ||
		c.SendFlowCtrl.Consumed() != 4 || c.Streams.Get(3).SendCredit != 3 {
		t.Fatal("priority or charged offsets", frames, c.SendFlowCtrl.Consumed())
	}
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FrameStopSending, StreamID: 3}}, now)
	out, _ = c.Tick(now)
	if frames = decodedFrames(t, out); len(frames) != 1 || frames[0].Type != zqic.FrameResetStream || frames[0].FinalSize != 3 {
		t.Fatal("reset final size", frames)
	}
}

func TestReliableResetPermission(t *testing.T) {
	now := time.Unix(40, 0)
	for _, localGrant := range []bool{false, true} {
		for _, peerGrant := range []bool{false, true} {
			for _, attached := range []bool{false, true} {
				local := zqic.DefaultTransportParams()
				peer := local
				local.ReliableResetEnabled, peer.ReliableResetEnabled = localGrant, peerGrant
				peer.InitialMaxStreamsUni, peer.InitialMaxData, peer.InitialMaxStreamDataUni = 1, 1, 1
				c, err := zqic.NewConnWithParams(nil, &local, &peer, 8)
				if err != nil {
					t.Fatal(err)
				}
				var admitted bool
				if attached {
					admitted = c.Scheduler.EnqueueResetStreamAt(3, 7, 1, 1)
				} else {
					admitted = c.ResetStreamAt(3, 7, 1, 1)
				}
				out, _ := c.Tick(now)
				if admitted != peerGrant || !admitted && (len(out) != 0 || c.SendFlowCtrl.Consumed() != 0 || c.Streams.Len() != 0) {
					t.Fatal("permission", localGrant, peerGrant, attached, admitted)
				}
				if admitted {
					if fs := decodedFrames(t, out); len(fs) != 1 || fs[0].Type != zqic.FrameResetStreamAt || c.SendFlowCtrl.Consumed() != 1 {
						t.Fatal("admitted reset", fs)
					}
				}
			}
		}
	}
}

func TestBlockedPathGrantPublication(t *testing.T) {
	local := zqic.DefaultTransportParams()
	peer := local
	local.InitialMaxPathID, peer.InitialMaxPathID = 1, 5
	c, err := zqic.NewConnWithParams(nil, &local, &peer, 8)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(50, 0)
	c.OnPacketReceived(0, []zqic.ParsedFrame{{Type: zqic.FramePathsBlocked, MaxData: 1}}, now)
	c.Scheduler.Reset()
	out, pn := c.TickPathWithLimit(0, now, 1)
	if local, peer := c.PathIDLimits(); pn >= 0 || len(out) != 0 || local != 1 || peer != 5 || c.PathMgr.Add(2, nil) != nil {
		t.Fatal("unpublished path limit", local, peer, pn)
	}
	out, pn = c.Tick(now)
	if fs := decodedFrames(t, out); len(fs) != 1 || fs[0].Type != zqic.FrameMaxPathID || fs[0].ParsedFrame().MaxData != 5 || pn != 0 || c.PathMgr.Add(2, nil) == nil {
		t.Fatal("numbered path grant", fs, pn)
	}
}
