// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zqic"
)

func resetAtEight(t *testing.T, id, keep uint64) []byte {
	t.Helper()
	var buf [32]byte
	b := zqic.NewPacketBuilder(buf[:], len(buf))
	if !b.WriteResetStreamAt(zqic.ResetStreamAtFrame{StreamID: id, ErrorCode: 37, FinalSize: 8, ReliableSize: keep}) {
		t.Fatal("encode reliable reset")
	}
	return b.Bytes()
}

func checkResetGrant(t *testing.T, keys *zqic.ApplicationKeys, data []byte, now time.Time, want uint64) {
	t.Helper()
	_, frames := stopFrames(t, keys, data, now)
	var limit uint64
	for _, fr := range frames {
		switch fr.Type {
		case zqic.FrameMaxData:
			limit = fr.Length
		case zqic.FrameMaxStreamData:
			t.Fatal("stream grant after reset", fr)
		}
	}
	if limit != want {
		t.Fatalf("MAX_DATA %d, want %d", limit, want)
	}
}

func TestReliableResetReturnsCredit(t *testing.T) {
	for _, tc := range []struct {
		name       string
		role, peer zqic.Role
	}{{"client", zqic.ClientRole, zqic.ServerRole}, {"server", zqic.ServerRole, zqic.ClientRole}} {
		t.Run(tc.name, func(t *testing.T) {
			local := appParams()
			local.InitialMaxData, local.InitialMaxStreamDataBL = 8, 8
			local.ReliableResetEnabled = true
			var wakes []zqic.StreamID
			f, st, r := stopFlight(t, tc.role, local, func(r zqic.StreamReader) { wakes = append(wakes, r.ID()) })
			other, err := f.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			id := uint64(st.ID)
			now := time.Unix(3006, 0)
			receive := func(pn int64, data []byte) {
				t.Helper()
				if err := f.Receive(pn, data, now); err != nil {
					t.Fatal(err)
				}
			}
			receive(0, appStream(id, 7, "h", true))
			receive(1, resetAtEight(t, id, 5))
			receive(2, resetAtEight(t, id, 2))
			receive(3, resetAtEight(t, id, 2))
			receive(4, resetAtEight(t, id, 5))
			if _, _, err := r.Peek(); err != iox.ErrWouldBlock || len(wakes) != 0 || st.RecvCredit != 8 || st.ReliableSize != 2 {
				t.Fatal("gap before reliable prefix", err, wakes, st.RecvCredit, st.ReliableSize)
			}

			keys := appConfig(t, tc.peer, appParams(), local, nil).Keys
			var wire [1200]byte
			p, data := appPrepare(t, f, wire[:], now)
			checkResetGrant(t, keys, data, now, 14)
			a := appPublish(t, p, now)
			receive(5, appStream(uint64(other.ID), 0, "123456", false))
			if other.RecvCredit != 0 {
				t.Fatal("input used unsettled credit")
			}
			appSent(t, a, len(data))
			if other.RecvCredit != 6 || len(wakes) != 1 || wakes[0] != other.ID {
				t.Fatal("sibling waiting for discarded bytes", other.RecvCredit, wakes)
			}
			receive(6, appStream(id, 0, "abcdefgh", true))
			first, second, err := r.Peek()
			if err != nil || string(first)+string(second) != "ab" || len(wakes) != 2 || wakes[1] != st.ID {
				t.Fatal("promised prefix", first, second, err, wakes)
			}
			if err := r.Consume(2); err != nil {
				t.Fatal(err)
			}
			if _, _, err := r.Peek(); err != (zqic.StreamResetError{Code: 37}) {
				t.Fatal("reset after consumption", err)
			}
			_, data = appPrepare(t, f, wire[:], now)
			checkResetGrant(t, keys, data, now, 16)
		})
	}
}

func TestReliableResetCreditOverlap(t *testing.T) {
	for _, end := range []string{"cut past cursor", "ordinary reset", "stop", "stop before reset"} {
		t.Run(end, func(t *testing.T) {
			local := appParams()
			local.InitialMaxData, local.InitialMaxStreamDataBL = 8, 8
			local.ReliableResetEnabled = true
			f, st, r := stopFlight(t, zqic.ClientRole, local, func(zqic.StreamReader) {})
			id := uint64(st.ID)
			now := time.Unix(3007, 0)
			if err := f.Receive(0, appStream(id, 0, "abcd", false), now); err != nil {
				t.Fatal(err)
			}
			if err := r.Consume(3); err != nil {
				t.Fatal(err)
			}
			if end == "stop before reset" {
				if err := r.StopRead(4); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.Receive(1, resetAtEight(t, id, 6), now); err != nil {
				t.Fatal(err)
			}
			var err error
			switch end {
			case "cut past cursor":
				err = f.Receive(2, resetAtEight(t, id, 1), now)
			case "ordinary reset":
				err = f.Receive(2, []byte{byte(zqic.FrameResetStream), byte(id), 37, 8}, now)
			case "stop", "stop before reset":
				err = r.StopRead(4)
			}
			if err != nil || st.RecvCredit != 8 || st.RecvRing.ReadOffset() != 3 {
				t.Fatal("charge and cursor", err, st.RecvCredit, st.RecvRing.ReadOffset())
			}
			var wire [1200]byte
			_, data := appPrepare(t, f, wire[:], now)
			checkResetGrant(t, appConfig(t, zqic.ServerRole, appParams(), local, nil).Keys, data, now, 16)
		})
	}
}
