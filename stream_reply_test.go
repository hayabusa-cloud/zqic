// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"encoding/binary"
	"io"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/kont"
	"code.hybscloud.com/sess"
	"code.hybscloud.com/zqic"
)

// readField consumes only the bytes copied into dst. Keep that prefix even
// when the next byte is missing or the stream ends.
func readField(r zqic.StreamReader, dst []byte) (int, error) {
	n := 0
	for n < len(dst) {
		first, second, err := r.Peek()
		if err != nil {
			return n, err
		}
		used := copy(dst[n:], first)
		used += copy(dst[n+used:], second)
		if err := r.Consume(used); err != nil {
			return n, err
		}
		n += used
	}
	return n, nil
}

func TestStreamReaderFramedReply(t *testing.T) {
	const header = "\x00\x00\x00\x02"
	for _, order := range []string{"truncated", "gap", "late FIN"} {
		t.Run(order, func(t *testing.T) {
			// The application expects a two-byte reply on this stream.
			_, pending := sess.Step(kont.ExprPerform(sess.Recv[string]{}))
			var prefix [4]byte
			var payload [2]byte
			var headerBytes, payloadBytes int
			var value string
			var result error
			var reader zqic.StreamReader

			cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil)
			cfg.OnReadable = func(r zqic.StreamReader) {
				reader = r
				if pending == nil {
					// A later FIN ends the stream without delivering another reply.
					_, _, result = r.Peek()
					return
				}
				if headerBytes < len(prefix) {
					n, err := readField(r, prefix[headerBytes:])
					headerBytes += n
					if err == iox.ErrWouldBlock {
						return
					}
					if err != nil || binary.BigEndian.Uint32(prefix[:]) != uint32(len(payload)) {
						pending.Discard()
						t.Fatalf("reply header %x, error %v", prefix[:headerBytes], err)
					}
				}
				// Try the payload now. It can arrive with the header.
				n, err := readField(r, payload[payloadBytes:])
				payloadBytes += n
				result = err
				switch err {
				case iox.ErrWouldBlock:
					return
				case nil:
					value, pending = pending.Resume(string(payload[:]))
				default:
					pending.Discard()
					pending = nil
				}
			}
			f, err := zqic.NewApplicationFlight(cfg)
			if err != nil {
				t.Fatal(err)
			}

			// Deliver authenticated STREAM frames on the server's first send-only stream.
			var pn int64
			put := func(offset uint64, data string, fin bool) {
				t.Helper()
				if err := f.Receive(pn, appStream(3, offset, data, fin), time.Unix(1, 0)); err != nil {
					t.Fatal(err)
				}
				pn++
			}
			if order == "late FIN" {
				put(0, header+"ok", false)
				if value != "ok" || pending != nil {
					t.Fatal("complete reply still waiting for FIN")
				}
				put(6, "", true)
				if result != io.EOF || value != "ok" {
					t.Fatal("late FIN", result, value)
				}
				return
			}

			put(0, header[:3], false)
			if headerBytes != 3 || pending == nil {
				t.Fatal("partial header", headerBytes)
			}
			end := uint64(6)
			if order == "truncated" {
				end = 4
			}
			put(end, "", true)
			if size, known := reader.FinalSize(); !known || size != end || pending == nil {
				t.Fatal("FIN before the last header byte", size, known)
			}
			receive := pending
			put(3, header[3:], false)
			if order == "truncated" {
				if result != io.EOF || pending != nil || value != "" {
					t.Fatal("truncated reply", result, value)
				}
				if _, _, ok := receive.TryResume("late"); ok {
					t.Fatal("truncated reply left the receive live")
				}
				return
			}
			if result != iox.ErrWouldBlock || pending != receive {
				t.Fatal("payload gap", result)
			}
			put(4, "o", false)
			if payloadBytes != 1 || result != iox.ErrWouldBlock || pending != receive {
				t.Fatal("partial payload", payloadBytes, result)
			}
			put(5, "k", false)
			if result != nil || value != "ok" || pending != nil {
				t.Fatal("complete reply", result, value)
			}
		})
	}
}
