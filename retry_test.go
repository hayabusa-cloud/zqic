// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"io"
	"testing"

	"code.hybscloud.com/zqic"
)

func TestRetryIntegrityVectors(t *testing.T) {
	original, _ := zqic.NewConnID(protectionHex(t, "8394c8f03e515708"))
	server, _ := zqic.NewConnID(protectionHex(t, "f067a5502a4262b5"))
	client := zqic.ConnID{}
	for _, tc := range []struct {
		name    string
		version uint32
		wire    string
	}{
		{"RFC9001-A4", zqic.Version1, "ff000000010008f067a5502a4262b5746f6b656e04a265ba2eff4d829058fb3f0f2496ba"},
		{"RFC9369-A4", zqic.Version2, "cf6b3343cf0008f067a5502a4262b5746f6b656ec8646ce8bfe33952d955543665dcc7b6"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := protectionHex(t, tc.wire)
			size := 1 + original.Len() + len(want) - 16
			r, err := zqic.NewRetryIntegrity(tc.version, make([]byte, size))
			if err != nil {
				t.Fatal(err)
			}
			h, err := r.Verify(want, original, client)
			if err != nil || h.Type != zqic.PacketRetry || h.Version != tc.version || h.TokenLength != 5 ||
				!bytes.Equal(h.SCID, server.Bytes()) || len(h.DCID) != 0 || string(h.Token) != "token" || &h.Token[0] != &want[15] {
				t.Fatalf("verified header = %+v, %v", h, err)
			}
			dst := make([]byte, len(want))
			token := []byte("token")
			out, err := r.Write(dst, original, client, server, token)
			if err != nil || !bytes.Equal(out, want) {
				t.Fatalf("Retry = %x, %v", out, err)
			}
			if n := testing.AllocsPerRun(100, func() {
				if _, err := r.Write(dst, original, client, server, token); err != nil {
					t.Fatal(err)
				}
				if _, err := r.Verify(dst, original, client); err != nil {
					t.Fatal(err)
				}
			}); n != 0 {
				t.Fatalf("Write and Verify allocated %v times", n)
			}
			for i := range want {
				bad := bytes.Clone(want)
				bad[i] ^= 1
				if h, err := r.Verify(bad, original, client); err == nil || h.Token != nil {
					t.Fatalf("accepted a change at byte %d", i)
				}
			}
			for n := range len(want) {
				if h, err := r.Verify(want[:n], original, client); err == nil || h.Token != nil {
					t.Fatalf("accepted a %d-byte prefix", n)
				}
			}
			if _, err := r.Verify(want, client, client); err != zqic.ErrPacketProtection {
				t.Fatalf("wrong original destination CID: %v", err)
			}
			if _, err := r.Verify(want, original, server); err != zqic.ErrPacketHeader {
				t.Fatalf("wrong client source CID: %v", err)
			}
			short, err := zqic.NewRetryIntegrity(tc.version, make([]byte, size-1))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := short.Verify(want, original, client); err != io.ErrShortBuffer {
				t.Fatalf("short verify workspace: %v", err)
			}
			for _, call := range []struct {
				r     *zqic.RetryIntegrity
				space []byte
			}{{r, dst[:len(dst)-1]}, {short, dst}} {
				clear(dst)
				if out, err := call.r.Write(call.space, original, client, server, token); err != io.ErrShortBuffer || out != nil || !bytes.Equal(dst, make([]byte, len(dst))) {
					t.Fatalf("short write changed dst: %x, %v", dst, err)
				}
			}
		})
	}
}

func TestRetryConnectionIDs(t *testing.T) {
	original, _ := zqic.NewConnID([]byte("original"))
	client, _ := zqic.NewConnID([]byte("twenty bytes of CID!"))
	var empty zqic.ConnID
	if _, err := zqic.NewRetryIntegrity(0, nil); err != zqic.ErrPacketVersion {
		t.Fatalf("unsupported version: %v", err)
	}
	r, err := zqic.NewRetryIntegrity(zqic.Version1, make([]byte, 1200))
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]byte, 1200)
	if _, err := r.Write(dst, original, client, original, []byte{1}); err != zqic.ErrPacketHeader {
		t.Fatalf("unchanged destination CID: %v", err)
	}
	if _, err := r.Write(dst, original, client, empty, nil); err != zqic.ErrPacketHeader {
		t.Fatalf("empty token: %v", err)
	}
	wire, err := r.Write(dst, original, client, empty, []byte{1})
	if err != nil {
		t.Fatal(err)
	}
	before := bytes.Clone(wire)
	h, err := r.Verify(wire, original, client)
	if err != nil || h.SCID == nil || len(h.SCID) != 0 || !bytes.Equal(h.DCID, client.Bytes()) || !bytes.Equal(wire, before) {
		t.Fatalf("empty Retry source CID or borrowed input: %+v, %v", h, err)
	}
	if cap(h.DCID) != len(h.DCID) || cap(h.SCID) != 0 || cap(h.Token) != len(h.Token) {
		t.Fatal("a borrowed Retry field extends into the next field or the integrity tag")
	}
}
