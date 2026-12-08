// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/tls"
	_ "embed"
	"encoding/hex"
	"strings"
	"testing"

	"code.hybscloud.com/zqic"
)

//go:embed spec/vectors/rfc9001/server-initial.hex
var serverInitialVector string

//go:embed spec/vectors/rfc9001/client-initial.hex
var clientInitialVector string

func protectionHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func initialVectorKeys(t *testing.T) (client, server *zqic.PacketKeys) {
	t.Helper()
	dcid := protectionHex(t, "8394c8f03e515708")
	client, server, err := zqic.InitialPacketKeys(dcid)
	if err != nil {
		t.Fatal(err)
	}
	return client, server
}

func TestPacketProtectionRFC9001ServerInitial(t *testing.T) {
	_, serverWrite := initialVectorKeys(t)
	_, clientRead := initialVectorKeys(t)
	header := protectionHex(t, "c1000000010008f067a5502a4262b50040750001")
	payload := protectionHex(t, "02000000000600405a020000560303eefce7f7b37ba1d1632e96677825ddf739"+
		"88cfc79825df566dc5430b9a045a1200130100002e00330024001d00209d3c94"+
		"0d89690b84d08a60993c144eca684d1081287c834d5311bcf32bb9da1a002b00020304")
	checkInitialVector(t, serverInitialVector, serverWrite, clientRead, header, payload, len(header)-2, 1)
}

func TestPacketProtectionRFC9001ClientInitial(t *testing.T) {
	clientWrite, _ := initialVectorKeys(t)
	serverRead, _ := initialVectorKeys(t)
	header := protectionHex(t, "c300000001088394c8f03e5157080000449e00000002")
	cryptoFrame := protectionHex(t, "060040f1010000ed0303ebf8fa56f12939b9584a3896472ec40bb863cfd3e868"+
		"04fe3a47f06a2b69484c00000413011302010000c000000010000e00000b6578"+
		"616d706c652e636f6dff01000100000a00080006001d00170018001000070005"+
		"04616c706e000500050100000000003300260024001d00209370b2c9caa47fba"+
		"baf4559fedba753de171fa71f50f1ce15d43e994ec74d748002b000302030400"+
		"0d0010000e0403050306030203080408050806002d00020101001c0002400100"+
		"3900320408ffffffffffffffff05048000ffff07048000ffff08011001048000"+
		"75300901100f088394c8f03e51570806048000ffff")
	payload := make([]byte, 1162) // RFC 9001 Appendix A.2 pads the CRYPTO frame to this length.
	copy(payload, cryptoFrame)
	checkInitialVector(t, clientInitialVector, clientWrite, serverRead, header, payload, len(header)-4, 2)
}

func checkInitialVector(t *testing.T, vector string, writeKey, readKey *zqic.PacketKeys, header, payload []byte, pnOffset int, pn uint64) {
	t.Helper()
	wire := protectionHex(t, strings.Join(strings.Fields(vector), ""))
	packet := make([]byte, 0, len(wire))
	packet = append(packet, header...)
	packet = append(packet, payload...)
	sealed, err := writeKey.Seal(packet, pnOffset, pn)
	if err != nil {
		t.Errorf("Seal: %v", err)
	} else if !bytes.Equal(sealed, wire) {
		t.Error("Seal produced different bytes from the RFC packet")
	}

	opened, gotPN, err := readKey.Open(wire, pnOffset, -1)
	if err != nil {
		t.Fatalf("Open RFC packet: %v", err)
	}
	if gotPN != int64(pn) {
		t.Errorf("Open packet number = %d, want %d", gotPN, pn)
	}
	if !bytes.Equal(wire[:len(header)], header) {
		t.Error("Open recovered a different header")
	}
	if !bytes.Equal(opened, payload) {
		t.Error("Open recovered a different payload")
	}
}

func TestPacketProtectionBoundsAndAuthentication(t *testing.T) {
	key, _, err := zqic.InitialPacketKeys([]byte("12345678"))
	if err != nil {
		t.Fatal(err)
	}
	var backing [64]byte
	backing[0] = 0x43
	packet, err := key.Seal(backing[:12], 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	ciphertext := bytes.Clone(packet)
	for i := range ciphertext {
		copy(backing[:], ciphertext)
		backing[i] ^= 1
		if data, _, err := key.Open(backing[:len(ciphertext)], 1, -1); err == nil || data != nil {
			t.Fatalf("mutation %d accepted", i)
		}
	}
	for n := range 21 {
		if _, _, err := key.Open(ciphertext[:n], 1, -1); err == nil {
			t.Fatalf("truncation %d accepted", n)
		}
	}
	backing[0] = 0x43
	before := backing
	if _, err := key.Seal(backing[:12], 1, 0); err != zqic.ErrKeyLimit || backing != before {
		t.Fatal("nonce reused or input changed")
	}
	if _, err := key.Seal(backing[:12:12], 1, 1); err != zqic.ErrPacketTruncated {
		t.Fatalf("capacity: %v", err)
	}
	if _, err := key.Seal(backing[:12], 1, zqic.MaxVarint+1); err != zqic.ErrKeyLimit {
		t.Fatalf("number: %v", err)
	}
	if _, err := zqic.NewPacketKeys(make([]byte, 32), tls.TLS_CHACHA20_POLY1305_SHA256); err != zqic.ErrCipherSuite {
		t.Fatal("unsupported cipher accepted")
	}
	if _, err := zqic.NewPacketKeys(make([]byte, 31), tls.TLS_AES_128_GCM_SHA256); err != zqic.ErrCipherSuite {
		t.Fatal("short secret accepted")
	}
}

func TestPacketProtectionAllPacketNumberLengths(t *testing.T) {
	for _, suite := range []uint16{tls.TLS_AES_128_GCM_SHA256, tls.TLS_AES_256_GCM_SHA384} {
		size := 32
		if suite == tls.TLS_AES_256_GCM_SHA384 {
			size = 48
		}
		key, err := zqic.NewPacketKeys(make([]byte, size), suite)
		if err != nil {
			t.Fatal(err)
		}
		for i := range 4 {
			var packet [64]byte
			packet[0] = 0x40 | byte(i)
			pn := uint64(0x10000 + i)
			out, err := key.Seal(packet[:20], 1, pn)
			if err != nil {
				t.Fatal(err)
			}
			data, got, err := key.Open(out, 1, int64(pn)-1)
			if err != nil || got != int64(pn) || len(data) != 18-i {
				t.Fatalf("suite=%x len=%d pn=%d err=%v", suite, i+1, got, err)
			}
		}
	}
}

func TestPacketProtectionAllocations(t *testing.T) {
	key, _, err := zqic.InitialPacketKeys([]byte("12345678"))
	if err != nil {
		t.Fatal(err)
	}
	packet := make([]byte, 1400)
	plain := make([]byte, 1400)
	var pn uint64
	if n := testing.AllocsPerRun(1000, func() {
		clear(packet)
		packet[0] = 0x43
		out, e := key.Seal(packet[:1200], 1, pn)
		if e != nil {
			panic(e)
		}
		if _, got, e := key.OpenTo(plain, out, 1, int64(pn)-1); e != nil || got != int64(pn) {
			panic("open")
		}
		if _, got, e := key.Open(out, 1, int64(pn)-1); e != nil || got != int64(pn) {
			panic("in-place open")
		}
		pn++
	}); n != 0 {
		t.Fatalf("packet operations allocate: %v", n)
	}
}

func TestPacketProtectionFirstUseAllocations(t *testing.T) {
	for _, suite := range []uint16{tls.TLS_AES_128_GCM_SHA256, tls.TLS_AES_256_GCM_SHA384} {
		var keys [65]*zqic.PacketKeys
		var secret [48]byte
		size := 32
		if suite == tls.TLS_AES_256_GCM_SHA384 {
			size = 48
		}
		for i := range keys {
			secret[0] = byte(i)
			var err error
			keys[i], err = zqic.NewPacketKeys(secret[:size], suite)
			if err != nil {
				t.Fatal(err)
			}
		}
		packet, plain := make([]byte, 1400), make([]byte, 1400)
		i := 0
		if n := testing.AllocsPerRun(64, func() {
			k := keys[i]
			i++
			clear(packet)
			packet[0] = 0x43
			out, e := k.Seal(packet[:1200], 1, 0)
			if e != nil {
				panic(e)
			}
			if _, _, e = k.OpenTo(plain, out, 1, -1); e != nil {
				panic(e)
			}
		}); n != 0 {
			t.Fatalf("suite=%x first-use allocations=%v", suite, n)
		}
	}
}

func TestPacketProtectionBorrowedInput(t *testing.T) {
	key, _, err := zqic.InitialPacketKeys([]byte("12345678"))
	if err != nil {
		t.Fatal(err)
	}
	var src, dst [64]byte
	src[0] = 0x40
	copy(src[2:], "borrowed ciphertext")
	sealed, err := key.Seal(src[:24], 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	before := src
	if _, _, err := key.OpenTo(dst[:len(sealed)-17], sealed, 1, -1); err != zqic.ErrPacketTruncated {
		t.Fatal(err)
	}
	plain, pn, err := key.OpenTo(dst[:len(sealed)-16], sealed, 1, -1)
	if err != nil || pn != 0 || !bytes.HasPrefix(plain, []byte("borrowed ciphertext")) || src != before {
		t.Fatalf("borrowed input: pn=%d data=%x err=%v", pn, plain, err)
	}
	src[len(sealed)-1] ^= 1
	before = src
	if plain, _, err := key.OpenTo(dst[:], sealed, 1, -1); plain != nil || err != zqic.ErrPacketProtection || src != before {
		t.Fatal("failed authentication changed input or exposed plaintext")
	}
}

func TestPacketProtectionReservedBitsRequireAuthentication(t *testing.T) {
	// Construct a malformed but authenticated header independently, using the
	// RFC 9001 A.1 client key material and the standard primitives directly.
	block, err := aes.NewCipher(protectionHex(t, "1f369613dd76d5467730efcbe3b1a22d"))
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	hp, err := aes.NewCipher(protectionHex(t, "9f50449e04a0e810283a1e9933adedd2"))
	if err != nil {
		t.Fatal(err)
	}
	var packet [64]byte
	packet[0] = 0x5b // Short header, nonzero reserved bits, four-byte PN 0.
	body := aead.Seal(packet[5:5], protectionHex(t, "fa044b2f42a3fd3b46fb255c"), []byte{1, 0, 0, 0}, packet[:5])
	wire := packet[:5+len(body)]
	var mask [16]byte
	hp.Encrypt(mask[:], wire[5:21])
	wire[0] ^= mask[0] & 0x1f
	for i := range 4 {
		wire[1+i] ^= mask[1+i]
	}
	key, _, err := zqic.InitialPacketKeys(protectionHex(t, "8394c8f03e515708"))
	if err != nil {
		t.Fatal(err)
	}
	var dst [64]byte
	if data, _, err := key.OpenTo(dst[:], wire, 1, -1); data != nil || err != zqic.ErrReservedBits {
		t.Fatalf("authenticated header: %v", err)
	}
	wire[len(wire)-1] ^= 1
	if data, _, err := key.OpenTo(dst[:], wire, 1, -1); data != nil || err != zqic.ErrPacketProtection {
		t.Fatalf("forged header: %v", err)
	}
}
