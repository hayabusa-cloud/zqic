// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/binary"
	"errors"
	"hash"
)

// TLS 1.3 cipher suite IDs; packet protection does not import a TLS engine.
const (
	tlsAES128GCM uint16 = 0x1301
	tlsAES256GCM uint16 = 0x1302
)

var (
	ErrCipherSuite      = errors.New("zqic: unsupported packet protection suite")
	ErrPacketProtection = errors.New("zqic: packet authentication failed")
	ErrPacketHeader     = errors.New("zqic: invalid protected header")
	ErrReservedBits     = errors.New("zqic: authenticated nonzero reserved bits")
	ErrKeyLimit         = errors.New("zqic: packet protection key limit reached")
)

const (
	aesSealLimit           = 1 << 23
	aesFailLimit           = 1 << 52
	maxProtectedPacketSize = 65535
)

type packetSuite struct {
	hash      func() hash.Hash
	secretLen int
	keyLen    int
}

func aesPacketSuite(id uint16) (packetSuite, error) {
	switch id {
	case tlsAES128GCM:
		return packetSuite{sha256.New, sha256.Size, 16}, nil
	case tlsAES256GCM:
		return packetSuite{sha512.New384, sha512.Size384, 32}, nil
	default:
		return packetSuite{}, ErrCipherSuite
	}
}

// PacketKeys protects one direction and encryption level of QUIC v1 packets.
// It uses standard-library AES-GCM and AES header protection. The owner must
// serialize calls and must not copy the value. Construction allocates; Seal
// and Open use caller storage and retained scratch. This is packet protection,
// not TLS authentication, replay detection, or a connection state machine.
type PacketKeys struct {
	aead      cipher.AEAD
	hp        cipher.Block
	iv, nonce [12]byte
	mask      [16]byte
	lastPN    uint64
	sealed    uint64
	failed    uint64
}

// NewPacketKeys derives QUIC v1 keys from a TLS traffic secret. Supported suites
// are TLS_AES_128_GCM_SHA256 and TLS_AES_256_GCM_SHA384. Secret length must match
// the suite's hash. The secret is not retained; expanded cipher keys live until
// the returned object becomes unreachable. Go does not guarantee their erasure.
// The connection owner also accounts for failed authentication across key updates.
// A fresh object does not renew the nonce or usage budget for the same secret.
// Use [NewApplicationKeys] to retain header protection across 1-RTT updates.
func NewPacketKeys(secret []byte, suite uint16) (*PacketKeys, error) {
	s, err := aesPacketSuite(suite)
	if err != nil {
		return nil, err
	}
	return s.keys(secret, nil)
}

func (s packetSuite) keys(secret []byte, header cipher.Block) (*PacketKeys, error) {
	if len(secret) != s.secretLen {
		return nil, ErrCipherSuite
	}
	key, err := expandQUICLabel(s.hash, secret, "quic key", s.keyLen)
	if err != nil {
		return nil, err
	}
	defer clear(key)
	iv, err := expandQUICLabel(s.hash, secret, "quic iv", 12)
	if err != nil {
		return nil, err
	}
	defer clear(iv)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	if header == nil {
		hp, err := expandQUICLabel(s.hash, secret, "quic hp", s.keyLen)
		if err != nil {
			return nil, err
		}
		defer clear(hp)
		header, err = aes.NewCipher(hp)
		if err != nil {
			return nil, err
		}
	}
	k := &PacketKeys{aead: aead, hp: header}
	copy(k.iv[:], iv)
	return k, nil
}

// InitialPacketKeys derives the client-write and server-write keys for QUIC v1
// from the client's first destination connection ID, or the Retry-selected ID.
// Initial keys are public and do not authenticate the peer.
func InitialPacketKeys(dcid []byte) (client, server *PacketKeys, err error) {
	if len(dcid) > 20 {
		return nil, nil, ErrCIDLength
	}
	v := VersionConfig1()
	initial, err := hkdf.Extract(sha256.New, dcid, v.InitSalt[:])
	if err != nil {
		return nil, nil, err
	}
	defer clear(initial)
	cs, err := expandQUICLabel(sha256.New, initial, "client in", 32)
	if err != nil {
		return nil, nil, err
	}
	defer clear(cs)
	ss, err := expandQUICLabel(sha256.New, initial, "server in", 32)
	if err != nil {
		return nil, nil, err
	}
	defer clear(ss)
	client, err = NewPacketKeys(cs, tlsAES128GCM)
	if err != nil {
		return nil, nil, err
	}
	server, err = NewPacketKeys(ss, tlsAES128GCM)
	if err != nil {
		return nil, nil, err
	}
	return client, server, nil
}

func expandQUICLabel(h func() hash.Hash, secret []byte, label string, size int) ([]byte, error) {
	return expandTLSLabel(h, secret, label, nil, size)
}

// Internal labels and contexts fit the longest supported transcript (SHA-384).
func expandTLSLabel(h func() hash.Hash, secret []byte, label string, context []byte, size int) ([]byte, error) {
	var info [96]byte
	binary.BigEndian.PutUint16(info[:2], uint16(size))
	info[2] = byte(6 + len(label))
	n := 3 + copy(info[3:], "tls13 ")
	n += copy(info[n:], label)
	info[n] = byte(len(context))
	n += 1 + copy(info[n+1:], context)
	return hkdf.Expand(h, secret, string(info[:n]), size)
}

// Seal encrypts packet's plaintext payload in place and appends its 16-byte tag.
// pnOffset locates the packet number; the low two first-byte bits encode its
// length. The caller supplies the complete unprotected header, correct wire
// length and enough padding for header sampling. Capacity must cover the tag.
// Success returns the protected slice. Failure leaves packet unchanged.
// Packet numbers must increase. A local retry of a known-unsent packet can
// reuse its ciphertext. Recovery after network loss uses a fresh packet number.
// At 2^23 seals the owner must retire
// these keys. Packets are limited to 65535 bytes, including the tag.
func (k *PacketKeys) Seal(packet []byte, pnOffset int, pn uint64) ([]byte, error) {
	if len(packet) == 0 || pnOffset < 1 || pnOffset > len(packet) || len(packet) > maxProtectedPacketSize-16 {
		return nil, ErrPacketHeader
	}
	pnLen := int(packet[0]&3) + 1
	headerLen := pnOffset + pnLen
	if headerLen > len(packet) || cap(packet)-len(packet) < 16 || len(packet)+16-pnOffset < 20 {
		return nil, ErrPacketTruncated
	}
	if pn > MaxVarint || k.sealed >= aesSealLimit || k.sealed != 0 && pn <= k.lastPN {
		return nil, ErrKeyLimit
	}
	if packet[0]&0x40 == 0 || packet[0]&reservedMask(packet[0]) != 0 {
		return nil, ErrPacketHeader
	}
	for i := range pnLen {
		packet[pnOffset+i] = byte(pn >> (8 * (pnLen - 1 - i)))
	}
	k.packetNonce(pn)
	body := k.aead.Seal(packet[headerLen:headerLen], k.nonce[:], packet[headerLen:], packet[:headerLen])
	out := packet[:headerLen+len(body)]
	k.hp.Encrypt(k.mask[:], out[pnOffset+4:pnOffset+20])
	out[0] ^= k.mask[0] & protectionMask(out[0])
	for i := range pnLen {
		out[pnOffset+i] ^= k.mask[i+1]
	}
	k.lastPN, k.sealed = pn, k.sealed+1
	return out, nil
}

// Open removes protection from exactly one packet in place. largestPN is the
// largest authenticated packet number in this space, or -1. Payload borrows
// packet. On failure the buffer may have been changed and must be discarded.
// The caller checks connection, level, key phase, replay and frame eligibility;
// successful Initial protection alone does not authorize application data.
func (k *PacketKeys) Open(packet []byte, pnOffset int, largestPN int64) (payload []byte, pn int64, err error) {
	return k.OpenTo(packet, packet, pnOffset, largestPN)
}

// OpenTo opens a packet into caller-owned storage. Disjoint dst and packet
// buffers leave packet unchanged. dst must have length at least len(packet)-16;
// its prefix receives the unprotected header and the payload borrows its tail.
// dst and packet must be disjoint or start at exactly the same address (Open).
// On error, dst may be changed and no payload is returned. This allows immutable
// packet-host input to be decrypted without first copying its ciphertext.
// ErrReservedBits distinguishes an authenticated reserved-bit violation from
// malformed or unauthenticated input; it is reported only after AEAD success.
func (k *PacketKeys) OpenTo(dst, packet []byte, pnOffset int, largestPN int64) (payload []byte, pn int64, err error) {
	if k.failed >= aesFailLimit {
		return nil, 0, ErrKeyLimit
	}
	headerLen, pn, err := k.openHeader(dst, packet, pnOffset, largestPN)
	if err != nil {
		return nil, 0, err
	}
	payload, err = k.openPayload(dst, packet, headerLen, pn, &k.failed)
	if err != nil {
		return nil, 0, err
	}
	return payload, pn, nil
}

func (k *PacketKeys) openHeader(dst, packet []byte, pnOffset int, largestPN int64) (int, int64, error) {
	if pnOffset < 1 || pnOffset > len(packet) || len(packet)-pnOffset < 20 || len(packet) > maxProtectedPacketSize {
		return 0, 0, ErrPacketTruncated
	}
	if len(dst) < len(packet)-16 {
		return 0, 0, ErrPacketTruncated
	}
	if largestPN < -1 || largestPN > MaxVarint || packet[0]&0x40 == 0 {
		return 0, 0, ErrPacketHeader
	}
	k.hp.Encrypt(k.mask[:], packet[pnOffset+4:pnOffset+20])
	copy(dst[:pnOffset+4], packet[:pnOffset+4])
	dst[0] ^= k.mask[0] & protectionMask(dst[0])
	pnLen := int(dst[0]&3) + 1
	var truncated int64
	for i := range pnLen {
		dst[pnOffset+i] ^= k.mask[i+1]
		truncated = truncated<<8 | int64(dst[pnOffset+i])
	}
	pn := DecodePacketNumber(largestPN, truncated, uint8(pnLen*8))
	if pn > MaxVarint {
		return 0, 0, ErrPacketHeader
	}
	return pnOffset + pnLen, pn, nil
}

func (k *PacketKeys) openPayload(dst, packet []byte, headerLen int, pn int64, failed *uint64) ([]byte, error) {
	k.packetNonce(uint64(pn))
	payload, err := k.aead.Open(dst[headerLen:headerLen], k.nonce[:], packet[headerLen:], dst[:headerLen])
	if err != nil {
		(*failed)++
		if *failed >= aesFailLimit {
			return nil, ErrKeyLimit
		}
		return nil, ErrPacketProtection
	}
	if dst[0]&reservedMask(dst[0]) != 0 {
		return nil, ErrReservedBits
	}
	return payload[:len(payload):len(payload)], nil
}

func (k *PacketKeys) packetNonce(pn uint64) {
	k.nonce = k.iv
	for i := range 8 {
		k.nonce[11-i] ^= byte(pn >> (i * 8))
	}
}

func protectionMask(first byte) byte {
	if IsLongHeader(first) {
		return 0x0f
	}
	return 0x1f
}

func reservedMask(first byte) byte {
	if IsLongHeader(first) {
		return 0x0c
	}
	return 0x18
}
