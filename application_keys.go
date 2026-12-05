// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"crypto/cipher"
	"errors"
	"time"

	"code.hybscloud.com/iox"
)

// ErrKeyUpdate reports authenticated packet numbers inconsistent with their
// key generations. The connection owner closes with [KeyUpdateError].
var ErrKeyUpdate = errors.New("zqic: packet number out of order across key generations")

const keyPhaseBit byte = 0x04

// ApplicationKeys protects one QUIC v1 endpoint's 1-RTT packets in both
// directions. It starts with the initial application traffic secrets and an
// empty Application Data packet-number space. The owner serializes its calls,
// supplies monotonic observations, and validates the connection and its ACKs.
// Construction and key changes allocate. Ordinary packet processing uses
// caller storage. Construct one owner per connection with [NewApplicationKeys].
// Copying it duplicates the packet-number and key-usage state.
type ApplicationKeys struct {
	suite       packetSuite
	read, write *PacketKeys
	nextRead    trafficSecret
	nextWrite   trafficSecret
	previous    *PacketKeys
	generation  uint64
	failed      uint64 // Failed authentications across all 1-RTT generations.

	largestRead   int64 // Largest authenticated peer number across generations.
	firstRead     int64 // Smallest observed in the current generation, or -1.
	previousMax   int64 // Largest observed before the current generation.
	previousFloor int64 // Largest observed before the previous generation.
	writeFloor    int64 // Largest sealed before the current generation.

	retireAt     time.Time
	updateAt     time.Time
	acknowledged bool
	owned        bool // transferred to an ApplicationFlight
}

type trafficSecret struct {
	keys   *PacketKeys
	secret []byte // Retained only for the next derivation.
}

func (s packetSuite) successor(secret []byte, header cipher.Block) (trafficSecret, error) {
	next, err := expandQUICLabel(s.hash, secret, "quic ku", s.secretLen)
	if err != nil {
		return trafficSecret{}, err
	}
	keys, err := s.keys(next, header)
	if err != nil {
		clear(next)
		return trafficSecret{}, err
	}
	return trafficSecret{keys: keys, secret: next}, nil
}

// NewApplicationKeys derives the first two generations from the peer's write
// secret (readSecret) and this endpoint's writeSecret. Use the application
// traffic secrets from TLS and one of the AES suites accepted by [NewPacketKeys].
// The caller can reuse both input slices on return.
func NewApplicationKeys(readSecret, writeSecret []byte, suite uint16) (*ApplicationKeys, error) {
	s, err := aesPacketSuite(suite)
	if err != nil {
		return nil, err
	}
	read, err := s.keys(readSecret, nil)
	if err != nil {
		return nil, err
	}
	write, err := s.keys(writeSecret, nil)
	if err != nil {
		return nil, err
	}
	k := &ApplicationKeys{
		suite: s, read: read, write: write,
		largestRead: -1, firstRead: -1, previousMax: -1, previousFloor: -1, writeFloor: -1,
	}
	if err := k.prepareNext(readSecret, writeSecret); err != nil {
		return nil, err
	}
	return k, nil
}

// Both successor keys must be ready before either direction can advance.
func (k *ApplicationKeys) prepareNext(readSecret, writeSecret []byte) error {
	read, err := k.suite.successor(readSecret, k.read.hp)
	if err != nil {
		return err
	}
	write, err := k.suite.successor(writeSecret, k.write.hp)
	if err != nil {
		clear(read.secret)
		return err
	}
	clear(k.nextRead.secret)
	clear(k.nextWrite.secret)
	k.nextRead, k.nextWrite = read, write
	return nil
}

func (k *ApplicationKeys) advance() error {
	read, write := k.nextRead.keys, k.nextWrite.keys
	if err := k.prepareNext(k.nextRead.secret, k.nextWrite.secret); err != nil {
		return err
	}
	if k.write.sealed != 0 {
		k.writeFloor = int64(k.write.lastPN)
	}
	k.previous, k.read, k.write = k.read, read, write
	k.previousFloor, k.previousMax = k.previousMax, k.largestRead
	k.firstRead = -1
	k.acknowledged = false
	k.generation++
	return nil
}

// InitiateUpdate advances both directions when the owner has confirmed the
// handshake. After the first update it also waits for a packet from the peer
// in this generation and the deadline returned by [ApplicationKeys.Acknowledge].
// An unmet condition returns iox.ErrWouldBlock and preserves both keys.
func (k *ApplicationKeys) InitiateUpdate(handshakeConfirmed bool, now time.Time) error {
	if k.failed >= aesFailLimit {
		return ErrKeyLimit
	}
	if !handshakeConfirmed || k.generation != 0 && (k.firstRead < 0 || !k.acknowledged || now.Before(k.updateAt)) {
		return iox.ErrWouldBlock
	}
	return k.advance()
}

// Acknowledge observes a 1-RTT packet number which recovery has verified was
// sent and acknowledged. The first such ACK for an updated write generation
// starts a three-PTO wait before the next local update. Subsequent calls
// return the same deadline until the generation changes. The initial
// generation uses handshake confirmation instead.
func (k *ApplicationKeys) Acknowledge(pn int64, now time.Time, pto time.Duration) (time.Time, bool) {
	if !k.acknowledged {
		if k.generation == 0 || !k.InWritePhase(pn) {
			return time.Time{}, false
		}
		k.updateAt = threePTOsAfter(now, pto)
		k.acknowledged = true
	}
	return k.updateAt, true
}

// InWritePhase reports whether pn exceeds the last number sealed under older
// keys and is at most the latest seal under the current key. For a packet
// this owner actually sealed, its key must still be current to publish the
// ciphertext after a host refusal.
// Skipped numbers inside the interval carry no evidence of a seal or send.
func (k *ApplicationKeys) InWritePhase(pn int64) bool {
	return k.write.sealed != 0 && pn > k.writeFloor && pn <= int64(k.write.lastPN)
}

// Seal sets the short header's Key Phase and protects the packet in place.
// Supply a fresh application packet number, increasing across key changes.
// It has the same buffer and retry contract as [PacketKeys.Seal].
func (k *ApplicationKeys) Seal(packet []byte, pnOffset int, pn uint64) ([]byte, error) {
	if len(packet) == 0 || IsLongHeader(packet[0]) {
		return nil, ErrPacketHeader
	}
	if k.failed >= aesFailLimit || k.writeFloor >= 0 && pn <= uint64(k.writeFloor) {
		return nil, ErrKeyLimit
	}
	first := packet[0]
	packet[0] = first&^keyPhaseBit | k.phaseBit()
	out, err := k.write.Seal(packet, pnOffset, pn)
	if err != nil {
		packet[0] = first
	}
	return out, err
}

// OpenTo authenticates a short packet and writes its header and payload into
// dst under the aliasing contract of [PacketKeys.OpenTo]. It advances the
// keys on an authenticated peer update before returning the payload. The
// owner supplies the current PTO and filters duplicate packet numbers before
// delivering frames. A failure returns no payload. ErrKeyLimit requires
// connection retirement when the receive integrity budget is exhausted.
func (k *ApplicationKeys) OpenTo(dst, packet []byte, pnOffset int, now time.Time, pto time.Duration) ([]byte, int64, error) {
	if k.failed >= aesFailLimit {
		return nil, 0, ErrKeyLimit
	}
	if len(packet) == 0 || IsLongHeader(packet[0]) {
		return nil, 0, ErrPacketHeader
	}
	k.RetirePrevious(now)
	headerLen, pn, err := k.read.openHeader(dst, packet, pnOffset, k.largestRead)
	if err != nil {
		return nil, 0, err
	}
	keys := k.read
	if dst[0]&keyPhaseBit != k.phaseBit() {
		keys = k.nextRead.keys
		if k.previous != nil && (k.firstRead < 0 || pn <= k.largestRead) {
			keys = k.previous
		}
	}
	payload, err := keys.openPayload(dst, packet, headerLen, pn, &k.failed)
	if err != nil {
		return nil, 0, err
	}
	if keys == k.previous {
		if pn <= k.previousFloor || k.firstRead >= 0 && pn >= k.firstRead {
			return nil, 0, ErrKeyUpdate
		}
		k.previousMax = max(k.previousMax, pn)
	} else {
		if keys == k.nextRead.keys {
			if pn <= k.largestRead {
				return nil, 0, ErrKeyUpdate
			}
			if err := k.advance(); err != nil {
				return nil, 0, err
			}
		}
		if pn <= k.previousMax {
			return nil, 0, ErrKeyUpdate
		}
		if k.firstRead < 0 {
			k.firstRead = pn
			k.retireAt = threePTOsAfter(now, pto)
		} else {
			k.firstRead = min(k.firstRead, pn)
		}
	}
	k.largestRead = max(k.largestRead, pn)
	return payload, pn, nil
}

func (k *ApplicationKeys) phaseBit() byte {
	return byte(k.generation&1) << 2
}

// RetirePrevious services the previous read key's deadline while input is
// idle. Before expiry it returns the deadline and true. A locally initiated
// update retains that key until the first new peer packet authenticates and
// starts the timer. Packet input also services this deadline.
func (k *ApplicationKeys) RetirePrevious(now time.Time) (time.Time, bool) {
	if k.previous == nil || k.firstRead < 0 {
		return time.Time{}, false
	}
	if now.Before(k.retireAt) {
		return k.retireAt, true
	}
	k.previous = nil
	return time.Time{}, false
}

func threePTOsAfter(now time.Time, pto time.Duration) time.Time {
	pto = max(0, pto)
	return now.Add(pto).Add(pto).Add(pto)
}
