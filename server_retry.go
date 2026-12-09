// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"io"
	"math"
	"time"

	"code.hybscloud.com/iox"
)

// RetryListenerConfig bounds a single owner's QUIC v1 Retry admissions.
// Capacity counts retained admissions and refusals. CryptoCapacity
// is the power-of-two CRYPTO buffer size for each space of an accepted flight.
// Set Lifetime to the short interval allowed for a challenge to return.
type RetryListenerConfig struct {
	Capacity, CryptoCapacity int
	Lifetime                 time.Duration
}

// RetryListener issues challenges without retaining per-client state. A
// returned token can create one opening on this listener. Route known
// destination CIDs to their flights before offering an unknown Initial here.
// Serialize calls, supply nondecreasing time, and do not copy the listener.
type RetryListener struct {
	cfg     RetryListenerConfig
	writer  *RetryIntegrity
	mac     hash.Hash
	message [128]byte
	tag     [sha256.Size]byte
	origin  time.Time
	started bool
	tick    uint64
	slots   []retryClaim // min-heap by expiry and tag; zero expiry denotes unused storage
	claimed map[[sha256.Size]byte]struct{}
	// Greatest claim no longer retained individually. Its expiry is at most
	// the heap minimum, so every live token that can take a slot is above it.
	retired retryClaim
}

type retryClaim struct {
	tag   [sha256.Size]byte
	until uint64
}

func (a retryClaim) before(b retryClaim) bool {
	return a.until < b.until || a.until == b.until && bytes.Compare(a.tag[:], b.tag[:]) < 0
}

// A Retry token carries its purpose, issuance tick and original destination
// CID, followed by HMAC-SHA-256. The MAC also covers the path and both CIDs
// visible in the returning Initial. The CID length follows from token length.
const retryTokenHeader = 1 + 8
const retryTokenMax = retryTokenHeader + 20 + sha256.Size
const retryTokenKind = 'R'

// NewRetryListener generates a private key for this listener. Replacing the
// listener invalidates its tokens. Send returning Initials to the issuing owner.
func NewRetryListener(cfg RetryListenerConfig) (*RetryListener, error) {
	if cfg.Capacity <= 0 || cfg.CryptoCapacity <= 0 || cfg.CryptoCapacity&(cfg.CryptoCapacity-1) != 0 || cfg.Lifetime <= 0 {
		return nil, ErrTransportParam
	}
	var key [sha256.Size]byte
	if _, err := rand.Read(key[:]); err != nil {
		return nil, err
	}
	writer, err := NewRetryIntegrity(Version1, make([]byte, 1+20+7+2*20+retryTokenMax))
	if err != nil {
		return nil, err
	}
	return &RetryListener{
		cfg: cfg, writer: writer, mac: hmac.New(sha256.New, key[:]),
		slots: make([]retryClaim, cfg.Capacity), claimed: make(map[[sha256.Size]byte]struct{}, cfg.Capacity),
	}, nil
}

func (l *RetryListener) advance(now time.Time) error {
	if !l.started {
		l.origin, l.started = now, true
	}
	d := now.Sub(l.origin)
	if d < 0 || uint64(d) < l.tick || d == math.MaxInt64 && !l.origin.Add(d).Equal(now) {
		return ErrInvalidTransition
	}
	l.tick = uint64(d)
	return nil
}

func (l *RetryListener) authenticate(body []byte, path DatagramPath, client, retry ConnID) [sha256.Size]byte {
	// The MAC input itself must delimit the variable-length original CID.
	// The token's outer wire length is outside this private authenticator.
	b := append(l.message[:0], byte(len(body)))
	b = append(b, body...)
	local, peer := path.Local.Addr().As16(), path.Peer.Addr().As16()
	b = append(b, local[:]...)
	b = binary.BigEndian.AppendUint16(b, path.Local.Port())
	b = append(b, peer[:]...)
	b = binary.BigEndian.AppendUint16(b, path.Peer.Port())
	b = binary.BigEndian.AppendUint32(b, path.Interface)
	b = append(b, client.len)
	b = append(b, client.b[:client.len]...)
	b = append(b, retry.len)
	b = append(b, retry.b[:retry.len]...)
	l.mac.Reset()
	l.mac.Write(b)
	l.mac.Sum(l.tag[:0])
	return l.tag
}

// Issue writes one Retry for a tokenless client Initial. Pass the complete
// UDP datagram and a fresh server-chosen Retry source CID. Each challenge
// needs a distinct CID because it determines the next server Initial key.
// Retain the packet to resend the same challenge. A nil packet and
// nil error mean discard. The returned packet borrows dst and can be sent to
// the supplied path. No connection, TLS state or admission slot is reserved.
func (l *RetryListener) Issue(dst, datagram []byte, path DatagramPath, retryCID ConnID, now time.Time) ([]byte, error) {
	d := coalescedDatagram{remaining: datagram}
	var h PacketHeader
	for candidate := range d.clientInitials {
		if len(candidate.Token) == 0 && len(candidate.DCID) >= 8 {
			h = candidate
			break
		}
	}
	if h.DCID == nil {
		return nil, nil
	}
	path, ok := path.canonical()
	if !ok {
		return nil, ErrDatagramPath
	}
	if err := l.advance(now); err != nil {
		return nil, err
	}
	original, _ := NewConnID(h.DCID)
	client, _ := NewConnID(h.SCID)
	var token [retryTokenMax]byte
	token[0] = retryTokenKind
	binary.BigEndian.PutUint64(token[1:], l.tick)
	n := retryTokenHeader + copy(token[retryTokenHeader:], h.DCID)
	tag := l.authenticate(token[:n], path, client, retryCID)
	copy(token[n:], tag[:])
	return l.writer.Write(dst, original, client, retryCID, token[:n+len(tag)])
}

// RetryOpening transfers an admitted server flight and its client Initial
// read key. The flight has already processed PacketNumber and counted the
// whole datagram. Drain its Initial CRYPTO into TLS and continue at
// datagram[PacketLen:]. This offset includes any skipped prefix.
// Include OriginalDCID and RetrySCID in the server's authenticated transport
// parameters. On a local transport error, WriteRefusal can produce the
// protected reply. RetryAt is set on ErrWouldBlock.
type RetryOpening struct {
	Flight                              *HandshakeFlight
	InitialReadKey                      *PacketKeys
	OriginalDCID, RetrySCID, ClientSCID ConnID
	PacketNumber                        int64
	PacketLen                           int
	RetryAt                             time.Time
	refusal                             *retryRefusal
}

// Accept checks a returning Initial on its observed path. localCID is the
// source CID for the server's Initial. Supply scratch disjoint from the
// datagram with length at least the largest Initial to open minus 16 bytes.
//
// A nil flight and nil error mean discard. A TransportCloseError belongs to
// this opening. Call WriteRefusal on the returned value to send the error.
// On iox.ErrWouldBlock, RetryAt is the first instant at which
// this token can fit, absent competing admissions. A token that will expire
// before or when a slot can be used yields ConnectionRefused. Reporting a
// local error does not claim the token. Repeated Initials for an
// admitted flight belong to its CID route.
func (l *RetryListener) Accept(scratch, datagram []byte, path DatagramPath, localCID ConnID, now time.Time) (RetryOpening, error) {
	var none RetryOpening
	d := coalescedDatagram{remaining: datagram}
	var read, write *PacketKeys
	for h, wire := range d.clientInitials {
		if len(h.Token) < retryTokenHeader+8+sha256.Size || len(h.Token) > retryTokenMax || h.Token[0] != retryTokenKind {
			continue
		}
		path, ok := path.canonical()
		if !ok {
			return none, ErrDatagramPath
		}
		if err := l.advance(now); err != nil {
			return none, err
		}
		retryCID, _ := NewConnID(h.DCID)
		client, _ := NewConnID(h.SCID)
		n := len(h.Token) - sha256.Size
		tag := l.authenticate(h.Token[:n], path, client, retryCID)
		if !hmac.Equal(tag[:], h.Token[n:]) {
			continue
		}
		issued := binary.BigEndian.Uint64(h.Token[1:])
		until := issued + uint64(l.cfg.Lifetime)
		if _, used := l.claimed[tag]; used && l.tick < until {
			continue
		}
		if len(scratch) < len(wire)-16 {
			return none, io.ErrShortBuffer
		}
		if read == nil {
			var err error
			read, write, err = InitialPacketKeys(h.DCID)
			if err != nil {
				return none, err
			}
		}
		decision := retryRefusal{listener: l, claim: retryClaim{tag: tag, until: until}, key: write, client: client, retry: retryCID}
		data, pn, err := read.OpenTo(scratch, wire, h.PacketNumOff, -1)
		if err != nil {
			if err == ErrReservedBits {
				return decision.report(ProtocolViolation, 0)
			}
			continue
		}
		var refusalCode TransportError
		switch first := l.slots[0].until; {
		case l.tick >= until:
			refusalCode = InvalidToken
		case first > l.tick && first >= until:
			refusalCode = ConnectionRefused
		case first > l.tick:
			return RetryOpening{RetryAt: now.Add(time.Duration(first - l.tick))}, iox.ErrWouldBlock
		}
		if refusalCode != NoError {
			if fr, ok := closingFrame(data, false); ok {
				return none, TransportCloseError{Code: TransportError(fr.ErrorCode), Remote: true}
			}
			return decision.report(refusalCode, 0)
		}
		f, err := NewHandshakeFlight(ServerRole, localCID, client, l.cfg.CryptoCapacity)
		if err != nil {
			return none, err
		}
		if err = f.SetWriteKey(PNSpaceInitial, write); err != nil {
			return none, err
		}
		f.ValidateAddress()
		f.RecordReceived(uint64(len(datagram)))
		if err = f.Receive(PNSpaceInitial, pn, data, now); err != nil {
			if closing := f.closing; closing != nil && !closing.draining {
				return decision.report(closing.transportCode(), closing.trigger)
			}
			return none, err
		}
		original, _ := NewConnID(h.Token[retryTokenHeader:n])
		l.remember(decision.claim)
		return RetryOpening{
			Flight: f, InitialReadKey: read, OriginalDCID: original, RetrySCID: retryCID, ClientSCID: client,
			PacketNumber: pn, PacketLen: len(datagram) - len(d.remaining),
		}, nil
	}
	return none, nil
}

func (l *RetryListener) forget(claim retryClaim) {
	if l.retired.before(claim) {
		l.retired = claim
	}
}

// Replace the earliest expired (or unused) slot. Expired tags in other slots
// are already unusable. No timer or full-table sweep is required.
func (l *RetryListener) remember(claim retryClaim) {
	if old := l.slots[0]; old.until != 0 {
		l.forget(old)
		delete(l.claimed, old.tag)
	}
	l.claimed[claim.tag] = struct{}{}
	i := 0
	for i < len(l.slots)/2 {
		child := 2*i + 1
		if child+1 < len(l.slots) && l.slots[child+1].before(l.slots[child]) {
			child++
		}
		if !l.slots[child].before(claim) {
			break
		}
		l.slots[i] = l.slots[child]
		i = child
	}
	l.slots[i] = claim
}
