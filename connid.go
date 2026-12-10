// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// ConnID represents a QUIC connection ID per RFC 9000 §5.1.
// Connection IDs are variable-length (0–20 bytes).
type ConnID struct {
	b   [20]byte
	len uint8
}

// NewConnID creates a connection ID from the given bytes.
// Returns ErrCIDLength if length exceeds 20.
func NewConnID(b []byte) (ConnID, error) {
	if len(b) > 20 {
		return ConnID{}, ErrCIDLength
	}
	var cid ConnID
	cid.len = uint8(len(b))
	copy(cid.b[:], b)
	return cid, nil
}

// Bytes returns the connection ID as a byte slice.
func (cid ConnID) Bytes() []byte {
	return cid.b[:cid.len]
}

// Len returns the length of the connection ID.
func (cid ConnID) Len() int {
	return int(cid.len)
}

// Equal returns true if two connection IDs are identical.
func (cid ConnID) Equal(other ConnID) bool {
	if cid.len != other.len {
		return false
	}
	for i := uint8(0); i < cid.len; i++ {
		if cid.b[i] != other.b[i] {
			return false
		}
	}
	return true
}

// ConnIDSet manages active and retired connection IDs per RFC 9000 §5.1.
type ConnIDSet struct {
	ids           [8]connIDEntry
	count         int
	nextSeqNum    uint64
	retirePriorTo uint64
	retired       sequenceSet
	retireSent    sequenceSet
}

type connIDEntry struct {
	seqNum           uint64
	path             uint64 // protected sender's first path reservation, zero before use
	resetToken       [16]byte
	cid              ConnID
	active           bool
	resetTokenActive bool
}

// Add inserts a new connection ID with the next sequence number.
// Returns the assigned sequence number or ErrCIDSetFull on overflow.
func (s *ConnIDSet) Add(cid ConnID) (uint64, error) {
	return s.add(cid, [16]byte{}, false)
}

func (s *ConnIDSet) add(cid ConnID, token [16]byte, hasToken bool) (uint64, error) {
	if s.count == len(s.ids) {
		s.Compact()
	}
	if s.count >= len(s.ids) {
		return 0, ErrCIDSetFull
	}
	if s.nextSeqNum < s.retirePriorTo {
		s.nextSeqNum = s.retirePriorTo
	}
	seq := s.nextSeqNum
	s.ids[s.count] = connIDEntry{cid: cid, seqNum: seq, active: true, resetToken: token, resetTokenActive: hasToken}
	s.count++
	s.nextSeqNum++
	return seq, nil
}

// receive applies a NEW_CONNECTION_ID as one change to the active set.
func (s *ConnIDSet) receive(seq, retirePrior uint64, cid ConnID, token [16]byte, limit uint64, retired *[8]uint64) (int, error) {
	known := s.retired.contains(seq)
	active := 0
	for _, entry := range s.ids[:s.count] {
		if !entry.active || entry.seqNum < retirePrior {
			continue
		}
		active++
		if entry.seqNum == seq {
			if !entry.cid.Equal(cid) || entry.resetToken != token {
				return 0, errCIDSequenceConflict
			}
			known = true
		}
	}
	if !known {
		active++
	}
	if uint64(active) > limit {
		return 0, ErrCIDSetFull
	}
	n := s.retirePriorToSeqs(retirePrior, retired)
	if !known {
		if s.count == len(s.ids) {
			s.Compact()
		}
		s.ids[s.count] = connIDEntry{seqNum: seq, resetToken: token, cid: cid, active: true, resetTokenActive: true}
		s.count++
		s.nextSeqNum = max(s.nextSeqNum, seq+1)
	}
	return n, nil
}

func (s *ConnIDSet) issued(seqNum uint64) bool {
	return seqNum < s.nextSeqNum
}

// Retire marks the connection ID with the given sequence number as retired.
func (s *ConnIDSet) Retire(seqNum uint64) bool {
	for i := 0; i < s.count; i++ {
		if s.ids[i].seqNum == seqNum && s.ids[i].active {
			s.retired.add(seqNum, seqNum+1)
			s.ids[i].active = false
			s.ids[i].resetTokenActive = false
			return true
		}
	}
	return false
}

// Active returns the number of active (non-retired) connection IDs.
func (s *ConnIDSet) Active() int {
	n := 0
	for i := 0; i < s.count; i++ {
		if s.ids[i].active {
			n++
		}
	}
	return n
}

// Find returns the connection ID entry for the given sequence number.
func (s *ConnIDSet) Find(seqNum uint64) (ConnID, bool) {
	if entry := s.entry(seqNum); entry != nil {
		return entry.cid, true
	}
	return ConnID{}, false
}

func (s *ConnIDSet) entry(seqNum uint64) *connIDEntry {
	for i := 0; i < s.count; i++ {
		if s.ids[i].seqNum == seqNum && s.ids[i].active {
			return &s.ids[i]
		}
	}
	return nil
}

func (s *ConnIDSet) byCID(cid ConnID) *connIDEntry {
	for i := range s.count {
		if e := &s.ids[i]; e.active && e.cid == cid {
			return e
		}
	}
	return nil
}

// RetirePriorTo retires all active CIDs with sequence number < seqNum.
// This is O(n) where n is the number of entries in the set, avoiding the
// O(seqNum) iteration that would occur if retiring by individual sequence.
func (s *ConnIDSet) RetirePriorTo(seqNum uint64) {
	s.retirePriorToSeqs(seqNum, nil)
}

func (s *ConnIDSet) retirePriorToSeqs(seqNum uint64, retired *[8]uint64) int {
	if seqNum <= s.retirePriorTo {
		return 0
	}
	s.retirePriorTo = seqNum
	s.retired.add(0, seqNum)
	n := 0
	for i := 0; i < s.count; i++ {
		if s.ids[i].active && s.ids[i].seqNum < seqNum {
			if retired != nil {
				retired[n] = s.ids[i].seqNum
			}
			n++
			s.ids[i].active = false
			s.ids[i].resetTokenActive = false
		}
	}
	return n
}

// Compact removes all retired entries and shifts active ones down.
func (s *ConnIDSet) Compact() {
	j := 0
	oldCount := s.count
	for i := 0; i < s.count; i++ {
		if s.ids[i].active {
			s.ids[j] = s.ids[i]
			j++
		}
	}
	var zero connIDEntry
	for i := j; i < oldCount; i++ {
		s.ids[i] = zero
	}
	s.count = j
}

// CIDGenerator produces connection IDs. Implementations may embed
// routing information for load balancers (QUIC-LB) or generate
// random IDs for privacy.
type CIDGenerator interface {
	// GenerateCID returns a new connection ID of the specified length.
	// The implementation controls the CID content (e.g., embedding
	// a server ID for QUIC-LB routing).
	GenerateCID(length int) (ConnID, error)

	// CIDLength returns the configured connection ID length.
	CIDLength() int
}

// CIDIssuer supplies fresh connection IDs and their stateless reset tokens for
// NEW_CONNECTION_ID. The token must be unpredictable to parties without the
// issuer's secret and unique to the connection ID (RFC 9000 §10.3.2).
type CIDIssuer interface {
	CIDGenerator
	GenerateResetToken(cid ConnID) ([16]byte, error)
}

// RandomCIDGenerator produces random connection IDs using a callback.
type RandomCIDGenerator struct {
	length int
	randFn func([]byte) // fills b with random bytes
}

// NewRandomCIDGenerator creates a generator that produces random CIDs
// of the given length. randFn must fill its argument with cryptographically
// secure random bytes for both connection IDs and stateless reset tokens.
func NewRandomCIDGenerator(length int, randFn func([]byte)) *RandomCIDGenerator {
	if length < 0 {
		length = 0
	}
	if length > 20 {
		length = 20
	}
	return &RandomCIDGenerator{length: length, randFn: randFn}
}

// GenerateCID returns a random connection ID.
func (g *RandomCIDGenerator) GenerateCID(length int) (ConnID, error) {
	if length <= 0 {
		length = g.length
	}
	if length > 20 {
		return ConnID{}, ErrCIDLength
	}
	var cid ConnID
	cid.len = uint8(length)
	if length > 0 {
		if g.randFn == nil {
			return ConnID{}, errCIDEntropy
		}
		g.randFn(cid.b[:length])
	}
	return cid, nil
}

// CIDLength returns the configured connection ID length.
func (g *RandomCIDGenerator) CIDLength() int {
	return g.length
}

// GenerateResetToken draws a fresh token for a newly issued CID.
func (g *RandomCIDGenerator) GenerateResetToken(_ ConnID) ([16]byte, error) {
	return freshResetToken(g.randFn)
}

// LBCIDGenerator produces QUIC-LB structured connection IDs per
// draft-ietf-quic-load-balancers. The first octet encodes a config
// rotation codepoint and the CID length. Subsequent bytes embed the
// server ID followed by random nonce bytes. An optional XOR key
// obfuscates the server ID from on-path observers.
type LBCIDGenerator struct {
	configID byte   // 2-bit config rotation codepoint (0-2)
	serverID []byte // 1-18 byte server identifier
	cidLen   int    // total CID length (serverID + nonce + 1)
	xorKey   []byte // optional: XOR mask over serverID bytes
	randFn   func([]byte)
}

// NewLBCIDGenerator creates a QUIC-LB structured CID generator.
// configID is 0-2 (3 means fallback, not for structured CIDs).
// serverID length + 1 (first octet) must not exceed total cidLen.
// xorKey (optional) must be len(serverID) bytes for obfuscation.
// randFn must fill its argument with cryptographically secure random bytes.
func NewLBCIDGenerator(configID byte, serverID []byte, cidLen int, xorKey []byte, randFn func([]byte)) *LBCIDGenerator {
	if configID > 2 {
		configID = 2
	}
	if len(serverID) == 0 || len(serverID) > 18 {
		return nil
	}
	minLen := 1 + len(serverID)
	if cidLen < minLen {
		cidLen = minLen
	}
	if cidLen > 20 {
		cidLen = 20
	}
	if len(xorKey) > 0 && len(xorKey) != len(serverID) {
		xorKey = nil
	}
	return &LBCIDGenerator{
		configID: configID,
		serverID: serverID,
		cidLen:   cidLen,
		xorKey:   xorKey,
		randFn:   randFn,
	}
}

// GenerateCID returns a QUIC-LB structured connection ID.
// The length parameter is ignored; LB CIDs have a fixed length.
func (g *LBCIDGenerator) GenerateCID(_ int) (ConnID, error) {
	var cid ConnID
	cid.len = uint8(g.cidLen)

	// First octet: 2-bit config rotation codepoint in bits 6-7,
	// lower 6 bits encode (cidLen - 1) for self-describing length.
	cid.b[0] = (g.configID << 6) | byte(g.cidLen-1)

	// Embed server ID starting at offset 1
	copy(cid.b[1:], g.serverID)

	// Optional XOR obfuscation
	if len(g.xorKey) > 0 {
		for i := range g.serverID {
			cid.b[1+i] ^= g.xorKey[i]
		}
	}

	// Fill remaining bytes with random nonce
	nonceOff := 1 + len(g.serverID)
	if nonceOff < g.cidLen {
		if g.randFn == nil {
			return ConnID{}, errCIDEntropy
		}
		g.randFn(cid.b[nonceOff:g.cidLen])
	}

	return cid, nil
}

// CIDLength returns the fixed CID length for this LB configuration.
func (g *LBCIDGenerator) CIDLength() int {
	return g.cidLen
}

// GenerateResetToken draws a fresh token for a newly issued CID.
func (g *LBCIDGenerator) GenerateResetToken(_ ConnID) ([16]byte, error) {
	return freshResetToken(g.randFn)
}

func freshResetToken(fill func([]byte)) ([16]byte, error) {
	var token [16]byte
	if fill == nil {
		return token, errCIDEntropy
	}
	fill(token[:])
	return token, nil
}

// LBExtractServerID extracts the server ID from a QUIC-LB structured CID.
// serverIDLen must match the expected server ID length for this config.
// xorKey (optional) is used to de-obfuscate the server ID.
// Returns nil if the CID is too short.
func LBExtractServerID(cid ConnID, serverIDLen int, xorKey []byte) []byte {
	if cid.Len() < 1+serverIDLen {
		return nil
	}
	sid := make([]byte, serverIDLen)
	copy(sid, cid.b[1:1+serverIDLen])
	if len(xorKey) == serverIDLen {
		for i := range sid {
			sid[i] ^= xorKey[i]
		}
	}
	return sid
}
