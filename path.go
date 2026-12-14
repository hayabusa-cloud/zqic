// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"math"
	"slices"
	"time"
)

// Path management for QUIC connection migration (RFC 9000 §9) and
// Multipath QUIC (draft-ietf-quic-multipath-21).
//
// Each path has an independent state machine and congestion controller.
// Path validation uses PATH_CHALLENGE / PATH_RESPONSE exchange.

// PathState represents the validation state of a network path.
type PathState uint8

const (
	PathUnknown    PathState = iota // not yet validated
	PathValidating                  // PATH_CHALLENGE sent, awaiting response
	PathValidated                   // PATH_RESPONSE received and verified
	PathFailed                      // validation timed out or error
)

// PathStatus indicates the operational status per Multipath QUIC.
type PathStatus uint8

const (
	PathAvailable PathStatus = iota
	PathStandby
	PathAbandoned
)

// Path tracks a single network path including validation state,
// congestion control, and RTT estimation.
type Path struct {
	PathID uint64
	State  PathState
	Status PathStatus

	// Validation
	challenge     [8]byte
	challengeSent time.Time
	validated     time.Time

	// Per-path congestion controller
	cc   CongestionController
	olia oliaHistory

	// Per-path loss detector
	loss *LossDetector

	// Per-path packet number state
	pn                  PNState
	sent                *SentPacketTracker
	conn                *Conn
	ack                 AckManager
	lossAt, retireAt    time.Time
	lossArmed, retiring bool
	abandonNext         *Path // connection-owned reciprocal control queue
	statusSeq           uint64
	hasStatusSeq        bool

	// Validation timing supplies an estimate until the first ACK sample.
	validationRTT, minValidationRTT time.Duration
}

// NewPath creates a new path in the Unknown state with independent
// congestion control and loss detection.
func NewPath(pathID uint64, cc CongestionController) *Path {
	p := &Path{
		PathID: pathID,
		State:  PathUnknown,
		Status: PathAvailable,
		cc:     cc,
		loss:   NewLossDetector(),
		pn:     NewPNState(),
		ack:    *NewAckManager(),
	}
	if b, ok := cc.(*BBR); ok {
		p.sent = &SentPacketTracker{bbr: &bbrPacketTracker{controller: b}}
	} else if pathID != 0 && cc != nil {
		p.sent = new(SentPacketTracker)
	}
	return p
}

// InitiateValidation sets the path to Validating state and records
// the challenge data. The caller should then send a PATH_CHALLENGE
// frame with this data.
func (p *Path) InitiateValidation(challenge [8]byte, now time.Time) {
	if p.Status == PathAbandoned {
		return
	}
	p.challenge = challenge
	p.challengeSent = now
	p.State = PathValidating
}

// OnPathResponse processes a received PATH_RESPONSE. If the data
// matches the outstanding challenge, the path is validated.
// Returns true if validation succeeded.
func (p *Path) OnPathResponse(data [8]byte, now time.Time) bool {
	if p.State != PathValidating {
		return false
	}
	if data != p.challenge {
		return false
	}
	p.State = PathValidated
	p.validated = now
	if rtt := now.Sub(p.challengeSent); rtt > 0 && !p.hasACKRTT() {
		p.validationRTT = rtt
		if p.minValidationRTT == 0 || rtt < p.minValidationRTT {
			p.minValidationRTT = rtt
		}
	}
	return true
}

// CheckTimeout fails a validating path on the first check at or after its
// deadline. The interval is three smoothed RTTs, or three initial probe
// timeouts until an RTT is available. A nonpositive initial timeout is due
// at the start of validation.
func (p *Path) CheckTimeout(now time.Time, initialPTO time.Duration) bool {
	if p.State != PathValidating {
		return false
	}
	interval := initialPTO
	if rtt := p.SmoothedRTT(); rtt > 0 {
		interval = rtt
	}
	if now.Before(threePTOsAfter(p.challengeSent, interval)) {
		return false
	}
	p.State = PathFailed
	return true
}

// IsValidated returns true if the path has been successfully validated.
func (p *Path) IsValidated() bool { return p.State == PathValidated }

func (p *Path) validatedAndAvailable() bool {
	return p != nil && p.IsValidated() && p.Status == PathAvailable
}

// IsFailed returns true if path validation failed.
func (p *Path) IsFailed() bool { return p.State == PathFailed }

// SetStandby marks the path as standby (backup path in multipath).
func (p *Path) SetStandby() {
	if p.Status != PathAbandoned {
		p.Status = PathStandby
	}
}

// SetAvailable marks the path as available for active use.
func (p *Path) SetAvailable() {
	if p.Status != PathAbandoned {
		p.Status = PathAvailable
	}
}

func (p *Path) updateStatus(seq uint64, available bool) {
	if p.hasStatusSeq && seq <= p.statusSeq {
		return
	}
	p.statusSeq, p.hasStatusSeq = seq, true
	if available {
		p.SetAvailable()
	} else {
		p.SetStandby()
	}
}

// Abandon marks the path as abandoned.
func (p *Path) Abandon() {
	p.Status = PathAbandoned
	p.State = PathFailed
}

func (p *Path) hasACKRTT() bool { return p.loss != nil && !p.loss.firstRTT }

// SmoothedRTT returns the path's smoothed ACK-based RTT. Before the first
// ACK sample it returns the latest positive validation RTT, or zero if unknown.
func (p *Path) SmoothedRTT() time.Duration {
	if p.hasACKRTT() {
		return p.loss.SmoothedRTT()
	}
	return p.validationRTT
}

// MinRTT returns the path's minimum ACK-based RTT. Before the first ACK
// sample it returns the smallest positive validation RTT, or zero if unknown.
func (p *Path) MinRTT() time.Duration {
	if p.hasACKRTT() {
		return p.loss.MinRTT()
	}
	return p.minValidationRTT
}

// CC returns the per-path congestion controller.
func (p *Path) CC() CongestionController { return p.cc }

// Loss returns the per-path loss detector.
func (p *Path) Loss() *LossDetector { return p.loss }

// PNState returns the per-path packet number state.
func (p *Path) PNState() *PNState {
	if c := p.attachedConn(); c != nil && p.PathID == 0 {
		return &c.PNState
	}
	return &p.pn
}

func (p *Path) attachedConn() *Conn {
	c := p.conn
	if c != nil && (c.PathMgr == nil || c.PathMgr.Get(p.PathID) != p) {
		p.detach()
	}
	return p.conn
}

func (p *Path) detach() {
	if c := p.conn; c != nil && p.PathID == 0 {
		loss := *p.loss
		p.loss, p.pn = &loss, c.PNState
	}
	p.conn = nil
}

// RecordSent assigns a number in this path's Application space and records
// the send time and packet size. The owner checks its sending allowance and
// passes false for ACK-only output. Refusal leaves the number and flight unchanged.
func (p *Path) RecordSent(size int, ackEliciting bool, now time.Time) (int64, bool) {
	c := p.attachedConn()
	if p.Status == PathAbandoned || size <= 0 || p.cc == nil || p.pn.LargestSent > MaxVarint || c != nil && c.closing() {
		return -1, false
	}
	if ackEliciting {
		if p.sent == nil {
			p.sent = new(SentPacketTracker)
		}
		if !p.sent.canTrack() {
			return -1, false
		}
	}
	pn := p.pn.NextSend()
	if c != nil && p.PathID == 0 {
		c.nextPN, c.PNState.LargestSent = p.pn.LargestSent, p.pn.LargestSent
	}
	if ackEliciting {
		p.sent.trackSent(SentPacket{PacketNumber: pn, TimeSent: now, AckEliciting: true, Size: size, Space: PNSpaceApplication}, p.cc, nil)
	} else {
		if p.sent != nil {
			p.sent.recordACKOnly(pn, now)
		}
		if c != nil && p.PathID == 0 {
			c.Tracker.recordACKOnly(pn, now)
		}
	}
	return pn, true
}

// OnACK processes feedback for RecordSent packets with the default peer ACK
// delay parameters. A standalone path ignores ACKs beyond its send frontier.
// A connection-bound path applies the negotiated parameters and reports
// detectable unsent packet numbers as a transport protocol violation.
func (p *Path) OnACK(af *AckFrame, now time.Time) {
	if c := p.attachedConn(); c != nil {
		if !c.closing() {
			c.onPathACK(p, af, now)
		}
		return
	}
	if af.LargestAcked < p.pn.LargestSent {
		p.onACK(af, now, decodeACKDelay(af.AckDelay, 3, 25*time.Millisecond))
	}
}

func (p *Path) onACK(af *AckFrame, now time.Time, delay time.Duration) {
	p.pn.RecordAck(af.LargestAcked)
	if p.sent == nil {
		return
	}
	ack := p.sent.settleACK(af, 0, now, p.cc, nil, p)
	if ack.largest && ack.eliciting {
		p.loss.UpdateRTT(delay, now.Sub(ack.at))
		p.cc.OnRTTUpdate(p.loss.SmoothedRTT(), p.loss.MinRTT())
	}
	p.detectLoss(now)
}

func (p *Path) detectLoss(now time.Time) {
	if p.sent == nil {
		return
	}
	lost, deadline, armed := p.loss.detectLoss(p.sent.Pending(), p.pn.LargestAcked, now, nil)
	p.lossAt, p.lossArmed = deadline, armed
	if len(lost) != 0 {
		c := p.attachedConn()
		var retry *Scheduler
		if c != nil {
			retry = &c.Scheduler
		}
		p.sent.settleLost(lost, 0, now, p.cc, nil, p, retry)
		if c != nil {
			c.lostInformation(p.PathID, lost)
		}
	}
}

// PathManager manages multiple paths for a QUIC connection.
// For single-path QUIC (RFC 9000), it tracks the active path and
// handles connection migration. For Multipath QUIC, it manages
// multiple simultaneous paths.
type PathManager struct {
	paths    []*Path
	activeID uint64
	retired  sequenceSet
	grants   *Conn // set when both endpoints advertised initial_max_path_id
	ackOrder []duePathACK
	ackStart int // first path to consider when maximum-delay expiries tie
}

// NewPathManager creates a path manager with an initial path.
func NewPathManager(initialCC CongestionController) *PathManager {
	p0 := NewPath(0, initialCC)
	p0.State = PathValidated // initial path is implicitly validated
	return &PathManager{
		paths:    []*Path{p0},
		ackOrder: make([]duePathACK, 0, 1),
	}
}

// Active returns the currently active path.
func (pm *PathManager) Active() *Path {
	for _, p := range pm.paths {
		if p.PathID == pm.activeID && p.Status != PathAbandoned {
			return p
		}
	}
	return nil
}

// Get returns the path with the given ID, or nil if not found.
func (pm *PathManager) Get(pathID uint64) *Path {
	for _, p := range pm.paths {
		if p.PathID == pathID {
			return p
		}
	}
	return nil
}

// Add creates a new path with the given ID and congestion controller.
// Returns nil for a duplicate, retired or out-of-range ID. A manager created
// by NewConnWithParams also requires the ID to fit both endpoint grants.
func (pm *PathManager) Add(pathID uint64, cc CongestionController) *Path {
	if c := pm.grants; c != nil && pathID > min(c.localMaxPathID, c.peerMaxPathID) {
		return nil
	}
	return pm.add(pathID, cc)
}

func (pm *PathManager) add(pathID uint64, cc CongestionController) *Path {
	if pathID > MaxPathIDLimit || pm.Get(pathID) != nil || pm.retired.contains(pathID) {
		return nil
	}
	p := NewPath(pathID, cc)
	if c := pm.grants; c != nil {
		p.conn = c
		p.ack.maxAckDelay = c.localMaxAckDelay
	}
	pm.paths = append(pm.paths, p)
	pm.ackOrder = slices.Grow(pm.ackOrder, len(pm.paths))
	return p
}

// Remove retires a non-active standalone path with no outstanding flight.
// A connection retains its attached paths for feedback and protocol retirement.
func (pm *PathManager) Remove(pathID uint64) bool {
	if pathID == pm.activeID || pm.retired.contains(pathID) {
		return false
	}
	p := pm.Get(pathID)
	if p == nil || p.attachedConn() != nil || p.sent != nil && len(p.sent.Pending()) != 0 {
		return false
	}
	p.Abandon()
	return pm.remove(pathID)
}

func (pm *PathManager) remove(pathID uint64) bool {
	for i, p := range pm.paths {
		if p.PathID == pathID {
			if p.Status == PathAbandoned && !pm.retired.contains(pathID) {
				pm.retired.add(pathID, pathID+1)
			}
			pm.paths[i] = pm.paths[len(pm.paths)-1]
			pm.paths[len(pm.paths)-1] = nil
			pm.paths = pm.paths[:len(pm.paths)-1]
			if p.retiring {
				p.sent = nil
			}
			p.detach()
			return true
		}
	}
	return false
}

// SwitchActive switches the active path to the given ID.
// The target path must exist and be validated.
func (pm *PathManager) SwitchActive(pathID uint64) bool {
	p := pm.Get(pathID)
	if p == nil || !p.IsValidated() {
		return false
	}
	pm.activeID = pathID
	return true
}

// Len returns the number of managed paths.
func (pm *PathManager) Len() int { return len(pm.paths) }

// CongestionStats reports the total congestion window in bytes and the lowest
// positive smoothed RTT across the currently validated, available paths.
// It skips missing and nonpositive measurements. Each result is zero if no
// path supplies that measurement. The window sum saturates at math.MaxInt.
// Each path's congestion controller still determines its own send allowance.
func (pm *PathManager) CongestionStats() (totalWindow int, minRTT time.Duration) {
	for _, p := range pm.paths {
		if !p.validatedAndAvailable() {
			continue
		}
		if cc := p.CC(); cc != nil {
			window := max(0, cc.CongestionWindow())
			totalWindow += min(window, math.MaxInt-totalWindow)
		}
		if rtt := p.SmoothedRTT(); rtt > 0 && (minRTT == 0 || rtt < minRTT) {
			minRTT = rtt
		}
	}
	return totalWindow, minRTT
}

// ValidatedPaths returns all validated, available paths in a new slice.
func (pm *PathManager) ValidatedPaths() []*Path {
	return pm.AppendValidatedPaths(nil)
}

// AppendValidatedPaths appends validated, available paths to dst in manager
// order. The caller can reuse the slice across owner turns. The path handles
// refer to live paths and can change status between calls.
func (pm *PathManager) AppendValidatedPaths(dst []*Path) []*Path {
	for _, p := range pm.paths {
		if p.validatedAndAvailable() {
			dst = append(dst, p)
		}
	}
	return dst
}
