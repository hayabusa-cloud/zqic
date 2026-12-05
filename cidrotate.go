// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// CIDRotator manages connection ID rotation during path migration
// per RFC 9000 §9.5. When an endpoint migrates to a new path, it
// SHOULD use a new connection ID to prevent linkability between the
// old and new paths.

// CIDRotator coordinates CID selection and retirement across migrations.
type CIDRotator struct {
	local     *ConnIDSet // our CIDs sent to peer
	remote    *ConnIDSet // peer's CIDs we use
	activeSeq uint64     // sequence number of currently-used remote CID
	retired   bool       // whether current CID has been flagged for rotation
}

// NewCIDRotator creates a rotator with references to the connection's
// local and remote CID sets.
func NewCIDRotator(local, remote *ConnIDSet) *CIDRotator {
	return &CIDRotator{
		local:  local,
		remote: remote,
	}
}

// CurrentSeq returns the sequence number of the currently active remote CID.
func (r *CIDRotator) CurrentSeq() uint64 {
	return r.activeSeq
}

// Rotate selects a new remote CID for use on a migrated path and
// retires the old one. Returns the new CID and true on success,
// or zero ConnID and false if no available CID exists.
//
// The caller tracks which addresses have used each ID when selecting among
// paths. RFC 9000 §9.5 permits continued use from the same local address
// when the peer changes address while keeping its destination CID.
func (r *CIDRotator) Rotate() (ConnID, bool) {
	// Choose the next higher issued sequence, wrapping to the lowest live
	// sequence if necessary. Peer sequence numbers need not be contiguous.
	var higher, lowest *connIDEntry
	for i := range r.remote.count {
		entry := &r.remote.ids[i]
		if !entry.active || entry.seqNum == r.activeSeq {
			continue
		}
		if lowest == nil || entry.seqNum < lowest.seqNum {
			lowest = entry
		}
		if entry.seqNum > r.activeSeq && (higher == nil || entry.seqNum < higher.seqNum) {
			higher = entry
		}
	}
	r.retired = false
	if higher == nil {
		higher = lowest
	}
	if higher == nil {
		return ConnID{}, false
	}
	r.remote.Retire(r.activeSeq)
	r.activeSeq = higher.seqNum
	return higher.cid, true
}

// MarkRetired flags the current CID for rotation at next opportunity.
func (r *CIDRotator) MarkRetired() {
	r.retired = true
}

// NeedsRotation returns true if a CID rotation is pending.
func (r *CIDRotator) NeedsRotation() bool {
	return r.retired
}

// SetActiveSeq sets the currently active remote CID sequence number.
// Used during initial setup.
func (r *CIDRotator) SetActiveSeq(seq uint64) {
	r.activeSeq = seq
}
