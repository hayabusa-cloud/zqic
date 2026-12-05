// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// SetLocalActiveCIDLimit installs the active_connection_id_limit advertised
// to the peer. It defaults to two. The helper can retain up to eight active IDs.
func (c *Conn) SetLocalActiveCIDLimit(limit uint64) bool {
	if limit < 2 || limit > uint64(len(c.RemoteCIDs.ids)) || limit < uint64(c.RemoteCIDs.Active()) {
		return false
	}
	c.localActiveCIDLimit = limit
	return true
}

func (c *Conn) rotateCIDAndRetireOld() bool {
	oldSeq := c.CIDRot.CurrentSeq()
	if _, ok := c.CIDRot.Rotate(); !ok {
		return true
	}
	if c.queueRemoteRetireConnectionID(oldSeq) {
		return true
	}
	c.closeWithTransportError(ConnectionIDLimitError)
	return false
}

// Issue at most one replacement for a newly retired local ID (RFC 9000 §5.1.1).
// The active entry owns the token until the peer retires that sequence.
func (c *Conn) issueReplacementCID() {
	issuer, ok := c.CIDGen.(CIDIssuer)
	s := &c.Scheduler
	if !ok || s.nNewCID == len(s.newCID) || c.LocalCIDs.nextSeqNum > MaxVarint {
		return
	}
	cid, err := issuer.GenerateCID(0)
	if err != nil || cid.Len() == 0 {
		return
	}
	for _, entry := range c.LocalCIDs.ids[:c.LocalCIDs.count] {
		if cid.Equal(entry.cid) {
			return
		}
	}
	token, err := issuer.GenerateResetToken(cid)
	if err != nil {
		return
	}
	c.advertiseCID(cid, token)
}

func (c *Conn) advertiseCID(cid ConnID, token [16]byte) (uint64, error) {
	s := &c.Scheduler
	if s.nNewCID == len(s.newCID) || c.LocalCIDs.nextSeqNum > MaxVarint {
		return 0, ErrCIDSetFull
	}
	seq, err := c.LocalCIDs.Add(cid)
	if err != nil {
		return 0, err
	}
	entry := c.LocalCIDs.entry(seq)
	entry.resetToken, entry.resetTokenActive = token, true
	s.newCID[s.nNewCID] = seq
	s.nNewCID++
	return seq, nil
}

func (c *Conn) queueRemoteRetireConnectionIDs(seqs *[8]uint64, n int) bool {
	for i := 0; i < n; i++ {
		if !c.queueRemoteRetireConnectionID(seqs[i]) {
			return false
		}
	}
	return true
}

func (c *Conn) queueRemoteRetireConnectionID(seq uint64) bool {
	if c.RemoteCIDs.retireSent.contains(seq) {
		return true
	}
	if !c.Scheduler.enqueueRetire(seq, true) {
		return false
	}
	c.RemoteCIDs.retireSent.add(seq, seq+1)
	return true
}
