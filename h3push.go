// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "bytes"

type h3Push struct {
	id       uint64
	streamID uint64 // zero until bound to a server-initiated unidirectional stream
	fields   pushFieldSection
	priority H3Priority
}

// EncodeMaxPushID writes a MAX_PUSH_ID frame to dst. Only client endpoints
// can send MAX_PUSH_ID; the ID is monotone and becomes the local push-ID
// authority used to validate peer PUSH_PROMISE and CANCEL_PUSH frames.
func (h *H3ConnState) EncodeMaxPushID(dst []byte, id uint64) int {
	if h.role != H3EndpointClient {
		return 0
	}
	if id > MaxVarint {
		return 0
	}
	if h.maxPushIDSet && id < h.maxPushID {
		return 0
	}
	var payloadBuf [8]byte
	payload := AppendVarint(payloadBuf[:0], id)
	n := EncodeH3Frame(dst, H3FrameMaxPushID, payload)
	if n > 0 {
		h.maxPushID = id
		h.maxPushIDSet = true
	}
	return n
}

func (h *H3ConnState) pushIDAllowed(id uint64) bool {
	return h.maxPushIDSet && id <= h.maxPushID
}

func (h *H3ConnState) push(id uint64) *h3Push {
	for i := range h.nPush {
		if h.pushes[i].id == id {
			return &h.pushes[i]
		}
	}
	return nil
}

func (h *H3ConnState) pushOnStream(streamID uint64) *h3Push {
	for i := range h.nPush {
		if h.pushes[i].streamID == streamID {
			return &h.pushes[i]
		}
	}
	return nil
}

// recordPromise owns the ordered, decoded fields for each live push. A repeat
// may use a different QPACK representation of the same fields.
func (h *H3ConnState) recordPromise(id uint64, section []byte) H3Error {
	if p := h.push(id); p != nil {
		if !h.pushScratch.decode(section) {
			return QpackDecompressionFailed
		}
		if !bytes.Equal(p.fields.bytes(), h.pushScratch.bytes()) {
			return H3GeneralProtocolError
		}
		return 0
	}
	if h.nPush == len(h.pushes) {
		return H3ExcessiveLoad
	}
	p := &h.pushes[h.nPush]
	if !p.fields.decode(section) {
		return QpackDecompressionFailed
	}
	p.id, p.priority = id, DefaultH3Priority()
	h.nPush++
	return 0
}

// FinishPush records completion of a live pushed response and releases its
// slot. It returns true on the first completion. Conn completes a bound
// server push when its data and FIN are acknowledged.
func (h *H3ConnState) FinishPush(id uint64) bool {
	return h.settlePush(id, &h.completedPushes)
}

func (h *H3ConnState) settlePush(id uint64, history *sequenceSet) bool {
	for i := range h.nPush {
		if h.pushes[i].id == id {
			h.retirePush(i, history)
			h.finishDrain()
			return true
		}
	}
	return false
}

func (h *H3ConnState) retirePush(i int, history *sequenceSet) {
	p := &h.pushes[i]
	history.add(p.id, p.id+1)
	spare := p.fields.spill[:0]
	h.nPush--
	*p = h.pushes[h.nPush]
	h.pushes[h.nPush] = h3Push{fields: pushFieldSection{spill: spare}}
}

func (h *H3ConnState) rejectPushesFrom(cutoff uint64) {
	for i := h.nPush - 1; i >= 0; i-- {
		if h.pushes[i].id >= cutoff {
			h.retirePush(i, &h.canceledPushes)
		}
	}
}

// PushCanceled reports cancellation, including one received by a client
// before the promise on another stream.
func (h *H3ConnState) PushCanceled(id uint64) bool {
	return h.canceledPushes.contains(id)
}

// PushPriority returns the priority associated with a push ID.
func (h *H3ConnState) PushPriority(id uint64) H3Priority {
	if p := h.push(id); p != nil {
		return p.priority
	}
	return DefaultH3Priority()
}

// EncodePushStreamHeader writes the stream type and promised push ID to dst.
// Success binds this server unidirectional stream to the push for scheduling.
func (h *H3ConnState) EncodePushStreamHeader(dst []byte, streamID, pushID uint64) int {
	sid := StreamID(streamID)
	if h.role != H3EndpointServer || streamID > MaxVarint || sid.Type() != StreamUni || sid.Initiator() != StreamInitServer {
		return 0
	}
	p := h.push(pushID)
	if p == nil || p.streamID != 0 && p.streamID != streamID {
		return 0
	}
	if p.streamID == 0 && h.usedPushStreams.contains(streamID>>2) {
		return 0
	}
	if len(dst) < 1+VarintLen(pushID) {
		return 0
	}
	b := AppendVarint(dst[:0], uint64(H3StreamPush))
	b = AppendVarint(b, pushID)
	if p.streamID == 0 {
		seq := streamID >> 2
		h.usedPushStreams.add(seq, seq+1)
		p.streamID = streamID
	}
	return len(b)
}

// EncodePushPromise writes the server's PUSH_PROMISE and records its push ID.
// fieldSection uses static or literal QPACK fields. Repeated associations
// must describe the same request. A refusal commits no promise.
func (h *H3ConnState) EncodePushPromise(dst []byte, id uint64, fieldSection []byte) int {
	if h.role != H3EndpointServer || !h.pushIDAllowed(id) || h.drainState == H3DrainClosed ||
		h.completedPushes.contains(id) || h.canceledPushes.contains(id) {
		return 0
	}
	if h.peerGoawayID != ^uint64(0) && (id >= h.peerGoawayID || h.push(id) == nil) {
		return 0
	}
	idLen := VarintLen(id)
	if uint64(len(fieldSection)) > MaxVarint-uint64(idLen) {
		return 0
	}
	payloadLen := uint64(len(fieldSection)) + uint64(idLen)
	prefixLen := 1 + VarintLen(payloadLen) + idLen
	if prefixLen > len(dst) || len(fieldSection) > len(dst)-prefixLen {
		return 0
	}
	if h.recordPromise(id, fieldSection) != 0 {
		return 0
	}
	copy(dst[prefixLen:], fieldSection)
	header := AppendVarint(dst[:0], uint64(H3FramePushPromise))
	header = AppendVarint(header, payloadLen)
	AppendVarint(header, id)
	return prefixLen + len(fieldSection)
}

// EncodeCancelPush writes CANCEL_PUSH for a known promise. A successful
// write settles the push and permits the owner to repeat its cancellation.
func (h *H3ConnState) EncodeCancelPush(dst []byte, id uint64) int {
	if h.push(id) == nil && !h.canceledPushes.contains(id) {
		return 0
	}
	var buf [8]byte
	n := EncodeH3Frame(dst, H3FrameCancelPush, AppendVarint(buf[:0], id))
	if n != 0 {
		h.settlePush(id, &h.canceledPushes)
	}
	return n
}

func (h *H3ConnState) onCancelPushFrame(payload []byte) H3Error {
	id, code := consumeH3SingleVarint(payload)
	if code != 0 {
		return code
	}
	if !h.pushIDAllowed(id) {
		return H3IDError
	}
	if h.completedPushes.contains(id) || h.canceledPushes.contains(id) || h.settlePush(id, &h.canceledPushes) {
		return 0
	}
	if h.role == H3EndpointServer {
		return H3IDError
	}
	h.canceledPushes.add(id, id+1) // peer cancellation arrived before its promise
	return 0
}

func (h *H3ConnState) onPushPromiseFrame(payload []byte) H3Error {
	if h.role != H3EndpointClient {
		return H3FrameUnexpected
	}
	id, n := ConsumeVarint(payload)
	if n == 0 {
		return H3FrameError
	}
	if !h.pushIDAllowed(id) {
		return H3IDError
	}
	if h.canceledPushes.contains(id) || h.completedPushes.contains(id) {
		return 0
	}
	if h.drainState == H3DrainClosed || h.goawaySent && id >= h.localGoawayID {
		h.canceledPushes.add(id, id+1)
		return 0
	}
	return h.recordPromise(id, payload[n:])
}
