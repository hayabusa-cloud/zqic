// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// H3Conn manages HTTP/3 connection-level state: control streams,
// QPACK state, and SETTINGS negotiation. It sits above the QUIC
// transport (Conn) and dispatches HTTP/3 frames to request handlers.

// H3ConnState tracks per-connection HTTP/3 state.
type H3ConnState struct {
	LocalSettings   H3Settings
	RemoteSettings  H3Settings
	settingsRecv    bool
	settingsSent    bool
	role            H3EndpointRole
	maxPushID       uint64
	maxPushIDSet    bool
	peerGoawayID    uint64
	localGoawayID   uint64
	requestGateID   uint64
	goawaySent      bool
	drainState      H3DrainState
	activeStreams   int // count of open request streams
	requestStreams  [32]h3RequestStreamEntry
	nRequestStream  int
	pushes          [32]h3Push
	nPush           int // live promises, including those awaiting a push stream
	completedPushes sequenceSet
	canceledPushes  sequenceSet
	usedPushStreams sequenceSet
	pushScratch     pushFieldSection

	// Per-stream priorities (RFC 9218). Entries are created on
	// PRIORITY_UPDATE frames and removed on stream close.
	streamPriority [32]streamPrioEntry
	nStreamPrio    int
	closedRequests sequenceSet // Request stream sequences, including out-of-order completions.
}

// H3EndpointRole identifies the HTTP/3 endpoint role for peer GOAWAY
// validation.
type H3EndpointRole uint8

const (
	// H3EndpointClient receives server GOAWAY IDs as client-initiated
	// bidirectional stream IDs.
	H3EndpointClient H3EndpointRole = iota
	// H3EndpointServer receives client GOAWAY IDs as push IDs.
	H3EndpointServer
)

type streamPrioEntry struct {
	streamID uint64
	priority H3Priority
}

// H3DrainState represents the HTTP/3 graceful shutdown state.
type H3DrainState uint8

const (
	H3DrainNone   H3DrainState = iota // normal operation
	H3DrainSent                       // we sent GOAWAY, draining
	H3DrainRecv                       // we received GOAWAY, draining
	H3DrainBoth                       // both sides sent GOAWAY
	H3DrainClosed                     // all streams finished, ready to close
)

// NewH3ConnState creates client-side HTTP/3 connection state with the
// given local settings.
func NewH3ConnState(local H3Settings) H3ConnState {
	return NewH3ConnStateWithRole(local, H3EndpointClient)
}

// NewH3ConnStateWithRole creates HTTP/3 connection state with the given
// local settings and endpoint role.
func NewH3ConnStateWithRole(local H3Settings, role H3EndpointRole) H3ConnState {
	if role != H3EndpointServer {
		role = H3EndpointClient
	}
	return H3ConnState{
		LocalSettings: local,
		role:          role,
		peerGoawayID:  ^uint64(0), // max until GOAWAY received
		requestGateID: ^uint64(0), // max until server-to-client GOAWAY gates requests
	}
}

// SettingsReceived returns true if the peer's SETTINGS have been received.
func (h *H3ConnState) SettingsReceived() bool {
	return h.settingsRecv
}

// GoawayID returns the last received GOAWAY identifier. For client endpoints
// it is a client-initiated bidirectional stream ID; for server endpoints it is
// a push ID.
func (h *H3ConnState) GoawayID() uint64 {
	return h.peerGoawayID
}

// EncodeLocalSettings marshals the local SETTINGS into dst.
// Returns the number of bytes written (frame header + payload).
func (h *H3ConnState) EncodeLocalSettings(dst []byte) int {
	// Encode the settings payload first into a temp area
	var tmp [64]byte
	payloadLen, ok := marshalH3Settings(tmp[:], h.LocalSettings)
	if !ok {
		return 0
	}
	n := EncodeH3Frame(dst, H3FrameSettings, tmp[:payloadLen])
	if n > 0 {
		h.settingsSent = true
	}
	return n
}

// OnSettingsFrame processes a SETTINGS frame from the peer.
// Returns an H3Error if the frame is invalid, or 0 on success.
func (h *H3ConnState) OnSettingsFrame(payload []byte) H3Error {
	if h.settingsRecv {
		return H3FrameUnexpected // duplicate SETTINGS
	}
	s, err := ParseH3Settings(payload)
	if err == ErrFrameTruncated {
		return H3FrameError
	}
	if err != nil {
		return H3SettingsError
	}
	h.RemoteSettings = s
	h.settingsRecv = true
	return 0
}

// OnGoawayFrame processes a GOAWAY frame from the peer.
func (h *H3ConnState) OnGoawayFrame(payload []byte) H3Error {
	id, n := ConsumeVarint(payload)
	if n == 0 {
		return H3FrameError
	}
	if n != len(payload) {
		return H3FrameError
	}
	if !h.validPeerGoawayID(id) {
		return H3IDError
	}
	// RFC 9114 §5.2: GOAWAY ID must not increase
	if id > h.peerGoawayID {
		return H3IDError
	}
	h.peerGoawayID = id
	if h.role == H3EndpointClient {
		h.requestGateID = id
	} else {
		h.rejectPushesFrom(id)
	}
	switch h.drainState {
	case H3DrainNone:
		h.drainState = H3DrainRecv
	case H3DrainSent:
		h.drainState = H3DrainBoth
	}
	h.finishDrain()
	return 0
}

func consumeH3SingleVarint(payload []byte) (uint64, H3Error) {
	id, n := ConsumeVarint(payload)
	if n == 0 {
		return 0, H3FrameError
	}
	if n != len(payload) {
		return 0, H3FrameError
	}
	return id, 0
}

func (h *H3ConnState) validPeerGoawayID(id uint64) bool {
	if h.role == H3EndpointServer {
		return true
	}
	return isH3RequestStreamID(id)
}

func (h *H3ConnState) validLocalGoawayID(id uint64) bool {
	if id > MaxVarint {
		return false
	}
	if h.role != H3EndpointServer {
		return true
	}
	return isH3RequestStreamID(id)
}

// EncodeGoaway writes a GOAWAY frame to dst with the given GOAWAY
// identifier. It returns 0 for an increase, an invalid identifier for the
// endpoint role, or a short destination. Only a successful write sets the cutoff.
func (h *H3ConnState) EncodeGoaway(dst []byte, id uint64) int {
	if !h.validLocalGoawayID(id) || h.goawaySent && id > h.localGoawayID {
		return 0
	}
	var payloadBuf [8]byte
	payload := AppendVarint(payloadBuf[:0], id)
	n := EncodeH3Frame(dst, H3FrameGoaway, payload)
	if n > 0 {
		h.goawaySent = true
		h.localGoawayID = id
		if h.role == H3EndpointServer {
			h.requestGateID = min(id, h.requestGateID)
		} else {
			h.rejectPushesFrom(id)
		}
		switch h.drainState {
		case H3DrainNone:
			h.drainState = H3DrainSent
		case H3DrainRecv:
			h.drainState = H3DrainBoth
		}
		h.finishDrain()
	}
	return n
}

// DrainState returns the current graceful shutdown state.
func (h *H3ConnState) DrainState() H3DrainState {
	return h.drainState
}

// IsDraining reports whether the connection is in graceful shutdown.
func (h *H3ConnState) IsDraining() bool {
	return h.drainState != H3DrainNone
}

// StreamOpened increments the active request stream count.
func (h *H3ConnState) StreamOpened() {
	h.activeStreams++
}

// StreamClosed decrements the active request stream count and transitions
// to H3DrainClosed once the last request and push have finished during drain.
func (h *H3ConnState) StreamClosed() {
	h.StreamClosedID(0)
}

// StreamClosedID records completion of a request stream or a bound push
// stream. A completed request releases its priority and ignores late updates.
// Other unidirectional streams do not contribute to drain.
func (h *H3ConnState) StreamClosedID(streamID uint64) {
	h.retireStreamPriority(streamID)
	if !isH3RequestStreamID(streamID) {
		if p := h.pushOnStream(streamID); p != nil {
			h.FinishPush(p.id)
		}
		return
	}
	if h.activeStreams > 0 {
		h.activeStreams--
	}
	h.removeRequestStreamState(streamID)
	if h.activeStreams == 0 {
		h.resetRequestStreamStates()
	}
	h.finishDrain()
}

func (h *H3ConnState) finishDrain() {
	if h.goawaySent && h.activeStreams == 0 && h.nPush == 0 {
		h.drainState = H3DrainClosed
	}
}

// ActiveStreams returns the number of open request streams.
func (h *H3ConnState) ActiveStreams() int {
	return h.activeStreams
}

// CanOpenStream reports whether stream data for the given ID is
// permitted. Per RFC 9114 §5.2, a server-to-client GOAWAY identifier
// gates client-initiated bidirectional request streams. Other stream
// classes are not rejected by this request-stream gate. Returns false
// when fully closed.
func (h *H3ConnState) CanOpenStream(streamID uint64) bool {
	if h.drainState == H3DrainClosed {
		return false
	}
	if !isH3RequestStreamID(streamID) {
		return true
	}
	return streamID < h.requestGateID
}

// SetStreamPriority stores or updates a stream's scheduling hints.
// It accepts early hints for future requests and ignores closed requests.
func (h *H3ConnState) SetStreamPriority(streamID uint64, p H3Priority) {
	if isH3RequestStreamID(streamID) && h.closedRequests.contains(streamID>>2) {
		return
	}
	// Clamp urgency to valid range
	if p.Urgency > 7 {
		p.Urgency = 7
	}
	for i := 0; i < h.nStreamPrio; i++ {
		if h.streamPriority[i].streamID == streamID {
			h.streamPriority[i].priority = p
			return
		}
	}
	if h.nStreamPrio < len(h.streamPriority) {
		h.streamPriority[h.nStreamPrio] = streamPrioEntry{streamID: streamID, priority: p}
		h.nStreamPrio++
	}
}

// StreamPriority returns the priority for a stream. If no explicit
// priority was set, returns DefaultH3Priority().
func (h *H3ConnState) StreamPriority(streamID uint64) H3Priority {
	if StreamID(streamID).Type() == StreamUni && StreamID(streamID).Initiator() == StreamInitServer {
		if p := h.pushOnStream(streamID); p != nil {
			return p.priority
		}
	}
	for i := 0; i < h.nStreamPrio; i++ {
		if h.streamPriority[i].streamID == streamID {
			return h.streamPriority[i].priority
		}
	}
	return DefaultH3Priority()
}

func (h *H3ConnState) retireStreamPriority(streamID uint64) {
	h.RemoveStreamPriority(streamID)
	if isH3RequestStreamID(streamID) {
		seq := streamID >> 2
		h.closedRequests.add(seq, seq+1)
	}
}

// RemoveStreamPriority clears a hint without closing the stream.
func (h *H3ConnState) RemoveStreamPriority(streamID uint64) {
	for i := 0; i < h.nStreamPrio; i++ {
		if h.streamPriority[i].streamID == streamID {
			h.nStreamPrio--
			h.streamPriority[i] = h.streamPriority[h.nStreamPrio]
			return
		}
	}
}

// ProcessControlFrame dispatches a frame received on the control stream.
// Returns 0 on success or an H3Error code on failure.
func (h *H3ConnState) ProcessControlFrame(f H3Frame) H3Error {
	if !h.settingsRecv && f.Type != H3FrameSettings {
		return H3MissingSettings
	}
	switch f.Type {
	case H3FrameSettings:
		return h.OnSettingsFrame(f.Payload)
	case H3FrameGoaway:
		return h.OnGoawayFrame(f.Payload)
	case H3FrameMaxPushID:
		if h.role != H3EndpointServer {
			return H3FrameUnexpected
		}
		id, code := consumeH3SingleVarint(f.Payload)
		if code != 0 {
			return code
		}
		if h.maxPushIDSet && id < h.maxPushID {
			return H3IDError // must not decrease
		}
		h.maxPushID = id
		h.maxPushIDSet = true
		return 0
	case H3FrameCancelPush:
		return h.onCancelPushFrame(f.Payload)
	case H3FramePriorityUpdateRequest, H3FramePriorityUpdatePush:
		if h.role != H3EndpointServer {
			return H3FrameUnexpected
		}
		pf, err := ParseH3PriorityUpdate(f.Payload)
		if err != nil {
			return H3FrameError
		}
		priority, valid := parseH3Priority(pf.Priority)
		if f.Type == H3FramePriorityUpdatePush {
			p := h.push(pf.ElementID)
			if p == nil {
				if h.completedPushes.contains(pf.ElementID) || h.canceledPushes.contains(pf.ElementID) {
					return 0
				}
				return H3IDError
			}
			if valid {
				p.priority = priority
			}
		} else {
			if !isH3RequestStreamID(pf.ElementID) {
				return H3IDError
			}
			if valid {
				h.SetStreamPriority(pf.ElementID, priority)
			}
		}
		return 0
	case H3FrameData, H3FrameHeaders, H3FramePushPromise:
		return H3FrameUnexpected // not allowed on control stream
	default:
		return f.Type.unknownFrameResult()
	}
}
