// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

type h3RequestStreamEntry struct {
	streamID uint64
	state    H3RequestStreamState
}

type h3RequestFramePhase uint8

const (
	h3RequestFrameInitial h3RequestFramePhase = iota
	h3RequestFrameHeaders
	h3RequestFrameHeadersOnly
	h3RequestFrameTrailers
)

// H3RequestStreamState tracks HTTP/3 frame sequencing for one request stream.
type H3RequestStreamState struct {
	phase h3RequestFramePhase
}

// ProcessFrame checks request framing and whether a response permits DATA
// or trailers. Use ProcessResponseHeaders for a decoded response field section.
func (s *H3RequestStreamState) ProcessFrame(f H3Frame) H3Error {
	if s.phase == h3RequestFrameHeadersOnly && (f.Type == H3FrameData || f.Type == H3FrameHeaders) {
		return H3MessageError
	}
	switch f.Type {
	case H3FrameHeaders:
		switch s.phase {
		case h3RequestFrameInitial:
			s.phase = h3RequestFrameHeaders
			return 0
		case h3RequestFrameHeaders:
			s.phase = h3RequestFrameTrailers
			return 0
		default:
			return H3FrameUnexpected
		}
	case H3FrameData:
		if s.phase != h3RequestFrameHeaders {
			return H3FrameUnexpected
		}
		return 0
	case H3FramePushPromise:
		return 0
	case H3FrameSettings, H3FrameGoaway, H3FrameMaxPushID, H3FrameCancelPush, H3FramePriorityUpdateRequest, H3FramePriorityUpdatePush:
		return H3FrameUnexpected // not allowed on request streams
	default:
		return f.Type.unknownFrameResult()
	}
}

// Reset clears the request stream frame sequence state.
func (s *H3RequestStreamState) Reset() {
	*s = H3RequestStreamState{}
}

func isH3RequestStreamID(streamID uint64) bool {
	sid := StreamID(streamID)
	return sid.Initiator() == StreamInitClient && sid.Type() == StreamBidi
}

func (h *H3ConnState) requestStreamState(streamID uint64) (*H3RequestStreamState, bool) {
	for i := 0; i < h.nRequestStream; i++ {
		if h.requestStreams[i].streamID == streamID {
			return &h.requestStreams[i].state, true
		}
	}
	if h.nRequestStream >= len(h.requestStreams) {
		return nil, false
	}
	i := h.nRequestStream
	h.requestStreams[i] = h3RequestStreamEntry{streamID: streamID}
	h.nRequestStream++
	return &h.requestStreams[i].state, true
}

func (h *H3ConnState) removeRequestStreamState(streamID uint64) {
	for i := 0; i < h.nRequestStream; i++ {
		if h.requestStreams[i].streamID == streamID {
			h.nRequestStream--
			h.requestStreams[i] = h.requestStreams[h.nRequestStream]
			h.requestStreams[h.nRequestStream] = h3RequestStreamEntry{}
			return
		}
	}
}

func (h *H3ConnState) resetRequestStreamStates() {
	for i := 0; i < h.nRequestStream; i++ {
		h.requestStreams[i] = h3RequestStreamEntry{}
	}
	h.nRequestStream = 0
}

// ProcessRequestFrame dispatches a frame received on the default request stream.
// Returns 0 on success or an H3Error code on failure.
func (h *H3ConnState) ProcessRequestFrame(f H3Frame) H3Error {
	return h.ProcessRequestStreamFrame(0, f)
}

// ProcessRequestStreamFrame dispatches a frame received on a request stream.
// Request frame sequencing is tracked independently for each stream ID.
// On a client, response HEADERS must start with :status as the only
// pseudo-header. Trailers must contain no pseudo-headers.
func (h *H3ConnState) ProcessRequestStreamFrame(streamID uint64, f H3Frame) H3Error {
	if f.Type == H3FramePushPromise {
		if code := h.onPushPromiseFrame(f.Payload); code != 0 {
			return code
		}
	}
	if f.Type != H3FrameHeaders && f.Type != H3FrameData {
		var state H3RequestStreamState
		return state.ProcessFrame(f)
	}
	if h.role == H3EndpointClient && f.Type == H3FrameHeaders {
		status, code := responseStatus(f.Payload)
		if code != 0 {
			return code
		}
		return h.ProcessResponseHeaders(streamID, status)
	}
	state, ok := h.requestStreamState(streamID)
	if !ok {
		return H3ExcessiveLoad
	}
	return state.ProcessFrame(f)
}

// ProcessResponseHeaders advances the client receive direction after the caller
// validates the pseudo-headers and their order. Pass the decoded :status or
// zero for trailers. A 1xx response leaves the stream waiting for its final
// response. A 204 or 304 permits neither DATA nor trailers. Other frames use
// ProcessRequestStreamFrame.
func (h *H3ConnState) ProcessResponseHeaders(streamID uint64, status int) H3Error {
	if h.role != H3EndpointClient {
		return H3FrameUnexpected
	}
	s, ok := h.requestStreamState(streamID)
	if !ok {
		return H3ExcessiveLoad
	}
	return s.ProcessResponseHeaders(status)
}

// ProcessResponseHeaders checks the status and phase after the caller validates
// the response pseudo-headers and their order.
// A zero status identifies trailers. An informational status leaves DATA disabled.
// A 204 or 304 ends the response at the header section.
func (s *H3RequestStreamState) ProcessResponseHeaders(status int) H3Error {
	if status != 0 && (status < 100 || status == 101 || status > 599) {
		return H3MessageError
	}
	switch s.phase {
	case h3RequestFrameInitial:
		switch {
		case status == 0:
			return H3MessageError
		case status == 204 || status == 304:
			s.phase = h3RequestFrameHeadersOnly
		case status >= 200:
			s.phase = h3RequestFrameHeaders
		}
	case h3RequestFrameHeadersOnly:
		return H3MessageError
	case h3RequestFrameHeaders:
		if status != 0 {
			return H3MessageError
		}
		s.phase = h3RequestFrameTrailers
	default:
		return H3FrameUnexpected
	}
	return 0
}
