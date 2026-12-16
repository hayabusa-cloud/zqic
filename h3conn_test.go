// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"

	"code.hybscloud.com/zqic"
)

func TestH3ConnStateNew(t *testing.T) {
	s := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	if s.SettingsReceived() {
		t.Fatal("should not have received settings")
	}
	if s.GoawayID() != ^uint64(0) {
		t.Fatalf("goaway=%d", s.GoawayID())
	}
}

func TestH3ConnStateSettingsRoundTrip(t *testing.T) {
	local := zqic.H3Settings{
		QpackMaxTableCapacity: 4096,
		MaxFieldSectionSize:   65536,
		EnableWebTransport:    true,
	}
	h := zqic.NewH3ConnState(local)

	// Encode local settings
	buf := make([]byte, 256)
	n := h.EncodeLocalSettings(buf)
	if n == 0 {
		t.Fatal("encode settings failed")
	}

	// Parse the encoded frame
	f, consumed, err := zqic.ParseH3Frame(buf[:n])
	if err != nil {
		t.Fatal(err)
	}
	if consumed != n {
		t.Fatalf("consumed=%d want %d", consumed, n)
	}
	if f.Type != zqic.H3FrameSettings {
		t.Fatalf("type=%d", f.Type)
	}

	// Feed to a remote H3ConnState
	remote := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	code := remote.OnSettingsFrame(f.Payload)
	if code != 0 {
		t.Fatalf("settings error=%#x", code)
	}
	if !remote.SettingsReceived() {
		t.Fatal("should have received settings")
	}
	if remote.RemoteSettings.QpackMaxTableCapacity != 4096 {
		t.Fatalf("qpack cap=%d", remote.RemoteSettings.QpackMaxTableCapacity)
	}
	if remote.RemoteSettings.MaxFieldSectionSize != 65536 {
		t.Fatalf("max field=%d", remote.RemoteSettings.MaxFieldSectionSize)
	}
	if !remote.RemoteSettings.EnableWebTransport {
		t.Fatal("webtransport not enabled")
	}
}

func TestH3ConnStateDuplicateSettings(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	code := h.OnSettingsFrame(nil)
	if code != 0 {
		t.Fatal("first settings should succeed")
	}
	code = h.OnSettingsFrame(nil)
	if code == 0 {
		t.Fatal("duplicate settings should fail")
	}
}

func TestH3ConnStateGoaway(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())

	// Encode GOAWAY
	buf := make([]byte, 64)
	n := h.EncodeGoaway(buf, 100)
	if n == 0 {
		t.Fatal("encode goaway failed")
	}

	f, _, err := zqic.ParseH3Frame(buf[:n])
	if err != nil {
		t.Fatal(err)
	}
	if f.Type != zqic.H3FrameGoaway {
		t.Fatalf("type=%d", f.Type)
	}

	// Process GOAWAY on remote side
	remote := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	code := remote.OnGoawayFrame(f.Payload)
	if code != 0 {
		t.Fatalf("goaway error=%#x", code)
	}
	if remote.GoawayID() != 100 {
		t.Fatalf("goaway id=%d", remote.GoawayID())
	}
}

func TestH3ConnStateGoawayMustNotIncrease(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())

	// First GOAWAY at 100
	payload := zqic.AppendVarint(nil, 100)
	code := h.OnGoawayFrame(payload)
	if code != 0 {
		t.Fatal("first goaway should succeed")
	}

	// Second GOAWAY at 48 — OK (decreasing)
	payload = zqic.AppendVarint(nil, 48)
	code = h.OnGoawayFrame(payload)
	if code != 0 {
		t.Fatal("decreasing goaway should succeed")
	}
	if h.GoawayID() != 48 {
		t.Fatalf("goaway=%d", h.GoawayID())
	}

	// Third GOAWAY at 80 — FAIL (increasing)
	payload = zqic.AppendVarint(nil, 80)
	code = h.OnGoawayFrame(payload)
	if code == 0 {
		t.Fatal("increasing goaway should fail")
	}
}

func TestH3ConnStateGoawayTruncated(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	code := h.OnGoawayFrame(nil) // empty payload
	if code == 0 {
		t.Fatal("truncated goaway should fail")
	}
}

func TestH3ConnStateGoawayTrailingPayload(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	payload := zqic.AppendVarint(nil, 4)
	payload = append(payload, 0)
	code := h.OnGoawayFrame(payload)
	if code != zqic.H3FrameError {
		t.Fatalf("trailing goaway payload error=%#x want FRAME_ERROR", code)
	}
	if h.GoawayID() != ^uint64(0) {
		t.Fatalf("goaway id changed to %d", h.GoawayID())
	}
}

func TestH3ConnStateGoawayClientRejectsNonClientBidiID(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	id := uint64(zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamUni, 0))
	payload := zqic.AppendVarint(nil, id)
	code := h.OnGoawayFrame(payload)
	if code != zqic.H3IDError {
		t.Fatalf("wrong GOAWAY id kind error=%#x want H3_ID_ERROR", code)
	}
}

func TestH3ConnStateServerGoawayUsesPushID(t *testing.T) {
	h := zqic.NewH3ConnStateWithRole(zqic.DefaultH3Settings(), zqic.H3EndpointServer)
	payload := zqic.AppendVarint(nil, 3)
	code := h.OnGoawayFrame(payload)
	if code != 0 {
		t.Fatalf("server GOAWAY push id error=%#x", code)
	}
	if h.GoawayID() != 3 {
		t.Fatalf("goaway id=%d want 3", h.GoawayID())
	}
	if !h.CanOpenStream(8) {
		t.Fatal("server role must not use peer GOAWAY push id as request-stream gate")
	}
}

func TestH3ConnStateServerSentGoawayGatesRequestStreams(t *testing.T) {
	h := zqic.NewH3ConnStateWithRole(zqic.DefaultH3Settings(), zqic.H3EndpointServer)
	h.StreamOpened()

	buf := make([]byte, 64)
	if n := h.EncodeGoaway(buf, 4); n == 0 {
		t.Fatal("EncodeGoaway failed")
	}
	if !h.CanOpenStream(0) {
		t.Fatal("stream 0 should be allowed below sent GOAWAY ID")
	}
	if h.CanOpenStream(4) {
		t.Fatal("stream 4 should be rejected at sent GOAWAY ID")
	}
	if h.CanOpenStream(8) {
		t.Fatal("stream 8 should be rejected above sent GOAWAY ID")
	}
	clientUni := uint64(zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamUni, 1))
	if !h.CanOpenStream(clientUni) {
		t.Fatal("client unidirectional stream should not be rejected by request-stream GOAWAY gate")
	}
}

func TestH3ConnStateServerEncodeGoawayRejectsNonClientBidiID(t *testing.T) {
	h := zqic.NewH3ConnStateWithRole(zqic.DefaultH3Settings(), zqic.H3EndpointServer)
	id := uint64(zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamUni, 0))

	buf := make([]byte, 64)
	if n := h.EncodeGoaway(buf, id); n != 0 {
		t.Fatalf("EncodeGoaway wrote %d bytes for non-request stream ID", n)
	}
	if h.DrainState() != zqic.H3DrainNone {
		t.Fatalf("drain state=%d, want H3DrainNone", h.DrainState())
	}
	if !h.CanOpenStream(4) {
		t.Fatal("invalid local GOAWAY ID must not gate request streams")
	}
}

func TestH3ConnStateClientSentGoawayDoesNotGateRequestStreams(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	h.StreamOpened()

	buf := make([]byte, 64)
	if n := h.EncodeGoaway(buf, 4); n == 0 {
		t.Fatal("EncodeGoaway failed")
	}
	if !h.CanOpenStream(8) {
		t.Fatal("client-sent GOAWAY push ID must not gate request streams")
	}
}

func TestH3ConnStateProcessControlFrame(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())

	// SETTINGS on control stream — OK
	code := h.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FrameSettings})
	if code != 0 {
		t.Fatalf("settings error=%#x", code)
	}

	// GOAWAY on control stream — OK
	payload := zqic.AppendVarint(nil, 0)
	code = h.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FrameGoaway, Payload: payload})
	if code != 0 {
		t.Fatalf("goaway error=%#x", code)
	}

	// DATA on control stream — FRAME_UNEXPECTED
	code = h.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FrameData})
	if code != zqic.H3FrameUnexpected {
		t.Fatalf("data on control=%#x want FRAME_UNEXPECTED", code)
	}

	// HEADERS on control stream — FRAME_UNEXPECTED
	code = h.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FrameHeaders})
	if code != zqic.H3FrameUnexpected {
		t.Fatalf("headers on control=%#x", code)
	}
}

func TestH3ConnStateProcessControlFrameRequiresSettingsFirst(t *testing.T) {
	tests := []struct {
		name    string
		frame   zqic.H3Frame
		checkNo func(*testing.T, zqic.H3ConnState)
	}{
		{
			name: "goaway",
			frame: zqic.H3Frame{
				Type:    zqic.H3FrameGoaway,
				Payload: zqic.AppendVarint(nil, 0),
			},
			checkNo: func(t *testing.T, h zqic.H3ConnState) {
				t.Helper()
				if h.GoawayID() != ^uint64(0) {
					t.Fatalf("GOAWAY before SETTINGS mutated id=%d", h.GoawayID())
				}
				if h.DrainState() != zqic.H3DrainNone {
					t.Fatalf("GOAWAY before SETTINGS mutated drain state=%d", h.DrainState())
				}
			},
		},
		{
			name: "max_push_id",
			frame: zqic.H3Frame{
				Type:    zqic.H3FrameMaxPushID,
				Payload: zqic.AppendVarint(nil, 10),
			},
		},
		{
			name:  "cancel_push",
			frame: zqic.H3Frame{Type: zqic.H3FrameCancelPush},
		},
		{
			name: "priority_update",
			frame: zqic.H3Frame{
				Type:    zqic.H3FramePriorityUpdateRequest,
				Payload: append(zqic.AppendVarint(nil, 4), []byte("u=1")...),
			},
		},
		{
			name:  "unknown",
			frame: zqic.H3Frame{Type: 0xFFFF},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
			code := h.ProcessControlFrame(tt.frame)
			if code != zqic.H3MissingSettings {
				t.Fatalf("first control frame %s error=%#x want H3_MISSING_SETTINGS", tt.name, code)
			}
			if h.SettingsReceived() {
				t.Fatal("non-SETTINGS first frame marked settings received")
			}
			if tt.checkNo != nil {
				tt.checkNo(t, h)
			}
		})
	}
}

func TestH3ConnStateProcessRequestFrame(t *testing.T) {
	h := zqic.NewH3ConnStateWithRole(zqic.DefaultH3Settings(), zqic.H3EndpointServer)

	// DATA before initial HEADERS — FRAME_UNEXPECTED
	code := h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameData})
	if code != zqic.H3FrameUnexpected {
		t.Fatalf("data before headers=%#x want FRAME_UNEXPECTED", code)
	}

	// Unknown frame before HEADERS is ignored and does not open DATA.
	code = h.ProcessRequestFrame(zqic.H3Frame{Type: 0xFF})
	if code != 0 {
		t.Fatalf("unknown frame=%#x", code)
	}
	code = h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameData})
	if code != zqic.H3FrameUnexpected {
		t.Fatalf("data after unknown before headers=%#x want FRAME_UNEXPECTED", code)
	}

	// Initial HEADERS on request stream — OK
	code = h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameHeaders})
	if code != 0 {
		t.Fatalf("headers error=%#x", code)
	}

	// DATA after initial HEADERS — OK
	code = h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameData})
	if code != 0 {
		t.Fatalf("data error=%#x", code)
	}

	// Trailing HEADERS — OK
	code = h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameHeaders})
	if code != 0 {
		t.Fatalf("trailing headers error=%#x", code)
	}

	// DATA after trailers — FRAME_UNEXPECTED
	code = h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameData})
	if code != zqic.H3FrameUnexpected {
		t.Fatalf("data after trailers=%#x want FRAME_UNEXPECTED", code)
	}

	// HEADERS after trailers — FRAME_UNEXPECTED
	code = h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameHeaders})
	if code != zqic.H3FrameUnexpected {
		t.Fatalf("headers after trailers=%#x want FRAME_UNEXPECTED", code)
	}

	// SETTINGS on request stream — FRAME_UNEXPECTED
	code = h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameSettings})
	if code != zqic.H3FrameUnexpected {
		t.Fatalf("settings on request=%#x", code)
	}

	// Unknown frame — ignored
	code = h.ProcessRequestFrame(zqic.H3Frame{Type: 0xFF})
	if code != 0 {
		t.Fatalf("unknown frame=%#x", code)
	}
}

func TestH3RequestStreamStateProcessFrameIndependent(t *testing.T) {
	var a, b zqic.H3RequestStreamState

	if code := a.ProcessFrame(zqic.H3Frame{Type: zqic.H3FrameHeaders}); code != 0 {
		t.Fatalf("stream a initial headers=%#x", code)
	}
	if code := b.ProcessFrame(zqic.H3Frame{Type: zqic.H3FrameData}); code != zqic.H3FrameUnexpected {
		t.Fatalf("stream b data before headers=%#x want FRAME_UNEXPECTED", code)
	}
	if code := b.ProcessFrame(zqic.H3Frame{Type: zqic.H3FrameHeaders}); code != 0 {
		t.Fatalf("stream b initial headers=%#x", code)
	}
	if code := a.ProcessFrame(zqic.H3Frame{Type: zqic.H3FrameData}); code != 0 {
		t.Fatalf("stream a data after headers=%#x", code)
	}

	a.Reset()
	if code := a.ProcessFrame(zqic.H3Frame{Type: zqic.H3FrameData}); code != zqic.H3FrameUnexpected {
		t.Fatalf("stream a data after reset=%#x want FRAME_UNEXPECTED", code)
	}
}

func TestH3ConnStateProcessRequestStreamFrameIndependent(t *testing.T) {
	h := zqic.NewH3ConnStateWithRole(zqic.DefaultH3Settings(), zqic.H3EndpointServer)
	stream0 := uint64(zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamBidi, 0))
	stream4 := uint64(zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamBidi, 1))

	if code := h.ProcessRequestStreamFrame(stream0, zqic.H3Frame{Type: zqic.H3FrameHeaders}); code != 0 {
		t.Fatalf("stream0 initial headers=%#x", code)
	}
	if code := h.ProcessRequestStreamFrame(stream4, zqic.H3Frame{Type: zqic.H3FrameData}); code != zqic.H3FrameUnexpected {
		t.Fatalf("stream4 data before headers=%#x want FRAME_UNEXPECTED", code)
	}
	if code := h.ProcessRequestStreamFrame(stream4, zqic.H3Frame{Type: zqic.H3FrameHeaders}); code != 0 {
		t.Fatalf("stream4 initial headers=%#x", code)
	}
	if code := h.ProcessRequestStreamFrame(stream0, zqic.H3Frame{Type: zqic.H3FrameData}); code != 0 {
		t.Fatalf("stream0 data after headers=%#x", code)
	}
	if code := h.ProcessRequestStreamFrame(stream0, zqic.H3Frame{Type: zqic.H3FrameHeaders}); code != 0 {
		t.Fatalf("stream0 trailers=%#x", code)
	}
	if code := h.ProcessRequestStreamFrame(stream4, zqic.H3Frame{Type: zqic.H3FrameData}); code != 0 {
		t.Fatalf("stream4 data must remain allowed after stream0 trailers, got %#x", code)
	}
	if code := h.ProcessRequestStreamFrame(stream0, zqic.H3Frame{Type: zqic.H3FrameData}); code != zqic.H3FrameUnexpected {
		t.Fatalf("stream0 data after trailers=%#x want FRAME_UNEXPECTED", code)
	}
}

func TestH3ConnStateStreamClosedResetsRequestFrameState(t *testing.T) {
	h := zqic.NewH3ConnStateWithRole(zqic.DefaultH3Settings(), zqic.H3EndpointServer)
	h.StreamOpened()

	if code := h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameHeaders}); code != 0 {
		t.Fatalf("initial headers=%#x", code)
	}
	if code := h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameData}); code != 0 {
		t.Fatalf("data after headers=%#x", code)
	}

	h.StreamClosed()
	if code := h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameData}); code != zqic.H3FrameUnexpected {
		t.Fatalf("data on next stream before headers=%#x want FRAME_UNEXPECTED", code)
	}
	if code := h.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FrameHeaders}); code != 0 {
		t.Fatalf("headers on next stream=%#x", code)
	}
}

func TestH3ConnStateStreamClosedIDRemovesOnlyClosedRequestState(t *testing.T) {
	h := zqic.NewH3ConnStateWithRole(zqic.DefaultH3Settings(), zqic.H3EndpointServer)
	stream0 := uint64(zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamBidi, 0))
	stream4 := uint64(zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamBidi, 1))
	h.StreamOpened()
	h.StreamOpened()

	if code := h.ProcessRequestStreamFrame(stream0, zqic.H3Frame{Type: zqic.H3FrameHeaders}); code != 0 {
		t.Fatalf("stream0 headers=%#x", code)
	}
	if code := h.ProcessRequestStreamFrame(stream4, zqic.H3Frame{Type: zqic.H3FrameHeaders}); code != 0 {
		t.Fatalf("stream4 headers=%#x", code)
	}
	h.StreamClosedID(stream0)
	if code := h.ProcessRequestStreamFrame(stream4, zqic.H3Frame{Type: zqic.H3FrameData}); code != 0 {
		t.Fatalf("stream4 data after stream0 close=%#x", code)
	}
	if code := h.ProcessRequestStreamFrame(stream0, zqic.H3Frame{Type: zqic.H3FrameData}); code != zqic.H3FrameUnexpected {
		t.Fatalf("stream0 data after close=%#x want FRAME_UNEXPECTED", code)
	}
	h.StreamClosedID(stream4)
	if h.ActiveStreams() != 0 {
		t.Fatalf("active streams=%d want 0", h.ActiveStreams())
	}
}

func TestH3ConnStateProcessRequestStreamFrameStateLimit(t *testing.T) {
	h := zqic.NewH3ConnStateWithRole(zqic.DefaultH3Settings(), zqic.H3EndpointServer)
	for i := uint64(0); i < 32; i++ {
		streamID := uint64(zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamBidi, i))
		if code := h.ProcessRequestStreamFrame(streamID, zqic.H3Frame{Type: zqic.H3FrameHeaders}); code != 0 {
			t.Fatalf("stream %d headers=%#x", streamID, code)
		}
	}
	overflow := uint64(zqic.NewStreamID(zqic.StreamInitClient, zqic.StreamBidi, 32))
	if code := h.ProcessRequestStreamFrame(overflow, zqic.H3Frame{Type: zqic.H3FrameHeaders}); code != zqic.H3ExcessiveLoad {
		t.Fatalf("overflow request stream state=%#x want H3_EXCESSIVE_LOAD", code)
	}
}

func TestH3ConnStateMaxPushID(t *testing.T) {
	h := zqic.NewH3ConnStateWithRole(zqic.DefaultH3Settings(), zqic.H3EndpointServer)
	// First call OnSettingsFrame so control stream is initialized
	h.OnSettingsFrame(nil)

	// MAX_PUSH_ID = 10
	payload := zqic.AppendVarint(nil, 10)
	code := h.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FrameMaxPushID, Payload: payload})
	if code != 0 {
		t.Fatalf("max push id error=%#x", code)
	}

	// MAX_PUSH_ID = 20 — OK (increasing)
	payload = zqic.AppendVarint(nil, 20)
	code = h.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FrameMaxPushID, Payload: payload})
	if code != 0 {
		t.Fatalf("increasing max push id error=%#x", code)
	}

	// MAX_PUSH_ID = 5 — FAIL (decreasing)
	payload = zqic.AppendVarint(nil, 5)
	code = h.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FrameMaxPushID, Payload: payload})
	if code == 0 {
		t.Fatal("decreasing max push id should fail")
	}

	client := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	client.OnSettingsFrame(nil)
	payload = zqic.AppendVarint(nil, 10)
	code = client.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FrameMaxPushID, Payload: payload})
	if code != zqic.H3FrameUnexpected {
		t.Fatalf("client received MAX_PUSH_ID error=%#x want FRAME_UNEXPECTED", code)
	}
}

func TestH3ConnStateMaxPushIDTrailingPayload(t *testing.T) {
	h := zqic.NewH3ConnStateWithRole(zqic.DefaultH3Settings(), zqic.H3EndpointServer)
	h.OnSettingsFrame(nil)
	payload := zqic.AppendVarint(nil, 10)
	payload = append(payload, 0)
	code := h.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FrameMaxPushID, Payload: payload})
	if code != zqic.H3FrameError {
		t.Fatalf("trailing MAX_PUSH_ID payload error=%#x want FRAME_ERROR", code)
	}
}

func TestH3ConnStateEncodeMaxPushID(t *testing.T) {
	client := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	buf := make([]byte, 32)
	if n := client.EncodeMaxPushID(buf, 2); n == 0 {
		t.Fatal("client EncodeMaxPushID failed")
	}
	if n := client.EncodeMaxPushID(buf, 1); n != 0 {
		t.Fatalf("decreasing EncodeMaxPushID wrote %d bytes", n)
	}

	server := zqic.NewH3ConnStateWithRole(zqic.DefaultH3Settings(), zqic.H3EndpointServer)
	if n := server.EncodeMaxPushID(buf, 2); n != 0 {
		t.Fatalf("server EncodeMaxPushID wrote %d bytes", n)
	}
}

func TestH3ConnStatePushPromise(t *testing.T) {
	payload := zqic.AppendVarint(nil, 1)
	payload = append(payload, 0, 0) // complete static QPACK prefix

	server := zqic.NewH3ConnStateWithRole(zqic.DefaultH3Settings(), zqic.H3EndpointServer)
	if code := server.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FramePushPromise, Payload: payload}); code != zqic.H3FrameUnexpected {
		t.Fatalf("server received PUSH_PROMISE error=%#x want FRAME_UNEXPECTED", code)
	}

	client := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	if code := client.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FramePushPromise}); code != zqic.H3FrameError {
		t.Fatalf("truncated PUSH_PROMISE error=%#x want FRAME_ERROR", code)
	}
	if code := client.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FramePushPromise, Payload: payload}); code != zqic.H3IDError {
		t.Fatalf("PUSH_PROMISE before MAX_PUSH_ID error=%#x want ID_ERROR", code)
	}

	buf := make([]byte, 32)
	if n := client.EncodeMaxPushID(buf, 1); n == 0 {
		t.Fatal("EncodeMaxPushID failed")
	}
	tooLarge := zqic.AppendVarint(nil, 2)
	if code := client.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FramePushPromise, Payload: tooLarge}); code != zqic.H3IDError {
		t.Fatalf("PUSH_PROMISE above MAX_PUSH_ID error=%#x want ID_ERROR", code)
	}
	negativeBase := zqic.H3Frame{Type: zqic.H3FramePushPromise, Payload: []byte{1, 0, 0x80}}
	if code := client.ProcessRequestFrame(negativeBase); code != zqic.QpackDecompressionFailed || client.FinishPush(1) {
		t.Fatalf("PUSH_PROMISE with negative Base: %#x", code)
	}
	if code := client.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FramePushPromise, Payload: payload}); code != 0 {
		t.Fatalf("valid PUSH_PROMISE error=%#x", code)
	}
}

func TestH3ConnStateCancelPush(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	h.OnSettingsFrame(nil)

	code := h.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FrameCancelPush})
	if code != zqic.H3FrameError {
		t.Fatalf("empty CANCEL_PUSH error=%#x want FRAME_ERROR", code)
	}
	payload := zqic.AppendVarint(nil, 0)
	code = h.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FrameCancelPush, Payload: payload})
	if code != zqic.H3IDError {
		t.Fatalf("unknown CANCEL_PUSH error=%#x want ID_ERROR", code)
	}

	client := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	client.OnSettingsFrame(nil)
	buf := make([]byte, 32)
	if n := client.EncodeMaxPushID(buf, 1); n == 0 {
		t.Fatal("EncodeMaxPushID failed")
	}
	promise := append(zqic.AppendVarint(nil, 1), 0, 0)
	if code := client.ProcessRequestFrame(zqic.H3Frame{Type: zqic.H3FramePushPromise, Payload: promise}); code != 0 {
		t.Fatalf("PUSH_PROMISE setup error=%#x", code)
	}
	cancel := zqic.AppendVarint(nil, 1)
	if code := client.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FrameCancelPush, Payload: cancel}); code != 0 {
		t.Fatalf("promised CANCEL_PUSH error=%#x", code)
	}
}

func TestH3ConnStateUnknownControlFrame(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	h.OnSettingsFrame(nil)

	// Unknown frame type on control stream — ignored per RFC 9114 §7.2.8
	code := h.ProcessControlFrame(zqic.H3Frame{Type: 0xFFFF})
	if code != 0 {
		t.Fatalf("unknown frame=%#x should be ignored", code)
	}
}

func TestH3DrainStateGOAWAYRecv(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())
	if h.IsDraining() {
		t.Fatal("new conn should not be draining")
	}

	// Open 2 streams
	h.StreamOpened()
	h.StreamOpened()
	if h.ActiveStreams() != 2 {
		t.Fatalf("active=%d, want 2", h.ActiveStreams())
	}

	// Receive GOAWAY(4) — limit to stream ID 4
	payload := zqic.AppendVarint(nil, 4)
	code := h.OnGoawayFrame(payload)
	if code != 0 {
		t.Fatalf("OnGoawayFrame error: %d", code)
	}
	if h.DrainState() != zqic.H3DrainRecv {
		t.Fatalf("state=%d, want H3DrainRecv", h.DrainState())
	}
	if !h.IsDraining() {
		t.Fatal("should be draining after GOAWAY")
	}

	// Stream ID 3 allowed (< goawayID=4), stream 4 and 8 rejected (>= goawayID)
	if !h.CanOpenStream(3) {
		t.Fatal("stream 3 should be allowed (< goawayID)")
	}
	if h.CanOpenStream(4) {
		t.Fatal("stream 4 should be rejected (>= goawayID)")
	}
	if h.CanOpenStream(8) {
		t.Fatal("stream 8 should be rejected")
	}

	// Close streams — should NOT transition to Closed
	// (we have not sent our own GOAWAY yet; only H3DrainRecv)
	h.StreamClosed()
	if h.DrainState() == zqic.H3DrainClosed {
		t.Fatal("should not close with 1 stream remaining")
	}
	h.StreamClosed()
	if h.DrainState() != zqic.H3DrainRecv {
		t.Fatalf("state=%d, want H3DrainRecv (not closed until we also send GOAWAY)", h.DrainState())
	}

	// Now send our own GOAWAY → DrainBoth, then streams=0 triggers Closed
	buf := make([]byte, 64)
	h.EncodeGoaway(buf, 0)
	if h.DrainState() != zqic.H3DrainClosed {
		t.Fatalf("state=%d, want H3DrainClosed (both sides drained, 0 streams)", h.DrainState())
	}
}

func TestH3DrainStateSendGOAWAY(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())

	h.StreamOpened()

	dst := make([]byte, 64)
	n := h.EncodeGoaway(dst, 4)
	if n == 0 {
		t.Fatal("EncodeGoaway should write bytes")
	}
	if h.DrainState() != zqic.H3DrainSent {
		t.Fatalf("state=%d, want H3DrainSent", h.DrainState())
	}

	// Receive peer's GOAWAY → DrainBoth
	payload := zqic.AppendVarint(nil, 0)
	code := h.OnGoawayFrame(payload)
	if code != 0 {
		t.Fatalf("OnGoawayFrame error: %d", code)
	}
	if h.DrainState() != zqic.H3DrainBoth {
		t.Fatalf("state=%d, want H3DrainBoth", h.DrainState())
	}

	h.StreamClosed()
	if h.DrainState() != zqic.H3DrainClosed {
		t.Fatalf("state=%d, want H3DrainClosed", h.DrainState())
	}
}

func TestH3DrainStateNoStreamsImmediate(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())

	// GOAWAY with no active streams → H3DrainRecv (NOT closed; we haven't sent GOAWAY)
	payload := zqic.AppendVarint(nil, 0)
	h.OnGoawayFrame(payload)
	if h.DrainState() != zqic.H3DrainRecv {
		t.Fatalf("state=%d, want H3DrainRecv (recv-only, not closed)", h.DrainState())
	}
	if h.CanOpenStream(0) {
		t.Fatal("should reject stream 0 when draining")
	}

	// Send our own GOAWAY → 0 streams + DrainBoth → Closed
	buf := make([]byte, 64)
	h.EncodeGoaway(buf, 0)
	if h.DrainState() != zqic.H3DrainClosed {
		t.Fatalf("state=%d, want H3DrainClosed after both sides GOAWAY", h.DrainState())
	}
}

func TestH3DrainGOAWAYIDMustNotIncrease(t *testing.T) {
	h := zqic.NewH3ConnState(zqic.DefaultH3Settings())

	// First GOAWAY(8)
	p1 := zqic.AppendVarint(nil, 8)
	if c := h.OnGoawayFrame(p1); c != 0 {
		t.Fatalf("first GOAWAY error: %d", c)
	}

	// Second GOAWAY(4) — OK, decreasing
	p2 := zqic.AppendVarint(nil, 4)
	if c := h.OnGoawayFrame(p2); c != 0 {
		t.Fatalf("second GOAWAY error: %d", c)
	}
	if h.GoawayID() != 4 {
		t.Fatalf("goawayID=%d, want 4", h.GoawayID())
	}

	// Third GOAWAY(8) — ERROR, must not increase
	p3 := zqic.AppendVarint(nil, 8)
	if c := h.OnGoawayFrame(p3); c == 0 {
		t.Fatal("increasing GOAWAY should be rejected")
	}
}
