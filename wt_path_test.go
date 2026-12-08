// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"math"
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

// --- WTSession state machine ---

func TestWTSessionLifecycle(t *testing.T) {
	s := zqic.NewWTSession(4, 10, 10)
	if s.State != zqic.WTSessionConnecting {
		t.Fatalf("initial state: got %d, want Connecting", s.State)
	}

	// Cannot add streams while connecting
	if s.AddBidiStream(8) {
		t.Error("should not add bidi stream in Connecting state")
	}
	if s.AddUniStream(14) {
		t.Error("should not add uni stream in Connecting state")
	}

	// Open
	if !s.Open() {
		t.Fatal("Open should succeed from Connecting")
	}
	if s.State != zqic.WTSessionOpen {
		t.Fatalf("state after Open: got %d, want Open", s.State)
	}

	// Double-open fails
	if s.Open() {
		t.Error("second Open should fail")
	}

	// Add streams
	if !s.AddBidiStream(8) {
		t.Error("should add bidi stream in Open state")
	}
	if !s.AddUniStream(14) {
		t.Error("should add uni stream in Open state")
	}
	if s.BidiStreamCount() != 1 || s.UniStreamCount() != 1 {
		t.Errorf("stream counts: bidi=%d uni=%d", s.BidiStreamCount(), s.UniStreamCount())
	}

	// Remove stream
	s.RemoveStream(8)
	if s.BidiStreamCount() != 0 {
		t.Errorf("bidi count after remove: %d", s.BidiStreamCount())
	}

	// Drain
	if !s.Drain() {
		t.Fatal("Drain should succeed from Open")
	}
	if s.State != zqic.WTSessionDraining {
		t.Fatalf("state after Drain: got %d, want Draining", s.State)
	}

	// Close
	s.Close()
	if s.State != zqic.WTSessionClosed {
		t.Fatalf("state after Close: got %d, want Closed", s.State)
	}
}

func TestWTSessionStreamLimits(t *testing.T) {
	s := zqic.NewWTSession(0, 2, 1)
	s.Open()

	if !s.AddBidiStream(4) || !s.AddBidiStream(8) {
		t.Error("should allow 2 bidi streams")
	}
	if s.AddBidiStream(12) {
		t.Error("should reject 3rd bidi stream (limit=2)")
	}

	if !s.AddUniStream(6) {
		t.Error("should allow 1 uni stream")
	}
	if s.AddUniStream(10) {
		t.Error("should reject 2nd uni stream (limit=1)")
	}
}

func TestWTSessionStreamIdentity(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		add                    func(*zqic.WTSession, uint64) bool
		count                  func(*zqic.WTSession) int
		client, server, next   uint64
		wrongDirection, tooBig uint64
	}{
		{"bidirectional", (*zqic.WTSession).AddBidiStream, (*zqic.WTSession).BidiStreamCount, 8, 5, 12, 6, zqic.MaxVarint + 1},
		{"unidirectional", (*zqic.WTSession).AddUniStream, (*zqic.WTSession).UniStreamCount, 6, 7, 10, 5, zqic.MaxVarint + 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := zqic.NewWTSession(4, 2, 2)
			if !s.Open() || !tc.add(s, tc.client) {
				t.Fatal("could not associate the client stream")
			}
			for _, id := range []uint64{tc.client, s.SessionID, tc.wrongDirection, tc.tooBig} {
				if tc.add(s, id) || tc.count(s) != 1 {
					t.Fatalf("refused ID %d changed the active set", id)
				}
			}
			if !tc.add(s, tc.server) || tc.add(s, tc.next) || tc.count(s) != 2 {
				t.Fatal("the client and server streams should fill both slots")
			}
			s.RemoveStream(tc.client)
			s.RemoveStream(tc.client)
			if tc.count(s) != 1 || !tc.add(s, tc.next) {
				t.Fatal("removing one stream should free one slot")
			}
			if !s.Drain() {
				t.Fatal("could not drain the open session")
			}
			s.RemoveStream(tc.server)
			if tc.count(s) != 1 || tc.add(s, tc.next+4) {
				t.Fatal("draining should allow removal and refuse new streams")
			}
			s.Close()
			if tc.count(s) != 0 || tc.add(s, tc.next+4) {
				t.Fatal("closed session admitted or retained a stream")
			}
		})
	}
}

func TestWTSessionDrainFromNonOpen(t *testing.T) {
	s := zqic.NewWTSession(0, 10, 10)
	if s.Drain() {
		t.Error("Drain should fail from Connecting state")
	}
}

func TestWTSessionRemoveUniStream(t *testing.T) {
	s := zqic.NewWTSession(0, 10, 10)
	s.Open()
	s.AddUniStream(6)
	s.AddUniStream(10)
	s.RemoveStream(6)
	if s.UniStreamCount() != 1 {
		t.Errorf("uni count after remove: %d", s.UniStreamCount())
	}
}

func TestWTSessionRemoveNonexistent(t *testing.T) {
	s := zqic.NewWTSession(0, 10, 10)
	s.Open()
	s.AddBidiStream(4)
	s.RemoveStream(999) // no-op
	if s.BidiStreamCount() != 1 {
		t.Error("removing nonexistent should not affect count")
	}
}

func TestNewWTSessionInvalidSessionID(t *testing.T) {
	invalid := []uint64{1, 2, 3, 5, zqic.MaxVarint + 1}
	for _, sid := range invalid {
		if s := zqic.NewWTSession(sid, 10, 10); s != nil {
			t.Fatalf("NewWTSession(%d)=%v want nil", sid, s)
		}
	}
}

func TestH3WebTransportSettingDomain(t *testing.T) {
	for _, value := range []uint64{0, 1, 2, zqic.MaxVarint} {
		h := zqic.NewH3ConnState(zqic.H3Settings{})
		payload := []byte{0x33, 1} // H3_DATAGRAM precedes the historical WebTransport setting.
		payload = zqic.AppendVarint(payload, 0x2b603742)
		payload = zqic.AppendVarint(payload, value)
		got := h.ProcessControlFrame(zqic.H3Frame{Type: zqic.H3FrameSettings, Payload: payload})
		if value > 1 {
			if got != zqic.H3SettingsError || h.RemoteSettings != (zqic.H3Settings{}) {
				t.Errorf("WebTransport setting %d: result %#x, peer settings %+v", value, got, h.RemoteSettings)
			}
		} else if got != 0 || !h.RemoteSettings.H3Datagram || h.RemoteSettings.EnableWebTransport != (value == 1) {
			t.Errorf("WebTransport setting %d: result %#x, peer settings %+v", value, got, h.RemoteSettings)
		}
	}
}

// --- WebTransport stream/datagram encoding ---

func TestEncodeWTUniStreamHeader(t *testing.T) {
	want := [4]byte{0x40, 0x54, 0x41, 0x00}
	var buf [4]byte
	n := zqic.EncodeWTUniStreamHeader(buf[:], 256)
	if n != len(want) || buf != want {
		t.Fatalf("session 256 header = %x (%d bytes), want %x", buf, n, want)
	}
	streamType, tn := zqic.ConsumeVarint(buf[:n])
	id, sn := zqic.ParseWTUniStreamHeader(buf[tn:n])
	if streamType != 0x54 || tn != 2 || id != 256 || sn != n-tn {
		t.Fatalf("stream type %x (%d bytes), session %d (%d bytes)", streamType, tn, id, sn)
	}
}

func TestEncodeWTUniStreamHeaderInvalidSessionIDShape(t *testing.T) {
	var buf [16]byte
	invalid := []uint64{1, 2, 3, 5, zqic.MaxVarint + 1}
	for _, sid := range invalid {
		if n := zqic.EncodeWTUniStreamHeader(buf[:], sid); n != 0 {
			t.Fatalf("EncodeWTUniStreamHeader(%d)=%d want 0", sid, n)
		}
	}
}

func TestParseWTUniStreamHeader(t *testing.T) {
	data := zqic.AppendVarint(nil, 4)
	sid, consumed := zqic.ParseWTUniStreamHeader(data)
	if sid != 4 || consumed != len(data) {
		t.Errorf("ParseWTUniStreamHeader: sid=%d consumed=%d", sid, consumed)
	}
}

func TestParseWTUniStreamHeaderEmpty(t *testing.T) {
	sid, n := zqic.ParseWTUniStreamHeader(nil)
	if sid != 0 || n != 0 {
		t.Error("empty input should return 0, 0")
	}
}

func TestParseWTUniStreamHeaderInvalidSessionIDShape(t *testing.T) {
	invalid := []uint64{1, 2, 3, 5}
	for _, sidIn := range invalid {
		data := zqic.AppendVarint(nil, sidIn)
		sid, n := zqic.ParseWTUniStreamHeader(data)
		if sid != 0 || n != 0 {
			t.Fatalf("ParseWTUniStreamHeader(%d)=(%d,%d) want (0,0)", sidIn, sid, n)
		}
	}
}

func TestEncodeWTDatagram(t *testing.T) {
	var buf [64]byte
	payload := []byte("hello")
	n := zqic.EncodeWTDatagram(buf[:], 8, payload)
	if n == 0 {
		t.Fatal("EncodeWTDatagram returned 0")
	}

	// Parse back
	sid, pl, consumed := zqic.ParseWTDatagram(buf[:n])
	if sid != 8 {
		t.Errorf("session ID: got %d, want 8", sid)
	}
	if string(pl) != "hello" {
		t.Errorf("payload: got %q, want %q", pl, "hello")
	}
	if consumed != n {
		t.Errorf("consumed: got %d, want %d", consumed, n)
	}
}

func TestEncodeWTDatagramOverlappingPayload(t *testing.T) {
	const session = 4 * 16384
	const payload = "in place"
	buf := make([]byte, zqic.WTDatagramSize(session, len(payload)))
	copy(buf[1:], payload)
	n := zqic.EncodeWTDatagram(buf, session, buf[1:1+len(payload)])
	id, data, consumed := zqic.ParseWTDatagram(buf)
	if n != len(buf) || consumed != n || id != session || string(data) != payload {
		t.Fatalf("encoded %d bytes, decoded session %d, payload %q, consumed %d", n, id, data, consumed)
	}
}

func TestEncodeWTDatagramOverflow(t *testing.T) {
	var buf [2]byte
	n := zqic.EncodeWTDatagram(buf[:], 0, []byte("toolong"))
	if n != 0 {
		t.Error("should return 0 on overflow")
	}
}

func TestParseWTDatagramPayloadBoundary(t *testing.T) {
	for _, payload := range []string{"", "one"} {
		var batch [32]byte
		first := zqic.EncodeWTDatagram(batch[:], 256, []byte(payload))
		second := zqic.EncodeWTDatagram(batch[first:], 4, []byte("two"))
		id, data, n := zqic.ParseWTDatagram(batch[:first])
		if n != first || id != 256 || string(data) != payload {
			t.Fatalf("first datagram = (%d, %q, %d)", id, data, n)
		}
		if len(data) != 0 && &data[0] != &batch[first-len(data)] {
			t.Fatal("payload does not borrow the datagram")
		}
		extended := append(data, '!')
		id, data, n = zqic.ParseWTDatagram(batch[first : first+second])
		if string(extended) != payload+"!" || n != second || id != 4 || string(data) != "two" {
			t.Fatalf("after append, second datagram = (%d, %q, %d)", id, data, n)
		}
	}
}

func TestEncodeWTDatagramInvalidSessionIDShape(t *testing.T) {
	var buf [16]byte
	invalid := []uint64{1, 2, 3, 5, zqic.MaxVarint + 1}
	for _, sid := range invalid {
		if n := zqic.EncodeWTDatagram(buf[:], sid, nil); n != 0 {
			t.Fatalf("EncodeWTDatagram(%d)=%d want 0", sid, n)
		}
	}
}

func TestParseWTDatagramEmpty(t *testing.T) {
	sid, pl, n := zqic.ParseWTDatagram(nil)
	if sid != 0 || pl != nil || n != 0 {
		t.Error("empty input should return zero values")
	}
}

func TestParseWTDatagramQuarterIDOverflow(t *testing.T) {
	data := zqic.AppendVarint(nil, (zqic.MaxVarint>>2)+1)
	sid, pl, n := zqic.ParseWTDatagram(data)
	if sid != 0 || pl != nil || n != 0 {
		t.Fatalf("ParseWTDatagram overflow=(%d,%v,%d) want zero values", sid, pl, n)
	}
}

func TestWTSessionSize(t *testing.T) {
	size := zqic.WTSessionSize(4)
	if size < 2 {
		t.Errorf("WTSessionSize(4) = %d, want >= 2", size)
	}
}

func TestWTSessionSizeInvalidVarint(t *testing.T) {
	if size := zqic.WTSessionSize(zqic.MaxVarint + 1); size != -1 {
		t.Fatalf("WTSessionSize invalid=%d want -1", size)
	}
	var buf [16]byte
	if n := zqic.EncodeWTUniStreamHeader(buf[:], zqic.MaxVarint+1); n != 0 {
		t.Fatalf("encoded=%d want 0", n)
	}
}

func TestWTSessionSizeInvalidSessionIDShape(t *testing.T) {
	invalid := []uint64{1, 2, 3, 5}
	for _, sid := range invalid {
		if size := zqic.WTSessionSize(sid); size != -1 {
			t.Fatalf("WTSessionSize(%d)=%d want -1", sid, size)
		}
	}
}

func TestWTDatagramSize(t *testing.T) {
	size := zqic.WTDatagramSize(8, 5)
	expected := zqic.VarintLen(2) + 5 // quarterID=2
	if size != expected {
		t.Errorf("WTDatagramSize(8, 5) = %d, want %d", size, expected)
	}
}

func TestWTDatagramSizeLimit(t *testing.T) {
	const session = 4 * 16384 // Four-byte quarter-stream ID.
	limit := int(min(uint64(math.MaxInt-4), uint64(zqic.MaxVarint)))
	if got := zqic.WTDatagramSize(session, limit); got != limit+4 {
		t.Fatalf("largest payload %d gives size %d, want %d", limit, got, limit+4)
	}
	if got := zqic.WTDatagramSize(session, limit+1); got != -1 {
		t.Fatalf("oversize payload %d gives size %d, want -1", limit+1, got)
	}
}

func TestWTDatagramSizeInvalidVarint(t *testing.T) {
	if size := zqic.WTDatagramSize(zqic.MaxVarint+1, 0); size != -1 {
		t.Fatalf("WTDatagramSize invalid=%d want -1", size)
	}
	var buf [16]byte
	if n := zqic.EncodeWTDatagram(buf[:], zqic.MaxVarint+1, nil); n != 0 {
		t.Fatalf("encoded=%d want 0", n)
	}
}

func TestWTDatagramSizeInvalidSessionIDShape(t *testing.T) {
	invalid := []uint64{1, 2, 3, 5}
	for _, sid := range invalid {
		if size := zqic.WTDatagramSize(sid, 0); size != -1 {
			t.Fatalf("WTDatagramSize(%d)=%d want -1", sid, size)
		}
	}
}

// --- Path state machine ---

func TestPathValidationSuccess(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(1, cc)

	if p.IsValidated() {
		t.Error("new path should not be validated")
	}

	challenge := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	now := time.Now()
	p.InitiateValidation(challenge, now)

	if p.State != zqic.PathValidating {
		t.Fatalf("state after InitiateValidation: %d", p.State)
	}

	// Wrong response
	wrong := [8]byte{0, 0, 0, 0, 0, 0, 0, 0}
	if p.OnPathResponse(wrong, now.Add(10*time.Millisecond)) {
		t.Error("wrong challenge data should fail")
	}

	// Correct response
	if !p.OnPathResponse(challenge, now.Add(20*time.Millisecond)) {
		t.Fatal("correct challenge should validate")
	}

	if !p.IsValidated() {
		t.Error("path should be validated")
	}
	if p.SmoothedRTT() != 20*time.Millisecond {
		t.Errorf("smoothed RTT: %v", p.SmoothedRTT())
	}
}

func TestPathValidationTimeout(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(2, cc)

	challenge := [8]byte{0xAA}
	now := time.Now()
	p.InitiateValidation(challenge, now)

	// Not timed out yet
	if p.CheckTimeout(now.Add(100*time.Millisecond), time.Second) {
		t.Error("should not timeout after 100ms with 1s PTO")
	}

	// Timed out (3× initial PTO = 3s)
	if !p.CheckTimeout(now.Add(4*time.Second), time.Second) {
		t.Error("should timeout after 4s with 1s PTO")
	}

	if !p.IsFailed() {
		t.Error("path should be failed after timeout")
	}
}

func TestPathValidationTimeoutWithRTT(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(3, cc)

	// First validate to establish RTT
	c1 := [8]byte{1}
	now := time.Now()
	p.InitiateValidation(c1, now)
	p.OnPathResponse(c1, now.Add(50*time.Millisecond))

	// Re-validate with known RTT
	c2 := [8]byte{2}
	p.InitiateValidation(c2, now.Add(100*time.Millisecond))

	// Timeout should be 3 × 50ms = 150ms
	if p.CheckTimeout(now.Add(200*time.Millisecond), time.Second) {
		t.Error("should not timeout at 100ms with 50ms RTT (need 250ms)")
	}

	if !p.CheckTimeout(now.Add(400*time.Millisecond), time.Second) {
		t.Error("should timeout at 300ms with 50ms RTT")
	}
}

func TestPathValidationDeadline(t *testing.T) {
	const longSeconds = 4_000_000_000
	start := time.Unix(10, 37)
	for _, tc := range []struct {
		name     string
		start    time.Time
		fallback time.Duration
		measured time.Duration
		deadline time.Time
	}{
		{"initial PTO", start, time.Second, 0, start.Add(3 * time.Second)},
		{"measured RTT", start, time.Second, 50 * time.Millisecond, start.Add(150 * time.Millisecond)},
		{"long initial PTO", start, longSeconds * time.Second, 0, time.Unix(10+3*longSeconds, 37)},
		{"long measured RTT", start, time.Second, longSeconds * time.Second, time.Unix(10+3*longSeconds, 37)},
		{"zero time and period", time.Time{}, 0, 0, time.Time{}},
		{"negative fallback", start, -time.Second, 0, start},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := zqic.NewPath(1, zqic.NewNewReno())
			if tc.measured > 0 {
				first := [8]byte{1}
				p.InitiateValidation(first, tc.start.Add(-tc.measured))
				if !p.OnPathResponse(first, tc.start) {
					t.Fatal("first challenge failed")
				}
			}
			challenge := [8]byte{2}
			p.InitiateValidation(challenge, tc.start)
			if tc.start.Before(tc.deadline) && p.CheckTimeout(tc.start, tc.fallback) {
				t.Fatal("path failed as validation started")
			}
			if p.CheckTimeout(tc.deadline.Add(-time.Nanosecond), tc.fallback) {
				t.Fatal("path failed before the deadline")
			}
			if !p.CheckTimeout(tc.deadline, tc.fallback) || !p.IsFailed() {
				t.Fatal("path still validating at its deadline")
			}
			if p.CheckTimeout(tc.deadline, tc.fallback) || p.OnPathResponse(challenge, tc.deadline) {
				t.Fatal("failed challenge expired twice or validated the path")
			}
		})
	}
}

func TestPathAbandon(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(4, cc)
	p.SetStandby()
	if p.Status != zqic.PathStandby {
		t.Error("expected standby status")
	}

	p.Abandon()
	if p.Status != zqic.PathAbandoned || !p.IsFailed() {
		t.Error("abandoned path should be failed")
	}
}

func TestPathSetAvailable(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(5, cc)
	p.SetStandby()
	p.SetAvailable()
	if p.Status != zqic.PathAvailable {
		t.Errorf("expected available, got %d", p.Status)
	}
}

func TestPathAccessors(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(6, cc)
	if p.CC() == nil {
		t.Error("CC() should not be nil")
	}
	if p.Loss() == nil {
		t.Error("Loss() should not be nil")
	}
	if p.PNState() == nil {
		t.Error("PNState() should not be nil")
	}
	if p.MinRTT() != 0 {
		t.Errorf("initial MinRTT should be 0, got %v", p.MinRTT())
	}
}

func TestPathResponseNotValidating(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(7, cc)
	data := [8]byte{1}
	if p.OnPathResponse(data, time.Now()) {
		t.Error("OnPathResponse should fail when not validating")
	}
}

func TestPathCheckTimeoutNotValidating(t *testing.T) {
	cc := zqic.NewNewReno()
	p := zqic.NewPath(8, cc)
	if p.CheckTimeout(time.Now(), time.Second) {
		t.Error("CheckTimeout should return false when not validating")
	}
}

// --- PathManager ---

func TestPathManagerBasic(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	if pm.Len() != 1 {
		t.Fatalf("initial path count: %d", pm.Len())
	}

	active := pm.Active()
	if active == nil || active.PathID != 0 {
		t.Error("active path should be path 0")
	}
	if !active.IsValidated() {
		t.Error("initial path should be validated")
	}
}

func TestPathManagerAddRemove(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())

	// Add path 1
	p1 := pm.Add(1, zqic.NewNewReno())
	if p1 == nil {
		t.Fatal("Add(1) failed")
	}
	if pm.Len() != 2 {
		t.Errorf("path count: %d", pm.Len())
	}

	// Duplicate
	if pm.Add(1, zqic.NewNewReno()) != nil {
		t.Error("duplicate Add should return nil")
	}

	// Get
	if pm.Get(1) != p1 {
		t.Error("Get(1) should return p1")
	}
	if pm.Get(99) != nil {
		t.Error("Get(99) should return nil")
	}

	// Cannot remove active path
	if pm.Remove(0) {
		t.Error("should not remove active path")
	}

	// Remove non-active
	if !pm.Remove(1) {
		t.Error("Remove(1) should succeed")
	}
	if pm.Len() != 1 {
		t.Errorf("path count after remove: %d", pm.Len())
	}

	// Remove nonexistent
	if pm.Remove(99) {
		t.Error("Remove(99) should fail")
	}
}

func TestPathManagerSwitchActive(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	p1 := pm.Add(1, zqic.NewNewReno())

	// Cannot switch to unvalidated path
	if pm.SwitchActive(1) {
		t.Error("should not switch to unvalidated path")
	}

	// Validate p1
	challenge := [8]byte{0xBB}
	now := time.Now()
	p1.InitiateValidation(challenge, now)
	p1.OnPathResponse(challenge, now.Add(10*time.Millisecond))

	// Now switch
	if !pm.SwitchActive(1) {
		t.Fatal("SwitchActive(1) should succeed after validation")
	}
	if pm.Active().PathID != 1 {
		t.Errorf("active path: %d", pm.Active().PathID)
	}

	// Cannot switch to nonexistent
	if pm.SwitchActive(99) {
		t.Error("should not switch to nonexistent path")
	}
}

func TestPathManagerValidatedPaths(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	p1 := pm.Add(1, zqic.NewNewReno())
	pm.Add(2, zqic.NewNewReno()) // unvalidated

	// Validate p1
	c := [8]byte{1}
	now := time.Now()
	p1.InitiateValidation(c, now)
	p1.OnPathResponse(c, now.Add(5*time.Millisecond))

	validated := pm.ValidatedPaths()
	if len(validated) != 2 { // path 0 (initial) + path 1
		t.Errorf("validated paths: %d, want 2", len(validated))
	}
}

func TestPathManagerValidatedPathsSkipStandby(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	p1 := pm.Add(1, zqic.NewNewReno())
	c := [8]byte{1}
	now := time.Now()
	p1.InitiateValidation(c, now)
	p1.OnPathResponse(c, now.Add(5*time.Millisecond))
	p1.SetStandby()

	validated := pm.ValidatedPaths()
	if len(validated) != 1 { // only path 0 (standby paths excluded)
		t.Errorf("validated available paths: %d, want 1", len(validated))
	}
}

// --- Benchmarks ---

func BenchmarkEncodeWTDatagram(b *testing.B) {
	var buf [64]byte
	payload := []byte("benchmark payload data")
	b.ReportAllocs()
	for b.Loop() {
		zqic.EncodeWTDatagram(buf[:], 4, payload)
	}
}

func BenchmarkParseWTDatagram(b *testing.B) {
	var buf [64]byte
	n := zqic.EncodeWTDatagram(buf[:], 4, []byte("benchmark payload data"))
	data := buf[:n]
	b.ReportAllocs()
	for b.Loop() {
		zqic.ParseWTDatagram(data)
	}
}

// --- Path.PNState and Path.OnACK ---

func TestPathPNState(t *testing.T) {
	p := zqic.NewPath(1, zqic.NewNewReno())
	pn := p.PNState()
	if pn == nil {
		t.Fatal("PNState returned nil")
	}
	pn.RecordRecv(0)
	pn.RecordRecv(1)
	pn.RecordRecv(3)
}

func TestPathOnACKMultipleRanges(t *testing.T) {
	p := zqic.NewPath(1, zqic.NewNewReno())
	now := time.Now()
	af := &zqic.AckFrame{
		LargestAcked: 10,
		Ranges: []zqic.ResolvedRange{
			{Smallest: 5, Largest: 10},
			{Smallest: 0, Largest: 2},
		},
	}
	p.OnACK(af, now) // Should not panic
}

func TestPathManagerActiveNonZero(t *testing.T) {
	pm := zqic.NewPathManager(zqic.NewNewReno())
	p1 := pm.Add(1, zqic.NewNewReno())
	now := time.Now()
	c := [8]byte{1}
	p1.InitiateValidation(c, now)
	p1.OnPathResponse(c, now.Add(10*time.Millisecond))
	pm.SwitchActive(1)

	active := pm.Active()
	if active == nil || active.PathID != 1 {
		t.Errorf("expected active path 1, got %v", active)
	}
}
