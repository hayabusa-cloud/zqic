// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"testing"

	"code.hybscloud.com/zqic"
)

// Edge case tests for truncated inputs to cover all ErrWouldBlock paths.

func TestParseACKTruncatedLargestAcked(t *testing.T) {
	_, _, err := zqic.ParseFrame([]byte{0x02}) // ACK, no data
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseACKTruncatedDelay(t *testing.T) {
	b := []byte{0x02}
	b = zqic.AppendVarint(b, 10) // largest
	_, _, err := zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseACKTruncatedRangeCount(t *testing.T) {
	b := []byte{0x02}
	b = zqic.AppendVarint(b, 10)
	b = zqic.AppendVarint(b, 5)
	_, _, err := zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseACKTruncatedFirstRange(t *testing.T) {
	b := []byte{0x02}
	b = zqic.AppendVarint(b, 10)
	b = zqic.AppendVarint(b, 5)
	b = zqic.AppendVarint(b, 1)
	_, _, err := zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseACKTruncatedGap(t *testing.T) {
	b := []byte{0x02}
	b = zqic.AppendVarint(b, 10)
	b = zqic.AppendVarint(b, 5)
	b = zqic.AppendVarint(b, 1)
	b = zqic.AppendVarint(b, 3)
	_, _, err := zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseACKTruncatedRange(t *testing.T) {
	b := []byte{0x02}
	b = zqic.AppendVarint(b, 10)
	b = zqic.AppendVarint(b, 5)
	b = zqic.AppendVarint(b, 1)
	b = zqic.AppendVarint(b, 3)
	b = zqic.AppendVarint(b, 1)
	_, _, err := zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseACKECNTruncatedECT0(t *testing.T) {
	b := []byte{0x03}
	b = zqic.AppendVarint(b, 5)
	b = zqic.AppendVarint(b, 2)
	b = zqic.AppendVarint(b, 0)
	b = zqic.AppendVarint(b, 1)
	_, _, err := zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseACKECNTruncatedECT1(t *testing.T) {
	b := []byte{0x03}
	b = zqic.AppendVarint(b, 5)
	b = zqic.AppendVarint(b, 2)
	b = zqic.AppendVarint(b, 0)
	b = zqic.AppendVarint(b, 1)
	b = zqic.AppendVarint(b, 10) // ECT0
	_, _, err := zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseACKECNTruncatedECNCE(t *testing.T) {
	b := []byte{0x03}
	b = zqic.AppendVarint(b, 5)
	b = zqic.AppendVarint(b, 2)
	b = zqic.AppendVarint(b, 0)
	b = zqic.AppendVarint(b, 1)
	b = zqic.AppendVarint(b, 10)
	b = zqic.AppendVarint(b, 20)
	_, _, err := zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseResetStreamTruncated(t *testing.T) {
	// Only stream ID
	b := []byte{0x04}
	b = zqic.AppendVarint(b, 4)
	_, _, err := zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}

	// Stream ID + error code, missing final size
	b = []byte{0x04}
	b = zqic.AppendVarint(b, 4)
	b = zqic.AppendVarint(b, 0x0a)
	_, _, err = zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}

	// No stream ID at all
	_, _, err = zqic.ParseFrame([]byte{0x04})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseStopSendingTruncated(t *testing.T) {
	_, _, err := zqic.ParseFrame([]byte{0x05})
	if err == nil {
		t.Fatal("expected error")
	}

	b := []byte{0x05}
	b = zqic.AppendVarint(b, 8)
	_, _, err = zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseCryptoTruncated(t *testing.T) {
	_, _, err := zqic.ParseFrame([]byte{0x06})
	if err == nil {
		t.Fatal("expected error")
	}

	b := []byte{0x06}
	b = zqic.AppendVarint(b, 0)
	_, _, err = zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}

	// Offset + length but insufficient data
	b = []byte{0x06}
	b = zqic.AppendVarint(b, 0)
	b = zqic.AppendVarint(b, 100)
	_, _, err = zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseNewTokenTruncated(t *testing.T) {
	_, _, err := zqic.ParseFrame([]byte{0x07})
	if err == nil {
		t.Fatal("expected error")
	}

	b := []byte{0x07}
	b = zqic.AppendVarint(b, 100)
	_, _, err = zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseStreamTruncatedStreamID(t *testing.T) {
	_, _, err := zqic.ParseFrame([]byte{0x08}) // no stream ID
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseStreamTruncatedOffset(t *testing.T) {
	// 0x0c: STREAM + OFF (no LEN, no FIN)
	b := []byte{0x0c}
	b = zqic.AppendVarint(b, 4) // stream ID
	_, _, err := zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseStreamTruncatedLength(t *testing.T) {
	// 0x0a: STREAM + LEN (no OFF, no FIN)
	b := []byte{0x0a}
	b = zqic.AppendVarint(b, 4)
	_, _, err := zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseOneVarintTruncated(t *testing.T) {
	_, _, err := zqic.ParseFrame([]byte{0x10}) // MAX_DATA, no value
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseTwoVarintTruncatedSecond(t *testing.T) {
	b := []byte{0x11}
	b = zqic.AppendVarint(b, 4)
	_, _, err := zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}

	_, _, err = zqic.ParseFrame([]byte{0x11})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseNewConnectionIDTruncated(t *testing.T) {
	_, _, err := zqic.ParseFrame([]byte{0x18})
	if err == nil {
		t.Fatal("expected error")
	}

	b := []byte{0x18}
	b = zqic.AppendVarint(b, 1)
	_, _, err = zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}

	// Missing CID length byte
	b = []byte{0x18}
	b = zqic.AppendVarint(b, 1)
	b = zqic.AppendVarint(b, 0)
	_, _, err = zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}

	// CID too short
	b = []byte{0x18}
	b = zqic.AppendVarint(b, 1)
	b = zqic.AppendVarint(b, 0)
	b = append(b, 4) // CID len=4
	b = append(b, 0x01, 0x02)
	_, _, err = zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}

	// Reset token too short
	b = []byte{0x18}
	b = zqic.AppendVarint(b, 1)
	b = zqic.AppendVarint(b, 0)
	b = append(b, 4)
	b = append(b, 0x01, 0x02, 0x03, 0x04)
	b = append(b, make([]byte, 10)...) // only 10 bytes, need 16
	_, _, err = zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParsePathChallengeTruncated(t *testing.T) {
	b := []byte{0x1a, 0x01, 0x02} // only 3 bytes, need 8
	_, _, err := zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseConnectionCloseTruncated(t *testing.T) {
	_, _, err := zqic.ParseFrame([]byte{0x1c})
	if err == nil {
		t.Fatal("expected error")
	}

	b := []byte{0x1c}
	b = zqic.AppendVarint(b, 0x07)
	_, _, err = zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}

	b = []byte{0x1c}
	b = zqic.AppendVarint(b, 0x07)
	b = zqic.AppendVarint(b, 0x06)
	_, _, err = zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}

	// Reason length present but data missing
	b = []byte{0x1c}
	b = zqic.AppendVarint(b, 0x07)
	b = zqic.AppendVarint(b, 0x06)
	b = zqic.AppendVarint(b, 100)
	_, _, err = zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseApplicationCloseTruncated(t *testing.T) {
	_, _, err := zqic.ParseFrame([]byte{0x1d})
	if err == nil {
		t.Fatal("expected error")
	}

	b := []byte{0x1d}
	b = zqic.AppendVarint(b, 0x100)
	_, _, err = zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}

	b = []byte{0x1d}
	b = zqic.AppendVarint(b, 0x100)
	b = zqic.AppendVarint(b, 50)
	_, _, err = zqic.ParseFrame(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseLongHeaderSCIDTruncated(t *testing.T) {
	b := []byte{0xc0}
	b = append(b, 0x00, 0x00, 0x00, 0x01)
	b = append(b, 0x00) // DCID len=0
	// SCID len byte missing
	_, _, err := zqic.ParseLongHeader(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseLongHeaderSCIDTooLong(t *testing.T) {
	b := []byte{0xc0}
	b = append(b, 0x00, 0x00, 0x00, 0x01)
	b = append(b, 0x00) // DCID len=0
	b = append(b, 21)   // SCID len > 20
	b = append(b, make([]byte, 21)...)
	_, _, err := zqic.ParseLongHeader(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseLongHeaderSCIDDataTruncated(t *testing.T) {
	b := []byte{0xc0}
	b = append(b, 0x00, 0x00, 0x00, 0x01)
	b = append(b, 0x00) // DCID len=0
	b = append(b, 0x04) // SCID len=4
	b = append(b, 0x01) // only 1 byte
	_, _, err := zqic.ParseLongHeader(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseLongHeaderTokenTruncated(t *testing.T) {
	b := []byte{0xc0}
	b = append(b, 0x00, 0x00, 0x00, 0x01)
	b = append(b, 0x00)           // DCID
	b = append(b, 0x00)           // SCID
	b = zqic.AppendVarint(b, 100) // token length 100
	_, _, err := zqic.ParseLongHeader(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseLongHeaderPayloadLenTruncated(t *testing.T) {
	// 0-RTT packet (no token field)
	b := []byte{0xd0} // long + 0-RTT
	b = append(b, 0x00, 0x00, 0x00, 0x01)
	b = append(b, 0x00) // DCID
	b = append(b, 0x00) // SCID
	// No payload length
	_, _, err := zqic.ParseLongHeader(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseLongHeaderDCIDDataTruncated(t *testing.T) {
	b := []byte{0xc0}
	b = append(b, 0x00, 0x00, 0x00, 0x01)
	b = append(b, 0x08)       // DCID len=8
	b = append(b, 0x01, 0x02) // only 2 bytes
	_, _, err := zqic.ParseLongHeader(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseLongHeaderDCIDLenMissing(t *testing.T) {
	b := []byte{0xc0}
	b = append(b, 0x00, 0x00, 0x00, 0x01)
	_, _, err := zqic.ParseLongHeader(b)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestParseShortHeaderCIDTooLong(t *testing.T) {
	_, _, err := zqic.ParseShortHeader(make([]byte, 30), 21)
	if err == nil {
		t.Fatal("expected CID length error")
	}
}

func TestParseLongHeaderInitialTokenLenTruncated(t *testing.T) {
	b := []byte{0xc0}
	b = append(b, 0x00, 0x00, 0x00, 0x01)
	b = append(b, 0x00) // DCID
	b = append(b, 0x00) // SCID
	// Initial packet, no token length varint
	_, _, err := zqic.ParseLongHeader(b)
	if err == nil {
		t.Fatal("expected error")
	}
}
