// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"crypto/tls"
	"encoding/binary"
)

// TLS handshake messages and extensions used on QUIC CRYPTO streams.
const (
	msgClientHello         = 1
	msgServerHello         = 2
	msgNewSessionTicket    = 4
	msgEncryptedExtensions = 8
	msgCertificate         = 11
	msgCertificateRequest  = 13
	msgCertificateVerify   = 15
	msgFinished            = 20
	msgMessageHash         = 254

	extServerName             = 0
	extSupportedGroups        = 10
	extSignatureAlgorithms    = 13
	extALPN                   = 16
	extPadding                = 21
	extPreSharedKey           = 41
	extEarlyData              = 42
	extSupportedVersions      = 43
	extCookie                 = 44
	extPSKModes               = 45
	extCertificateAuthorities = 47
	extKeyShare               = 51
	extQUICParameters         = 57
)

const (
	alertUnexpectedMessage   tls.AlertError = 10
	alertHandshakeFailure    tls.AlertError = 40
	alertBadCertificate      tls.AlertError = 42
	alertExpired             tls.AlertError = 45
	alertIllegalParameter    tls.AlertError = 47
	alertUnknownCA           tls.AlertError = 48
	alertDecode              tls.AlertError = 50
	alertDecrypt             tls.AlertError = 51
	alertProtocolVersion     tls.AlertError = 70
	alertInternal            tls.AlertError = 80
	alertMissingExtension    tls.AlertError = 109
	alertUnsupportedExt      tls.AlertError = 110
	alertCertificateRequired tls.AlertError = 116
	alertNoALPN              tls.AlertError = 120
)

// A malformed length consumes the remaining cursor and latches failure. A
// vector's contents are valid only after the enclosing cursor is checked.
type tlsCursor struct {
	b   []byte
	bad bool
}

func (r *tlsCursor) take(n int) []byte {
	if n > len(r.b) || r.bad {
		r.bad, r.b = true, nil
		return nil
	}
	v := r.b[:n]
	r.b = r.b[n:]
	return v
}

func (r *tlsCursor) number(width int) int {
	n := 0
	for _, x := range r.take(width) {
		n = n<<8 | int(x)
	}
	return n
}

func (r *tlsCursor) vector(width int) []byte { return r.take(r.number(width)) }
func (r *tlsCursor) done() bool              { return !r.bad && len(r.b) == 0 }

// All callers bound the payload to the range of its TLS length field.
func tlsVector(dst []byte, width int, data []byte) []byte {
	n := len(data)
	for i := width - 1; i >= 0; i-- {
		dst = append(dst, byte(n>>uint(i*8)))
	}
	return append(dst, data...)
}

func tlsMessage(kind byte, body []byte) []byte { return tlsVector([]byte{kind}, 3, body) }

func tlsExtension(dst []byte, id uint16, body []byte) []byte {
	return tlsVector(binary.BigEndian.AppendUint16(dst, id), 2, body)
}

type tlsExt struct {
	id   uint16
	data []byte
}

type tlsExtensions []tlsExt

func parseTLSExtensions(body []byte) (tlsExtensions, error) {
	r := tlsCursor{b: body}
	var exts tlsExtensions
	seen := make(map[uint16]bool)
	for len(r.b) > 0 {
		id := uint16(r.number(2))
		data := r.vector(2)
		if r.bad {
			return nil, alertDecode
		}
		if seen[id] {
			return nil, alertIllegalParameter
		}
		seen[id] = true
		exts = append(exts, tlsExt{id, data})
	}
	return exts, nil
}

func (exts tlsExtensions) get(id uint16) ([]byte, bool) {
	for _, e := range exts {
		if e.id == id {
			return e.data, true
		}
	}
	return nil, false
}

func tlsList(body []byte, width int) ([]byte, error) {
	r := tlsCursor{b: body}
	list := r.vector(width)
	if !r.done() || len(list) == 0 {
		return nil, alertDecode
	}
	return list, nil
}

func tlsIDs[T ~uint16](data []byte) ([]T, error) {
	if len(data) == 0 || len(data)%2 != 0 {
		return nil, alertDecode
	}
	ids := make([]T, 0, len(data)/2)
	for len(data) != 0 {
		ids = append(ids, T(binary.BigEndian.Uint16(data)))
		data = data[2:]
	}
	return ids, nil
}

func tlsIDVector[T ~uint16](width int, ids []T) []byte {
	b := make([]byte, 0, 2*len(ids))
	for _, id := range ids {
		b = binary.BigEndian.AppendUint16(b, uint16(id))
	}
	return tlsVector(nil, width, b)
}
