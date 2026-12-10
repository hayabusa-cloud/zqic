// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"net/netip"
	"slices"
	"strings"
)

// RFC 8446 section 4.1.3 identifies HelloRetryRequest by its random field.
var tlsRetryRandom = [...]byte{
	0xcf, 0x21, 0xad, 0x74, 0xe5, 0x9a, 0x61, 0x11, 0xbe, 0x1d, 0x8c, 0x02, 0x1e, 0x65, 0xb8, 0x91,
	0xc2, 0xa2, 0x11, 0x16, 0x7a, 0xbb, 0x8c, 0x5e, 0x07, 0x9e, 0x09, 0xe2, 0xc8, 0xa8, 0x33, 0x9c,
}

type tlsOffer struct {
	fixed      []byte
	exts       tlsExtensions
	suites     []uint16
	groups     []tls.CurveID
	shares     map[tls.CurveID][]byte
	signatures []tls.SignatureScheme
	protocols  []string
	psks       []offeredPSK
	name       string
	params     []byte
}

func openingServerName(host string) string {
	host = strings.TrimSuffix(host, ".")
	if _, err := netip.ParseAddr(strings.Trim(host, "[]")); err == nil {
		return ""
	}
	return host
}

func (q *openingTLS) clientHello(cookie []byte) ([]byte, error) {
	cfg := q.config
	body := append([]byte{3, 3}, q.random[:]...)
	body = append(body, 0) // QUIC uses an empty legacy session ID.
	body = append(body, tlsIDVector(2, []uint16{tlsAES128GCM, tlsAES256GCM})...)
	body = append(body, 1, 0)
	var ext []byte
	q.state.ServerName = openingServerName(cfg.ServerName)
	if q.state.ServerName != "" {
		entry := tlsVector([]byte{0}, 2, []byte(q.state.ServerName))
		ext = tlsExtension(ext, extServerName, tlsVector(nil, 2, entry))
	}
	ext = tlsExtension(ext, extSupportedVersions, []byte{2, 3, 4})
	ext = tlsExtension(ext, extSupportedGroups, tlsIDVector(2, cfg.CurvePreferences))
	ext = tlsExtension(ext, extSignatureAlgorithms, tlsIDVector(2, openingSigSchemes))
	group := cfg.CurvePreferences[0]
	if q.retryGroup != 0 {
		group = q.retryGroup
	}
	entry := tlsVector(binary.BigEndian.AppendUint16(nil, uint16(group)), 2, q.keys[group].PublicKey().Bytes())
	ext = tlsExtension(ext, extKeyShare, tlsVector(nil, 2, entry))
	var protos []byte
	for _, p := range cfg.NextProtos {
		protos = tlsVector(protos, 1, []byte(p))
	}
	ext = tlsExtension(ext, extALPN, tlsVector(nil, 2, protos))
	ext = tlsExtension(ext, extQUICParameters, q.clientParams)
	if cookie != nil {
		ext = tlsExtension(ext, extCookie, tlsVector(nil, 2, cookie))
	}
	if len(ext) > 65535 || len(body)+2+len(ext) > maxTLSMessage {
		return nil, alertInternal
	}
	return tlsMessage(msgClientHello, tlsVector(body, 2, ext)), nil
}

func tlsProtocolNames(data []byte) ([]string, error) {
	list, err := tlsList(data, 2)
	if err != nil {
		return nil, err
	}
	r := tlsCursor{b: list}
	var protocols []string
	for len(r.b) != 0 {
		name := r.vector(1)
		if r.bad || len(name) == 0 {
			return nil, alertDecode
		}
		protocols = append(protocols, string(name))
	}
	return protocols, nil
}

func tlsName(data []byte) (string, error) {
	list, err := tlsList(data, 2)
	if err != nil {
		return "", err
	}
	r := tlsCursor{b: list}
	var name string
	var seen [256]bool
	for len(r.b) != 0 {
		kind := r.number(1)
		host := r.vector(2)
		if r.bad || len(host) == 0 {
			return "", alertDecode
		}
		if seen[kind] {
			return "", alertIllegalParameter
		}
		seen[kind] = true
		if kind == 0 {
			name = string(host)
			if strings.HasSuffix(name, ".") || strings.ContainsRune(name, 0) {
				return "", alertIllegalParameter
			}
		}
	}
	return name, nil
}

func tlsExtensionIDs[T ~uint16](exts tlsExtensions, id uint16, width int) ([]T, error) {
	data, ok := exts.get(id)
	if !ok {
		return nil, alertMissingExtension
	}
	body, err := tlsList(data, width)
	if err != nil {
		return nil, err
	}
	return tlsIDs[T](body)
}

func parseTLSOffer(body []byte) (tlsOffer, error) {
	var h tlsOffer
	r := tlsCursor{b: body}
	version := r.number(2)
	r.take(32)
	sessionID := r.vector(1)
	suites := r.vector(2)
	compression := r.vector(1)
	h.fixed = body[:len(body)-len(r.b)]
	extensions := r.vector(2)
	if !r.done() {
		return h, alertDecode
	}
	if len(sessionID) != 0 {
		return h, TransportCloseError{Code: ProtocolViolation}
	}
	if version != tls.VersionTLS12 || !bytes.Equal(compression, []byte{0}) {
		return h, alertIllegalParameter
	}
	var err error
	h.suites, err = tlsIDs[uint16](suites)
	if err != nil {
		return h, err
	}
	h.exts, err = parseTLSExtensions(extensions)
	if err != nil {
		return h, err
	}
	versions, err := tlsExtensionIDs[uint16](h.exts, extSupportedVersions, 1)
	if err != nil {
		return h, err
	}
	if !slices.Contains(versions, tls.VersionTLS13) {
		return h, alertProtocolVersion
	}
	h.groups, err = tlsExtensionIDs[tls.CurveID](h.exts, extSupportedGroups, 2)
	if err != nil {
		return h, err
	}
	h.signatures, err = tlsExtensionIDs[tls.SignatureScheme](h.exts, extSignatureAlgorithms, 2)
	if err != nil {
		return h, err
	}
	protos, ok := h.exts.get(extALPN)
	if !ok {
		return h, alertNoALPN
	}
	h.protocols, err = tlsProtocolNames(protos)
	if err != nil {
		return h, err
	}
	h.params, ok = h.exts.get(extQUICParameters)
	if !ok {
		return h, alertMissingExtension
	}
	if name, ok := h.exts.get(extServerName); ok {
		h.name, err = tlsName(name)
		if err != nil {
			return h, err
		}
	}
	data, ok := h.exts.get(extKeyShare)
	if !ok {
		return h, alertMissingExtension
	}
	r = tlsCursor{b: data}
	entries := r.vector(2) // An empty client share list requests a retry.
	if !r.done() {
		return h, alertDecode
	}
	r = tlsCursor{b: entries}
	h.shares = make(map[tls.CurveID][]byte)
	// RFC 8446 requires a subsequence of supported_groups, in the same order.
	groups := h.groups
	for len(r.b) != 0 {
		id := tls.CurveID(r.number(2))
		share := r.vector(2)
		if r.bad || len(share) == 0 {
			return h, alertDecode
		}
		index := slices.Index(groups, id)
		if index < 0 || h.shares[id] != nil {
			return h, alertIllegalParameter
		}
		groups = groups[index+1:]
		h.shares[id] = share
	}
	h.psks, err = parseOfferedPSKs(h.exts)
	return h, err
}

// A full certificate handshake declines resumption. Across a group retry,
// the client may drop identities whose binder hash cannot use our suite.
type offeredPSK struct {
	identity []byte
	hashSize int
}

func parseOfferedPSKs(exts tlsExtensions) ([]offeredPSK, error) {
	data, offered := exts.get(extPreSharedKey)
	modes, hasModes := exts.get(extPSKModes)
	if hasModes {
		if _, err := tlsList(modes, 1); err != nil {
			return nil, err
		}
	}
	if early, ok := exts.get(extEarlyData); ok {
		if len(early) != 0 {
			return nil, alertDecode
		}
		if !offered {
			return nil, alertIllegalParameter
		}
	}
	if !offered {
		return nil, nil
	}
	if !hasModes {
		return nil, alertMissingExtension
	}
	if exts[len(exts)-1].id != extPreSharedKey {
		return nil, alertIllegalParameter
	}
	r := tlsCursor{b: data}
	ids := tlsCursor{b: r.vector(2)}
	binders := tlsCursor{b: r.vector(2)}
	if !r.done() || len(ids.b) == 0 {
		return nil, alertDecode
	}
	var psks []offeredPSK
	for len(ids.b) != 0 {
		id := ids.vector(2)
		ids.take(4) // The client updates its ticket age after a retry.
		binder := binders.vector(1)
		if ids.bad || len(id) == 0 || binders.bad || len(binder) < 32 {
			return nil, alertDecode
		}
		psks = append(psks, offeredPSK{id, len(binder)})
	}
	if !binders.done() {
		return nil, alertDecode
	}
	return psks, nil
}

func validRetryPSKs(first, second []offeredPSK, hashSize int) bool {
	for _, p := range first {
		if len(second) != 0 && p.hashSize == second[0].hashSize && bytes.Equal(p.identity, second[0].identity) {
			second = second[1:]
		} else if p.hashSize == hashSize {
			return false
		}
	}
	return len(second) == 0
}

// The server sends a group-only retry. Keep a digest of every field that
// must be echoed, including the original order and lengths of extensions.
func (h *tlsOffer) retryDigest() [32]byte {
	digest := sha256.New()
	digest.Write(h.fixed)
	for _, ext := range h.exts {
		switch ext.id {
		case extKeyShare, extEarlyData, extPadding, extPreSharedKey:
			continue
		}
		digest.Write(tlsExtension(nil, ext.id, ext.data))
	}
	var sum [32]byte
	digest.Sum(sum[:0])
	return sum
}

func (q *openingTLS) receiveClientHello(msg []byte) error {
	h, err := parseTLSOffer(msg[4:])
	if err != nil {
		return err
	}
	if _, cookie := h.exts.get(extCookie); cookie {
		return alertIllegalParameter
	}
	suite := uint16(tlsAES128GCM)
	if !slices.Contains(h.suites, suite) {
		suite = tlsAES256GCM
		if !slices.Contains(h.suites, suite) {
			return alertHandshakeFailure
		}
	}
	var group tls.CurveID
	for _, id := range q.config.CurvePreferences {
		if slices.Contains(h.groups, id) && (group == 0 || h.shares[id] != nil) {
			group = id
			if h.shares[id] != nil {
				break
			}
		}
	}
	if group == 0 {
		return alertHandshakeFailure
	}
	if q.retried {
		_, early := h.exts.get(extEarlyData)
		if early || h.retryDigest() != q.retryIdentity || !validRetryPSKs(q.retryPSKs, h.psks, q.suite.secretLen) || group != q.retryGroup ||
			len(h.shares) != 1 || h.shares[group] == nil {
			return alertIllegalParameter
		}
		q.retryPSKs = nil
	} else {
		q.setSuite(suite)
	}
	q.transcript.Write(msg)
	if h.shares[group] == nil {
		q.retried, q.retryGroup, q.retryIdentity = true, group, h.retryDigest()
		q.retryPSKs = h.psks
		q.resetRetryTranscript()
		retry := q.serverHello(group, nil, true)
		q.transcript.Write(retry)
		q.writeTLS(tls.QUICEncryptionLevelInitial, retry)
		return nil
	}
	for _, proto := range q.config.NextProtos {
		if slices.Contains(h.protocols, proto) {
			q.state.NegotiatedProtocol = proto
			break
		}
	}
	if q.state.NegotiatedProtocol == "" {
		return alertNoALPN
	}
	q.state.ServerName = h.name
	q.serverCert, q.serverScheme = q.serverCertificate(h.name, h.signatures)
	if q.serverCert == nil {
		return alertHandshakeFailure
	}
	public := q.keys[group].PublicKey().Bytes()
	hello := q.serverHello(group, public, false)
	q.transcript.Write(hello)
	q.writeTLS(tls.QUICEncryptionLevelInitial, hello)
	if err := q.exchange(group, h.shares[group]); err != nil {
		return err
	}
	// The owner selects the parameters for EncryptedExtensions from this offer.
	q.phase = tlsWantServerParams
	q.events = append(q.events,
		tls.QUICEvent{Kind: tls.QUICTransportParameters, Data: h.params},
		tls.QUICEvent{Kind: tls.QUICTransportParametersRequired})
	return nil
}

func (q *openingTLS) serverHello(group tls.CurveID, public []byte, retry bool) []byte {
	random := q.random[:]
	if retry {
		random = tlsRetryRandom[:]
	}
	body := append([]byte{3, 3}, random...)
	body = append(body, 0)
	body = binary.BigEndian.AppendUint16(body, q.state.CipherSuite)
	body = append(body, 0)
	ext := tlsExtension(nil, extSupportedVersions, []byte{3, 4})
	share := binary.BigEndian.AppendUint16(nil, uint16(group))
	if !retry {
		share = tlsVector(share, 2, public)
	}
	ext = tlsExtension(ext, extKeyShare, share)
	return tlsMessage(msgServerHello, tlsVector(body, 2, ext))
}

func (q *openingTLS) receiveServerHello(msg []byte) error {
	r := tlsCursor{b: msg[4:]}
	legacy := r.number(2)
	random := r.take(32)
	sid := r.vector(1)
	suite := uint16(r.number(2))
	compression := r.number(1)
	extensions := r.vector(2)
	if !r.done() {
		return alertDecode
	}
	if legacy != tls.VersionTLS12 || len(sid) != 0 || compression != 0 ||
		suite != tlsAES128GCM && suite != tlsAES256GCM || q.retried && suite != q.state.CipherSuite {
		return alertIllegalParameter
	}
	exts, err := parseTLSExtensions(extensions)
	if err != nil {
		return err
	}
	retry := bytes.Equal(random, tlsRetryRandom[:])
	for _, e := range exts {
		if e.id != extSupportedVersions && e.id != extKeyShare && !(retry && e.id == extCookie) {
			return alertUnsupportedExt
		}
	}
	version, ok := exts.get(extSupportedVersions)
	if !ok {
		return alertMissingExtension
	}
	if !bytes.Equal(version, []byte{3, 4}) {
		return alertProtocolVersion
	}
	if !q.retried {
		q.setSuite(suite)
		q.transcript.Write(q.firstHello)
		q.firstHello = nil
	}
	share, hasShare := exts.get(extKeyShare)
	if retry {
		if q.retried {
			return alertUnexpectedMessage
		}
		cookie, hasCookie := exts.get(extCookie)
		if hasCookie {
			cookie, err = tlsList(cookie, 2)
			if err != nil {
				return err
			}
		}
		if hasShare {
			if len(share) != 2 {
				return alertDecode
			}
			group := tls.CurveID(binary.BigEndian.Uint16(share))
			if q.keys[group] == nil || group == q.config.CurvePreferences[0] {
				return alertIllegalParameter
			}
			q.retryGroup = group
		} else if !hasCookie {
			return alertIllegalParameter
		}
		q.retried = true
		q.resetRetryTranscript()
		q.transcript.Write(msg)
		hello, err := q.clientHello(cookie)
		if err != nil {
			return err
		}
		q.transcript.Write(hello)
		q.writeTLS(tls.QUICEncryptionLevelInitial, hello)
		return nil
	}
	if !hasShare {
		return alertMissingExtension
	}
	r = tlsCursor{b: share}
	group := tls.CurveID(r.number(2))
	public := r.vector(2)
	if !r.done() || len(public) == 0 {
		return alertDecode
	}
	want := q.config.CurvePreferences[0]
	if q.retryGroup != 0 {
		want = q.retryGroup
	}
	if group != want {
		return alertIllegalParameter
	}
	q.transcript.Write(msg)
	if err := q.exchange(group, public); err != nil {
		return err
	}
	q.phase = tlsWantExtensions
	return nil
}

func (q *openingTLS) receiveExtensions(body []byte) error {
	r := tlsCursor{b: body}
	data := r.vector(2)
	if !r.done() {
		return alertDecode
	}
	exts, err := parseTLSExtensions(data)
	if err != nil {
		return err
	}
	for _, e := range exts {
		switch e.id {
		case extALPN:
			protocols, err := tlsProtocolNames(e.data)
			if err != nil {
				return err
			}
			if len(protocols) != 1 || !slices.Contains(q.config.NextProtos, protocols[0]) {
				return alertIllegalParameter
			}
			q.state.NegotiatedProtocol = protocols[0]
		case extQUICParameters:
			q.events = append(q.events, tls.QUICEvent{Kind: tls.QUICTransportParameters, Data: e.data})
		case extServerName:
			if q.state.ServerName == "" || len(e.data) != 0 {
				return alertIllegalParameter
			}
		case extSupportedGroups:
			if _, err := tlsExtensionIDs[tls.CurveID](exts, e.id, 2); err != nil {
				return err
			}
		default:
			return alertUnsupportedExt
		}
	}
	if q.state.NegotiatedProtocol == "" {
		return alertNoALPN
	}
	if _, ok := exts.get(extQUICParameters); !ok {
		return alertMissingExtension
	}
	return nil
}
