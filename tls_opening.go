// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"crypto/ecdh"
	"crypto/fips140"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"slices"
)

// PeerState describes a completed TLS 1.3 opening on the urex service.
// PeerCertificates is in wire order, with the peer's leaf first. Each
// VerifiedChains entry starts with that leaf and ends at a configured trust
// anchor. A server that only requests presentation of a client certificate
// can receive PeerCertificates with empty VerifiedChains. Treat both as read-only.
type PeerState struct {
	NegotiatedProtocol string
	ServerName         string
	CipherSuite        uint16
	CurveID            tls.CurveID
	PeerCertificates   []*x509.Certificate
	VerifiedChains     [][]*x509.Certificate
}

var errOpeningPolicy = errors.New("zqic: unsupported TLS opening configuration")
var errOpeningWithdrawn = errors.New("zqic: opening withdrawn during verification")

type tlsPhase uint8

const (
	tlsPrepared tlsPhase = iota
	tlsWantClientHello
	tlsWantServerParams
	tlsWantServerHello
	tlsWantExtensions
	tlsWantRequestOrCert
	tlsWantCertificate
	tlsWantCertVerify
	tlsWantFinished
	tlsEstablished
)

const (
	maxTLSMessage     = 65536
	maxTLSCertificate = 256 * 1024
	maxTLSChain       = 64
)

// The owner feeds complete CRYPTO prefixes. At most one partial message and
// one flight of events are live. No TLS operation schedules independent work.
type openingTLS struct {
	role                                         Role
	config                                       *tls.Config
	phase                                        tlsPhase
	state                                        PeerState
	random                                       [32]byte
	keys                                         map[tls.CurveID]*ecdh.PrivateKey
	clientParams                                 []byte
	serverCert                                   *tls.Certificate
	serverScheme                                 tls.SignatureScheme
	partial                                      []byte
	transcript                                   hash.Hash
	suite                                        packetSuite
	firstHello                                   []byte
	retried                                      bool
	retryIdentity                                [32]byte
	retryPSKs                                    []offeredPSK
	retryGroup                                   tls.CurveID
	clientFinishedKey, serverFinishedKey, master []byte
	request                                      *tls.CertificateRequestInfo
	events                                       []tls.QUICEvent
}

func prepareTLS(role Role, cfg *tls.Config) (*openingTLS, error) {
	if cfg.InsecureSkipVerify || cfg.Time == nil || len(cfg.NextProtos) == 0 ||
		cfg.GetConfigForClient != nil || cfg.GetCertificate != nil || cfg.GetClientCertificate != nil ||
		cfg.VerifyConnection != nil || cfg.VerifyPeerCertificate != nil || cfg.KeyLogWriter != nil ||
		len(cfg.NameToCertificate) != 0 || cfg.EncryptedClientHelloConfigList != nil ||
		cfg.GetEncryptedClientHelloKeys != nil || len(cfg.EncryptedClientHelloKeys) != 0 || cfg.EncryptedClientHelloRejectionVerify != nil ||
		cfg.ClientAuth < tls.NoClientCert || cfg.ClientAuth > tls.RequireAndVerifyClientCert {
		return nil, errOpeningPolicy
	}
	if role == ClientRole && (cfg.RootCAs == nil || cfg.ServerName == "" || len(cfg.ServerName) > 253) ||
		role == ServerRole && (len(cfg.Certificates) == 0 || cfg.ClientAuth >= tls.VerifyClientCertIfGiven && cfg.ClientCAs == nil) {
		return nil, errOpeningPolicy
	}
	// This profile has no FIPS validation of its TLS key schedule.
	if fips140.Enabled() {
		return nil, fmt.Errorf("%w: FIPS 140 mode is enabled", errOpeningPolicy)
	}
	n := 0
	for _, proto := range cfg.NextProtos {
		n += 1 + len(proto)
		if len(proto) == 0 || len(proto) > 255 || n > 65533 {
			return nil, errOpeningPolicy
		}
	}
	cfg.NextProtos = slices.Clone(cfg.NextProtos)
	if cfg.RootCAs != nil {
		cfg.RootCAs = cfg.RootCAs.Clone()
	}
	if cfg.ClientCAs != nil {
		cfg.ClientCAs = cfg.ClientCAs.Clone()
	}
	cfg.Certificates = slices.Clone(cfg.Certificates)
	for i := range cfg.Certificates {
		if err := prepareTLSCertificate(&cfg.Certificates[i]); err != nil {
			return nil, err
		}
	}
	q := &openingTLS{role: role, config: cfg, keys: make(map[tls.CurveID]*ecdh.PrivateKey)}
	if len(cfg.CurvePreferences) == 0 {
		cfg.CurvePreferences = []tls.CurveID{tls.X25519, tls.CurveP256}
	}
	curves := make([]tls.CurveID, 0, 4)
	for _, id := range cfg.CurvePreferences {
		if q.keys[id] != nil {
			continue
		}
		var curve ecdh.Curve
		switch id {
		case tls.X25519:
			curve = ecdh.X25519()
		case tls.CurveP256:
			curve = ecdh.P256()
		case tls.CurveP384:
			curve = ecdh.P384()
		case tls.CurveP521:
			curve = ecdh.P521()
		default:
			return nil, errOpeningPolicy
		}
		key, err := curve.GenerateKey(rand.Reader)
		if err != nil {
			return nil, err
		}
		q.keys[id] = key
		curves = append(curves, id)
	}
	cfg.CurvePreferences = curves
	reader := cfg.Rand
	if reader == nil {
		reader = rand.Reader
	}
	if _, err := io.ReadFull(reader, q.random[:]); err != nil {
		return nil, err
	}
	cfg.Rand = nil
	return q, nil
}

func (q *openingTLS) start(clientParams []byte) error {
	if q.role == ServerRole {
		q.phase = tlsWantClientHello
		return nil
	}
	q.clientParams = clientParams
	q.phase = tlsWantServerHello
	hello, err := q.clientHello(nil)
	if err != nil {
		return err
	}
	q.firstHello = hello
	q.writeTLS(tls.QUICEncryptionLevelInitial, hello)
	return nil
}

func (q *openingTLS) writeTLS(level tls.QUICEncryptionLevel, data []byte) {
	q.events = append(q.events, tls.QUICEvent{Kind: tls.QUICWriteData, Level: level, Data: data})
}

func (q *openingTLS) nextEvent() tls.QUICEvent {
	if len(q.events) == 0 {
		return tls.QUICEvent{}
	}
	e := q.events[0]
	q.events[0] = tls.QUICEvent{}
	q.events = q.events[1:]
	return e
}

func (q *openingTLS) close() {
	clear(q.clientFinishedKey)
	clear(q.serverFinishedKey)
	clear(q.master)
	for _, e := range q.events {
		if e.Kind == tls.QUICSetReadSecret || e.Kind == tls.QUICSetWriteSecret {
			clear(e.Data)
		}
	}
	*q = openingTLS{}
}

func (q *openingTLS) inputLevel() tls.QUICEncryptionLevel {
	switch q.phase {
	case tlsWantClientHello, tlsWantServerHello:
		return tls.QUICEncryptionLevelInitial
	case tlsEstablished:
		return tls.QUICEncryptionLevelApplication
	default:
		return tls.QUICEncryptionLevelHandshake
	}
}

func (q *openingTLS) handleData(level tls.QUICEncryptionLevel, data []byte, active func() bool) error {
	if level != q.inputLevel() {
		return alertUnexpectedMessage
	}
	for len(data) != 0 {
		if len(q.partial) < 4 {
			n := min(4-len(q.partial), len(data))
			q.partial = append(q.partial, data[:n]...)
			data = data[n:]
			if len(q.partial) < 4 {
				return nil
			}
		}
		header := q.partial[:4]
		size := int(header[1])<<16 | int(header[2])<<8 | int(header[3])
		limit := maxTLSMessage
		if header[0] == msgCertificate {
			limit = maxTLSCertificate
		}
		if size > limit {
			return alertDecode
		}
		n := min(4+size-len(q.partial), len(data))
		q.partial = append(q.partial, data[:n]...)
		data = data[n:]
		if len(q.partial) != 4+size {
			return nil
		}
		msg := q.partial
		q.partial = nil
		if err := q.message(msg, active); err != nil {
			return err
		}
		// The final message at this level must end its CRYPTO stream.
		if len(data) != 0 && level != q.inputLevel() {
			return TransportCloseError{Code: ProtocolViolation}
		}
	}
	return nil
}

func (q *openingTLS) message(msg []byte, active func() bool) error {
	kind, body := msg[0], msg[4:]
	switch q.phase {
	case tlsWantClientHello:
		if kind == msgClientHello {
			return q.receiveClientHello(msg)
		}
	case tlsWantServerHello:
		if kind == msgServerHello {
			return q.receiveServerHello(msg)
		}
	case tlsWantExtensions:
		if kind == msgEncryptedExtensions {
			if err := q.receiveExtensions(body); err != nil {
				return err
			}
			q.phase = tlsWantRequestOrCert
			q.transcript.Write(msg)
			return nil
		}
	case tlsWantRequestOrCert:
		if kind == msgCertificateRequest {
			request, err := parseTLSCertRequest(body)
			if err != nil {
				return err
			}
			q.request, q.phase = request, tlsWantCertificate
			q.transcript.Write(msg)
			return nil
		}
		fallthrough
	case tlsWantCertificate:
		if kind == msgCertificate {
			return q.receiveCertificate(msg, active)
		}
	case tlsWantCertVerify:
		if kind == msgCertificateVerify {
			if err := q.verifySignature(body); err != nil {
				return err
			}
			q.transcript.Write(msg)
			q.phase = tlsWantFinished
			return nil
		}
	case tlsWantFinished:
		if kind == msgFinished {
			return q.receiveFinished(msg)
		}
	case tlsEstablished:
		if q.role == ClientRole && kind == msgNewSessionTicket {
			return checkTLSTicket(body)
		}
	}
	return alertUnexpectedMessage
}

func checkTLSTicket(body []byte) error {
	r := tlsCursor{b: body}
	r.take(8)   // lifetime and age_add
	r.vector(1) // nonce
	ticket := r.vector(2)
	ext := r.vector(2)
	if !r.done() || len(ticket) == 0 {
		return alertDecode
	}
	exts, err := parseTLSExtensions(ext)
	if err != nil {
		return err
	}
	if early, ok := exts.get(extEarlyData); ok {
		if len(early) != 4 {
			return alertDecode
		}
		if binary.BigEndian.Uint32(early) != 0xffffffff {
			return TransportCloseError{Code: ProtocolViolation}
		}
	}
	return nil // Tickets are never cached by an opening.
}
