// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
)

var openingSigSchemes = []tls.SignatureScheme{
	tls.ECDSAWithP256AndSHA256, tls.Ed25519, tls.ECDSAWithP384AndSHA384, tls.ECDSAWithP521AndSHA512,
	tls.PSSWithSHA256, tls.PSSWithSHA384, tls.PSSWithSHA512,
	// TLS 1.3 permits PKCS #1 v1.5 for signatures in the X.509 chain.
	tls.PKCS1WithSHA256, tls.PKCS1WithSHA384, tls.PKCS1WithSHA512,
}

func tlsSignatureHash(scheme tls.SignatureScheme) crypto.Hash {
	switch scheme {
	case tls.ECDSAWithP256AndSHA256, tls.PSSWithSHA256:
		return crypto.SHA256
	case tls.ECDSAWithP384AndSHA384, tls.PSSWithSHA384:
		return crypto.SHA384
	case tls.ECDSAWithP521AndSHA512, tls.PSSWithSHA512:
		return crypto.SHA512
	}
	return 0 // Ed25519 signs the message itself.
}

func tlsKeySupports(key crypto.PublicKey, scheme tls.SignatureScheme) bool {
	switch key := key.(type) {
	case *ecdsa.PublicKey:
		return key.Curve == elliptic.P256() && scheme == tls.ECDSAWithP256AndSHA256 ||
			key.Curve == elliptic.P384() && scheme == tls.ECDSAWithP384AndSHA384 ||
			key.Curve == elliptic.P521() && scheme == tls.ECDSAWithP521AndSHA512
	case ed25519.PublicKey:
		return scheme == tls.Ed25519
	case *rsa.PublicKey:
		return key.N.BitLen() <= 8192 &&
			(scheme == tls.PSSWithSHA256 || scheme == tls.PSSWithSHA384 || scheme == tls.PSSWithSHA512)
	}
	return false
}

func prepareTLSCertificate(cert *tls.Certificate) error {
	if len(cert.Certificate) == 0 || len(cert.Certificate) > maxTLSChain {
		return errOpeningPolicy
	}
	chain := make([][]byte, len(cert.Certificate))
	size := 4 // empty request context and certificate_list length
	for i, der := range cert.Certificate {
		if len(der) == 0 || len(der) > maxTLSCertificate-size-5 {
			return errOpeningPolicy
		}
		size += len(der) + 5
		chain[i] = bytes.Clone(der)
	}
	leaf, err := x509.ParseCertificate(chain[0])
	if err != nil {
		return err
	}
	if leaf.KeyUsage != 0 && leaf.KeyUsage&x509.KeyUsageDigitalSignature == 0 {
		return errOpeningPolicy
	}
	switch key := cert.PrivateKey.(type) {
	case *ecdsa.PrivateKey:
		if key == nil || key.D == nil || key.X == nil || key.Y == nil || !key.PublicKey.Equal(leaf.PublicKey) {
			return errOpeningPolicy
		}
		raw, err := key.Bytes()
		if err != nil {
			return errOpeningPolicy
		}
		owned, err := ecdsa.ParseRawPrivateKey(key.Curve, raw)
		clear(raw)
		if err != nil || !owned.PublicKey.Equal(leaf.PublicKey) {
			return errOpeningPolicy
		}
		cert.PrivateKey = owned
	case ed25519.PrivateKey:
		if len(key) != ed25519.PrivateKeySize {
			return errOpeningPolicy
		}
		owned := ed25519.NewKeyFromSeed(key[:ed25519.SeedSize])
		if !owned.Equal(key) || !owned.Public().(ed25519.PublicKey).Equal(leaf.PublicKey) {
			clear(owned)
			return errOpeningPolicy
		}
		cert.PrivateKey = owned
	default:
		return errOpeningPolicy
	}
	*cert = tls.Certificate{Certificate: chain, PrivateKey: cert.PrivateKey, Leaf: leaf,
		SupportedSignatureAlgorithms: slices.Clone(cert.SupportedSignatureAlgorithms)}
	return nil
}

func signingScheme(cert *tls.Certificate, peer []tls.SignatureScheme) tls.SignatureScheme {
	for _, scheme := range peer {
		if tlsKeySupports(cert.Leaf.PublicKey, scheme) && (cert.SupportedSignatureAlgorithms == nil ||
			slices.Contains(cert.SupportedSignatureAlgorithms, scheme)) {
			return scheme
		}
	}
	return 0
}

func (q *openingTLS) serverCertificate(name string, schemes []tls.SignatureScheme) (*tls.Certificate, tls.SignatureScheme) {
	var fallback *tls.Certificate
	var first tls.SignatureScheme
	for i := range q.config.Certificates {
		cert := &q.config.Certificates[i]
		scheme := signingScheme(cert, schemes)
		if scheme == 0 {
			continue
		}
		if name == "" || cert.Leaf.VerifyHostname(name) == nil {
			return cert, scheme
		}
		if fallback == nil {
			fallback, first = cert, scheme
		}
	}
	return fallback, first
}

func (q *openingTLS) clientCertificate() (*tls.Certificate, tls.SignatureScheme) {
	for i := range q.config.Certificates {
		cert := &q.config.Certificates[i]
		if scheme := signingScheme(cert, q.request.SignatureSchemes); scheme != 0 && q.request.SupportsCertificate(cert) == nil {
			return cert, scheme
		}
	}
	return nil, 0
}

func (q *openingTLS) certificateRequest() ([]byte, error) {
	ext := tlsExtension(nil, extSignatureAlgorithms, tlsIDVector(2, openingSigSchemes))
	if pool := q.config.ClientCAs; pool != nil {
		var names []byte
		for _, name := range pool.Subjects() {
			if len(names)+len(name)+2 > 65535-len(ext)-6 {
				return nil, errOpeningPolicy
			}
			names = tlsVector(names, 2, name)
		}
		if len(names) != 0 {
			ext = tlsExtension(ext, extCertificateAuthorities, tlsVector(nil, 2, names))
		}
	}
	return tlsMessage(msgCertificateRequest, tlsVector([]byte{0}, 2, ext)), nil
}

func parseTLSCertRequest(body []byte) (*tls.CertificateRequestInfo, error) {
	r := tlsCursor{b: body}
	context := r.vector(1)
	data := r.vector(2)
	if !r.done() {
		return nil, alertDecode
	}
	if len(context) != 0 {
		return nil, alertIllegalParameter
	}
	exts, err := parseTLSExtensions(data)
	if err != nil {
		return nil, err
	}
	schemes, err := tlsExtensionIDs[tls.SignatureScheme](exts, extSignatureAlgorithms, 2)
	if err != nil {
		return nil, err
	}
	req := &tls.CertificateRequestInfo{Version: tls.VersionTLS13, SignatureSchemes: schemes}
	if authorities, ok := exts.get(extCertificateAuthorities); ok {
		list, err := tlsList(authorities, 2)
		if err != nil {
			return nil, err
		}
		r = tlsCursor{b: list}
		for len(r.b) != 0 {
			name := r.vector(2)
			if r.bad || len(name) == 0 {
				return nil, alertDecode
			}
			req.AcceptableCAs = append(req.AcceptableCAs, name)
		}
	}
	return req, nil
}

func (q *openingTLS) signedTranscript(signer Role, scheme tls.SignatureScheme) []byte {
	msg := bytes.Repeat([]byte{' '}, 64)
	if signer == ClientRole {
		msg = append(msg, "TLS 1.3, client CertificateVerify"...)
	} else {
		msg = append(msg, "TLS 1.3, server CertificateVerify"...)
	}
	msg = q.transcript.Sum(append(msg, 0))
	if h := tlsSignatureHash(scheme); h != 0 {
		hash := h.New()
		hash.Write(msg)
		return hash.Sum(nil)
	}
	return msg
}

func (q *openingTLS) writeCertificate(cert *tls.Certificate, scheme tls.SignatureScheme) error {
	var chain []byte
	if cert != nil {
		for _, der := range cert.Certificate {
			chain = tlsVector(chain, 3, der)
			chain = append(chain, 0, 0) // No per-certificate extensions were negotiated.
		}
	}
	q.writeHandshake(tlsMessage(msgCertificate, tlsVector([]byte{0}, 3, chain)))
	if cert == nil {
		return nil
	}
	msg := q.signedTranscript(q.role, scheme)
	// Static Ed25519 and RFC 6979 ECDSA signatures both use no owner entropy.
	sig, err := cert.PrivateKey.(crypto.Signer).Sign(nil, msg, tlsSignatureHash(scheme))
	if err != nil {
		return fmt.Errorf("%w: %w", alertInternal, err)
	}
	body := tlsVector(binary.BigEndian.AppendUint16(nil, uint16(scheme)), 2, sig)
	q.writeHandshake(tlsMessage(msgCertificateVerify, body))
	return nil
}

func (q *openingTLS) receiveCertificate(msg []byte, active func() bool) error {
	r := tlsCursor{b: msg[4:]}
	context := r.vector(1)
	list := r.vector(3)
	if !r.done() {
		return alertDecode
	}
	if len(context) != 0 {
		return alertIllegalParameter
	}
	var certs []*x509.Certificate
	r = tlsCursor{b: list}
	for len(r.b) != 0 {
		der := r.vector(3)
		extensions := r.vector(2)
		if r.bad || len(der) == 0 || len(certs) == maxTLSChain {
			return alertDecode
		}
		if len(extensions) != 0 {
			return alertUnsupportedExt
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			return fmt.Errorf("%w: %w", alertBadCertificate, err)
		}
		certs = append(certs, cert)
	}
	q.transcript.Write(msg)
	if len(certs) == 0 {
		if q.role == ClientRole {
			return alertBadCertificate
		}
		if q.config.ClientAuth == tls.RequireAnyClientCert || q.config.ClientAuth == tls.RequireAndVerifyClientCert {
			return alertCertificateRequired
		}
		q.phase = tlsWantFinished
		return nil
	}
	leaf := certs[0]
	if leaf.KeyUsage != 0 && leaf.KeyUsage&x509.KeyUsageDigitalSignature == 0 {
		return alertBadCertificate
	}
	if q.role == ClientRole || q.config.ClientAuth >= tls.VerifyClientCertIfGiven {
		// Both the clock and a trust-pool constraint can retire this opening.
		now := q.config.Time()
		if !active() {
			return errOpeningWithdrawn
		}
		if now.IsZero() {
			return errOpeningPolicy
		}
		opts := x509.VerifyOptions{Roots: q.config.RootCAs, DNSName: q.config.ServerName, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			CurrentTime: now, Intermediates: x509.NewCertPool()}
		if q.role == ServerRole {
			opts.Roots, opts.DNSName, opts.KeyUsages[0] = q.config.ClientCAs, "", x509.ExtKeyUsageClientAuth
		}
		for _, cert := range certs[1:] {
			opts.Intermediates.AddCert(cert)
		}
		chains, err := leaf.Verify(opts)
		if !active() {
			return errOpeningWithdrawn
		}
		if err != nil {
			alert := alertBadCertificate
			var ca x509.UnknownAuthorityError
			var invalid x509.CertificateInvalidError
			switch {
			case errors.As(err, &ca):
				alert = alertUnknownCA
			case errors.As(err, &invalid) && invalid.Reason == x509.Expired:
				alert = alertExpired
			}
			return fmt.Errorf("%w: %w", alert, err)
		}
		q.state.VerifiedChains = chains
	}
	q.state.PeerCertificates = certs
	q.phase = tlsWantCertVerify
	return nil
}

func (q *openingTLS) verifySignature(body []byte) error {
	r := tlsCursor{b: body}
	scheme := tls.SignatureScheme(r.number(2))
	sig := r.vector(2)
	if !r.done() || len(sig) == 0 {
		return alertDecode
	}
	peer := ClientRole
	if q.role == ClientRole {
		peer = ServerRole
	}
	key := q.state.PeerCertificates[0].PublicKey
	if !tlsKeySupports(key, scheme) {
		return alertIllegalParameter
	}
	msg := q.signedTranscript(peer, scheme)
	switch key := key.(type) {
	case ed25519.PublicKey:
		if ed25519.Verify(key, msg, sig) {
			return nil
		}
	case *ecdsa.PublicKey:
		if ecdsa.VerifyASN1(key, msg, sig) {
			return nil
		}
	case *rsa.PublicKey:
		if rsa.VerifyPSS(key, tlsSignatureHash(scheme), msg, sig, &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash}) == nil {
			return nil
		}
	}
	return alertDecrypt
}
