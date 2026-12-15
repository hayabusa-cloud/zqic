// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"io"
	"math/big"
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func openingCredentials(t testing.TB) *tls.Config {
	t.Helper()
	return openingCredentialsFrom(t, nil)
}

func openingCredentialsFrom(t testing.TB, issuer *tls.Certificate) *tls.Config {
	t.Helper()
	template := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"peer.test"},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}}
	cert := openingCertificate(t, template, issuer)
	if issuer == nil {
		issuer = &cert
	}
	pool := x509.NewCertPool()
	pool.AddCert(issuer.Leaf)
	return &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: pool, ClientCAs: pool,
		ClientAuth: tls.RequireAndVerifyClientCert, ServerName: "peer.test", NextProtos: []string{"zqic-test"}}
}

func openingCertificate(t testing.TB, template *x509.Certificate, issuer *tls.Certificate) tls.Certificate {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template.NotBefore, template.NotAfter = now.Add(-time.Hour), now.Add(time.Hour)
	parent, signer := template, priv
	if issuer != nil {
		parent, signer = issuer.Leaf, issuer.PrivateKey.(ed25519.PrivateKey)
	}
	der, err := x509.CreateCertificate(rand.Reader, template, parent, pub, signer)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv, Leaf: leaf}
}

func TestPrepareOpening(t *testing.T) {
	cfg := zqic.OpeningConfig{TLS: openingCredentials(t)}
	for _, role := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
		cfg.Role = role
		p, err := zqic.PrepareOpening(cfg)
		if err != nil {
			t.Fatal(err)
		}
		alias := *p
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		if err := alias.Close(); err != zqic.ErrInvalidTransition {
			t.Fatal("closed preparation reused", err)
		}
	}
	bad := []zqic.OpeningConfig{{}, {Role: 12, TLS: cfg.TLS}, {TLS: cfg.TLS, CryptoBufferSize: 13}, {TLS: cfg.TLS, LocalCIDLength: 21}, {TLS: cfg.TLS, Timeout: -1}}
	for _, cfg := range bad {
		if p, err := zqic.PrepareOpening(cfg); p != nil || err != zqic.ErrTransportParam {
			t.Fatal(p, err)
		}
	}
}

func TestPrepareOpeningTransportLimits(t *testing.T) {
	p := appParams()
	p.InitialMaxStreamsBidi, p.InitialMaxStreamsUni = zqic.MaxStreamsLimit, zqic.MaxStreamsLimit
	p.ChosenVersion, p.CompatibleVersions = zqic.Version1, []uint32{zqic.Version1}
	cfg := zqic.OpeningConfig{Role: zqic.ClientRole, TLS: openingCredentials(t), Params: &p, StreamBufferSize: 64}
	for _, tc := range []struct {
		name string
		set  func(*zqic.TransportParams)
	}{
		{"stream exceeds window", func(p *zqic.TransportParams) { p.InitialMaxStreamDataUni++ }},
		{"local CID belongs to opening", func(p *zqic.TransportParams) { p.InitialSourceCID = []byte("cid") }},
		{"incompatible version", func(p *zqic.TransportParams) { p.CompatibleVersions = nil }},
		{"connection credit", func(p *zqic.TransportParams) { p.InitialMaxData = zqic.MaxVarint + 1 }},
		{"bidirectional limit", func(p *zqic.TransportParams) { p.InitialMaxStreamsBidi++ }},
		{"unidirectional limit", func(p *zqic.TransportParams) { p.InitialMaxStreamsUni++ }},
		{"minimum ACK delay", func(p *zqic.TransportParams) { p.MinAckDelay = 1000*p.MaxAckDelay + 1 }},
	} {
		bad, params := cfg, p
		tc.set(&params)
		bad.Params = &params
		if o, err := zqic.PrepareOpening(bad); err != zqic.ErrTransportParam || o != nil {
			t.Errorf("%s returned %v, %v", tc.name, o, err)
		}
	}
	o, err := zqic.PrepareOpening(cfg)
	if err != nil {
		t.Fatal("exact limits", err)
	}
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPrepareOpeningTLSProfile(t *testing.T) {
	base := openingCredentials(t)
	for _, tc := range []struct {
		name string
		role zqic.Role
		set  func(*tls.Config)
	}{
		{"TLS 1.2 only", zqic.ClientRole, func(c *tls.Config) { c.MaxVersion = tls.VersionTLS12 }},
		{"no client trust", zqic.ClientRole, func(c *tls.Config) { c.RootCAs = nil }},
		{"no server certificate", zqic.ServerRole, func(c *tls.Config) { c.Certificates = nil }},
		{"no application protocol", zqic.ServerRole, func(c *tls.Config) { c.NextProtos = nil }},
		{"empty protocol", zqic.ClientRole, func(c *tls.Config) { c.NextProtos = []string{""} }},
		{"missing certificate chain", zqic.ServerRole, func(c *tls.Config) { c.Certificates = []tls.Certificate{{}} }},
	} {
		cfg := base.Clone()
		tc.set(cfg)
		if o, err := zqic.PrepareOpening(zqic.OpeningConfig{Role: tc.role, TLS: cfg}); err == nil || o != nil {
			t.Errorf("%s returned %v, %v", tc.name, o, err)
		}
	}
	// An unavailable randomness source fails during preparation, before admission.
	cfg := base.Clone()
	cfg.Rand = io.LimitReader(rand.Reader, 0)
	if o, err := zqic.PrepareOpening(zqic.OpeningConfig{Role: zqic.ClientRole, TLS: cfg}); err != io.EOF || o != nil {
		t.Fatal("random source", o, err)
	}
}
