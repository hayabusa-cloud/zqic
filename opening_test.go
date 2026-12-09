// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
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
