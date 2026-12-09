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
	"os"
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func openingCredentials(t *testing.T) *tls.Config {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"peer.test"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}}, RootCAs: pool, ClientCAs: pool,
		ClientAuth: tls.RequireAndVerifyClientCert, ServerName: "peer.test", NextProtos: []string{"zqic-test"}}
}

func hasOwnerTLS() bool {
	_, ok := any(new(tls.QUICConn)).(interface{ PrepareOwner() error })
	return ok
}

func TestPrepareOpening(t *testing.T) {
	cfg := zqic.OpeningConfig{TLS: openingCredentials(t)}
	for _, role := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
		cfg.Role = role
		p, err := zqic.PrepareOpening(cfg)
		if !hasOwnerTLS() {
			if p != nil || err != zqic.ErrOwnerTLS {
				t.Fatal("compiler without prepared TLS", p, err)
			}
			if os.Getenv("ZQIC_REQUIRE_OWNER_TLS") == "1" {
				t.Fatal("the selected stack compiler must provide crypto/tls.QUICConn.PrepareOwner")
			}
			continue
		}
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
