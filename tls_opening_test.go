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
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math/big"
	"testing"
	"time"
)

func activeTLSExchange() bool { return true }

func openingTLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return openingConfigWithKey(t, key)
}

func openingConfigWithKey(t *testing.T, key crypto.Signer) *tls.Config {
	t.Helper()
	now := time.Now()
	template := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"urex.test"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	return &tls.Config{MinVersion: tls.VersionTLS13, Time: func() time.Time { return now }, RootCAs: roots, ClientCAs: roots,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, ClientAuth: tls.RequireAndVerifyClientCert,
		CurvePreferences: []tls.CurveID{tls.X25519}, ServerName: "urex.test", NextProtos: []string{"urex-test"}, SessionTicketsDisabled: true}
}

func TestOpeningTLSPeerCertificates(t *testing.T) {
	local := openingTLSConfig(t)
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	remote := openingConfigWithKey(t, key)
	local.RootCAs, local.ClientCAs, remote.RootCAs, remote.ClientCAs = remote.RootCAs, remote.ClientCAs, local.RootCAs, local.ClientCAs
	for _, role := range []Role{ClientRole, ServerRole} {
		q, _, err := runTLSExchange(t, role, local.Clone(), remote.Clone(), 0)
		if err != nil || len(q.state.VerifiedChains) != 1 || q.state.PeerCertificates[0].PublicKeyAlgorithm != x509.RSA {
			t.Fatalf("role %v, peer certificate: %v", role, err)
		}
	}
	for _, policy := range []tls.ClientAuthType{tls.RequestClientCert, tls.RequireAnyClientCert} {
		server := local.Clone()
		server.ClientAuth, server.ClientCAs = policy, nil
		q, _, err := runTLSExchange(t, ServerRole, server, remote.Clone(), 0)
		if err != nil {
			t.Fatal(policy, err)
		}
		if len(q.state.PeerCertificates) != 1 || !bytes.Equal(q.state.PeerCertificates[0].Raw, remote.Certificates[0].Certificate[0]) ||
			len(q.state.VerifiedChains) != 0 {
			t.Fatalf("%v: expected the presented RSA leaf and no verified chain", policy)
		}
	}
	local.ClientAuth = tls.VerifyClientCertIfGiven
	remote.Certificates = nil
	q, _, err := runTLSExchange(t, ServerRole, local.Clone(), remote.Clone(), 0)
	if err != nil || len(q.state.PeerCertificates) != 0 || len(q.state.VerifiedChains) != 0 {
		t.Fatalf("optional client identity: %v", err)
	}
	local.ClientAuth = tls.RequireAndVerifyClientCert
	_, _, err = runTLSExchange(t, ServerRole, local.Clone(), remote.Clone(), 0)
	if !errors.Is(err, alertCertificateRequired) {
		t.Fatal("missing required client certificate", err)
	}
}

func TestOpeningTLSPreparedCredentials(t *testing.T) {
	cfg := openingTLSConfig(t)
	key := cfg.Certificates[0].PrivateKey.(*ecdsa.PrivateKey)
	cfg.CurvePreferences = []tls.CurveID{}
	q, err := prepareTLS(ServerRole, cfg.Clone())
	if err != nil {
		t.Fatal(err)
	}
	defer q.close()
	cfg.NextProtos[0] = "updated"
	key.D.SetInt64(1)
	cfg.Certificates[0].Certificate[0][0] ^= 1
	owned := &q.config.Certificates[0]
	signer := owned.PrivateKey.(*ecdsa.PrivateKey)
	if signer.D.Cmp(key.D) == 0 || !signer.PublicKey.Equal(owned.Leaf.PublicKey) || q.config.NextProtos[0] != "urex-test" ||
		owned.Certificate[0][0] == cfg.Certificates[0].Certificate[0][0] || q.config.CurvePreferences[0] != tls.X25519 {
		t.Fatal("preparation did not take an independent credential and policy snapshot")
	}
	cert := *owned
	for _, bad := range []*ecdsa.PrivateKey{nil, {}, key} {
		cert.PrivateKey = bad
		if err := prepareTLSCertificate(&cert); !errors.Is(err, errOpeningPolicy) {
			t.Fatal("incomplete or mismatched signing key", err)
		}
	}
	_, ed, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert = openingConfigWithKey(t, ed).Certificates[0]
	ed[0] ^= 1
	if err := prepareTLSCertificate(&cert); !errors.Is(err, errOpeningPolicy) {
		t.Fatal("inconsistent Ed25519 seed and public key", err)
	}
}

func TestOpeningTLSPostHandshake(t *testing.T) {
	// Ticket lifetime, age_add, empty nonce, and a one-byte ticket.
	prefix := []byte{0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 1, 't'}
	for _, tc := range []struct {
		name string
		ext  []byte
		want error
	}{
		{"ordinary ticket", nil, nil},
		{"QUIC 0-RTT ticket", tlsExtension(nil, extEarlyData, []byte{255, 255, 255, 255}), nil},
		{"TLS record byte count", tlsExtension(nil, extEarlyData, []byte{0, 0, 0, 1}), TransportCloseError{Code: ProtocolViolation}},
		{"bad extension length", tlsExtension(nil, extEarlyData, []byte{0}), alertDecode},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := openingTLS{role: ClientRole, phase: tlsEstablished}
			ticket := tlsMessage(msgNewSessionTicket, tlsVector(bytes.Clone(prefix), 2, tc.ext))
			if err := q.handleData(tls.QUICEncryptionLevelApplication, ticket, activeTLSExchange); !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
			if q.nextEvent().Kind != tls.QUICNoEvent {
				t.Fatal("ticket published a second establishment event")
			}
		})
	}
	q := openingTLS{role: ClientRole, phase: tlsEstablished}
	if err := q.handleData(tls.QUICEncryptionLevelApplication, tlsMessage(24, []byte{0}), activeTLSExchange); !errors.Is(err, alertUnexpectedMessage) {
		t.Fatal("TLS KeyUpdate on QUIC", err)
	}
	if err := q.handleData(tls.QUICEncryptionLevelHandshake, tlsMessage(msgNewSessionTicket, nil), activeTLSExchange); !errors.Is(err, alertUnexpectedMessage) {
		t.Fatal("post-handshake message at Handshake level", err)
	}
}

func TestOpeningTLSRetryOffers(t *testing.T) {
	modes := tlsExt{extPSKModes, []byte{1, 1}}
	early := tlsExt{extEarlyData, nil}
	makeOffer := func(identities ...byte) tlsExt {
		var ids, binders []byte
		for _, id := range identities {
			ids = append(ids, 0, 1, id, 0, 0, 0, 1)
			size := 32
			if id == 'b' {
				size = 48
			}
			binders = tlsVector(binders, 1, make([]byte, size))
		}
		return tlsExt{extPreSharedKey, tlsVector(tlsVector(nil, 2, ids), 2, binders)}
	}
	first := makeOffer('a', 'b')
	psks, err := parseOfferedPSKs(tlsExtensions{modes, early, first})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		ids   string
		valid bool
	}{{"ab", true}, {"a", true}, {"b", false}, {"ba", false}, {"ac", false}, {"", false}} {
		var after []offeredPSK
		if tc.ids != "" {
			after, err = parseOfferedPSKs(tlsExtensions{modes, makeOffer([]byte(tc.ids)...)})
			if err != nil {
				t.Fatal(err)
			}
		}
		if validRetryPSKs(psks, after, 32) != tc.valid {
			t.Fatalf("SHA-256 retry with identities %q", tc.ids)
		}
	}
	for _, exts := range []tlsExtensions{{first}, {early}, {first, modes}, {modes, makeOffer()}, {modes, {extPreSharedKey, first.data[:len(first.data)-1]}}} {
		if _, err := parseOfferedPSKs(exts); err == nil {
			t.Fatal("accepted malformed PSK offer")
		}
	}
}

func TestOpeningTLSMessageBounds(t *testing.T) {
	for _, tc := range []struct {
		kind  byte
		limit int
	}{{msgCertificate, maxTLSCertificate}, {msgClientHello, maxTLSMessage}} {
		for _, size := range []int{tc.limit, tc.limit + 1} {
			q := openingTLS{phase: tlsWantClientHello}
			err := q.handleData(tls.QUICEncryptionLevelInitial, []byte{tc.kind, byte(size >> 16), byte(size >> 8), byte(size)}, activeTLSExchange)
			if size == tc.limit && (err != nil || len(q.partial) != 4) || size > tc.limit && !errors.Is(err, alertDecode) {
				t.Fatalf("kind %d body size %d: %v", tc.kind, size, err)
			}
		}
	}
}

func TestOpeningTLSWithStandardPeer(t *testing.T) {
	cfg := openingTLSConfig(t)
	for _, test := range []struct {
		name  string
		role  Role
		retry bool
	}{
		{"client", ClientRole, false}, {"server", ServerRole, false},
		{"client group retry", ClientRole, true}, {"server group retry", ServerRole, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			local, peer := cfg.Clone(), cfg.Clone()
			if test.retry {
				if test.role == ClientRole {
					local.CurvePreferences = []tls.CurveID{tls.CurveP256, tls.X25519}
				} else {
					local.CurvePreferences = []tls.CurveID{tls.CurveP256}
					peer.CurvePreferences = []tls.CurveID{tls.X25519, tls.CurveP256}
				}
			}
			owner, std, err := runTLSExchange(t, test.role, local, peer, 0)
			if err != nil {
				t.Fatal(err)
			}
			if owner.phase != tlsEstablished || !std.HandshakeComplete || std.HelloRetryRequest != test.retry ||
				len(owner.state.VerifiedChains) != 1 || len(std.VerifiedChains) != 1 || owner.state.NegotiatedProtocol != std.NegotiatedProtocol ||
				owner.state.CipherSuite != std.CipherSuite || owner.state.CurveID != std.CurveID {
				t.Fatalf("negotiated suite %#x/%#x, group %v/%v, retry %t/%t", owner.state.CipherSuite, std.CipherSuite, owner.state.CurveID, std.CurveID, owner.retried, std.HelloRetryRequest)
			}
		})
	}
}

func TestOpeningTLSRequiresPeerProof(t *testing.T) {
	cfg := openingTLSConfig(t)
	for _, role := range []Role{ClientRole, ServerRole} {
		for _, tc := range []struct {
			name   string
			change byte
			want   tls.AlertError
		}{
			{"certificate verify", msgCertificateVerify, alertDecrypt}, {"finished", msgFinished, alertDecrypt},
			{"untrusted chain", 0, alertUnknownCA}, {"expired certificate", 0, alertExpired},
		} {
			name := "client/"
			if role == ServerRole {
				name = "server/"
			}
			t.Run(name+tc.name, func(t *testing.T) {
				local := cfg.Clone()
				switch tc.name {
				case "untrusted chain":
					local.RootCAs, local.ClientCAs = x509.NewCertPool(), x509.NewCertPool()
				case "expired certificate":
					local.Time = func() time.Time { return cfg.Time().Add(2 * time.Hour) }
				}
				q, _, err := runTLSExchange(t, role, local, cfg.Clone(), tc.change)
				var alert tls.AlertError
				if !errors.As(err, &alert) || alert != tc.want || q.phase == tlsEstablished {
					t.Fatal(q.phase, err)
				}
			})
		}
	}
}

// Deliver CRYPTO in short chunks. Compare the exact read/write secrets
// and parameters that each TLS implementation gave its QUIC owner.
func runTLSExchange(t *testing.T, role Role, local, remote *tls.Config, change byte) (*openingTLS, tls.ConnectionState, error) {
	t.Helper()
	q, err := prepareTLS(role, local)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(q.close)
	config := &tls.QUICConfig{TLSConfig: remote}
	params := [2][]byte{{0, 1, 2}, {3, 4}}
	var offer []byte
	var peer *tls.QUICConn
	if role == ClientRole {
		offer = params[0]
		peer = tls.QUICServer(config)
	} else {
		peer = tls.QUICClient(config)
	}
	t.Cleanup(func() { peer.Close() })
	peer.SetTransportParameters(params[1])
	if err := q.start(offer); err != nil {
		t.Fatal(err)
	}
	if err := peer.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	type secretID struct {
		level  tls.QUICEncryptionLevel
		writer int
	}
	var secrets [2]map[secretID][]byte
	for i := range secrets {
		secrets[i] = make(map[secretID][]byte)
	}
	var gotParams, done [2]bool
	for round := 0; round < 12; round++ {
		progress := false
		for i, next := range []func() tls.QUICEvent{q.nextEvent, peer.NextEvent} {
			for e := next(); e.Kind != tls.QUICNoEvent; e = next() {
				progress = true
				switch e.Kind {
				case tls.QUICErrorEvent:
					return q, tls.ConnectionState{}, e.Err
				case tls.QUICWriteData:
					data := bytes.Clone(e.Data)
					if i == 1 && change != 0 && e.Level == tls.QUICEncryptionLevelHandshake {
						messages := tlsCursor{b: data}
						for len(messages.b) != 0 {
							kind := messages.number(1)
							body := messages.vector(3)
							if messages.bad {
								t.Fatal("incomplete peer write")
							}
							if kind == int(change) {
								body[len(body)-1] ^= 1
							}
						}
					}
					for len(data) != 0 {
						n := min(3, len(data))
						if i == 0 {
							err = peer.HandleData(e.Level, data[:n])
						} else {
							err = q.handleData(e.Level, data[:n], activeTLSExchange)
						}
						if err != nil {
							return q, tls.ConnectionState{}, err
						}
						data = data[n:]
					}
				case tls.QUICSetReadSecret, tls.QUICSetWriteSecret:
					writer := i
					if e.Kind == tls.QUICSetReadSecret {
						writer = 1 - i
					}
					secrets[i][secretID{e.Level, writer}] = bytes.Clone(e.Data)
				case tls.QUICTransportParameters:
					if !bytes.Equal(e.Data, params[1-i]) {
						t.Fatalf("peer parameters %x", e.Data)
					}
					gotParams[i] = true
				case tls.QUICTransportParametersRequired:
					if i != 0 || role != ServerRole || !gotParams[i] {
						t.Fatal("server requested transport parameters before receiving the client offer")
					}
					if err := q.serverFlight(params[i]); err != nil {
						return q, tls.ConnectionState{}, err
					}
				case tls.QUICHandshakeDone:
					if done[i] {
						t.Fatal("duplicate handshake completion", i)
					}
					done[i] = true
				default:
					t.Fatal("unexpected event", e.Kind)
				}
			}
		}
		if !progress {
			break
		}
	}
	if done != [2]bool{true, true} || gotParams != done || len(secrets[0]) != 4 || len(secrets[1]) != 4 {
		t.Fatal("incomplete exchange", done, gotParams)
	}
	for id, s := range secrets[0] {
		if len(s) == 0 || !bytes.Equal(s, secrets[1][id]) {
			t.Fatalf("traffic secret differs at level %v, writer %d", id.level, id.writer)
		}
	}
	return q, peer.ConnectionState(), nil
}
