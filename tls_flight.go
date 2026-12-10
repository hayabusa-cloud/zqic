// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/tls"
)

func (q *openingTLS) setSuite(id uint16) {
	q.state.CipherSuite = id
	q.suite, _ = aesPacketSuite(id) // Both Hello parsers admit only these suites.
	q.transcript = q.suite.hash()
}

func (q *openingTLS) resetRetryTranscript() {
	digest := q.transcript.Sum(nil)
	q.transcript.Reset()
	q.transcript.Write(tlsMessage(msgMessageHash, digest))
}

func (q *openingTLS) nextSecret(secret, input []byte) ([]byte, error) {
	salt, err := expandTLSLabel(q.suite.hash, secret, "derived", q.suite.hash().Sum(nil), q.suite.secretLen)
	if err != nil {
		return nil, err
	}
	defer clear(salt)
	return hkdf.Extract(q.suite.hash, input, salt)
}

// RFC 8446 section 7.1 binds each pair of directional keys to a particular
// transcript prefix. A key event by itself never authorizes an application.
func (q *openingTLS) traffic(secret []byte, clientLabel, serverLabel string, level tls.QUICEncryptionLevel) ([]byte, []byte, error) {
	digest := q.transcript.Sum(nil)
	client, err := expandTLSLabel(q.suite.hash, secret, clientLabel, digest, q.suite.secretLen)
	if err != nil {
		return nil, nil, err
	}
	server, err := expandTLSLabel(q.suite.hash, secret, serverLabel, digest, q.suite.secretLen)
	if err != nil {
		clear(client)
		return nil, nil, err
	}
	read, write := client, server
	if q.role == ClientRole {
		read, write = server, client
	}
	q.events = append(q.events,
		tls.QUICEvent{Kind: tls.QUICSetReadSecret, Level: level, Suite: q.state.CipherSuite, Data: read},
		tls.QUICEvent{Kind: tls.QUICSetWriteSecret, Level: level, Suite: q.state.CipherSuite, Data: write})
	return client, server, nil
}

func (q *openingTLS) exchange(group tls.CurveID, public []byte) error {
	key := q.keys[group]
	q.keys = nil
	peer, err := key.Curve().NewPublicKey(public)
	if err != nil {
		return alertIllegalParameter
	}
	shared, err := key.ECDH(peer)
	if err != nil {
		return alertIllegalParameter
	}
	defer clear(shared)
	q.state.CurveID = group
	zeros := make([]byte, q.suite.secretLen)
	early, err := hkdf.Extract(q.suite.hash, zeros, nil)
	if err != nil {
		return err
	}
	defer clear(early)
	handshake, err := q.nextSecret(early, shared)
	if err != nil {
		return err
	}
	defer clear(handshake)
	client, server, err := q.traffic(handshake, "c hs traffic", "s hs traffic", tls.QUICEncryptionLevelHandshake)
	if err != nil {
		return err
	}
	q.clientFinishedKey, err = expandTLSLabel(q.suite.hash, client, "finished", nil, q.suite.secretLen)
	if err != nil {
		return err
	}
	q.serverFinishedKey, err = expandTLSLabel(q.suite.hash, server, "finished", nil, q.suite.secretLen)
	if err != nil {
		return err
	}
	q.master, err = q.nextSecret(handshake, zeros)
	return err
}

func (q *openingTLS) finished(key []byte) []byte {
	mac := hmac.New(q.suite.hash, key)
	mac.Write(q.transcript.Sum(nil))
	return mac.Sum(nil)
}

func (q *openingTLS) writeHandshake(msg []byte) {
	q.transcript.Write(msg)
	q.writeTLS(tls.QUICEncryptionLevelHandshake, msg)
}

func (q *openingTLS) writeFinished(key []byte) {
	q.writeHandshake(tlsMessage(msgFinished, q.finished(key)))
}

func (q *openingTLS) applicationTraffic() error {
	_, _, err := q.traffic(q.master, "c ap traffic", "s ap traffic", tls.QUICEncryptionLevelApplication)
	clear(q.master)
	q.master = nil
	return err
}

func (q *openingTLS) serverFlight(params []byte) error {
	cert, scheme := q.serverCert, q.serverScheme
	q.serverCert, q.serverScheme = nil, 0
	alpn := tlsVector(nil, 1, []byte(q.state.NegotiatedProtocol))
	ext := tlsExtension(nil, extALPN, tlsVector(nil, 2, alpn))
	ext = tlsExtension(ext, extQUICParameters, params)
	if q.state.ServerName != "" {
		ext = tlsExtension(ext, extServerName, nil)
	}
	if 2+len(ext) > maxTLSMessage {
		return alertInternal
	}
	q.writeHandshake(tlsMessage(msgEncryptedExtensions, tlsVector(nil, 2, ext)))
	q.phase = tlsWantFinished
	if q.config.ClientAuth != tls.NoClientCert {
		request, err := q.certificateRequest()
		if err != nil {
			return err
		}
		q.writeHandshake(request)
		q.phase = tlsWantCertificate
	}
	if err := q.writeCertificate(cert, scheme); err != nil {
		return err
	}
	q.writeFinished(q.serverFinishedKey)
	return q.applicationTraffic()
}

func (q *openingTLS) receiveFinished(msg []byte) error {
	key := q.clientFinishedKey
	if q.role == ClientRole {
		key = q.serverFinishedKey
	}
	if !hmac.Equal(msg[4:], q.finished(key)) {
		return alertDecrypt
	}
	q.transcript.Write(msg)
	if q.role == ClientRole {
		if err := q.applicationTraffic(); err != nil {
			return err
		}
		if q.request != nil {
			cert, scheme := q.clientCertificate()
			if err := q.writeCertificate(cert, scheme); err != nil {
				return err
			}
		}
		q.writeFinished(q.clientFinishedKey)
	}
	clear(q.clientFinishedKey)
	clear(q.serverFinishedKey)
	q.clientFinishedKey, q.serverFinishedKey, q.transcript = nil, nil, nil
	q.request, q.config, q.clientParams = nil, nil, nil
	q.phase = tlsEstablished
	q.events = append(q.events, tls.QUICEvent{Kind: tls.QUICHandshakeDone})
	return nil
}
