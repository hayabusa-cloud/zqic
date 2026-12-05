// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic_test

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"
	"time"

	"code.hybscloud.com/zqic"
)

func versionHeader(first byte, version uint32, dcid, scid []byte) []byte {
	b := binary.BigEndian.AppendUint32([]byte{first}, version)
	b = append(b, byte(len(dcid)))
	b = append(b, dcid...)
	b = append(b, byte(len(scid)))
	return append(b, scid...)
}

func versionReply(versions ...uint32) []byte {
	b := versionHeader(0x80, 0, []byte("client01"), []byte("server01"))
	for _, v := range versions {
		b = binary.BigEndian.AppendUint32(b, v)
	}
	return b
}

func TestWriteVersionNegotiation(t *testing.T) {
	const offered = uint32(0x5a4a3a2a)
	for _, lens := range [][2]int{{0, 0}, {0, 255}, {255, 0}, {1, 21}, {255, 255}} {
		dcid := bytes.Repeat([]byte{0x86}, lens[0])
		scid := bytes.Repeat([]byte{0x97}, lens[1])
		header := versionHeader(0xb3, offered, dcid, scid)
		for _, offsets := range [][2]int{{0, 0}, {0, 7}, {11, 0}, {0, 1200}} {
			var backing [1800]byte
			in := backing[offsets[0]:][:1200]
			copy(in, header)
			dst := backing[offsets[1]:]
			want := versionHeader(0xc0, 0, scid, dcid)
			size := len(want) + 8
			saved := backing
			if b, err := zqic.WriteVersionNegotiation(dst[:size-1], in); err != io.ErrShortBuffer || b != nil || backing != saved {
				t.Fatal("short destination", lens, offsets, err)
			}
			reply, err := zqic.WriteVersionNegotiation(dst[:size], in)
			if err != nil || len(reply) != size || cap(reply) != size || &reply[0] != &dst[0] ||
				reply[0]&0xc0 != 0xc0 || !bytes.Equal(reply[1:len(want)], want[1:]) || binary.BigEndian.Uint32(reply[len(want):]) != zqic.Version1 {
				t.Fatal("invariant reply", lens, offsets, err)
			}
			if grease := binary.BigEndian.Uint32(reply[size-4:]); grease&0x0f0f0f0f != 0x0a0a0a0a || grease == offered {
				t.Fatalf("unexpected reserved version %x", grease)
			}
		}
	}
	var in, out [1200]byte
	for _, tc := range []struct {
		first byte
		v     uint32
		size  int
	}{{0x80, 2, 0}, {0x80, 2, 1199}, {0x40, 2, 1200}, {0xff, 0, 1200}, {0xc0, zqic.Version1, 1200}} {
		copy(in[:], versionHeader(tc.first, tc.v, nil, nil))
		if b, err := zqic.WriteVersionNegotiation(nil, in[:tc.size]); err != nil || b != nil {
			t.Fatal("unexpected reply", tc, err)
		}
	}
	copy(in[:], versionHeader(0x80, zqic.Version2, nil, nil))
	if n := testing.AllocsPerRun(100, func() {
		if b, err := zqic.WriteVersionNegotiation(out[:], in[:]); err != nil || len(b) != 15 {
			t.Fatal("v2", err)
		}
	}); n != 0 {
		t.Fatalf("version reply allocated %v times", n)
	}
}

func TestVersionNegotiationHostEvidence(t *testing.T) {
	now := time.Unix(100, 0)
	for _, when := range []string{"draft", "published-full", "published-zero", "published-ambiguous", "after-full", "earlier-full", "local-close"} {
		t.Run(when, func(t *testing.T) {
			f, _, _ := clientRetryFixture(t, []byte("token"))
			writeHandshake(t, f, 0, "first")
			var buf [1200]byte
			p, wire := prepareHandshake(t, f, buf[:], now)
			reply := versionReply(zqic.Version2)
			if when == "draft" {
				if err := f.ReceiveVersionNegotiation(reply); err != nil || !p.Eligible() {
					t.Fatal("reply to private ciphertext", err)
				}
			}
			a := publishHandshake(t, p, now)
			switch when {
			case "draft", "after-full", "earlier-full":
				sentHandshake(t, a, len(wire))
				if f.State() != zqic.ConnHandshake {
					t.Fatal("earlier reply bound to a later publication")
				}
				if when == "earlier-full" {
					writeHandshake(t, f, 0, "next")
					p, wire = prepareHandshake(t, f, buf[:], now)
					a = publishHandshake(t, p, now)
				}
				if err := f.ReceiveVersionNegotiation(reply); err != zqic.ErrNoCompatibleVersion {
					t.Fatal("prior full Initial", err)
				}
				if when == "earlier-full" {
					if _, err := a.Release(zqic.DatagramSent, len(wire)); err != zqic.ErrNoCompatibleVersion {
						t.Fatal("retiring later target", err)
					}
				}
			default:
				if err := f.ReceiveVersionNegotiation(reply); err != nil || f.State() != zqic.ConnHandshake {
					t.Fatal("undecided publication", f.State(), err)
				}
				clear(reply)
				if _, ok := f.NextDeadline(); ok {
					t.Fatal("waiting for the target armed a timer")
				}
				switch when {
				case "published-full":
					if _, err := a.Release(zqic.DatagramSent, len(wire)); err != zqic.ErrNoCompatibleVersion {
						t.Fatal(err)
					}
				case "published-zero":
					saved := buf
					retry, err := a.Release(zqic.DatagramUnsent, 0)
					if err != nil || !retry.Eligible() || buf != saved {
						t.Fatal("known zero", err)
					}
					sentHandshake(t, publishHandshake(t, retry, now), len(wire))
					if f.State() != zqic.ConnHandshake {
						t.Fatal("a republished Initial used the earlier reply")
					}
					return
				case "published-ambiguous":
					if _, err := a.Release(zqic.DatagramIndeterminate, 1); err != (zqic.TransportCloseError{Code: zqic.InternalError}) {
						t.Fatal("host failure", err)
					}
					return
				case "local-close":
					if err := f.CloseTransport(zqic.ConnectionRefused, now); err != nil {
						t.Fatal(err)
					}
					sentHandshake(t, a, len(wire))
					if f.State() != zqic.ConnClosing {
						t.Fatal("lost local close")
					}
					return
				}
			}
			if f.State() != zqic.ConnClosed || f.BytesInFlight() != 0 {
				t.Fatal("terminal state", f.State(), f.BytesInFlight())
			}
			if _, n, err := f.Prepare(buf[:], now); err != zqic.ErrNoCompatibleVersion || n != 0 {
				t.Fatal("silent abandonment", n, err)
			}
			if _, err := a.Release(zqic.DatagramSent, len(wire)); err != zqic.ErrInvalidTransition {
				t.Fatal("target released twice", err)
			}
		})
	}
}

func TestVersionNegotiationDiscard(t *testing.T) {
	now := time.Unix(10, 0)
	f, _, _ := clientRetryFixture(t, []byte("token"))
	writeHandshake(t, f, 0, "hello")
	var buf [1200]byte
	p, wire := prepareHandshake(t, f, buf[:], now)
	sentHandshake(t, publishHandshake(t, p, now), len(wire))
	valid := versionReply(zqic.Version2)
	for _, pos := range []int{0, 1, 5, 6, 14, 15} {
		b := bytes.Clone(valid)
		b[pos] ^= 0x80
		if err := f.ReceiveVersionNegotiation(b); err != nil {
			t.Fatalf("changed header byte %d: %v", pos, err)
		}
	}
	for n := range len(valid) {
		if err := f.ReceiveVersionNegotiation(valid[:n]); err != nil {
			t.Fatal("truncated packet", n, err)
		}
	}
	if err := f.ReceiveVersionNegotiation(versionReply(zqic.Version2, zqic.Version1)); err != nil {
		t.Fatal("peer listed the attempted version", err)
	}
	if err := f.ReceiveVersionNegotiation(valid); err != zqic.ErrNoCompatibleVersion {
		t.Fatal("valid reply after discards", err)
	}
	for _, prior := range []string{"Retry", "Initial", "Handshake", "retired Initial"} {
		t.Run(prior, func(t *testing.T) {
			f, integrity, retry := clientRetryFixture(t, []byte("token"))
			writeHandshake(t, f, 0, "hello")
			p, wire := prepareHandshake(t, f, buf[:], now)
			sentHandshake(t, publishHandshake(t, p, now), len(wire))
			switch prior {
			case "Retry":
				if _, key, err := f.ReceiveRetry(retry, integrity); err != nil || key == nil {
					t.Fatal(err)
				}
			case "retired Initial":
				f.DiscardSpace(0)
			default:
				space := zqic.PNSpaceInitial
				if prior == "Handshake" {
					space = zqic.PNSpaceHandshake
				}
				if err := f.Receive(space, 0, []byte{byte(zqic.FramePing)}, now); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.ReceiveVersionNegotiation(valid); err != nil || f.State() != zqic.ConnHandshake {
				t.Fatal("stale reply", err)
			}
		})
	}
}

func TestApplicationAuthenticatedVersion(t *testing.T) {
	for _, role := range []zqic.Role{zqic.ClientRole, zqic.ServerRole} {
		cfg := appConfig(t, role, appParams(), appParams(), nil)
		cfg.Local.ChosenVersion, cfg.Local.CompatibleVersions = zqic.Version1, []uint32{zqic.Version1}
		cfg.Peer.ChosenVersion, cfg.Peer.CompatibleVersions = zqic.Version2, []uint32{zqic.Version2}
		want := zqic.TransportCloseError{Code: zqic.VersionNegotiationError}
		if _, err := zqic.NewApplicationFlight(cfg); err != want {
			t.Fatal("authenticated version differs from the wire", role, err)
		}
		cfg.Peer.ChosenVersion, cfg.Peer.CompatibleVersions = zqic.Version1, []uint32{zqic.Version1}
		cfg.Local.ChosenVersion = zqic.Version2
		if _, err := zqic.NewApplicationFlight(cfg); err != zqic.ErrTransportParam {
			t.Fatal("local version", err)
		}
		if role == zqic.ClientRole {
			cfg.Local.ChosenVersion, cfg.Local.CompatibleVersions = 0, nil
			if _, err := zqic.NewApplicationFlight(cfg); err != want {
				t.Fatal("server chose a version the client never offered", err)
			}
			cfg.Local.ChosenVersion = zqic.Version1
			if _, err := zqic.NewApplicationFlight(cfg); err != zqic.ErrTransportParam {
				t.Fatal("client's chosen version absent from its own list", err)
			}
			cfg.Local.CompatibleVersions = []uint32{zqic.Version1}
			cfg.Peer.CompatibleVersions = nil // A server can advertise an empty deployed list.
		}
		cfg.Local.ChosenVersion = zqic.Version1
		if _, err := zqic.NewApplicationFlight(cfg); err != nil {
			t.Fatal("corrected handoff using the original keys", err)
		}
	}
}

func TestReservedVersionsAreNeverSelected(t *testing.T) {
	const reserved = 0xfa3a2a1a
	preference := []uint32{0, reserved, zqic.Version2, zqic.Version1}
	p := &zqic.TransportParams{ChosenVersion: zqic.Version1, CompatibleVersions: preference}
	if v := zqic.NegotiateVersion(preference, p); v != zqic.Version2 {
		t.Fatalf("selected %x", v)
	}
	if zqic.IsVersionCompatible(reserved, p) || zqic.IsVersionCompatible(0, p) ||
		zqic.IsVersionCompatible(zqic.Version1, nil) || zqic.NegotiateVersion(preference, nil) != 0 {
		t.Fatal("reserved or absent version information")
	}
	p.CompatibleVersions = []uint32{reserved}
	if v := zqic.NegotiateVersion(preference, p); v != 0 {
		t.Fatalf("selected an unoffered or reserved version %x", v)
	}
	// Only usable versions ranked above v1 can change the verdict on v1.
	const rival, later = 0x10003, 0x10004
	a := []uint32{reserved, zqic.Version2, rival, zqic.Version2, zqic.Version1, later}
	b := []uint32{rival, zqic.Version2, zqic.Version1}
	for mask := range 8 {
		p.CompatibleVersions = []uint32{zqic.Version1, reserved}
		for i, v := range []uint32{zqic.Version2, rival, later} {
			if mask&(1<<i) != 0 {
				p.CompatibleVersions = append(p.CompatibleVersions, v)
			}
		}
		for _, order := range [][]uint32{a, b} {
			if got := zqic.NegotiateVersion(order, p); (got == zqic.Version1) != (mask&3 == 0) {
				t.Fatalf("offer %x, preference %x, selected %x", p.CompatibleVersions, order, got)
			}
		}
	}
}

func TestAuthenticatedVersionCloseOnWire(t *testing.T) {
	now := time.Unix(20, 0)
	for _, role := range []zqic.Role{zqic.ServerRole, zqic.ClientRole} {
		client, server := handshakePeers(t, 32)
		owner, remote := client, server
		peerCID := "server01"
		if role == zqic.ServerRole {
			owner, remote = server, client
			peerCID = "client01"
		}
		owner.f.ValidateAddress()
		cfg := appConfig(t, role, appParams(), appParams(), nil)
		cfg.Handshake = owner.f
		cfg.PeerCID, _ = zqic.NewConnID([]byte(peerCID))
		cfg.Local.ChosenVersion, cfg.Local.CompatibleVersions = zqic.Version1, []uint32{zqic.Version1}
		cfg.Peer.ChosenVersion, cfg.Peer.CompatibleVersions = zqic.Version2, []uint32{zqic.Version2}
		_, err := zqic.NewApplicationFlight(cfg)
		code, ok := err.(zqic.TransportCloseError)
		if !ok || code.Remote || code.Code != 0x11 || owner.f.CloseTransport(code.Code, now) != nil {
			t.Fatal("opening error", role, err)
		}
		var buf [1200]byte
		p, wire := prepareHandshake(t, owner.f, buf[:], now)
		if role == zqic.ServerRole {
			checkOpeningClose(t, wire, remote, code.Code, 0, zqic.PacketInitial, zqic.PacketHandshake)
		} else {
			checkOpeningClose(t, wire, remote, code.Code, 0, zqic.PacketHandshake)
		}
		sentHandshake(t, publishHandshake(t, p, now), len(wire))
	}
}

func TestVersionNegotiationOpeningLifetime(t *testing.T) {
	now := time.Unix(10, 0)
	var buf [1200]byte
	reply := versionReply(zqic.Version2)
	t.Run("unused Handshake space", func(t *testing.T) {
		f, _, _ := clientRetryFixture(t, []byte("token"))
		f.DiscardSpace(zqic.PNSpaceHandshake)
		writeHandshake(t, f, 0, "hello")
		p, wire := prepareHandshake(t, f, buf[:], now)
		sentHandshake(t, publishHandshake(t, p, now), len(wire))
		if err := f.ReceiveVersionNegotiation(reply); err != zqic.ErrNoCompatibleVersion {
			t.Fatal("discarding an unused level invented a peer packet", err)
		}
	})
	t.Run("handoff and Retry while awaiting the target", func(t *testing.T) {
		f, integrity, retry := clientRetryFixture(t, []byte("token"))
		writeHandshake(t, f, 0, "hello")
		p, _ := prepareHandshake(t, f, buf[:], now)
		a := publishHandshake(t, p, now)
		if err := f.ReceiveVersionNegotiation(reply); err != nil {
			t.Fatal(err)
		}
		cfg := appConfig(t, zqic.ClientRole, appParams(), appParams(), nil)
		cfg.PeerCID, _ = zqic.NewConnID([]byte("server01"))
		cfg.Handshake = f
		if _, err := zqic.NewApplicationFlight(cfg); err != zqic.ErrInvalidTransition {
			t.Fatal("handoff bypassed pending input", err)
		}
		if _, key, err := f.ReceiveRetry(retry, integrity); key != nil || err != nil {
			t.Fatal("Retry bypassed pending input", err)
		}
		p, err := a.Release(zqic.DatagramUnsent, 0)
		if err != nil || p.Abandon() != nil {
			t.Fatal(err)
		}
		if _, err := zqic.NewApplicationFlight(cfg); err != nil {
			t.Fatal("retrying the handoff", err)
		}
		if err := f.ReceiveVersionNegotiation(reply); err != nil || f.State() != zqic.ConnEstablished {
			t.Fatal("version reply after handoff", err)
		}
	})
	t.Run("server ignores version replies", func(t *testing.T) {
		_, server := handshakePeers(t, 32)
		server.f.ValidateAddress()
		writeHandshake(t, server.f, 0, "hello")
		p, wire := prepareHandshake(t, server.f, buf[:], now)
		sentHandshake(t, publishHandshake(t, p, now), len(wire))
		b := versionHeader(0x80, 0, []byte("server01"), []byte("client01"))
		if err := server.f.ReceiveVersionNegotiation(binary.BigEndian.AppendUint32(b, zqic.Version2)); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("Handshake-only publication", func(t *testing.T) {
		client, _ := handshakePeers(t, 32)
		writeHandshake(t, client.f, 1, "handshake")
		p, wire := prepareHandshake(t, client.f, buf[:], now)
		a := publishHandshake(t, p, now)
		b := binary.BigEndian.AppendUint32(versionHeader(0x80, 0, []byte("client01"), nil), zqic.Version2)
		if err := client.f.ReceiveVersionNegotiation(b); err != nil {
			t.Fatal(err)
		}
		sentHandshake(t, a, len(wire))
		if err := client.f.ReceiveVersionNegotiation(b); err != nil {
			t.Fatal(err)
		}
	})
}
