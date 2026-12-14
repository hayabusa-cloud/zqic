// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

// Package zqic runs QUIC connections on the urex event loop. On supported
// Linux architectures, a [Service] shares one io_uring-backed UDP socket
// across connections.
//
// Call [PrepareOpening] with the TLS configuration for one client or server,
// then pass the result to [Service.Dial] or [Service.Accept]. The urex owner
// drives the TLS 1.3 handshake, packet I/O and deadlines. When the local
// handshake completes, OnEstablished receives the negotiated [PeerState]
// and a connection reference. Use [ConnRef.Flight] to open streams or queue
// DATAGRAMs. A client can write at this point.
// [ApplicationFlight.HandshakeConfirmed] reports when the client has
// received confirmation from the server.
// [ApplicationFlight.StreamAvailable] can wake the owner when the peer
// allows another stream of the requested type.
// [ApplicationFlight.SetPeerStreamWindow] controls how many streams the
// peer can keep open in each direction.
// [Service.Append] checks the caller's grant before each write attempt.
//
// [Service.Adopt] takes over an externally authenticated flight on a validated
// path once its opening packet spaces have retired and its last send has
// settled. [Endpoint] routes established connections, validates changes of
// client UDP port and schedules output and deadlines on a shared socket.
//
// The transport follows RFCs 9000, 9001 and 9002 and supports negotiated
// extensions. Frame parsing and encoding use caller-owned buffers, including
// allocation-free paths for ACK frames. [PacketKeys] provides QUIC v1 AES
// protection. [ApplicationKeys] updates 1-RTT keys from directional TLS
// traffic secrets.
// [HandshakeFlight] carries Initial and Handshake CRYPTO. [ApplicationFlight]
// carries protected streams, DATAGRAMs and post-handshake CRYPTO. The flights
// can share a validated path and settle each send against its host result.
// [Conn.Tick] builds plaintext packets for synchronous callers.
//
// For recovery, use one [SentPacketTracker] per packet-number space.
// [LossDetector] estimates RTT and identifies lost packets. Supply send and
// feedback events to a [NewReno] or [BBR] controller for each path.
package zqic
