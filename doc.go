// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

// Package zqic provides QUIC transport for the urex ecosystem on Go 1.27
// and later. On supported Linux architectures, Service opens and drives
// connections on one io_uring-backed UDP socket.
//
// The core wire format follows RFC 9000 (QUIC Transport), RFC 9001
// (QUIC-TLS), and RFC 9002 (Loss Detection and Congestion Control), with
// guarded support for active QUIC extensions. Frame parse and encode helpers
// use caller-owned buffers and keep their verified hot paths allocation-free.
//
// PacketKeys provides QUIC v1 AES packet protection. ApplicationKeys updates
// 1-RTT keys in both directions from caller-supplied TLS traffic secrets.
// PrepareOpening provisions TLS for one Service.Dial or Service.Accept on a
// stack compiler with crypto/tls.QUICConn.PrepareOwner. Endpoint routes established
// connections, validates changes of client UDP port, and schedules addressed
// output and deadlines. Service.Adopt takes an externally authenticated flight
// after its opening packet spaces retire. Service can guard each stream append.
// HandshakeFlight carries Initial and Handshake CRYPTO. ApplicationFlight
// sends and receives protected 1-RTT streams, DATAGRAMs and post-handshake
// CRYPTO. The two flights can share one validated path and settle each send
// against its host result. Conn.Tick serves synchronous plaintext callers.
//
// For recovery, use one SentPacketTracker per packet-number space.
// LossDetector estimates RTT and identifies lost packets. The caller supplies
// send and feedback events to a NewReno or BBR controller for each path.
package zqic
