// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

// Package zqic provides QUIC wire, packet-protection and transport-state
// helpers for Go 1.27 and later.
//
// PacketKeys provides QUIC v1 AES packet protection. ApplicationKeys updates
// 1-RTT keys in both directions from caller-supplied TLS traffic secrets.
//
// For recovery, use one SentPacketTracker per packet-number space.
// LossDetector estimates RTT and identifies lost packets. The caller supplies
// send and feedback events to a NewReno or BBR controller for each path.
package zqic
