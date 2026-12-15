// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// Handler receives transport events on the connection owner for either role.
// A callback must not deliver another packet to the same connection.
// Wait for the current packet input call to return.
type Handler interface {
	// OnConnection is called when a new QUIC connection is established.
	OnConnection(conn *ConnState)
	// OnStream runs once when the peer first names an admitted stream it initiated.
	// If a higher ID opened the stream implicitly, a local StopRead preserves
	// this notification while suppressing delivery of the stream's data.
	// STREAM_DATA_BLOCKED can introduce it before any data arrives.
	// If MAX_STREAM_DATA or STOP_SENDING introduces a bidirectional stream,
	// the grant or stop already applies to replies from this callback.
	// OnStopSending follows if the connection remains open.
	// An owner can grant credit with [ApplicationFlight.RaiseStreamReceiveWindow].
	OnStream(conn *ConnState, streamID StreamID)
	// OnStreamData borrows data until the callback returns. Its capacity is its length.
	OnStreamData(conn *ConnState, streamID StreamID, data []byte, fin bool)
	// OnStreamReset reports a peer reset after any reliable prefix has
	// been delivered. With OnReadable, the reader reports the reset instead.
	OnStreamReset(conn *ConnState, streamID StreamID, errorCode uint64)
	// OnStopSending reports the peer's first request to stop this send direction.
	OnStopSending(conn *ConnState, streamID StreamID, errorCode uint64)
	// OnDatagram borrows one admitted RFC 9221 payload for this call.
	// Its capacity is its length.
	OnDatagram(conn *ConnState, data []byte)
	// OnConnectionClose reports the first close cause. The callback observes
	// ConnClosing for an orderly local close, ConnDraining for a peer close,
	// and ConnClosed for forced termination.
	// The connection's CloseCause identifies the error code space and origin.
	// An attached HandshakeFlight has already retired ordinary output.
	// Closing from a stream callback ends stream delivery immediately.
	// The reason is borrowed for this call with capacity equal to its length.
	OnConnectionClose(conn *ConnState, errCode uint64, reason []byte)
}

// ReceiveFinalSizeHandler is an optional extension of [Handler]. On each
// admitted stream, the owner calls OnReceiveFinalSize once for the first
// valid FIN or reset it receives. The callback runs after that frame's
// other callbacks return and only while the connection remains open.
//
// The size includes undelivered bytes. A gap, a pending readable wait or
// StopRead does not suppress the event. The reliable prefix can still be
// incomplete. If [Conn.H3State] rejects a request, its final size still
// counts against connection credit, but the callback does not run.
type ReceiveFinalSizeHandler interface {
	Handler
	OnReceiveFinalSize(conn *ConnState, id StreamID, size uint64)
}

// ServerHandler is the handler accepted by the server connection helpers.
type ServerHandler interface{ Handler }
