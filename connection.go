// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"time"

	"code.hybscloud.com/iox"
)

// MaxStreamsLimit is the upper bound for MAX_STREAMS values (2^60).
// RFC 9000 §4.6: endpoints MUST NOT exceed this limit.
const MaxStreamsLimit = 1 << 60

const defaultStreamRecvBuffer = 4096

// Conn aggregates all per-connection state: transport state machine,
// streams, flow control, loss detection, congestion control, packet
// building, and scheduling. It is the top-level integration point.
type Conn struct {
	State        ConnState
	Streams      *StreamMap
	FlowCtrl     FlowController
	SendFlowCtrl FlowController
	Loss         LossDetector
	Congestion   *NewReno
	Tracker      SentPacketTracker
	Scheduler    Scheduler
	PNState      PNState
	LocalCIDs    ConnIDSet
	RemoteCIDs   ConnIDSet
	CryptoSt     *CryptoState

	route                                 ConnRef
	extraRoutes                           [len(ConnIDSet{}.ids) - 1]cidRoute
	initiator                             StreamInitiator
	confirmed                             bool
	handler                               Handler
	closeCause                            error
	onReadable                            func(StreamReader)
	onWritable                            func(StreamWriter)
	parkedAppend                          *streamWrite
	nextPN                                int64
	largestAckedPN                        int64
	pathFirstPN                           int64
	oldPathLoss                           map[int64]time.Time // frozen deadlines for outstanding packets on retired paths
	nextLoss                              time.Time
	lossArmed                             bool
	localAckExponent, peerAckExponent     uint8
	localMinAckDelay                      uint32 // microseconds, bounded by the advertised max_ack_delay
	peerMaxAckDelay, localMaxAckDelay     time.Duration
	peerStreamData                        [3]uint64 // bidi_local, bidi_remote, uni in the peer's parameters
	localStreamData                       [3]uint64 // receive windows in our parameter order
	localDatagramLimit, peerDatagramLimit uint64    // complete RFC 9221 frame sizes
	peerReliableReset                     bool
	recvBufferSize                        int
	localActiveCIDLimit                   uint64
	peerOpened                            [2]uint64 // cumulative peer-initiated opens by StreamType
	recvWindow, recvReleased              uint64
	maxDataCarrier                        packetCarrier
	streamCountCarrier                    [2]packetCarrier
	pathLimitCarrier                      packetCarrier
	ownsStreamState                       bool // ApplicationFlight drives every terminal transition
	terminalStreams                       *Stream
	builder                               PacketBuilder
	pktBuf                                [1472]byte // MTU-sized buffer
	pathChallenge                         [8]byte    // pending PATH_CHALLENGE data
	pathValidated                         bool       // set when PATH_RESPONSE matches
	pathPending                           bool       // true when a challenge is outstanding
	localMaxPathID, peerMaxPathID         uint64
	initialPeerPathID                     uint64
	localMaxStreams                       [2]uint64 // issued counts by StreamType
	Token                                 []byte    // NEW_TOKEN from server for 0-RTT resumption

	PathMgr   *PathManager         // optional multipath manager
	Migration *MigrationController // optional migration controller
	AckMgr    *AckManager          // optional ACK frequency manager
	CIDRot    *CIDRotator          // optional CID rotation controller
	AddrObs   *AddressObserver     // optional address discovery observer
	CIDGen    CIDGenerator         // a CIDIssuer can advertise replacements on retirement
	H3State   *H3ConnState         // optional HTTP/3 connection state
}

// NewConn initializes the server helper with symmetric connection-byte and
// stream-count grants, 4096-byte receive windows and zero peer stream-byte grants.
// Use NewConnWithParams for DATAGRAM or reliable reset permission, or when
// the endpoints advertise different stream or byte limits.
func NewConn(handler ServerHandler, initialMaxData uint64, initialMaxStreamsBidi uint64, initialMaxStreamsUni uint64) *Conn {
	c := &Conn{
		handler:             handler,
		initiator:           StreamInitServer,
		Streams:             NewStreamMap(initialMaxStreamsBidi, initialMaxStreamsUni),
		FlowCtrl:            NewFlowController(initialMaxData, 0.5),
		SendFlowCtrl:        NewFlowController(initialMaxData, 0.5),
		Loss:                *NewLossDetector(),
		Congestion:          NewNewReno(),
		PNState:             NewPNState(),
		CryptoSt:            NewCryptoState(4096),
		localActiveCIDLimit: 2,
		peerMaxAckDelay:     25 * time.Millisecond,
		localMaxAckDelay:    25 * time.Millisecond,
		largestAckedPN:      -1,
		localAckExponent:    3, peerAckExponent: 3,
		recvWindow:      min(initialMaxData, uint64(MaxVarint)),
		recvBufferSize:  defaultStreamRecvBuffer,
		localStreamData: [3]uint64{defaultStreamRecvBuffer, defaultStreamRecvBuffer, defaultStreamRecvBuffer},
		localMaxStreams: [2]uint64{initialMaxStreamsBidi, initialMaxStreamsUni},
	}
	c.builder = *NewPacketBuilder(c.pktBuf[:], MaxDatagramSize)
	c.Streams.conn = c
	c.Scheduler.conn = c
	c.Scheduler.recovery = &packetRecovery{fragments: make([]recoveryFrame, 0, maxTrackedPackets)}
	return c
}

// NewConnWithParams initializes the server helper from its advertised parameters
// and authenticated peer parameters. recvBufferSize is the power-of-two capacity
// provisioned per stream. It must cover every advertised stream receive window.
// The owner validates handshake identities and extension eligibility before dispatch.
func NewConnWithParams(handler ServerHandler, local, peer *TransportParams, recvBufferSize int) (*Conn, error) {
	if local == nil || peer == nil || recvBufferSize <= 0 || recvBufferSize&(recvBufferSize-1) != 0 {
		return nil, ErrTransportParam
	}
	for _, tp := range [...]*TransportParams{local, peer} {
		if tp.InitialMaxData > MaxVarint || tp.InitialMaxStreamsBidi > MaxStreamsLimit || tp.InitialMaxStreamsUni > MaxStreamsLimit ||
			tp.InitialMaxPathID > MaxPathIDLimit || tp.MaxDatagramFrameSize > MaxVarint || !tp.validAckDelays() {
			return nil, ErrTransportParam
		}
	}
	if max(local.InitialMaxStreamDataBL, local.InitialMaxStreamDataBR, local.InitialMaxStreamDataUni) > min(uint64(recvBufferSize), uint64(MaxVarint)) {
		return nil, ErrTransportParam
	}
	c := NewConn(handler, local.InitialMaxData, peer.InitialMaxStreamsBidi, peer.InitialMaxStreamsUni)
	c.SendFlowCtrl = NewFlowController(peer.InitialMaxData, 0.5)
	c.localMaxStreams = [2]uint64{local.InitialMaxStreamsBidi, local.InitialMaxStreamsUni}
	c.localStreamData = [3]uint64{local.InitialMaxStreamDataBL, local.InitialMaxStreamDataBR, local.InitialMaxStreamDataUni}
	c.recvBufferSize = recvBufferSize
	c.localMinAckDelay = uint32(local.MinAckDelay)
	c.localMaxAckDelay = time.Duration(local.MaxAckDelay) * time.Millisecond
	if !c.SetPeerStreamDataLimits(peer.InitialMaxStreamDataBL, peer.InitialMaxStreamDataBR, peer.InitialMaxStreamDataUni) ||
		!c.SetACKDelayExponents(local.AckDelayExponent, peer.AckDelayExponent) || !c.SetPeerMaxACKDelay(peer.MaxAckDelay) ||
		!c.SetLocalActiveCIDLimit(local.ActiveCIDLimit) {
		return nil, ErrTransportParam
	}
	c.AckMgr = NewAckManager()
	c.AckMgr.maxAckDelay = c.localMaxAckDelay
	c.localDatagramLimit, c.peerDatagramLimit = local.MaxDatagramFrameSize, peer.MaxDatagramFrameSize
	c.peerReliableReset = peer.ReliableResetEnabled
	if size, ok := c.MaxDatagramPayload(); ok {
		storage := make([]byte, size*len(c.Scheduler.datagrams))
		for i := range c.Scheduler.datagrams {
			c.Scheduler.datagrams[i] = storage[:0:size]
			storage = storage[size:]
		}
	}
	if local.hasPathLimit() && peer.hasPathLimit() {
		c.localMaxPathID, c.peerMaxPathID = local.InitialMaxPathID, peer.InitialMaxPathID
		c.initialPeerPathID = peer.InitialMaxPathID
		c.PathMgr = NewPathManager(c.Congestion)
		c.PathMgr.grants = c
		c.initialPath()
	}
	return c, nil
}

// MaxDatagramPayload returns the largest outgoing payload that can fit the
// peer's DATAGRAM frame limit and a fresh plaintext helper packet. A peer
// limit of one permits an empty payload. The packet host can supply a smaller
// plaintext budget for a particular path with TickPathWithLimit.
func (c *Conn) MaxDatagramPayload() (size int, ok bool) {
	if c.peerDatagramLimit == 0 {
		return 0, false
	}
	return int(min(c.peerDatagramLimit, MaxDatagramSize)) - 1, true
}

// QueueDatagram copies one whole payload for best-effort numbered output.
// It returns ErrDatagramUnsupported for an absent peer grant, ErrDatagramTooLarge
// for an oversized payload, iox.ErrWouldBlock for a full queue and
// ErrInvalidTransition when closing. A successful call releases the input.
func (c *Conn) QueueDatagram(data []byte) error {
	s := &c.Scheduler
	if c.closing() || s.close != nil {
		return ErrInvalidTransition
	}
	size, ok := c.MaxDatagramPayload()
	if !ok {
		return ErrDatagramUnsupported
	}
	if len(data) > size {
		return ErrDatagramTooLarge
	}
	if s.nDatagram == len(s.datagrams) {
		return iox.ErrWouldBlock
	}
	slot := s.datagrams[s.nDatagram][:len(data)]
	copy(slot, data)
	s.datagrams[s.nDatagram] = slot
	s.nDatagram++
	c.route.wake()
	return nil
}

func (c *Conn) closeWithTransportError(code TransportError) {
	// The packet owner delivers the close callback when frame processing returns.
	c.Scheduler.enqueueClose(schedClose{errorCode: uint64(code)})
}

// CloseCause reports the first cause of connection closure. It is nil before
// the connection starts closing and is available inside OnConnectionClose.
// An orderly close carries an [ApplicationCloseError] or [TransportCloseError].
// An idle timeout, stateless reset or owner abort preserves its terminal error.
func (c *Conn) CloseCause() error { return c.closeCause }

func (c *Conn) closing() bool {
	return c.State == ConnClosing || c.State == ConnDraining || c.State == ConnClosed
}

// Service shutdown ends application access before the owner settles a physical send.
func (c *Conn) applicationClosed() bool {
	return c.closing() || c.serviceErr() != nil
}

func (c *Conn) serviceErr() error {
	if c.route.ep != nil {
		return c.route.ep.stopErr
	}
	return nil
}
