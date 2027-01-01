package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/musix/backhaul/internal/runtimecfg"
	"github.com/musix/backhaul/internal/security"
	"github.com/musix/backhaul/internal/utils"
	"github.com/musix/backhaul/internal/utils/handlers"
	"github.com/musix/backhaul/internal/utils/network"
	"github.com/musix/backhaul/internal/web"

	"github.com/sirupsen/logrus"
)

type TcpTransport struct {
	controlHandshakeChannel chan net.Conn
	config                  *TcpConfig
	parentctx               context.Context
	ctx                     context.Context
	cancel                  context.CancelFunc
	logger                  *logrus.Logger
	tunnelChannel           chan net.Conn
	localChannel            chan LocalTCPConn
	reqNewConnChan          chan struct{}
	controlMu               sync.RWMutex
	controlWriteMu          sync.Mutex
	controlChannel          net.Conn
	restartMutex            sync.Mutex
	launchMu                sync.Mutex
	stopping                bool
	wg                      sync.WaitGroup
	usageMonitor            *web.Usage
	activeUDPFlows          atomic.Int32
	rtt                     atomic.Int64 // in ms, for UDP
	liveSockets             network.TCPConnRegistry
}

type TcpConfig struct {
	BindAddr        string
	TLSConfig       *tls.Config
	Token           string
	SnifferLog      string
	TunnelStatus    string
	Ports           []string
	Nodelay         bool
	Sniffer         bool
	KeepAlive       time.Duration
	Heartbeat       time.Duration // in seconds
	ChannelSize     int
	WebPort         int
	AcceptUDP       bool
	MSS             int
	SO_RCVBUF       int
	SO_SNDBUF       int
	ProxyProtocol   bool
	RuntimeSettings *runtimecfg.Manager
}

func NewTCPServer(parentCtx context.Context, config *TcpConfig, logger *logrus.Logger) *TcpTransport {
	// Create a derived context from the parent context
	ctx, cancel := context.WithCancel(parentCtx)

	// Initialize the TcpTransport struct
	server := &TcpTransport{
		config:         config,
		parentctx:      parentCtx,
		ctx:            ctx,
		cancel:         cancel,
		logger:         logger,
		tunnelChannel:  make(chan net.Conn, config.ChannelSize),
		localChannel:   make(chan LocalTCPConn, config.ChannelSize),
		reqNewConnChan: make(chan struct{}, config.ChannelSize),
		controlChannel: nil, // will be set when a control connection is established
		usageMonitor:   web.NewDataStore(fmt.Sprintf("127.0.0.1:%v", config.WebPort), ctx, config.SnifferLog, config.Sniffer, config.TunnelStatus, logger),
	}

	return server
}

func (s *TcpTransport) setControlChannel(conn net.Conn) {
	s.controlMu.Lock()
	s.controlChannel = conn
	s.controlMu.Unlock()
}

func (s *TcpTransport) getControlChannel() net.Conn {
	s.controlMu.RLock()
	defer s.controlMu.RUnlock()
	return s.controlChannel
}

func (s *TcpTransport) launch(task func()) bool {
	s.launchMu.Lock()
	if s.stopping {
		s.launchMu.Unlock()
		return false
	}
	s.wg.Add(1)
	s.launchMu.Unlock()
	go func() {
		defer s.wg.Done()
		task()
	}()
	return true
}

func (s *TcpTransport) Start() {
	for {
		s.launchMu.Lock()
		s.stopping = false
		s.launchMu.Unlock()
		cycleCtx, cycleCancel := context.WithCancel(s.parentctx)
		s.restartMutex.Lock()
		s.ctx = cycleCtx
		s.cancel = cycleCancel
		s.restartMutex.Unlock()

		s.launch(func() { runPeerHostMetricsPublisher(cycleCtx, s.config.RuntimeSettings, s.logger) })

		s.tunnelChannel = make(chan net.Conn, s.config.ChannelSize)
		s.controlHandshakeChannel = make(chan net.Conn, 1)
		s.localChannel = make(chan LocalTCPConn, s.config.ChannelSize)
		s.reqNewConnChan = make(chan struct{}, s.config.ChannelSize)
		s.setControlChannel(nil)
		s.config.TunnelStatus = "Disconnected (TCP)"
		s.usageMonitor.SetTunnelStatus("Disconnected (TCP)")
		s.usageMonitor = web.NewDataStore(fmt.Sprintf("127.0.0.1:%v", s.config.WebPort), cycleCtx, s.config.SnifferLog, s.config.Sniffer, s.config.TunnelStatus, s.logger)
		if s.config.WebPort > 0 || s.config.Sniffer {
			s.launch(s.usageMonitor.Monitor)
		}

		s.launch(s.tunnelListener)
		controlChannel := s.channelHandshake()
		if cycleCtx.Err() == nil && controlChannel != nil {
			s.config.TunnelStatus = "Connected (TCP)"
			s.usageMonitor.SetTunnelStatus("Connected (TCP)")
			numCPU := runtime.NumCPU()
			if numCPU > 4 {
				numCPU = 4
			}
			s.launch(s.parsePortMappings)
			s.launch(func() { s.channelHandler(controlChannel) })
			for i := 0; i < numCPU; i++ {
				s.launch(s.handleLoop)
			}
		}

		<-cycleCtx.Done()
		s.launchMu.Lock()
		s.stopping = true
		s.launchMu.Unlock()
		if controlChannel := s.getControlChannel(); controlChannel != nil {
			_ = controlChannel.Close()
		}
		s.wg.Wait()
		s.closePendingConnections()
		if s.parentctx.Err() != nil {
			return
		}
		if !network.SleepContext(s.parentctx, time.Second) {
			return
		}
	}
}

func (s *TcpTransport) closePendingConnections() {
	for {
		select {
		case conn := <-s.tunnelChannel:
			if conn != nil {
				_ = conn.Close()
			}
		default:
			goto closeLocal
		}
	}
closeLocal:
	for {
		select {
		case local := <-s.localChannel:
			if local.conn != nil {
				_ = local.conn.Close()
			}
		default:
			return
		}
	}
}

func (s *TcpTransport) Restart() {
	s.restartMutex.Lock()
	cancel := s.cancel
	s.restartMutex.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *TcpTransport) channelHandshake() net.Conn {
	for {
		select {
		case <-s.ctx.Done():
			return nil
		case conn := <-s.controlHandshakeChannel:
			stopConnClose := context.AfterFunc(s.ctx, func() { _ = conn.Close() })
			if err := conn.SetReadDeadline(time.Now().Add(15 * time.Second)); err != nil {
				s.logger.Errorf("failed to set control-channel read deadline: %v", err)
				stopConnClose()
				_ = conn.Close()
				continue
			}

			message, transport, err := utils.ReceiveBinaryTransportString(conn)
			if err != nil {
				s.logger.Warnf("failed to receive control-channel handshake: %v", err)
				stopConnClose()
				_ = conn.Close()
				continue
			}
			if transport != utils.SG_Chan {
				s.logger.Warnf("discarding non-control connection from %s", conn.RemoteAddr())
				stopConnClose()
				_ = conn.Close()
				continue
			}

			if err := conn.SetReadDeadline(time.Time{}); err != nil {
				s.logger.Warnf("failed to clear control-channel handshake deadline: %v", err)
				stopConnClose()
				_ = conn.Close()
				continue
			}
			if !security.TokenMatches(s.config.Token, message) {
				s.logger.Warn("invalid authentication token received")
				stopConnClose()
				_ = conn.Close()
				continue
			}
			if err := utils.SendBinaryTransportString(conn, s.config.Token, controlHandshakeCapability(s.config.RuntimeSettings)); err != nil {
				s.logger.Errorf("failed to complete control-channel handshake: %v", err)
				stopConnClose()
				_ = conn.Close()
				continue
			}

			s.setControlChannel(conn)
			stopConnClose()
			s.logger.Info("control channel successfully established")
			return conn
		}
	}
}

func (s *TcpTransport) channelHandshakeSupervisor() {
	if s.ctx.Err() != nil {
		return
	}
	controlChannel := s.channelHandshake()
	if s.ctx.Err() == nil && controlChannel != nil {
		s.config.TunnelStatus = "Connected (TCP)"
		s.usageMonitor.SetTunnelStatus("Connected (TCP)")
		s.launch(func() { s.channelHandler(controlChannel) })
	}
}

func (s *TcpTransport) restartControlChannel(expected net.Conn) {
	if expected == nil || s.ctx.Err() != nil {
		return
	}
	s.controlMu.Lock()
	if s.controlChannel != expected {
		s.controlMu.Unlock()
		return
	}
	s.controlChannel = nil
	s.controlMu.Unlock()
	s.config.TunnelStatus = "Disconnected (TCP)"
	s.usageMonitor.SetTunnelStatus(s.config.TunnelStatus)
	_ = expected.Close()
	s.logger.Warn("control channel lost; awaiting replacement without restarting tunnel listeners")
	s.launch(s.channelHandshakeSupervisor)
}

func (s *TcpTransport) channelHandler(controlChannel net.Conn) {
	if controlChannel == nil {
		return
	}
	s.controlMu.Lock()
	if s.controlChannel != controlChannel {
		s.controlMu.Unlock()
		return
	}
	peerSession := uint64(0)
	detachPeer := func() {}
	if manager := s.config.RuntimeSettings; manager != nil {
		peerSession, detachPeer = manager.PeerCoordinator().AttachWithCapabilitiesSession(func(payload []byte) error {
			return utils.SendControlPayloadLocked(&s.controlWriteMu, controlChannel, utils.SG_RuntimeUpdate, payload)
		}, runtimecfg.PeerCapabilities{ProtocolVersion: runtimecfg.PeerProtocolVersionV3})
	}
	s.controlMu.Unlock()
	defer detachPeer()

	heartbeatInterval := effectiveHeartbeatInterval(s.config.Heartbeat)
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	// RTT probes are bidirectional only after the peer explicitly negotiates
	// SG_Ping acknowledgements. Legacy peers keep the original echo protocol.
	rttTicker := time.NewTicker(10 * time.Second)
	defer rttTicker.Stop()
	var pendingRTT time.Time
	missedRTTProbes := 0
	rttAckNegotiated := false
	var runtimeUpdates <-chan runtimecfg.Snapshot
	if s.config.RuntimeSettings != nil {
		runtimeUpdates = s.config.RuntimeSettings.Subscribe(s.ctx)
	}

	// Channel to receive the message or error
	messageChan := make(chan utils.ControlMessage, 1)
	controlDone := make(chan struct{})

	s.launch(func() {
		defer close(controlDone)
		for {
			select {
			case <-s.ctx.Done():
				return
			default:
				message, err := utils.ReceiveControlMessage(controlChannel)
				if err != nil {
					s.logger.Error("failed to read from channel connection. ", err)
					s.restartControlChannel(controlChannel)
					return
				}
				select {
				case messageChan <- message:
				case <-s.ctx.Done():
					return
				}
			}
		}
	})

	for {
		select {
		case snapshot, ok := <-runtimeUpdates:
			if !ok {
				return
			}
			if updated, err := s.liveSockets.ApplyRuntimeOptions(snapshot.Values.KeepAlive, snapshot.Values.SocketReceiveBuffer, snapshot.Values.SocketSendBuffer); err != nil {
				s.logger.Warnf("applied runtime TCP options to %d live tunnel sockets with errors: %v", updated, err)
			} else {
				s.logger.Debugf("applied runtime socket buffers to %d live tunnel sockets", updated)
			}
			if snapshot.Values.Heartbeat > 0 && snapshot.Values.Heartbeat != heartbeatInterval {
				heartbeatInterval = snapshot.Values.Heartbeat
				ticker.Reset(heartbeatInterval)
				s.logger.Infof("runtime heartbeat interval applied: %s", heartbeatInterval)
			}

		case <-controlDone:
			return

		case <-s.ctx.Done():
			_ = utils.SendControlByteLocked(&s.controlWriteMu, controlChannel, utils.SG_Closed)
			return

		case <-s.reqNewConnChan:
			err := utils.SendControlByteLocked(&s.controlWriteMu, controlChannel, utils.SG_Chan)
			if err != nil {
				s.logger.Error("failed to send request new connection signal. ", err)
				s.restartControlChannel(controlChannel)
				return
			}

		case <-ticker.C:
			err := utils.SendControlByteLocked(&s.controlWriteMu, controlChannel, utils.SG_HB)
			if err != nil {
				s.logger.Error("failed to send heartbeat signal")
				s.restartControlChannel(controlChannel)
				return
			}
			s.logger.Trace("heartbeat signal sent successfully")

		case <-rttTicker.C:
			if !rttAckNegotiated {
				continue
			}
			if !pendingRTT.IsZero() {
				if time.Since(pendingRTT) < 30*time.Second {
					continue
				}
				missedRTTProbes++
				pendingRTT = time.Time{}
				if missedRTTProbes >= 3 {
					s.logger.Warnf("control channel stalled: %d consecutive RTT probes unanswered", missedRTTProbes)
					s.restartControlChannel(controlChannel)
					return
				}
			}
			pendingRTT = time.Now()
			if err := utils.SendControlByteLocked(&s.controlWriteMu, controlChannel, utils.SG_RTT); err != nil {
				s.logger.Errorf("failed to send RTT probe: %v", err)
				s.restartControlChannel(controlChannel)
				return
			}

		case message, ok := <-messageChan:
			if !ok {
				s.logger.Error("channel closed, likely due to an error in TCP read")
				return
			}

			if message.Code == utils.SG_RuntimeUpdate {
				if s.config.RuntimeSettings == nil {
					s.logger.Warn("received peer runtime update without runtime settings")
				} else if err := s.config.RuntimeSettings.PeerCoordinator().HandleMessageForSession(message.Payload, peerSession); err != nil {
					s.logger.Warnf("peer runtime update rejected: %v", err)
				}

			} else if message.Code == utils.SG_Closed {
				s.logger.Warn("control channel has been closed by the client")
				s.restartControlChannel(controlChannel)
				return

			} else if message.Code == utils.SG_RTT {
				ackCode := utils.SG_RTT
				if rttAckNegotiated {
					ackCode = utils.SG_Ping
				}
				if err := utils.SendControlByteLocked(&s.controlWriteMu, controlChannel, ackCode); err != nil {
					s.logger.Errorf("failed to acknowledge RTT probe: %v", err)
					s.restartControlChannel(controlChannel)
					return
				}

			} else if message.Code == utils.SG_Ping {
				if !rttAckNegotiated {
					// The client's first SG_Ping advertises support for distinct
					// probe acknowledgements. Echo it to complete negotiation.
					rttAckNegotiated = true
					if err := utils.SendControlByteLocked(&s.controlWriteMu, controlChannel, utils.SG_Ping); err != nil {
						s.logger.Errorf("failed to acknowledge RTT protocol negotiation: %v", err)
						s.restartControlChannel(controlChannel)
						return
					}
					s.logger.Debug("distinct RTT probe acknowledgements negotiated")
				} else if !pendingRTT.IsZero() {
					pendingRTT = time.Time{}
					missedRTTProbes = 0
				}
			}
		}
	}
}

func (s *TcpTransport) tunnelListener() {
	listener, err := network.ListenWithBuffers(
		"tcp",
		s.config.BindAddr,
		s.config.SO_RCVBUF,
		s.config.SO_SNDBUF,
		s.config.MSS,
		s.config.KeepAlive,
		!s.config.Nodelay,
	)
	if err != nil {
		s.logger.Errorf("failed to start listener on %s: %v", s.config.BindAddr, err)
		s.cancel()
		return
	}

	listener = tls.NewListener(listener, s.config.TLSConfig)
	defer listener.Close()

	s.logger.Infof("server started successfully, listening on address: %s", listener.Addr().String())

	s.acceptTunnelConn(listener)

	<-s.ctx.Done()
}

func (s *TcpTransport) acceptTunnelConn(listener net.Listener) {
	limiter := newHandshakeLimiter(maxConcurrentServerHandshakes)
	for {
		if s.ctx.Err() != nil {
			return
		}
		conn, err := network.AcceptContext(s.ctx, listener)
		if err != nil {
			if s.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			s.logger.Debugf("failed to accept tunnel connection on %s: %v", listener.Addr(), err)
			continue
		}

		if !limiter.TryAcquire() {
			s.logger.Warnf("server handshake capacity reached; rejecting connection from %s", conn.RemoteAddr())
			_ = conn.Close()
			continue
		}
		if !s.launch(func() {
			defer limiter.Release()
			s.handleTunnelConn(conn)
		}) {
			limiter.Release()
			_ = conn.Close()
			return
		}
	}
}

func (s *TcpTransport) handleTunnelConn(conn net.Conn) {
	unregisterSocket := s.liveSockets.Register(conn)
	defer unregisterSocket()
	tcpConn := network.UnderlyingTCPConn(conn)
	if tcpConn == nil {
		s.logger.Warnf("discarding non-TCP tunnel connection from %s", conn.RemoteAddr())
		_ = conn.Close()
		return
	}

	if err := tcpConn.SetNoDelay(s.config.Nodelay); err != nil {
		s.logger.Warnf("failed to set TCP_NODELAY for %s: %v", tcpConn.RemoteAddr(), err)
	}
	if err := applyRuntimeTCPOptions(tcpConn, s.config.RuntimeSettings, runtimecfg.Values{
		KeepAlive: s.config.KeepAlive, SocketReceiveBuffer: s.config.SO_RCVBUF,
		SocketSendBuffer: s.config.SO_SNDBUF, MSS: s.config.MSS,
	}); err != nil {
		s.logger.Warnf("failed to apply runtime TCP options for %s: %v", tcpConn.RemoteAddr(), err)
	}

	secureConn, handshakeErr := completeServerTLSHandshake(s.ctx, conn, s.config.TLSConfig)
	if handshakeErr != nil {
		if s.ctx.Err() == nil {
			s.logger.Debugf("rejecting tunnel connection from %s: %v", conn.RemoteAddr(), handshakeErr)
		}
		return
	}
	conn = secureConn

	controlHandshake, routedConn, inspectErr := inspectControlHandshake(conn)
	if inspectErr != nil {
		s.logger.Debugf("failed to inspect incoming tunnel preamble from %s: %v", conn.RemoteAddr(), inspectErr)
		_ = conn.Close()
		return
	}
	conn = routedConn
	if controlHandshake {
		select {
		case s.controlHandshakeChannel <- conn:
		case <-s.ctx.Done():
			_ = conn.Close()
		default:
			s.logger.Warnf("control handshake queue is full; rejecting %s", conn.RemoteAddr())
			_ = conn.Close()
		}
		return
	}

	// Drop tunnel sessions not originating from the authenticated control peer.
	controlChannel := s.getControlChannel()
	if controlChannel != nil {
		expectedAddr, expectedOK := controlChannel.RemoteAddr().(*net.TCPAddr)
		actualAddr, actualOK := tcpConn.RemoteAddr().(*net.TCPAddr)
		if !expectedOK || !actualOK || !expectedAddr.IP.Equal(actualAddr.IP) {
			s.logger.Debugf("suspicious packet from %s; expected control peer %s", tcpConn.RemoteAddr(), controlChannel.RemoteAddr())
			_ = conn.Close()
			return
		}
	}

	select {
	case s.tunnelChannel <- conn:
	case <-s.ctx.Done():
		_ = conn.Close()
	default:
		s.logger.Warnf("tunnel listener channel is full, discarding TCP connection from %s", conn.RemoteAddr())
		_ = conn.Close()
	}
}

func (s *TcpTransport) parsePortMappings() {
	for _, portMapping := range s.config.Ports {
		parts := strings.Split(portMapping, "=")

		var localAddr, remoteAddr string

		// Check if only a single port or a port range is provided (no "=" present)
		if len(parts) == 1 {
			localPortOrRange := strings.TrimSpace(parts[0])
			remoteAddr = localPortOrRange // If no remote addr is provided, use the local port as the remote port

			// Check if it's a port range
			if strings.Contains(localPortOrRange, "-") {
				rangeParts := strings.Split(localPortOrRange, "-")
				if len(rangeParts) != 2 {
					s.logger.Errorf("invalid port range format: %s", localPortOrRange)
					s.cancel()
					return
				}

				// Parse and validate start and end ports
				startPort, err := strconv.Atoi(strings.TrimSpace(rangeParts[0]))
				if err != nil || startPort < 1 || startPort > 65535 {
					s.logger.Errorf("invalid start port in range: %s", rangeParts[0])
					s.cancel()
					return
				}

				endPort, err := strconv.Atoi(strings.TrimSpace(rangeParts[1]))
				if err != nil || endPort < 1 || endPort > 65535 || endPort < startPort {
					s.logger.Errorf("invalid end port in range: %s", rangeParts[1])
					s.cancel()
					return
				}

				// Create listeners for all ports in the range
				for port := startPort; port <= endPort; port++ {
					listenerAddr := fmt.Sprintf(":%d", port)
					remotePort := strconv.Itoa(port)
					s.launch(func() { s.startListeners(listenerAddr, remotePort) }) // Use port as the remoteAddr
					if !network.SleepContext(s.ctx, time.Millisecond) {
						return
					} // for wide port ranges
				}
				continue
			} else {
				// Handle single port case
				port, err := strconv.Atoi(localPortOrRange)
				if err != nil || port < 1 || port > 65535 {
					s.logger.Errorf("invalid port format: %s", localPortOrRange)
					s.cancel()
					return
				}
				localAddr = fmt.Sprintf(":%d", port)
			}
		} else if len(parts) == 2 {
			// Handle "local=remote" format
			localPortOrRange := strings.TrimSpace(parts[0])
			remoteAddr = strings.TrimSpace(parts[1])

			// Check if local port is a range
			if strings.Contains(localPortOrRange, "-") && !strings.Contains(localPortOrRange, ":") {
				rangeParts := strings.Split(localPortOrRange, "-")
				if len(rangeParts) != 2 {
					s.logger.Errorf("invalid port range format: %s", localPortOrRange)
					s.cancel()
					return
				}

				// Parse and validate start and end ports
				startPort, err := strconv.Atoi(strings.TrimSpace(rangeParts[0]))
				if err != nil || startPort < 1 || startPort > 65535 {
					s.logger.Errorf("invalid start port in range: %s", rangeParts[0])
					s.cancel()
					return
				}

				endPort, err := strconv.Atoi(strings.TrimSpace(rangeParts[1]))
				if err != nil || endPort < 1 || endPort > 65535 || endPort < startPort {
					s.logger.Errorf("invalid end port in range: %s", rangeParts[1])
					s.cancel()
					return
				}

				// Create listeners for all ports in the range
				for port := startPort; port <= endPort; port++ {
					listenerAddr := fmt.Sprintf(":%d", port)
					remoteTarget := remoteAddr
					s.launch(func() { s.startListeners(listenerAddr, remoteTarget) })
					if !network.SleepContext(s.ctx, time.Millisecond) {
						return
					} // for wide port ranges
				}
				continue
			} else {
				// Handle single local port case
				port, err := strconv.Atoi(localPortOrRange)
				if err == nil && port >= 1 && port <= 65535 { // format port=remoteAddress
					localAddr = fmt.Sprintf(":%d", port)
				} else {
					localAddr = localPortOrRange // format ip:port=remoteAddress
				}
			}
		} else {
			s.logger.Errorf("invalid port mapping format: %s", portMapping)
			s.cancel()
			return
		}
		// Start listeners for single port
		s.launch(func() { s.startListeners(localAddr, remoteAddr) })
	}
}

func (s *TcpTransport) startListeners(localAddr, remoteAddr string) {
	// Start TCP listener
	s.launch(func() { s.localListener(localAddr, remoteAddr) })

	// Start UDP listener if configured
	if s.config.AcceptUDP {
		s.launch(func() { s.udpListener(localAddr, remoteAddr) })
	}

	s.logger.Debugf("Started listening on %s, forwarding to %s", localAddr, remoteAddr)
}

func (s *TcpTransport) localListener(localAddr string, remoteAddr string) {
	listener, err := net.Listen("tcp", localAddr)
	if err != nil {
		s.logger.Errorf("failed to listen on %s: %v", localAddr, err)
		s.cancel()
		return
	}

	defer listener.Close()

	s.logger.Infof("listener started successfully, listening on address: %s", listener.Addr().String())

	s.acceptLocalConn(listener, remoteAddr)

	<-s.ctx.Done()
}

func (s *TcpTransport) acceptLocalConn(listener net.Listener, remoteAddr string) {
	for {
		select {
		case <-s.ctx.Done():
			return

		default:
			s.logger.Debugf("waiting for accept incoming connection on %s", listener.Addr().String())
			conn, err := network.AcceptContext(s.ctx, listener)
			if err != nil {
				if s.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
					return
				}
				s.logger.Debugf("failed to accept connection on %s: %v", listener.Addr().String(), err)
				continue
			}

			// discard any non-tcp connection
			tcpConn := network.UnderlyingTCPConn(conn)
			if tcpConn == nil {
				s.logger.Warnf("discarding non-TCP connection from %s", conn.RemoteAddr())
				conn.Close()
				continue
			}

			// trying to disable tcpnodelay
			if !s.config.Nodelay {
				if err := tcpConn.SetNoDelay(s.config.Nodelay); err != nil {
					s.logger.Warnf("failed to set TCP_NODELAY for %s: %v", tcpConn.RemoteAddr().String(), err)
				} else {
					s.logger.Tracef("TCP_NODELAY disabled for %s", tcpConn.RemoteAddr().String())
				}
			}

			select {
			case s.localChannel <- LocalTCPConn{conn: conn, remoteAddr: remoteAddr, timeCreated: time.Now().UnixMilli()}:

				select {
				case s.reqNewConnChan <- struct{}{}:
					// Successfully requested a new connection
				default:
					// The channel is full, do nothing
					s.logger.Warn("channel is full, cannot request a new connection")
				}

				s.logger.Debugf("accepted incoming TCP connection from %s", tcpConn.RemoteAddr().String())

			default: // channel is full, discard the connection
				s.logger.Warnf("channel with listener %s is full, discarding TCP connection from %s", listener.Addr().String(), tcpConn.LocalAddr().String())
				conn.Close()
			}
		}
	}
}

func (s *TcpTransport) handleLoop() {
	for {
		select {
		case <-s.ctx.Done():
			return
		case localConn := <-s.localChannel:
		loop:
			for {
				if time.Now().UnixMilli()-localConn.timeCreated > 3000 { // 3000ms
					s.logger.Debugf("timeouted local connection: %d ms", time.Now().UnixMilli()-localConn.timeCreated)
					localConn.conn.Close()
					break loop
				}

				select {
				case <-s.ctx.Done():
					_ = localConn.conn.Close()
					return

				case tunnelConn := <-s.tunnelChannel:
					// Send the target addr over the connection
					if err := utils.SendBinaryTransportString(tunnelConn, localConn.remoteAddr, utils.SG_TCP); err != nil {
						s.logger.Errorf("%v", err)
						tunnelConn.Close()
						continue loop
					}

					// Handle data exchange between connections
					if !s.launch(func() {
						handlers.TCPConnectionHandler(s.ctx, s.config.ProxyProtocol, localConn.conn, tunnelConn, s.logger, s.usageMonitor, localConn.conn.LocalAddr().(*net.TCPAddr).Port, s.config.Sniffer)
					}) {
						_ = localConn.conn.Close()
						_ = tunnelConn.Close()
					}
					break loop

				}
			}
		}
	}
}
