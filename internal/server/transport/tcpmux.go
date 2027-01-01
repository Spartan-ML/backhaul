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
	"github.com/xtaci/smux"
)

type TcpMuxTransport struct {
	config           *TcpMuxConfig
	smuxConfig       *smux.Config
	parentctx        context.Context
	ctx              context.Context
	cancel           context.CancelFunc
	logger           *logrus.Logger
	tunnelChannel    chan *smux.Session
	handshakeChannel chan net.Conn
	localChannel     chan LocalTCPConn
	reqNewConnChan   chan struct{}
	controlMu        sync.RWMutex
	controlWriteMu   sync.Mutex
	controlChannel   net.Conn
	usageMonitor     *web.Usage
	restartMutex     sync.Mutex
	launchMu         sync.Mutex
	stopping         bool
	wg               sync.WaitGroup
	streamCounter    int32
	sessionCounter   int32
}

type TcpMuxConfig struct {
	BindAddr         string
	TLSConfig        *tls.Config
	TunnelStatus     string
	SnifferLog       string
	Token            string
	Ports            []string
	Nodelay          bool
	Sniffer          bool
	ChannelSize      int
	MuxCon           int
	MuxVersion       int
	MaxFrameSize     int
	MaxReceiveBuffer int
	MaxStreamBuffer  int
	WebPort          int
	KeepAlive        time.Duration
	Heartbeat        time.Duration // in seconds
	MSS              int
	SO_RCVBUF        int
	SO_SNDBUF        int
	ProxyProtocol    bool
	RuntimeSettings  *runtimecfg.Manager
}

func NewTcpMuxServer(parentCtx context.Context, config *TcpMuxConfig, logger *logrus.Logger) *TcpMuxTransport {
	// Create a derived context from the parent context
	ctx, cancel := context.WithCancel(parentCtx)

	// Initialize the TcpTransport struct
	server := &TcpMuxTransport{
		smuxConfig: &smux.Config{
			Version:           config.MuxVersion,
			KeepAliveInterval: 20 * time.Second,
			KeepAliveTimeout:  40 * time.Second,
			MaxFrameSize:      config.MaxFrameSize,
			MaxReceiveBuffer:  config.MaxReceiveBuffer,
			MaxStreamBuffer:   config.MaxStreamBuffer,
		},
		config:           config,
		parentctx:        parentCtx,
		ctx:              ctx,
		cancel:           cancel,
		logger:           logger,
		tunnelChannel:    make(chan *smux.Session, config.ChannelSize),
		handshakeChannel: make(chan net.Conn, 1),
		localChannel:     make(chan LocalTCPConn, config.ChannelSize),
		reqNewConnChan:   make(chan struct{}, config.ChannelSize),
		controlChannel:   nil, // will be set when a control connection is established
		streamCounter:    0,
		sessionCounter:   0,
		usageMonitor:     web.NewDataStore(fmt.Sprintf("127.0.0.1:%v", config.WebPort), ctx, config.SnifferLog, config.Sniffer, config.TunnelStatus, logger),
	}

	return server
}

func (s *TcpMuxTransport) setControlChannel(conn net.Conn) {
	s.controlMu.Lock()
	s.controlChannel = conn
	s.controlMu.Unlock()
}

func (s *TcpMuxTransport) getControlChannel() net.Conn {
	s.controlMu.RLock()
	defer s.controlMu.RUnlock()
	return s.controlChannel
}

func (s *TcpMuxTransport) launch(task func()) bool {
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

func (s *TcpMuxTransport) Start() {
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

		s.tunnelChannel = make(chan *smux.Session, s.config.ChannelSize)
		s.handshakeChannel = make(chan net.Conn, 1)
		s.localChannel = make(chan LocalTCPConn, s.config.ChannelSize)
		s.reqNewConnChan = make(chan struct{}, s.config.ChannelSize)
		s.streamCounter = 0
		s.sessionCounter = 0
		s.setControlChannel(nil)
		s.config.TunnelStatus = "Disconnected (TCPMux)"
		s.usageMonitor.SetTunnelStatus("Disconnected (TCPMux)")
		s.usageMonitor = web.NewDataStore(fmt.Sprintf("127.0.0.1:%v", s.config.WebPort), cycleCtx, s.config.SnifferLog, s.config.Sniffer, s.config.TunnelStatus, s.logger)
		if s.config.WebPort > 0 || s.config.Sniffer {
			s.launch(s.usageMonitor.Monitor)
		}

		s.launch(s.tunnelListener)
		controlChannel := s.channelHandshake()
		if cycleCtx.Err() == nil && controlChannel != nil {
			s.config.TunnelStatus = "Connected (TCPMux)"
			s.usageMonitor.SetTunnelStatus("Connected (TCPMux)")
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

func (s *TcpMuxTransport) closePendingConnections() {
	for {
		select {
		case session := <-s.tunnelChannel:
			if session != nil {
				_ = session.Close()
			}
		default:
			goto closeHandshake
		}
	}
closeHandshake:
	for {
		select {
		case conn := <-s.handshakeChannel:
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

func (s *TcpMuxTransport) Restart() {
	s.restartMutex.Lock()
	cancel := s.cancel
	s.restartMutex.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *TcpMuxTransport) channelHandshake() net.Conn {
	for {
		select {
		case <-s.ctx.Done():
			return nil
		case conn := <-s.handshakeChannel:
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
			// The authenticated connection is wrapped in contextBoundConn; unwrap
			// it before looking for the underlying TCP socket.
			candidate := conn
			if replayed, isReplay := candidate.(*replayConn); isReplay {
				candidate = replayed.Conn
			}
			wrappedConn, ok := candidate.(*contextBoundConn)
			if !ok {
				stopConnClose()
				_ = conn.Close()
				continue
			}
			tcpConn := network.UnderlyingTCPConn(wrappedConn.Conn)
			if tcpConn == nil {
				stopConnClose()
				_ = conn.Close()
				continue
			}
			if err := tcpConn.SetNoDelay(true); err != nil {
				s.logger.Warnf("failed to set TCP_NODELAY: %v", err)
			}

			// Publish the authenticated control channel before acknowledging it.
			// The client starts opening MUX data connections as soon as it receives
			// this response; publishing afterwards lets those connections race into
			// the control-handshake path and block forever.
			s.setControlChannel(conn)
			if err := utils.SendBinaryTransportString(conn, s.config.Token, controlHandshakeCapability(s.config.RuntimeSettings)); err != nil {
				s.setControlChannel(nil)
				s.logger.Errorf("failed to complete control-channel handshake: %v", err)
				stopConnClose()
				_ = conn.Close()
				continue
			}
			stopConnClose()
			s.logger.Info("control channel successfully established")
			return conn
		}
	}
}

func (s *TcpMuxTransport) channelHandshakeSupervisor() {
	if s.ctx.Err() != nil {
		return
	}
	controlChannel := s.channelHandshake()
	if s.ctx.Err() == nil && controlChannel != nil {
		s.config.TunnelStatus = "Connected (TCPMUX)"
		s.usageMonitor.SetTunnelStatus("Connected (TCPMUX)")
		s.launch(func() { s.channelHandler(controlChannel) })
	}
}

func (s *TcpMuxTransport) restartControlChannel(expected net.Conn) {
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
	s.config.TunnelStatus = "Disconnected (TCPMUX)"
	s.usageMonitor.SetTunnelStatus(s.config.TunnelStatus)
	_ = expected.Close()
	s.logger.Warn("control channel lost; awaiting replacement without restarting tunnel listeners")
	s.launch(s.channelHandshakeSupervisor)
}

func (s *TcpMuxTransport) channelHandler(controlChannel net.Conn) {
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
		}, runtimecfg.PeerCapabilities{ProtocolVersion: runtimecfg.PeerProtocolVersionV3, MuxCapacity: s.config.MuxCon})
	}
	s.controlMu.Unlock()
	defer detachPeer()

	heartbeatInterval := effectiveHeartbeatInterval(s.config.Heartbeat)
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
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
			message, err := utils.ReceiveControlMessage(controlChannel)
			if err != nil {
				if s.ctx.Err() == nil {
					s.logger.Error("failed to read from channel connection: ", err)
					s.restartControlChannel(controlChannel)
				}
				return
			}
			select {
			case messageChan <- message:
			case <-s.ctx.Done():
				return
			}
		}
	})

	for {
		select {
		case snapshot, ok := <-runtimeUpdates:
			if !ok {
				return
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
				if err := utils.SendControlByteLocked(&s.controlWriteMu, controlChannel, utils.SG_RTT); err != nil {
					s.logger.Errorf("failed to reply to RTT probe: %v", err)
					s.restartControlChannel(controlChannel)
					return
				}
			}
		}
	}
}

func (s *TcpMuxTransport) tunnelListener() {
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

	// Keep the listener raw so handleTunnelConn can perform a bounded,
	// context-aware TLS handshake for control and data connections.
	defer listener.Close()

	s.logger.Infof("server started successfully, listening on address: %s", listener.Addr().String())

	s.acceptTunnelConn(listener)

	<-s.ctx.Done()
}

func (s *TcpMuxTransport) acceptTunnelConn(listener net.Listener) {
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

func (s *TcpMuxTransport) handleTunnelConn(conn net.Conn) {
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
			s.logger.Debugf("rejecting TCPMUX connection from %s: %v", tcpConn.RemoteAddr(), handshakeErr)
		}
		return
	}
	conn = secureConn

	controlHandshake, routedConn, inspectErr := inspectControlHandshake(conn)
	if inspectErr != nil {
		s.logger.Debugf("failed to inspect incoming TCPMUX preamble from %s: %v", conn.RemoteAddr(), inspectErr)
		_ = conn.Close()
		return
	}
	conn = routedConn
	if controlHandshake {
		s.logger.Debugf("routing authenticated TCPMUX connection from %s to control handshake", conn.RemoteAddr())
		select {
		case s.handshakeChannel <- conn:
		case <-s.ctx.Done():
			_ = conn.Close()
		default:
			s.logger.Warnf("TCPMUX control handshake queue is full; rejecting %s", conn.RemoteAddr())
			_ = conn.Close()
		}
		return
	}

	controlChannel := s.getControlChannel()
	if controlChannel != nil {
		expectedAddr, expectedOK := controlChannel.RemoteAddr().(*net.TCPAddr)
		actualAddr, actualOK := tcpConn.RemoteAddr().(*net.TCPAddr)
		if !expectedOK || !actualOK || !expectedAddr.IP.Equal(actualAddr.IP) {
			s.logger.Debugf("suspicious tunnel connection from %s; authenticated control peer is %s", tcpConn.RemoteAddr(), controlChannel.RemoteAddr())
			_ = conn.Close()
			return
		}
	}

	session, err := smux.Client(conn, s.smuxConfig)
	if err != nil {
		s.logger.Errorf("failed to create MUX session for connection %s: %v", conn.RemoteAddr(), err)
		_ = conn.Close()
		return
	}

	select {
	case s.tunnelChannel <- session:
	case <-s.ctx.Done():
		_ = session.Close()
	default:
		s.logger.Warnf("tunnel listener channel is full, discarding TCP connection from %s", conn.RemoteAddr())
		_ = session.Close()
	}
}

func (s *TcpMuxTransport) parsePortMappings() {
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
					s.launch(func() { s.localListener(listenerAddr, remotePort) }) // Use port as the remoteAddr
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
					s.launch(func() { s.localListener(listenerAddr, remoteTarget) })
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
		s.launch(func() { s.localListener(localAddr, remoteAddr) })
	}
}

func (s *TcpMuxTransport) localListener(localAddr string, remoteAddr string) {
	listener, err := net.Listen("tcp", localAddr)
	if err != nil {
		s.logger.Errorf("failed to start listener on %s: %v", localAddr, err)
		s.cancel()
		return
	}

	defer listener.Close()

	s.logger.Infof("listener started successfully, listening on address: %s", listener.Addr().String())

	s.acceptLocalConn(listener, remoteAddr)

	<-s.ctx.Done()
}

func (s *TcpMuxTransport) acceptLocalConn(listener net.Listener, remoteAddr string) {
	for {
		select {
		case <-s.ctx.Done():
			return

		default:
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

			// Reserve the stream count before publishing the connection so a
			// session cannot consume and decrement it before this increment.
			atomic.AddInt32(&s.streamCounter, 1)
			select {
			case s.localChannel <- LocalTCPConn{conn: conn, remoteAddr: remoteAddr, timeCreated: time.Now().UnixMilli()}:
				s.logger.Debugf("accepted incoming TCP connection from %s", tcpConn.RemoteAddr().String())

				if atomic.LoadInt32(&s.streamCounter) >= atomic.LoadInt32(&s.sessionCounter)*int32(s.config.MuxCon) {
					s.logger.Tracef("stream counter: %v, session counter: %v", atomic.LoadInt32(&s.streamCounter), atomic.LoadInt32(&s.sessionCounter))

					select { // Attempt to request a new connection
					case s.reqNewConnChan <- struct{}{}:
					default:
						s.logger.Warn("failed to request new connection. channel is full")
					}
				}

			default: // channel is full, discard the connection
				atomic.AddInt32(&s.streamCounter, -1)
				s.logger.Warnf("local listener channel is full, discarding TCP connection from %s", tcpConn.LocalAddr().String())
				conn.Close()
			}

		}
	}

}

func (s *TcpMuxTransport) handleLoop() {
	for {
		select {
		case <-s.ctx.Done():
			return

		case session := <-s.tunnelChannel:
			// +1 for session counter
			atomic.AddInt32(&s.sessionCounter, 1)
			if !s.launch(func() {
				select {
				case <-s.ctx.Done():
					_ = session.Close()
				case <-session.CloseChan():
				}
			}) {
				atomic.AddInt32(&s.sessionCounter, -1)
				_ = session.Close()
				continue
			}
			if !s.launch(func() { s.handleSession(session) }) {
				atomic.AddInt32(&s.sessionCounter, -1)
				_ = session.Close()
			}
		}
	}
}

func (s *TcpMuxTransport) handleSession(session *smux.Session) {
	counter := make(chan struct{}, s.config.MuxCon)
	defer atomic.AddInt32(&s.sessionCounter, -1)
	defer session.Close()
	defer close(counter)

	for {
		// Wait for a stream slot without making shutdown wait for the session.
		select {
		case <-s.ctx.Done():
			return
		case counter <- struct{}{}:
		}

		select {
		case <-s.ctx.Done():
			return
		case <-session.CloseChan():
			s.logger.Debug("TCPMUX session closed")
			return

		case incomingConn := <-s.localChannel:
			if time.Now().UnixMilli()-incomingConn.timeCreated > 3000 { // 3000ms
				s.logger.Debugf("timeouted local connection: %d ms", time.Now().UnixMilli()-incomingConn.timeCreated)
				incomingConn.conn.Close()

				// Decrement the counter
				atomic.AddInt32(&s.streamCounter, -1)
				<-counter
				continue
			}

			stream, err := session.OpenStream()
			if err != nil {
				s.handleSessionError(&incomingConn, err)
				return
			}

			// Send the target port over the tunnel connection
			if err := utils.SendBinaryString(stream, incomingConn.remoteAddr); err != nil {
				s.logger.Tracef("failed to send address over stream: %v", err)
				_ = stream.Close()
				// Release this session's reserved stream slot before requeueing.
				<-counter
				select {
				case s.localChannel <- incomingConn:
				case <-s.ctx.Done():
					_ = incomingConn.conn.Close()
					atomic.AddInt32(&s.streamCounter, -1)
					return
				case <-session.CloseChan():
					_ = incomingConn.conn.Close()
					atomic.AddInt32(&s.streamCounter, -1)
					return
				}
				continue
			}

			// Handle data exchange between connections
			if !s.launch(func() {
				handlers.TCPConnectionHandler(s.ctx, s.config.ProxyProtocol, incomingConn.conn, stream, s.logger, s.usageMonitor, incomingConn.conn.LocalAddr().(*net.TCPAddr).Port, s.config.Sniffer)
				atomic.AddInt32(&s.streamCounter, -1)
				<-counter
			}) {
				_ = incomingConn.conn.Close()
				_ = stream.Close()
				atomic.AddInt32(&s.streamCounter, -1)
				<-counter
			}
		}
	}
}

func (s *TcpMuxTransport) handleSessionError(incomingConn *LocalTCPConn, err error) {
	s.logger.Tracef("failed to handle session: %v", err)

	// The handleSession deferred cleanup decrements the active session count.

	// Return the local connection only while the transport is active.
	select {
	case s.localChannel <- *incomingConn:
	case <-s.ctx.Done():
		_ = incomingConn.conn.Close()
		atomic.AddInt32(&s.streamCounter, -1)
		return
	}

	// Attempt to request a new connection
	select {
	case s.reqNewConnChan <- struct{}{}:
	default:
		s.logger.Warn("request new connection channel is full")
	}
}
