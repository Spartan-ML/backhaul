package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/musix/backhaul/internal/runtimecfg"
	"github.com/musix/backhaul/internal/security"
	"github.com/musix/backhaul/internal/utils"
	"github.com/musix/backhaul/internal/utils/network"
	"github.com/musix/backhaul/internal/web"
	"github.com/pion/dtls/v3"
	"github.com/sirupsen/logrus"
)

const (
	maxActiveDTLSSessions = 256
	maxDTLSPayloadSize    = 16 * 1024
	maxUDPReadBufferSize  = 65535
	maxDTLSPayloadQueue   = 32
	maxActiveUDPFlows     = 256
)

type UdpTransport struct {
	controlReady       chan net.Conn
	controlWorkersOnce sync.Once
	config             *UdpConfig
	parentctx          context.Context
	ctx                context.Context
	cancel             context.CancelFunc
	logger             *logrus.Logger
	tunnelChannel      chan *TunnelUDPConn
	activeConnections  map[string]*TunnelUDPConn
	activeLocalFlows   map[string]struct{}
	activeMu           sync.Mutex
	reqNewConnChan     chan struct{}
	controlMu          sync.RWMutex
	controlWriteMu     sync.Mutex
	controlChannel     net.Conn
	restartMutex       sync.Mutex
	launchMu           sync.Mutex
	stopping           bool
	wg                 sync.WaitGroup
	usageMonitor       *web.Usage
	rtt                int64 // for Fun!
}

type UdpConfig struct {
	BindAddr        string
	TLSConfig       *tls.Config
	DTLSOptions     []dtls.ServerOption
	Token           string
	SnifferLog      string
	TunnelStatus    string
	Ports           []string
	Sniffer         bool
	Heartbeat       time.Duration // in seconds, for udp conn and control channel
	ChannelSize     int
	WebPort         int
	RuntimeSettings *runtimecfg.Manager
}

func NewUDPServer(parentCtx context.Context, config *UdpConfig, logger *logrus.Logger) *UdpTransport {
	// Create a derived context from the parent context
	ctx, cancel := context.WithCancel(parentCtx)

	// Initialize the TcpTransport struct
	server := &UdpTransport{
		config:            config,
		parentctx:         parentCtx,
		ctx:               ctx,
		cancel:            cancel,
		logger:            logger,
		tunnelChannel:     make(chan *TunnelUDPConn, config.ChannelSize),
		activeConnections: map[string]*TunnelUDPConn{},
		activeLocalFlows:  map[string]struct{}{},
		activeMu:          sync.Mutex{},
		reqNewConnChan:    make(chan struct{}, config.ChannelSize),
		controlChannel:    nil, // will be set when a control connection is established
		usageMonitor:      web.NewDataStore(fmt.Sprintf("127.0.0.1:%v", config.WebPort), ctx, config.SnifferLog, config.Sniffer, config.TunnelStatus, logger),
		rtt:               0,
	}

	return server
}
func (s *UdpTransport) setControlChannel(conn net.Conn) {
	s.controlMu.Lock()
	s.controlChannel = conn
	s.controlMu.Unlock()
}

func (s *UdpTransport) getControlChannel() net.Conn {
	s.controlMu.RLock()
	defer s.controlMu.RUnlock()
	return s.controlChannel
}

func (s *UdpTransport) launch(task func()) bool {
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

func (s *UdpTransport) Start() {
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

		s.tunnelChannel = make(chan *TunnelUDPConn, s.config.ChannelSize)
		s.reqNewConnChan = make(chan struct{}, s.config.ChannelSize)
		s.activeConnections = make(map[string]*TunnelUDPConn)
		s.activeLocalFlows = make(map[string]struct{})
		s.activeMu = sync.Mutex{}
		s.controlReady = make(chan net.Conn, 1)
		s.controlWorkersOnce = sync.Once{}
		s.setControlChannel(nil)
		s.config.TunnelStatus = fmt.Sprintf("Disconnected (%s)", "UDP")
		s.usageMonitor.SetTunnelStatus(fmt.Sprintf("Disconnected (%s)", "UDP"))
		s.usageMonitor = web.NewDataStore(fmt.Sprintf("127.0.0.1:%v", s.config.WebPort), cycleCtx, s.config.SnifferLog, s.config.Sniffer, s.config.TunnelStatus, s.logger)
		if s.config.WebPort > 0 || s.config.Sniffer {
			s.launch(s.usageMonitor.Monitor)
		}
		s.launch(s.channelHandshake)

		<-cycleCtx.Done()
		s.launchMu.Lock()
		s.stopping = true
		s.launchMu.Unlock()
		if controlChannel := s.getControlChannel(); controlChannel != nil {
			_ = controlChannel.Close()
		}
		s.closeActiveConnections()
		s.wg.Wait()
		if s.parentctx.Err() != nil {
			return
		}
		if !network.SleepContext(s.parentctx, time.Second) {
			return
		}
	}
}

func (s *UdpTransport) Restart() {
	s.restartMutex.Lock()
	cancel := s.cancel
	s.restartMutex.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *UdpTransport) channelHandshake() {
	rawListener, err := net.Listen("tcp", s.config.BindAddr)
	if err != nil {
		s.logger.Errorf("failed to start UDP control listener on %s: %v", s.config.BindAddr, err)
		s.cancel()
		return
	}

	listener := tls.NewListener(rawListener, s.config.TLSConfig)
	s.logger.Infof("secure UDP control listener started on %s", listener.Addr())
	defer listener.Close()

	limiter := newHandshakeLimiter(8)
	if !s.launch(func() {
		for {
			conn, acceptErr := network.AcceptContext(s.ctx, listener)
			if acceptErr != nil {
				if s.ctx.Err() != nil {
					return
				}
				s.logger.Debugf("UDP control accept failed: %v", acceptErr)
				continue
			}
			if !limiter.TryAcquire() {
				s.logger.Warnf("UDP control handshake capacity reached; rejecting %s", conn.RemoteAddr())
				_ = conn.Close()
				continue
			}
			if !s.launch(func() {
				defer limiter.Release()
				s.handleControlConnection(conn)
			}) {
				limiter.Release()
				_ = conn.Close()
				return
			}
		}
	}) {
		return
	}

	for {
		select {
		case <-s.ctx.Done():
			return
		case controlChannel := <-s.controlReady:
			s.config.TunnelStatus = "Connected (UDP)"
			s.usageMonitor.SetTunnelStatus(s.config.TunnelStatus)
			s.controlWorkersOnce.Do(func() {
				s.launch(s.tunnelListener)
				s.launch(s.parsePortMappings)
			})
			s.launch(func() { s.channelHandler(controlChannel) })
		}
	}
}

func (s *UdpTransport) handleControlConnection(conn net.Conn) {
	stopConnClose := context.AfterFunc(s.ctx, func() { _ = conn.Close() })
	authenticated := false
	defer func() {
		if !authenticated {
			stopConnClose()
			_ = conn.Close()
		}
	}()

	if err := conn.SetReadDeadline(time.Now().Add(15 * time.Second)); err != nil {
		s.logger.Warnf("failed to set control-channel handshake deadline: %v", err)
		return
	}
	message, transport, err := utils.ReceiveBinaryTransportString(conn)
	if err != nil {
		s.logger.Warnf("failed to receive control-channel handshake: %v", err)
		return
	}
	if transport != utils.SG_Chan {
		s.logger.Warnf("discarding non-control connection from %s", conn.RemoteAddr())
		return
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		s.logger.Warnf("failed to clear control-channel handshake deadline: %v", err)
		return
	}
	if !security.TokenMatches(s.config.Token, message) {
		s.logger.Warn("invalid authentication token received")
		return
	}
	if s.ctx.Err() != nil {
		return
	}
	if s.config.RuntimeSettings != nil {
		if err := applyRuntimeTCPOptions(conn, s.config.RuntimeSettings, runtimecfg.Values{}); err != nil {
			s.logger.Warnf("failed to apply runtime TCP options to UDP control peer %s: %v", conn.RemoteAddr(), err)
		}
	}
	if err := utils.SendBinaryTransportString(conn, s.config.Token, controlHandshakeCapability(s.config.RuntimeSettings)); err != nil {
		s.logger.Warnf("failed to complete control-channel handshake: %v", err)
		return
	}

	s.controlMu.Lock()
	existingControl := s.controlChannel
	s.controlChannel = conn
	s.controlMu.Unlock()
	if existingControl != nil && existingControl != conn {
		s.logger.Info("replacing previous UDP control channel")
		_ = existingControl.Close()
	}

	authenticated = true
	stopConnClose()
	s.logger.Info("UDP control channel successfully established")
	select {
	case s.controlReady <- conn:
	case <-s.ctx.Done():
		return
	}
}

func (s *UdpTransport) restartControlChannel(expected net.Conn) {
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
	s.config.TunnelStatus = "Disconnected (UDP)"
	s.usageMonitor.SetTunnelStatus(s.config.TunnelStatus)
	_ = expected.Close()
	s.logger.Warn("control channel lost; awaiting replacement without restarting UDP tunnel listeners")
}

func (s *UdpTransport) channelHandler(controlChannel net.Conn) {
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

func (s *UdpTransport) tunnelListener() {
	tunnelUDPAddr, err := net.ResolveUDPAddr("udp", s.config.BindAddr)
	if err != nil {
		s.logger.Errorf("failed to resolve DTLS tunnel address: %v", err)
		s.cancel()
		return
	}

	listener, err := dtls.ListenWithOptions("udp", tunnelUDPAddr, s.config.DTLSOptions...)
	if err != nil {
		s.logger.Errorf("failed to start DTLS listener: %v", err)
		s.cancel()
		return
	}

	s.logger.Infof("DTLS tunnel listener started on %s", listener.Addr())
	s.acceptTunnelConn(listener)
	_ = listener.Close()
}

func completeDTLSHandshake(ctx context.Context, conn net.Conn) error {
	handshaker, ok := conn.(interface {
		HandshakeContext(context.Context) error
	})
	if !ok {
		return fmt.Errorf("DTLS connection does not expose HandshakeContext")
	}

	handshakeCtx, cancel := context.WithTimeout(ctx, serverTLSHandshakeTimeout)
	defer cancel()
	return handshaker.HandshakeContext(handshakeCtx)
}

func (s *UdpTransport) acceptTunnelConn(listener net.Listener) {
	limiter := newHandshakeLimiter(maxConcurrentServerHandshakes)
	for {
		conn, err := network.AcceptContext(s.ctx, listener)
		if err != nil {
			if s.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			s.logger.Warnf("DTLS accept failed: %v", err)
			continue
		}

		if !limiter.TryAcquire() {
			s.logger.Warnf("DTLS handshake capacity reached; rejecting association from %s", conn.RemoteAddr())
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

func (s *UdpTransport) handleTunnelConn(conn net.Conn) {
	stopConnClose := context.AfterFunc(s.ctx, func() { _ = conn.Close() })
	callbackOwned := false
	defer func() {
		if !callbackOwned {
			stopConnClose()
			_ = conn.Close()
		}
	}()

	if err := completeDTLSHandshake(s.ctx, conn); err != nil {
		if s.ctx.Err() == nil {
			s.logger.Warnf("DTLS handshake rejected from %s: %v", conn.RemoteAddr(), err)
		}
		return
	}
	if s.ctx.Err() != nil {
		return
	}

	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		s.logger.Warnf("failed to set DTLS application authentication deadline: %v", err)
		return
	}
	authBuf := make([]byte, 1024)
	n, authErr := conn.Read(authBuf)
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		s.logger.Warnf("failed to clear DTLS application authentication deadline: %v", err)
		return
	}
	if authErr != nil || !security.TokenMatches(s.config.Token, string(authBuf[:n])) {
		s.logger.Warnf("DTLS application authentication rejected from %s", conn.RemoteAddr())
		return
	}

	key := conn.RemoteAddr().String()
	tunnelConn := &TunnelUDPConn{
		timeCreated: time.Now().UnixNano(),
		payload:     make(chan []byte, maxDTLSPayloadQueue),
		conn:        conn,
		key:         key,
		ping:        make(chan struct{}),
		done:        make(chan struct{}),
		mu:          &sync.Mutex{},
		stopClose:   stopConnClose,
	}
	callbackOwned = true

	s.activeMu.Lock()
	if _, exists := s.activeConnections[key]; exists {
		s.activeMu.Unlock()
		tunnelConn.Close()
		s.logger.Debugf("duplicate DTLS association from %s rejected", key)
		return
	}
	if len(s.activeConnections) >= maxActiveDTLSSessions {
		s.activeMu.Unlock()
		s.logger.Warnf("DTLS association limit reached; rejecting %s", key)
		tunnelConn.Close()
		return
	}
	s.activeConnections[key] = tunnelConn
	s.activeMu.Unlock()

	if !s.launch(func() { s.readTunnelConn(tunnelConn) }) || !s.launch(func() { s.keepAlive(tunnelConn) }) {
		tunnelConn.Close()
		s.activeMu.Lock()
		delete(s.activeConnections, key)
		s.activeMu.Unlock()
		return
	}

	select {
	case s.tunnelChannel <- tunnelConn:
		s.logger.Debugf("accepted authenticated DTLS association from %s", key)
	case <-s.ctx.Done():
		tunnelConn.Close()
		s.activeMu.Lock()
		delete(s.activeConnections, key)
		s.activeMu.Unlock()
	default:
		s.logger.Warnf("DTLS tunnel queue is full; rejecting %s", key)
		tunnelConn.Close()
		s.activeMu.Lock()
		delete(s.activeConnections, key)
		s.activeMu.Unlock()
	}
}

func (s *UdpTransport) readTunnelConn(conn *TunnelUDPConn) {
	defer func() {
		conn.Close()
		s.activeMu.Lock()
		if current, ok := s.activeConnections[conn.key]; ok && current == conn {
			delete(s.activeConnections, conn.key)
		}
		s.activeMu.Unlock()
	}()
	buf := make([]byte, maxUDPReadBufferSize)
	for {
		n, err := conn.conn.Read(buf)
		if err != nil {
			if s.ctx.Err() == nil {
				s.logger.Debugf("DTLS association %s closed: %v", conn.key, err)
			}
			return
		}
		if n > maxDTLSPayloadSize {
			s.logger.Warnf("dropping oversized DTLS datagram (%d bytes, maximum %d)", n, maxDTLSPayloadSize)
			continue
		}
		// A zero-length UDP datagram is valid and must be forwarded just like
		// any other datagram. append preserves an empty payload as a nil slice,
		// which remains a valid value on the payload channel.
		packet := append([]byte(nil), buf[:n]...)
		select {
		case <-conn.done:
			return
		case conn.payload <- packet:
		default:
			s.logger.Warnf("DTLS payload queue full for %s; dropping datagram", conn.key)
		}
	}
}

func (s *UdpTransport) parsePortMappings() {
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
					}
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
					}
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

func (s *UdpTransport) localListener(localAddr, remoteAddr string) {
	localUDPAddr, err := net.ResolveUDPAddr("udp", localAddr)
	if err != nil {
		s.logger.Errorf("failed to resolve local UDP address %s: %v", localAddr, err)
		s.cancel()
		return
	}

	listener, err := net.ListenUDP("udp", localUDPAddr)
	if err != nil {
		s.logger.Errorf("failed to listen on local UDP port %s: %v", localAddr, err)
		s.cancel()
		return
	}
	stopListenerClose := context.AfterFunc(s.ctx, func() { _ = listener.Close() })
	defer stopListenerClose()
	defer listener.Close()

	s.logger.Infof("UDP listener started successfully, listening on address: %s", listener.LocalAddr().String())

	// Buffer for UDP reads
	buf := make([]byte, maxDTLSPayloadSize+1)

	// Track active connections
	activeConnections := map[string]*LocalUDPConn{}

	// mutex
	mu := &sync.Mutex{}
	defer func() {
		var flowKeys []string
		mu.Lock()
		for key, localConn := range activeConnections {
			delete(activeConnections, key)
			close(localConn.payload)
			flowKeys = append(flowKeys, localConn.key)
		}
		mu.Unlock()

		s.activeMu.Lock()
		for _, key := range flowKeys {
			delete(s.activeLocalFlows, key)
		}
		s.activeMu.Unlock()
	}()

	// make a new channel for recieve udp packets
	udpChan := make(chan *LocalUDPConn, s.config.ChannelSize)

	// handle channel
	s.launch(func() { s.handleLoop(udpChan, &activeConnections, mu) })

	for {
		select {
		case <-s.ctx.Done():
			return
		default:
			n, addr, err := listener.ReadFromUDP(buf)
			if err != nil {
				if s.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
					return
				}
				s.logger.Errorf("failed to read from UDP listener: %v", err)
				continue
			}

			// Create a unique identifier for the connection based on IP and port
			if n > maxDTLSPayloadSize {
				s.logger.Warnf("dropping oversized local UDP datagram (%d bytes, maximum %d) from %s", n, maxDTLSPayloadSize, addr)
				continue
			}

			key := addr.String()

			mu.Lock()
			// Check if the connection is already active
			if existingConn, exists := activeConnections[key]; exists {
				// If connection is active and not closed, send payload
				select {
				case existingConn.payload <- append([]byte(nil), buf[:n]...):
					s.logger.Tracef("buffered %d bytes for existing connection %s", n, addr.String())
				default:
					s.logger.Warnf("payload channel for connection %s is full, dropping UDP packet", addr.String())
				}
				mu.Unlock()
				continue
			}

			mu.Unlock()

			flowKey := listener.LocalAddr().String() + "|" + key
			s.activeMu.Lock()
			if _, exists := s.activeLocalFlows[flowKey]; exists {
				s.activeMu.Unlock()
				continue
			}
			if len(s.activeLocalFlows) >= maxActiveUDPFlows {
				s.activeMu.Unlock()
				s.logger.Warnf("local UDP flow limit reached; dropping packet from %s", addr)
				continue
			}
			s.activeLocalFlows[flowKey] = struct{}{}
			s.activeMu.Unlock()

			// Keep a bounded queue for each UDP peer to cap per-client memory use.
			payloadChan := make(chan []byte, maxDTLSPayloadQueue)

			// Build the UDP connection object
			newUDPConn := LocalUDPConn{
				key:         flowKey,
				timeCreated: time.Now().UnixMilli(), // Just for debugging
				payload:     payloadChan,
				remoteAddr:  remoteAddr,
				listener:    listener,
				addr:        addr,
			}

			mu.Lock()
			// Store the new connection
			activeConnections[key] = &newUDPConn
			mu.Unlock()

			select {
			case udpChan <- &newUDPConn:
				s.logger.Debugf("accepted UDP connection from %s", addr.String())
				mu.Lock()
				if current, exists := activeConnections[key]; exists && current == &newUDPConn {
					select {
					case payloadChan <- append([]byte(nil), buf[:n]...):
					default:
						s.logger.Warnf("new UDP peer queue full for %s; dropping initial packet", addr)
					}
				}
				mu.Unlock()

				// Request a new TCP connection
				select {
				case s.reqNewConnChan <- struct{}{}:
					// Successfully requested a new TCP connection
				default:
					// The channel is full, do nothing
					s.logger.Warn("channel is full, cannot request a new connection")
				}

			default:
				s.logger.Warn("UDP channel is full, dropping packet.")
				// Close the newly created connection as it couldn't be added
				close(newUDPConn.payload)
				mu.Lock()
				delete(activeConnections, key)
				mu.Unlock()
				s.activeMu.Lock()
				delete(s.activeLocalFlows, flowKey)
				s.activeMu.Unlock()
			}

		}
	}
}

func (s *UdpTransport) handleLoop(udpChan chan *LocalUDPConn, activeConnections *map[string]*LocalUDPConn, mu *sync.Mutex) {
	for {
		select {
		case <-s.ctx.Done():
			return
		case localConn := <-udpChan:
			if localConn == nil {
				continue
			}

			remaining := 3*time.Second - time.Since(time.UnixMilli(localConn.timeCreated))
			if remaining <= 0 {
				s.expireLocalUDPFlow(localConn, activeConnections, mu)
				continue
			}

			timer := time.NewTimer(remaining)
			assigned := false
			for !assigned {
				select {
				case <-s.ctx.Done():
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					return
				case <-timer.C:
					s.expireLocalUDPFlow(localConn, activeConnections, mu)
					s.logger.Debugf("timed out waiting for DTLS capacity for %s", localConn.addr)
					assigned = true
				case tunnelConn := <-s.tunnelChannel:
					if tunnelConn == nil {
						continue
					}
					select {
					case <-tunnelConn.done:
						continue
					default:
					}
					select {
					case <-tunnelConn.ping:
					default:
						close(tunnelConn.ping)
					}
					tunnelConn.mu.Lock()
					_, err := tunnelConn.conn.Write([]byte(localConn.remoteAddr))
					tunnelConn.mu.Unlock()
					if err != nil {
						s.logger.Warnf("failed to assign UDP target over DTLS: %v", err)
						tunnelConn.Close()
						continue
					}
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					if !s.launch(func() { s.udpCopy(localConn, tunnelConn, activeConnections, mu) }) {
						tunnelConn.Close()
						s.expireLocalUDPFlow(localConn, activeConnections, mu)
						assigned = true
						continue
					}
					s.logger.Debugf("assigned DTLS association %s to local UDP peer %s", tunnelConn.key, localConn.addr)
					assigned = true
				}
			}
		}
	}
}

func (s *UdpTransport) expireLocalUDPFlow(localConn *LocalUDPConn, activeConnections *map[string]*LocalUDPConn, mu *sync.Mutex) {
	mu.Lock()
	if current, ok := (*activeConnections)[localConn.addr.String()]; ok && current == localConn {
		delete(*activeConnections, localConn.addr.String())
		close(localConn.payload)
	}
	mu.Unlock()

	s.activeMu.Lock()
	delete(s.activeLocalFlows, localConn.key)
	s.activeMu.Unlock()
}

func (s *UdpTransport) udpCopy(udpLocal *LocalUDPConn, udpTunnel *TunnelUDPConn, activeConnections *map[string]*LocalUDPConn, mu *sync.Mutex) {
	localDone := make(chan struct{})
	activity := make(chan struct{}, 1)
	if !s.launch(func() { defer close(localDone); s.udpLocalCopy(udpLocal, udpTunnel, activity) }) {
		close(localDone)
		udpTunnel.Close()
	}
	s.udpTunnelCopy(udpTunnel, udpLocal, activity, localDone)
	udpTunnel.Close()
	mu.Lock()
	if current, ok := (*activeConnections)[udpLocal.addr.String()]; ok && current == udpLocal {
		delete(*activeConnections, udpLocal.addr.String())
		close(udpLocal.payload)
	}
	mu.Unlock()
	s.activeMu.Lock()
	delete(s.activeConnections, udpTunnel.key)
	delete(s.activeLocalFlows, udpLocal.key)
	s.activeMu.Unlock()
	<-localDone
}

func (s *UdpTransport) udpLocalCopy(from *LocalUDPConn, to *TunnelUDPConn, activity chan<- struct{}) {
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-to.done:
			return
		case data, ok := <-from.payload:
			if !ok {
				return
			}
			to.mu.Lock()
			_, writeErr := to.conn.Write(data)
			to.mu.Unlock()
			if writeErr != nil {
				s.logger.Debugf("DTLS write to tunnel %s failed: %v", to.key, writeErr)
				return
			}
			if s.config.Sniffer {
				s.usageMonitor.AddOrUpdatePort(from.listener.LocalAddr().(*net.UDPAddr).Port, uint64(len(data)))
			}
			select {
			case activity <- struct{}{}:
			default:
			}
		}
	}
}

func (s *UdpTransport) udpTunnelCopy(from *TunnelUDPConn, to *LocalUDPConn, activity <-chan struct{}, localDone <-chan struct{}) {
	timer := time.NewTimer(60 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-from.done:
			return
		case <-localDone:
			return
		case <-activity:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(60 * time.Second)
		case data, ok := <-from.payload:
			if !ok {
				return
			}
			// A zero-length UDP datagram is valid traffic. Forward it and
			// refresh the shared idle timer just like any other datagram.
			n, err := to.listener.WriteToUDP(data, to.addr)
			if err != nil {
				s.logger.Debugf("failed to forward DTLS payload to local UDP peer %s: %v", to.addr, err)
				return
			}
			if s.config.Sniffer {
				s.usageMonitor.AddOrUpdatePort(to.listener.LocalAddr().(*net.UDPAddr).Port, uint64(n))
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(60 * time.Second)
		case <-timer.C:
			return
		}
	}
}

func (s *UdpTransport) closeActiveConnections() {
	s.activeMu.Lock()
	connections := make([]*TunnelUDPConn, 0, len(s.activeConnections))
	for _, conn := range s.activeConnections {
		connections = append(connections, conn)
	}
	s.activeMu.Unlock()
	for _, conn := range connections {
		conn.Close()
	}
}

func (s *UdpTransport) keepAlive(conn *TunnelUDPConn) {
	keepAliveCtx, cancel := context.WithCancel(s.ctx)
	defer cancel()

	heartbeatInterval := effectiveHeartbeatInterval(s.config.Heartbeat)
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	var runtimeUpdates <-chan runtimecfg.Snapshot
	if s.config.RuntimeSettings != nil {
		runtimeUpdates = s.config.RuntimeSettings.Subscribe(keepAliveCtx)
	}

	for {
		select {
		case snapshot, ok := <-runtimeUpdates:
			if !ok {
				return
			}
			if snapshot.Values.Heartbeat > 0 && snapshot.Values.Heartbeat != heartbeatInterval {
				heartbeatInterval = snapshot.Values.Heartbeat
				ticker.Reset(heartbeatInterval)
				s.logger.Infof("runtime DTLS ping interval applied: %s", heartbeatInterval)
			}
		case <-keepAliveCtx.Done():
			return
		case <-conn.done:
			return
		case <-conn.ping:
			return
		case <-ticker.C:
			conn.mu.Lock()
			_, err := conn.conn.Write([]byte{utils.SG_Ping})
			conn.mu.Unlock()
			if err != nil {
				conn.Close()
				return
			}
		}
	}
}
