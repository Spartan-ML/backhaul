package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/musix/backhaul/config"
	"github.com/musix/backhaul/internal/runtimecfg"
	"github.com/musix/backhaul/internal/security"
	"github.com/musix/backhaul/internal/utils"
	"github.com/musix/backhaul/internal/utils/handlers"
	"github.com/musix/backhaul/internal/utils/network"
	"github.com/musix/backhaul/internal/web"

	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
)

type WsTransport struct {
	controlWorkersOnce sync.Once
	config             *WsConfig
	parentctx          context.Context
	ctx                context.Context
	cancel             context.CancelFunc
	logger             *logrus.Logger
	tunnelChannel      chan TunnelChannel
	localChannel       chan LocalTCPConn
	reqNewConnChan     chan struct{}
	controlMu          sync.RWMutex
	controlWriteMu     sync.Mutex
	controlChannel     *websocket.Conn
	restartMutex       sync.Mutex
	wg                 sync.WaitGroup
	launchMu           sync.Mutex
	stopping           bool
	usageMonitor       *web.Usage
}

type WsConfig struct {
	BindAddr        string
	TLSConfig       *tls.Config
	SnifferLog      string
	TLSCertFile     string // Path to the TLS certificate file
	TLSKeyFile      string // Path to the TLS key file
	RuntimeSettings *runtimecfg.Manager
	TunnelStatus    string
	Token           string
	Ports           []string
	Nodelay         bool
	Sniffer         bool
	KeepAlive       time.Duration
	Heartbeat       time.Duration // in seconds
	ChannelSize     int
	WebPort         int
	Mode            config.TransportType // ws or wss
}

func NewWSServer(parentCtx context.Context, config *WsConfig, logger *logrus.Logger) *WsTransport {
	// Create a derived context from the parent context
	ctx, cancel := context.WithCancel(parentCtx)

	// Initialize the TcpTransport struct
	server := &WsTransport{
		config:         config,
		parentctx:      parentCtx,
		ctx:            ctx,
		cancel:         cancel,
		logger:         logger,
		tunnelChannel:  make(chan TunnelChannel, config.ChannelSize),
		localChannel:   make(chan LocalTCPConn, config.ChannelSize),
		reqNewConnChan: make(chan struct{}, config.ChannelSize),
		controlChannel: nil, // will be set when a control connection is established
		usageMonitor:   web.NewDataStore(fmt.Sprintf("127.0.0.1:%v", config.WebPort), ctx, config.SnifferLog, config.Sniffer, config.TunnelStatus, logger),
	}

	return server
}

func (s *WsTransport) setControlChannel(conn *websocket.Conn) {
	s.controlMu.Lock()
	s.controlChannel = conn
	s.controlMu.Unlock()
}

func (s *WsTransport) getControlChannel() *websocket.Conn {
	s.controlMu.RLock()
	defer s.controlMu.RUnlock()
	return s.controlChannel
}

func (s *WsTransport) launch(task func()) bool {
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

func (s *WsTransport) Start() {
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

		s.tunnelChannel = make(chan TunnelChannel, s.config.ChannelSize)
		s.localChannel = make(chan LocalTCPConn, s.config.ChannelSize)
		s.reqNewConnChan = make(chan struct{}, s.config.ChannelSize)
		s.controlWorkersOnce = sync.Once{}
		s.setControlChannel(nil)
		s.config.TunnelStatus = fmt.Sprintf("Disconnected (%s)", "WS")
		s.usageMonitor.SetTunnelStatus(fmt.Sprintf("Disconnected (%s)", "WS"))
		s.usageMonitor = web.NewDataStore(fmt.Sprintf("127.0.0.1:%v", s.config.WebPort), cycleCtx, s.config.SnifferLog, s.config.Sniffer, s.config.TunnelStatus, s.logger)
		if s.config.WebPort > 0 || s.config.Sniffer {
			s.launch(s.usageMonitor.Monitor)
		}
		s.launch(s.tunnelListener)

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

func (s *WsTransport) closePendingConnections() {
	for {
		select {
		case tunnel := <-s.tunnelChannel:
			if tunnel.conn != nil {
				_ = tunnel.conn.Close()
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

func (s *WsTransport) Restart() {
	s.restartMutex.Lock()
	cancel := s.cancel
	s.restartMutex.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *WsTransport) restartControlChannel(expected *websocket.Conn) {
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
	s.config.TunnelStatus = fmt.Sprintf("Disconnected (%s)", "WS")
	s.usageMonitor.SetTunnelStatus(s.config.TunnelStatus)
	_ = expected.Close()
	s.logger.Warn("control channel lost; awaiting replacement without restarting tunnel listeners")
}

func (s *WsTransport) channelHandler(controlChannel *websocket.Conn) {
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
			return utils.SendWebSocketControlPayloadLocked(&s.controlWriteMu, controlChannel, websocket.BinaryMessage, utils.SG_RuntimeUpdate, payload)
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
	messageChan := make(chan utils.ControlMessage, 10)
	controlDone := make(chan struct{})

	// Separate goroutine to continuously listen for messages
	if !s.launch(func() {
		defer close(controlDone)
		for {
			select {
			case <-s.ctx.Done():
				return

			default:
				_, frame, err := controlChannel.ReadMessage()
				// Exit if there's an error
				if err != nil {
					s.logger.Error("failed to read from channel connection. ", err)
					s.restartControlChannel(controlChannel)
					return
				}
				msg, parseErr := utils.ParseWebSocketControlMessage(frame)
				if parseErr != nil {
					s.logger.Warnf("invalid control message: %v", parseErr)
					s.restartControlChannel(controlChannel)
					return
				}
				select {
				case messageChan <- msg:
				case <-s.ctx.Done():
					return
				}
			}
		}
	}) {
		return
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
				s.logger.Infof("runtime heartbeat interval applied: %s", heartbeatInterval)
			}
		case <-controlDone:
			return

		case <-s.ctx.Done():
			_ = utils.SendWebSocketControlByteLocked(&s.controlWriteMu, controlChannel, websocket.BinaryMessage, utils.SG_Closed)
			return
		case <-s.reqNewConnChan:
			err := utils.SendWebSocketControlByteLocked(&s.controlWriteMu, controlChannel, websocket.BinaryMessage, utils.SG_Chan)
			if err != nil {
				s.logger.Error("failed to send request new connection signal. ", err)
				s.restartControlChannel(controlChannel)
				return
			}

		case <-ticker.C:
			err := utils.SendWebSocketControlByteLocked(&s.controlWriteMu, controlChannel, websocket.BinaryMessage, utils.SG_HB)
			if err != nil {
				s.logger.Errorf("failed to send heartbeat signal. Error: %v.", err)
				s.restartControlChannel(controlChannel)
				return
			}
			s.logger.Debug("heartbeat signal sent successfully")

		case msg, ok := <-messageChan:
			if !ok {
				s.logger.Error("channel closed, likely due to an error in WebSocket read")
				return
			}
			switch msg.Code {
			case utils.SG_RuntimeUpdate:
				if s.config.RuntimeSettings == nil {
					s.logger.Warn("received peer runtime update without runtime settings")
				} else if err := s.config.RuntimeSettings.PeerCoordinator().HandleMessageForSession(msg.Payload, peerSession); err != nil {
					s.logger.Warnf("peer runtime update rejected: %v", err)
				}

			case utils.SG_HB:
				s.logger.Trace("heartbeat signal received successfully")

			case utils.SG_Closed:
				s.logger.Warn("control channel has been closed by the client")
				s.restartControlChannel(controlChannel)
				return

			case utils.SG_RTT:
				if err := utils.SendWebSocketControlByteLocked(&s.controlWriteMu, controlChannel, websocket.BinaryMessage, utils.SG_RTT); err != nil {
					s.logger.Errorf("failed to reply to RTT probe: %v", err)
					s.restartControlChannel(controlChannel)
					return
				}

			default:
				s.logger.Errorf("unexpected response from channel: %v", msg)
				s.restartControlChannel(controlChannel)
				return
			}

		}
	}
}

func (s *WsTransport) tunnelListener() {
	addr := s.config.BindAddr
	upgrader := websocket.Upgrader{
		ReadBufferSize:   16 * 1024,
		WriteBufferSize:  16 * 1024,
		HandshakeTimeout: 45 * time.Second,
	}

	// Create an HTTP server
	server := &http.Server{
		Addr:              addr,
		IdleTimeout:       -1,
		ReadHeaderTimeout: 15 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.logger.Tracef("received http request from %s", r.RemoteAddr)

			if r.URL.Path != "/channel" && r.URL.Path != "/tunnel" && !strings.HasPrefix(r.URL.Path, "/tunnel/") {
				http.NotFound(w, r)
				return
			}

			// Read the "Authorization" header
			authHeader := r.Header.Get("Authorization")
			if !security.BearerTokenMatches(s.config.Token, authHeader) {
				s.logger.Warnf("unauthorized request from %s, closing connection", r.RemoteAddr)
				http.Error(w, "unauthorized", http.StatusUnauthorized) // Send 401 Unauthorized response
				return
			}

			responseHeader := http.Header{}
			if r.URL.Path == "/channel" && s.config.RuntimeSettings != nil {
				responseHeader.Set("X-Backhaul-Runtime-Protocol", "3")
			}
			conn, err := upgrader.Upgrade(w, r, responseHeader)
			if err != nil {
				s.logger.Errorf("failed to upgrade connection from %s: %v", r.RemoteAddr, err)
				return
			}
			if err := applyRuntimeTCPOptions(conn.NetConn(), s.config.RuntimeSettings, runtimecfg.Values{KeepAlive: s.config.KeepAlive}); err != nil {
				s.logger.Warnf("failed to apply runtime TCP options for WebSocket peer %s: %v", r.RemoteAddr, err)
			}
			network.SetWebSocketReadLimit(conn, r.URL.Path)
			if r.URL.Path == "/channel" {
				s.controlMu.Lock()
				existingControl := s.controlChannel
				s.controlChannel = conn
				s.controlMu.Unlock()
				if existingControl != nil && existingControl != conn {
					s.logger.Warn("replacing the previous control channel without restarting tunnel workers")
					_ = existingControl.Close()
				}
				stopClose := context.AfterFunc(s.ctx, func() { _ = conn.Close() })

				s.logger.Info("control channel established successfully")

				numCPU := runtime.NumCPU()
				if numCPU > 4 {
					numCPU = 4 // Max allowed handler is 4
				}

				if !s.launch(func() {
					defer stopClose()
					s.channelHandler(conn)
				}) {
					stopClose()
					_ = conn.Close()
					return
				}
				s.controlWorkersOnce.Do(func() {
					if !s.launch(s.parsePortMappings) {
						s.Restart()
						return
					}
					s.logger.Infof("starting %d handle loops on each CPU thread", numCPU)
					for i := 0; i < numCPU; i++ {
						if !s.launch(s.handleLoop) {
							s.Restart()
							return
						}
					}
				})

				s.config.TunnelStatus = fmt.Sprintf("Connected (%s)", s.config.Mode)
				s.usageMonitor.SetTunnelStatus(fmt.Sprintf("Connected (%s)", s.config.Mode))

			} else if strings.HasPrefix(r.URL.Path, "/tunnel") {
				wsConn := TunnelChannel{
					conn: conn,
					ping: make(chan struct{}),
					mu:   &sync.Mutex{},
				}
				select {
				case s.tunnelChannel <- wsConn:
					if !s.launch(func() { s.keepAlive(&wsConn) }) {
						_ = conn.Close()
					}
					s.logger.Debugf("websocket connection accepted from %s", conn.RemoteAddr().String())
				default:
					s.logger.Warnf("websocket tunnel channel is full, closing connection from %s", conn.RemoteAddr().String())
					conn.Close()
				}
			}
		}),
	}

	rawListener, err := net.Listen("tcp", addr)
	if err != nil {
		s.logger.Errorf("failed to listen on %s: %v", addr, err)
		s.cancel()
		return
	}
	listener := newHandshakeLimitedListener(s.ctx, tls.NewListener(rawListener, s.config.TLSConfig), maxConcurrentServerHandshakes)
	server.ConnState = func(conn net.Conn, state http.ConnState) {
		if state == http.StateActive || state == http.StateClosed || state == http.StateHijacked {
			listener.Release(conn)
		}
	}
	serveDone := make(chan error, 1)
	serveFinished := make(chan struct{})
	go func() {
		s.logger.Infof("mutually authenticated WebSocket TLS listener starting on %s", addr)
		serveDone <- server.Serve(listener)
		close(serveFinished)
	}()
	s.launch(func() { watchHTTPServer(s.ctx, serveFinished, s.Restart, s.logger, "WebSocket") })

	<-s.ctx.Done()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		s.logger.Warnf("graceful WebSocket shutdown failed: %v; forcing close", err)
		_ = server.Close()
	}
	if err := <-serveDone; err != nil && err != http.ErrServerClosed {
		s.logger.Errorf("WebSocket server stopped: %v", err)
	}

	if controlChannel := s.getControlChannel(); controlChannel != nil {
		_ = controlChannel.Close()
	}

}

func (s *WsTransport) parsePortMappings() {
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

func (s *WsTransport) localListener(localAddr string, remoteAddr string) {
	portListener, err := net.Listen("tcp", localAddr)
	if err != nil {
		s.logger.Errorf("failed to start listener on %s: %v", localAddr, err)
		s.cancel()
		return
	}

	//close local listener after context cancellation
	defer portListener.Close()

	s.logger.Infof("listener started successfully, listening on address: %s", portListener.Addr().String())

	s.acceptLocalConn(portListener, remoteAddr)

	<-s.ctx.Done()
}

func (s *WsTransport) acceptLocalConn(listener net.Listener, remoteAddr string) {
	for {
		select {
		case <-s.ctx.Done():
			return

		default:
			s.logger.Debugf("waiting to accept incoming connection on %s", listener.Addr().String())
			conn, err := network.AcceptContext(s.ctx, listener)
			if err != nil {
				if s.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
					return
				}
				s.logger.Debugf("failed to accept connection on %s: %v", listener.Addr().String(), err)
				continue
			}

			// discard any non-tcp connection
			tcpConn, ok := conn.(*net.TCPConn)
			if !ok {
				s.logger.Warnf("disarded non-TCP connection from %s", conn.RemoteAddr().String())
				conn.Close()
				continue
			}

			// trying to enable tcpnodelay
			if !s.config.Nodelay {
				if err := tcpConn.SetNoDelay(s.config.Nodelay); err != nil {
					s.logger.Warnf("failed to set TCP_NODELAY for %s: %v", tcpConn.RemoteAddr().String(), err)
				} else {
					s.logger.Tracef("TCP_NODELAY disabled for %s", tcpConn.RemoteAddr().String())
				}
			}

			// Set keep-alive settings
			if err := tcpConn.SetKeepAlive(true); err != nil {
				s.logger.Warnf("failed to enable TCP keep-alive for %s: %v", tcpConn.RemoteAddr().String(), err)
			} else {
				s.logger.Tracef("TCP keep-alive enabled for %s", tcpConn.RemoteAddr().String())
			}
			if err := tcpConn.SetKeepAlivePeriod(s.config.KeepAlive); err != nil {
				s.logger.Warnf("failed to set TCP keep-alive period for %s: %v", tcpConn.RemoteAddr().String(), err)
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

func (s *WsTransport) handleLoop() {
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
				case tunnelConnection := <-s.tunnelChannel:
					close(tunnelConnection.ping)
					tunnelConnection.mu.Lock()
					writeErr := tunnelConnection.conn.WriteMessage(websocket.TextMessage, []byte(localConn.remoteAddr))
					tunnelConnection.mu.Unlock()
					if writeErr != nil {
						s.logger.Debugf("failed to send target address over WebSocket: %v", writeErr)
						_ = tunnelConnection.conn.Close()
						continue loop
					}
					// Handle data exchange between connections
					if !s.launch(func() {
						handlers.WSConnectionHandler(s.ctx, tunnelConnection.conn, localConn.conn, s.logger, s.usageMonitor, localConn.conn.LocalAddr().(*net.TCPAddr).Port, s.config.Sniffer)
					}) {
						_ = tunnelConnection.conn.Close()
						_ = localConn.conn.Close()
					}
					break loop
				}
			}
		}
	}
}

func (s *WsTransport) keepAlive(conn *TunnelChannel) {
	keepAliveCtx, cancel := context.WithCancel(s.ctx)
	defer cancel()

	heartbeatInterval := effectiveHeartbeatInterval(s.config.Heartbeat)
	ticker := time.NewTicker(heartbeatInterval) // Send periodic pings to the client.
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
				s.logger.Infof("runtime WebSocket ping interval applied: %s", heartbeatInterval)
			}
		case <-keepAliveCtx.Done():
			conn.conn.Close()
			return
		case <-conn.ping:
			s.logger.Trace("ping channel closed")
			return
		case <-ticker.C:
			// Try to acquire the lock without blocking
			locked := conn.mu.TryLock()
			if !locked {
				// If the lock is held by another operation, stop the pingSender
				s.logger.Trace("write operation in progress, stopping pingSender")
				return
			}

			if err := conn.conn.WriteMessage(websocket.BinaryMessage, []byte{utils.SG_Ping}); err != nil {
				conn.mu.Unlock()
				conn.conn.Close()
				return
			}
			conn.mu.Unlock()
			s.logger.Trace("ping sent to the client")
		}
	}
}
