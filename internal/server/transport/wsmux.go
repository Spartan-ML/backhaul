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
	"sync/atomic"
	"time"

	"github.com/musix/backhaul/config" // for mode
	"github.com/musix/backhaul/internal/runtimecfg"
	"github.com/musix/backhaul/internal/security"
	"github.com/musix/backhaul/internal/utils"
	"github.com/musix/backhaul/internal/utils/handlers"
	"github.com/musix/backhaul/internal/utils/network"
	"github.com/musix/backhaul/internal/web"
	"github.com/xtaci/smux"

	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
)

type WsMuxTransport struct {
	controlWorkersOnce sync.Once
	config             *WsMuxConfig
	smuxConfig         *smux.Config
	parentctx          context.Context
	ctx                context.Context
	cancel             context.CancelFunc
	logger             *logrus.Logger
	tunnelChannel      chan *smux.Session
	localChannel       chan LocalTCPConn
	reqNewConnChan     chan struct{}
	controlMu          sync.RWMutex
	statusMu           sync.Mutex
	controlWriteMu     sync.Mutex
	controlChannel     *websocket.Conn
	usageMonitor       *web.Usage
	restartMutex       sync.Mutex
	wg                 sync.WaitGroup
	launchMu           sync.Mutex
	stopping           bool
	streamCounter      int32
	sessionCounter     int32
}

type WsMuxConfig struct {
	BindAddr         string
	TLSConfig        *tls.Config
	Token            string
	SnifferLog       string
	TLSCertFile      string // Path to the TLS certificate file
	TLSKeyFile       string // Path to the TLS key file
	TunnelStatus     string
	Ports            []string
	Nodelay          bool
	Sniffer          bool
	KeepAlive        time.Duration
	Heartbeat        time.Duration // in seconds
	ChannelSize      int
	MuxCon           int
	MuxVersion       int
	MaxFrameSize     int
	MaxReceiveBuffer int
	MaxStreamBuffer  int
	WebPort          int
	Mode             config.TransportType // ws or wss
	ProxyProtocol    bool
	RuntimeSettings  *runtimecfg.Manager
}

func NewWSMuxServer(parentCtx context.Context, config *WsMuxConfig, logger *logrus.Logger) *WsMuxTransport {
	// Create a derived context from the parent context
	ctx, cancel := context.WithCancel(parentCtx)

	// Initialize the TcpTransport struct
	server := &WsMuxTransport{
		smuxConfig: &smux.Config{
			Version:           config.MuxVersion,
			KeepAliveInterval: 20 * time.Second,
			KeepAliveTimeout:  40 * time.Second,
			MaxFrameSize:      config.MaxFrameSize,
			MaxReceiveBuffer:  config.MaxReceiveBuffer,
			MaxStreamBuffer:   config.MaxStreamBuffer,
		},
		config:         config,
		parentctx:      parentCtx,
		ctx:            ctx,
		cancel:         cancel,
		logger:         logger,
		tunnelChannel:  make(chan *smux.Session, config.ChannelSize),
		localChannel:   make(chan LocalTCPConn, config.ChannelSize),
		reqNewConnChan: make(chan struct{}, config.ChannelSize),
		streamCounter:  0,
		sessionCounter: 0,
		controlChannel: nil, // will be set when a control connection is established
		usageMonitor:   web.NewDataStore(fmt.Sprintf("127.0.0.1:%v", config.WebPort), ctx, config.SnifferLog, config.Sniffer, config.TunnelStatus, logger),
	}

	return server
}

func (s *WsMuxTransport) setControlChannel(conn *websocket.Conn) {
	s.controlMu.Lock()
	s.controlChannel = conn
	s.controlMu.Unlock()
}

func (s *WsMuxTransport) getControlChannel() *websocket.Conn {
	s.controlMu.RLock()
	defer s.controlMu.RUnlock()
	return s.controlChannel
}

func (s *WsMuxTransport) setTunnelStatus(status string) {
	s.statusMu.Lock()
	defer s.statusMu.Unlock()
	s.config.TunnelStatus = status
	s.usageMonitor.SetTunnelStatus(status)
}

func (s *WsMuxTransport) launch(task func()) bool {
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

func (s *WsMuxTransport) Start() {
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
		s.localChannel = make(chan LocalTCPConn, s.config.ChannelSize)
		s.reqNewConnChan = make(chan struct{}, s.config.ChannelSize)
		s.streamCounter = 0
		s.sessionCounter = 0
		s.controlWorkersOnce = sync.Once{}
		s.setControlChannel(nil)
		disconnectedStatus := fmt.Sprintf("Disconnected (%s)", "WSMUX")
		s.setTunnelStatus(disconnectedStatus)
		s.usageMonitor = web.NewDataStore(fmt.Sprintf("127.0.0.1:%v", s.config.WebPort), cycleCtx, s.config.SnifferLog, s.config.Sniffer, disconnectedStatus, s.logger)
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

func (s *WsMuxTransport) closePendingConnections() {
	for {
		select {
		case session := <-s.tunnelChannel:
			if session != nil {
				_ = session.Close()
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

func (s *WsMuxTransport) Restart() {
	s.restartMutex.Lock()
	cancel := s.cancel
	s.restartMutex.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *WsMuxTransport) restartControlChannel(expected *websocket.Conn) {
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
	s.setTunnelStatus(fmt.Sprintf("Disconnected (%s)", "WSMUX"))
	_ = expected.Close()
	s.logger.Warn("control channel lost; awaiting replacement without restarting tunnel listeners")
}

func (s *WsMuxTransport) channelHandler(controlChannel *websocket.Conn) {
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

func (s *WsMuxTransport) tunnelListener() {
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

				s.setTunnelStatus(fmt.Sprintf("Connected (%s)", s.config.Mode))

			} else if strings.HasPrefix(r.URL.Path, "/tunnel") {
				session, err := smux.Client(conn.NetConn(), s.smuxConfig)
				if err != nil {
					s.logger.Errorf("failed to create MUX session for connection %s: %v", conn.RemoteAddr().String(), err)
					conn.Close()
					return
				}
				if !s.launch(func() {
					select {
					case <-s.ctx.Done():
						_ = session.Close()
					case <-session.CloseChan():
					}
				}) {
					_ = session.Close()
					return
				}
				select {
				case s.tunnelChannel <- session: // ok
				default:
					s.logger.Warnf("tunnel listener channel is full, discarding TCP connection from %s", conn.LocalAddr().String())
					_ = session.Close()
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
	s.launch(func() { watchHTTPServer(s.ctx, serveFinished, s.Restart, s.logger, "WebSocket mux") })

	<-s.ctx.Done()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		s.logger.Warnf("graceful WebSocket shutdown failed: %v; forcing close", err)
		_ = server.Close()
	}
	if controlChannel := s.getControlChannel(); controlChannel != nil {
		_ = controlChannel.Close()
	}
	if err := <-serveDone; err != nil && err != http.ErrServerClosed {
		s.logger.Errorf("WebSocket server stopped: %v", err)
	}
}

func (s *WsMuxTransport) parsePortMappings() {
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

func (s *WsMuxTransport) localListener(localAddr string, remoteAddr string) {
	listener, err := net.Listen("tcp", localAddr)
	if err != nil {
		s.logger.Errorf("failed to start listener on %s: %v", localAddr, err)
		s.cancel()
		return
	}

	//close local listener after context cancellation
	defer listener.Close()

	s.acceptLocalConn(listener, remoteAddr)

	s.logger.Infof("listener started successfully, listening on address: %s", listener.Addr().String())

	<-s.ctx.Done()
}

func (s *WsMuxTransport) acceptLocalConn(listener net.Listener, remoteAddr string) {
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

			// Reserve the stream count before publishing the connection so a
			// session cannot consume and decrement it before this increment.
			atomic.AddInt32(&s.streamCounter, 1)
			select {
			case s.localChannel <- LocalTCPConn{conn: conn, remoteAddr: remoteAddr, timeCreated: time.Now().UnixMilli()}:
				s.logger.Debugf("accepted incoming TCP connection from %s", tcpConn.RemoteAddr().String())

				if atomic.LoadInt32(&s.streamCounter) >= atomic.LoadInt32(&s.sessionCounter)*int32(s.config.MuxCon) {
					s.logger.Tracef("stream counter: %v, session counter: %v", atomic.LoadInt32(&s.streamCounter), atomic.LoadInt32(&s.sessionCounter))
					// Attempt to request a new connection
					select {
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

func (s *WsMuxTransport) handleLoop() {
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

func (s *WsMuxTransport) handleSession(session *smux.Session) {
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
			s.logger.Debug("WebSocket mux session closed")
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

func (s *WsMuxTransport) handleSessionError(incomingConn *LocalTCPConn, err error) {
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
