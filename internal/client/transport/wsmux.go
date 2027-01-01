package transport

import (
	"context"
	"crypto/tls"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/musix/backhaul/config"
	"github.com/musix/backhaul/internal/runtimecfg"
	"github.com/musix/backhaul/internal/utils"
	"github.com/musix/backhaul/internal/utils/handlers"
	"github.com/musix/backhaul/internal/utils/network"
	"github.com/musix/backhaul/internal/web"
	"github.com/xtaci/smux"

	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
)

type WsMuxTransport struct {
	poolMaintainerOnce      sync.Once
	controlReconnectMu      sync.Mutex
	controlReconnectPending bool
	controlEndpoint         string
	config                  *WsMuxConfig
	smuxConfig              *smux.Config
	parentctx               context.Context
	ctx                     context.Context
	cancel                  context.CancelFunc
	logger                  *logrus.Logger
	controlChannel          *websocket.Conn
	controlWriteMu          sync.Mutex
	peerProtocolVersion     int
	usageMonitor            *web.Usage
	restartMutex            sync.Mutex
	launchMu                sync.Mutex
	stopping                bool
	wg                      sync.WaitGroup
	poolConnections         int32
	poolSlotsInUse          int32
	recovery                recoveryGate
	loadConnections         int32
	controlFlow             chan struct{}
}
type WsMuxConfig struct {
	EndpointSelector *EndpointSelector
	RemoteAddr       string
	TLSConfig        *tls.Config
	Token            string
	SnifferLog       string
	TunnelStatus     string
	Nodelay          bool
	Sniffer          bool
	KeepAlive        time.Duration
	SO_RCVBUF        int
	SO_SNDBUF        int
	MSS              int
	RetryInterval    time.Duration
	DialTimeOut      time.Duration
	MuxVersion       int
	MaxFrameSize     int
	MaxReceiveBuffer int
	MaxStreamBuffer  int
	ConnPoolSize     int
	WebPort          int
	Mode             config.TransportType
	AggressivePool   bool
	EdgeIP           string
	RuntimeSettings  *runtimecfg.Manager
}

func NewWSMuxClient(parentCtx context.Context, config *WsMuxConfig, logger *logrus.Logger) *WsMuxTransport {
	if config.RuntimeSettings != nil {
		config.RuntimeSettings.Telemetry().SetMultiplexed(true)
	}

	// Create a derived context from the parent context
	ctx, cancel := context.WithCancel(parentCtx)

	// Initialize the TcpTransport struct
	client := &WsMuxTransport{
		smuxConfig: &smux.Config{
			Version:           config.MuxVersion,
			KeepAliveInterval: 20 * time.Second,
			KeepAliveTimeout:  40 * time.Second,
			MaxFrameSize:      config.MaxFrameSize,
			MaxReceiveBuffer:  config.MaxReceiveBuffer,
			MaxStreamBuffer:   config.MaxStreamBuffer,
		},
		config:          config,
		parentctx:       parentCtx,
		ctx:             ctx,
		cancel:          cancel,
		logger:          logger,
		controlChannel:  nil, // will be set when a control connection is established
		usageMonitor:    web.NewDataStore(fmt.Sprintf("127.0.0.1:%v", config.WebPort), ctx, config.SnifferLog, config.Sniffer, config.TunnelStatus, logger),
		poolConnections: 0,
		poolSlotsInUse:  0,
		loadConnections: 0,
		controlFlow:     make(chan struct{}, 100),
	}

	return client
}

func (c *WsMuxTransport) launch(task func()) bool {
	c.launchMu.Lock()
	if c.stopping {
		c.launchMu.Unlock()
		return false
	}
	c.wg.Add(1)
	c.launchMu.Unlock()
	go func() {
		defer c.wg.Done()
		task()
	}()
	return true
}

func (c *WsMuxTransport) Start() {
	for {
		c.launchMu.Lock()
		c.stopping = false
		c.launchMu.Unlock()
		cycleCtx, cycleCancel := context.WithCancel(c.parentctx)
		c.restartMutex.Lock()
		c.ctx = cycleCtx
		c.cancel = cycleCancel
		c.restartMutex.Unlock()

		c.controlReconnectMu.Lock()
		c.controlChannel = nil
		c.controlEndpoint = ""
		c.controlReconnectPending = false
		c.controlReconnectMu.Unlock()
		c.poolMaintainerOnce = sync.Once{}
		c.poolConnections = 0
		c.poolSlotsInUse = 0
		c.loadConnections = 0
		c.controlFlow = make(chan struct{}, 100)
		c.usageMonitor = web.NewDataStore(fmt.Sprintf("127.0.0.1:%v", c.config.WebPort), cycleCtx, c.config.SnifferLog, c.config.Sniffer, c.config.TunnelStatus, c.logger)
		c.config.TunnelStatus = "Disconnected (WSMUX)"
		c.usageMonitor.SetTunnelStatus("Disconnected (WSMUX)")
		c.usageMonitor.SetRecoveryDiagnosticsProvider(func() any {
			c.controlReconnectMu.Lock()
			connected := controlChannelConnected(c.controlChannel != nil, c.controlReconnectPending)
			c.controlReconnectMu.Unlock()
			return buildRecoveryDiagnostics("WSMUX", connected, c.config.EndpointSelector, &c.recovery, c.config.RuntimeSettings, time.Now())
		})

		if c.config.WebPort > 0 || c.config.Sniffer {
			c.launch(c.usageMonitor.Monitor)
		}
		c.launch(c.channelDialer)

		<-cycleCtx.Done()
		c.launchMu.Lock()
		c.stopping = true
		c.launchMu.Unlock()
		c.wg.Wait()
		if c.parentctx.Err() != nil {
			return
		}
		if !network.SleepContext(c.parentctx, time.Second) {
			return
		}
	}
}

func (c *WsMuxTransport) Restart() {
	c.controlReconnectMu.Lock()
	current := c.controlChannel
	c.controlReconnectMu.Unlock()
	c.restartControlChannel(current)
}

func (c *WsMuxTransport) restartControlChannel(expected *websocket.Conn) {
	if c.ctx == nil || c.ctx.Err() != nil || c.parentctx.Err() != nil {
		return
	}
	c.controlReconnectMu.Lock()
	if c.controlReconnectPending || expected == nil || expected != c.controlChannel {
		c.controlReconnectMu.Unlock()
		return
	}
	c.controlReconnectPending = true
	if c.config.EndpointSelector != nil && c.controlEndpoint != "" {
		c.config.EndpointSelector.MarkFailure(c.controlEndpoint, c.config.RuntimeSettings)
	}
	current := c.controlChannel
	c.controlReconnectMu.Unlock()

	_ = current.Close()
	c.logger.WithFields(logrus.Fields{"event": "control_channel_lost", "transport": "WSMUX"}).Warn("control channel lost; reconnecting without restarting the tunnel pool")
	c.launch(c.channelDialer)
}

func (c *WsMuxTransport) startPoolMaintainer() {
	c.poolMaintainerOnce.Do(func() {
		c.launch(c.poolMaintainer)
	})
}

func (c *WsMuxTransport) channelDialer() {
	var selectedEndpoint EndpointAttempt
	defer func() {
		if c.ctx.Err() != nil && c.config.EndpointSelector != nil && selectedEndpoint.ID != 0 {
			c.config.EndpointSelector.ReleaseAttempt(selectedEndpoint)
		}
	}()

	c.logger.Infof("attempting to establish a new %s control channel connection", c.config.Mode)

	for {
		select {
		case <-c.ctx.Done():
			return
		default:
			values := currentRuntimeValues(c.config.RuntimeSettings, runtimecfg.Values{
				RetryInterval: c.config.RetryInterval, KeepAlive: c.config.KeepAlive,
				SocketReceiveBuffer: c.config.SO_RCVBUF, SocketSendBuffer: c.config.SO_SNDBUF, MSS: c.config.MSS,
			})

			endpointAttempt, endpointOK := selectEndpointAttempt(c.config.RemoteAddr, c.config.EndpointSelector)
			endpoint := endpointAttempt.Address
			selectedEndpoint = endpointAttempt
			if !endpointOK {
				if !waitRetryInterval(c.ctx, c.config.RuntimeSettings, values.RetryInterval) {
					return
				}
				continue
			}
			dialTimeout := adaptiveDialTimeout(c.config.DialTimeOut, c.config.RuntimeSettings)
			tunnelWSConn, response, err := network.WebSocketDialerWithResponse(c.ctx, endpoint, c.config.EdgeIP, "/channel", dialTimeout, values.KeepAlive, true, c.config.Token, c.config.Mode, 3, values.SocketReceiveBuffer, values.SocketSendBuffer, values.MSS, c.config.TLSConfig)
			if err != nil {
				if c.config.EndpointSelector != nil {
					completeEndpointAttemptFailure(c.ctx, c.config.EndpointSelector, endpointAttempt, c.config.RuntimeSettings)
				}
				c.logger.Errorf("control channel dialer: %v", err)
				if !waitRetryInterval(c.ctx, c.config.RuntimeSettings, values.RetryInterval) {
					return
				}
				continue
			}
			if c.config.EndpointSelector != nil {
				c.config.EndpointSelector.CompleteSuccess(endpointAttempt)
			}
			c.peerProtocolVersion = 0
			if response != nil {
				switch response.Header.Get("X-Backhaul-Runtime-Protocol") {
				case "3":
					c.peerProtocolVersion = runtimecfg.PeerProtocolVersionV3
				case "2":
					c.peerProtocolVersion = runtimecfg.PeerProtocolVersionV2
				case "1":
					c.peerProtocolVersion = runtimecfg.PeerProtocolVersion
				}
			}
			network.SetWebSocketReadLimit(tunnelWSConn, "/channel")
			c.controlReconnectMu.Lock()
			c.controlChannel = tunnelWSConn
			c.controlEndpoint = endpoint
			c.controlReconnectPending = false
			c.controlReconnectMu.Unlock()
			// Keep the callback active for the full lifetime of the control channel.
			stopClose := closeWhenContextDone(c.ctx, tunnelWSConn)
			c.logger.WithFields(logrus.Fields{"event": "control_channel_recovered", "transport": "WSMUX"}).Info("control channel established successfully")

			c.config.TunnelStatus = fmt.Sprintf("Connected (%s)", c.config.Mode)
			c.usageMonitor.SetTunnelStatus(fmt.Sprintf("Connected (%s)", c.config.Mode))

			c.startPoolMaintainer()
			if !c.launch(func() {
				defer stopClose()
				c.channelHandler(tunnelWSConn)
			}) {
				stopClose()
				_ = tunnelWSConn.Close()
				return
			}

			return
		}
	}
}

func (c *WsMuxTransport) poolMaintainer() {
	manager := c.config.RuntimeSettings
	basePoolSize := c.config.ConnPoolSize
	var runtimeUpdates <-chan runtimecfg.Snapshot
	var controller *runtimecfg.Controller
	if manager != nil {
		snapshot := manager.Snapshot()
		basePoolSize = snapshot.Values.PoolTarget
		runtimeUpdates = manager.Subscribe(c.ctx)
		controller = runtimecfg.NewController(manager)
	}
	newPoolSize := basePoolSize
	for i := 0; i < newPoolSize; i++ {
		c.launchTunnelDialer()
	}

	a, b, x, y := 4, 5, 3, 4.0
	if c.config.AggressivePool {
		c.logger.Info("aggressive pool management enabled")
		a, b, x, y = 1, 2, 0, 0.75
	}

	tickerPool := time.NewTicker(time.Second)
	defer tickerPool.Stop()
	tickerLoad := time.NewTicker(10 * time.Second)
	defer tickerLoad.Stop()

	var poolConnectionsSum int32
	for {
		select {
		case <-c.ctx.Done():
			return
		case snapshot, ok := <-runtimeUpdates:
			if !ok {
				return
			}
			basePoolSize = snapshot.Values.PoolTarget
			previous := newPoolSize
			newPoolSize = resizePool(c.ctx, newPoolSize, basePoolSize, c.controlFlow, c.launchTunnelDialer)
			if previous != newPoolSize {
				c.logger.Infof("runtime pool target applied: %d -> %d", previous, newPoolSize)
			}
		case <-tickerPool.C:
			if newPoolSize != basePoolSize {
				previous := newPoolSize
				newPoolSize = resizePool(c.ctx, newPoolSize, basePoolSize, c.controlFlow, c.launchTunnelDialer)
				if previous != newPoolSize {
					c.logger.Infof("runtime pool target retry applied: %d -> %d", previous, newPoolSize)
				}
			}
			if replenished := replenishPoolWithRecovery(newPoolSize, &c.poolSlotsInUse, c.launchTunnelDialer, &c.recovery, manager, time.Now()); replenished > 0 {
				c.logger.Warnf("replenished %d tunnel connection(s) after worker exit; pool target: %d", replenished, newPoolSize)
			}
			atomic.AddInt32(&poolConnectionsSum, atomic.LoadInt32(&c.poolConnections))
		case <-tickerLoad.C:
			loadRequests := int(atomic.LoadInt32(&c.loadConnections))
			loadConnections := (loadRequests + 9) / 10
			demandRate := float64(loadRequests) / 10
			atomic.StoreInt32(&c.loadConnections, 0)
			poolConnectionsAvg := (int(atomic.LoadInt32(&poolConnectionsSum)) + 9) / 10
			atomic.StoreInt32(&poolConnectionsSum, 0)

			var telemetry runtimecfg.Telemetry
			if manager != nil {
				telemetry = sampleTransportTelemetry(manager, demandRate)
			}
			if manager != nil && manager.Snapshot().Policy.Enabled {
				if _, changed, err := controller.Observe(telemetry); err != nil {
					c.logger.Warnf("adaptive runtime controller rejected telemetry: %v", err)
				} else if changed {
					c.logger.WithFields(logrus.Fields{"event": "adaptive_settings_updated", "transport": "WSMUX", "runtime_revision": c.config.RuntimeSettings.Snapshot().Revision}).Info("adaptive runtime controller updated transport settings")
				}
				continue
			}

			if (loadConnections+a) > poolConnectionsAvg*b && poolCanGrow(newPoolSize) {
				clearPoolDecreaseSignals(c.controlFlow)
				if c.launchTunnelDialer() {
					newPoolSize++
					c.logger.Debugf("increasing pool size: %d -> %d, avg pool conn: %d, avg load conn: %d", newPoolSize-1, newPoolSize, poolConnectionsAvg, loadConnections)
				}
			} else if float64(loadConnections+x) < float64(poolConnectionsAvg)*y && newPoolSize > basePoolSize && signalPoolDecrease(c.ctx, c.controlFlow) {
				newPoolSize--
				c.logger.Debugf("decreasing pool target to %d, avg pool conn: %d, avg load conn: %d", newPoolSize, poolConnectionsAvg, loadConnections)
			}
		}
	}
}

func (c *WsMuxTransport) channelHandler(controlChannel *websocket.Conn) {
	if controlChannel == nil {
		return
	}
	c.controlReconnectMu.Lock()
	if c.controlChannel != controlChannel || c.controlReconnectPending {
		c.controlReconnectMu.Unlock()
		return
	}
	peerSession := uint64(0)
	detachPeer := func() {}
	var coordinator *runtimecfg.PeerCoordinator
	if manager := c.config.RuntimeSettings; manager != nil && c.peerProtocolVersion > 0 {
		coordinator = manager.PeerCoordinator()
		peerSession, detachPeer = coordinator.AttachWithCapabilitiesSession(func(payload []byte) error {
			return utils.SendWebSocketControlPayloadLocked(&c.controlWriteMu, controlChannel, websocket.BinaryMessage, utils.SG_RuntimeUpdate, payload)
		}, runtimecfg.PeerCapabilities{ProtocolVersion: c.peerProtocolVersion})
	}
	c.controlReconnectMu.Unlock()
	defer func() { detachPeer() }()
	if coordinator != nil {
		if err := coordinator.StartHandshakeForSession(peerSession); err != nil {
			c.logger.Warnf("peer runtime capability handshake failed: %v", err)
			c.restartControlChannel(controlChannel)
			return
		}
	}

	msgChan := make(chan utils.ControlMessage, 1000)
	controlDone := make(chan struct{})

	rttTicker := time.NewTicker(10 * time.Second)
	defer rttTicker.Stop()
	var pendingRTT time.Time

	// Goroutine to handle the blocking ReceiveBinaryString
	c.launch(func() {
		defer close(controlDone)
		for {
			select {
			case <-c.ctx.Done():
				return

			default:
				_, frame, err := controlChannel.ReadMessage()
				if err != nil {
					c.logger.Error("failed to read from channel connection. ", err)
					c.restartControlChannel(controlChannel)
					return
				}
				msg, parseErr := utils.ParseWebSocketControlMessage(frame)
				if parseErr != nil {
					c.logger.Warnf("invalid control message: %v", parseErr)
					c.restartControlChannel(controlChannel)
					return
				}
				select {
				case msgChan <- msg:
				case <-c.ctx.Done():
					return
				}
			}
		}
	})

	for {
		select {
		case <-controlDone:
			return

		case <-c.ctx.Done():
			_ = utils.SendWebSocketControlByteLocked(&c.controlWriteMu, controlChannel, websocket.BinaryMessage, utils.SG_Closed)
			return

		case <-rttTicker.C:
			if !pendingRTT.IsZero() {
				if time.Since(pendingRTT) < 30*time.Second {
					continue
				}
				if c.config.RuntimeSettings != nil {
					c.config.RuntimeSettings.Telemetry().RecordRTTProbeFailure()
				}
				pendingRTT = time.Time{}
			}
			if c.config.RuntimeSettings != nil {
				c.config.RuntimeSettings.Telemetry().RecordRTTProbeAttempt()
			}
			pendingRTT = time.Now()
			err := utils.SendWebSocketControlByteLocked(&c.controlWriteMu, controlChannel, websocket.BinaryMessage, utils.SG_RTT)
			if err != nil {
				if c.config.RuntimeSettings != nil {
					c.config.RuntimeSettings.Telemetry().RecordRTTProbeFailure()
				}
				c.logger.Errorf("failed to send RTT probe: %v", err)
				c.restartControlChannel(controlChannel)
				return
			}

		case msg := <-msgChan:
			switch msg.Code {
			case utils.SG_RuntimeUpdate:
				if c.config.RuntimeSettings == nil {
					c.logger.Warn("received peer runtime update without runtime settings")
				} else if err := c.config.RuntimeSettings.PeerCoordinator().HandleMessageForSession(msg.Payload, peerSession); err != nil {
					c.logger.Warnf("peer runtime update rejected: %v", err)
				}

			case utils.SG_Chan:
				atomic.AddInt32(&c.loadConnections, 1)
				select {
				case <-c.controlFlow:
				default:
					c.logger.Debug("channel signal received, initiating tunnel dialer")
					c.launchTunnelDialer()
				}

			case utils.SG_RTT:
				if !pendingRTT.IsZero() {
					if c.config.RuntimeSettings != nil {
						c.config.RuntimeSettings.Telemetry().RecordRTT(time.Since(pendingRTT), time.Now())
					}
					pendingRTT = time.Time{}
				} else {
					// Older peers may still initiate the legacy server-side RTT probe.
					err := utils.SendWebSocketControlByteLocked(&c.controlWriteMu, controlChannel, websocket.BinaryMessage, utils.SG_RTT)
					if err != nil {
						c.logger.Errorf("failed to echo legacy RTT probe: %v", err)
						c.restartControlChannel(controlChannel)
						return
					}
				}

			default:
				c.logger.Errorf("unexpected response from control channel: %v", msg)
				c.restartControlChannel(controlChannel)
				return
			}

		}
	}
}

func (c *WsMuxTransport) tunnelDialer() {
	c.logger.Debugf("initiating new %s tunnel connection to address %s", c.config.Mode, c.config.RemoteAddr)

	values := currentRuntimeValues(c.config.RuntimeSettings, runtimecfg.Values{
		KeepAlive: c.config.KeepAlive, SocketReceiveBuffer: c.config.SO_RCVBUF,
		SocketSendBuffer: c.config.SO_SNDBUF, MSS: c.config.MSS,
	})
	recvBuf, sendBuf := 2*1024*1024, 2*1024*1024
	if values.SocketReceiveBuffer > 0 {
		recvBuf = values.SocketReceiveBuffer
	}
	if values.SocketSendBuffer > 0 {
		sendBuf = values.SocketSendBuffer
	}
	// Dial to the tunnel server
	endpointAttempt, endpointOK := selectEndpointAttempt(c.config.RemoteAddr, c.config.EndpointSelector)
	endpoint := endpointAttempt.Address
	if !endpointOK {
		c.logger.Debug("no healthy remote endpoint is currently eligible")
		return
	}
	markDialSuccess, recordDialFailure := beginDialTelemetry(c.config.RuntimeSettings, &c.recovery, c.logger, "WSMUX")
	defer func() { recordDialFailureIfActive(c.ctx, recordDialFailure) }()
	endpointEstablished := false
	defer func() {
		if !endpointEstablished && c.config.EndpointSelector != nil {
			if c.ctx.Err() == nil {
				completeEndpointAttemptFailure(c.ctx, c.config.EndpointSelector, endpointAttempt, c.config.RuntimeSettings)
			} else {
				c.config.EndpointSelector.ReleaseAttempt(endpointAttempt)
			}
		}
	}()
	dialTimeout := adaptiveDialTimeout(c.config.DialTimeOut, c.config.RuntimeSettings)
	tunnelWSConn, _, err := network.WebSocketDialerWithResponse(c.ctx, endpoint, c.config.EdgeIP, "/tunnel", dialTimeout, values.KeepAlive, c.config.Nodelay, c.config.Token, c.config.Mode, 3, recvBuf, sendBuf, values.MSS, c.config.TLSConfig)
	if err != nil {
		c.logger.Errorf("tunnel server dialer: %v", err)
		return
	}
	markDialSuccess()
	endpointEstablished = true
	if c.config.EndpointSelector != nil {
		c.config.EndpointSelector.CompleteSuccess(endpointAttempt)
	}
	stopClose := context.AfterFunc(c.ctx, func() { _ = tunnelWSConn.Close() })
	defer stopClose()

	// Increment active connections counter
	updatePoolConnection(c.config.RuntimeSettings, &c.poolConnections, 1)

	c.handleSession(tunnelWSConn)
}

func (c *WsMuxTransport) handleSession(tunnelConn *websocket.Conn) {
	defer func() {
		updatePoolConnection(c.config.RuntimeSettings, &c.poolConnections, -1)
	}()

	// SMUX server
	session, err := smux.Server(runtimecfg.NewMeteredConn(tunnelConn.NetConn(), telemetryCollector(c.config.RuntimeSettings)), c.smuxConfig)
	if err != nil {
		c.logger.Errorf("failed to create mux session: %v", err)
		_ = tunnelConn.Close()
		return
	}
	defer session.Close()

	for {
		select {
		case <-c.ctx.Done():
			return
		default:
			stream, err := session.AcceptStream()
			if err != nil {
				c.logger.Debug("session is closed: ", err)
				return
			}

			remoteAddr, err := utils.ReceiveBinaryString(stream)
			if err != nil {
				c.logger.Errorf("unable to get port from stream connection %s: %v", tunnelConn.RemoteAddr().String(), err)
				stream.Close()
				continue
			}

			if !c.launch(func() { c.localDialer(stream, remoteAddr) }) {
				_ = stream.Close()
				return
			}
		}
	}
}

func (c *WsMuxTransport) localDialer(stream *smux.Stream, remoteAddr string) {
	updateActiveStreams(c.config.RuntimeSettings, 1)
	defer updateActiveStreams(c.config.RuntimeSettings, -1)
	// Extract the port from the received address
	port, resolvedAddr, err := network.ResolveRemoteAddr(remoteAddr)
	if err != nil {
		c.logger.Infof("failed to resolve remote port: %v", err)
		stream.Close()
		return
	}

	var sendBuf, recvBuf int

	if strings.Contains(resolvedAddr, "127.0.0.1") {
		// Use 32 KB for localhost
		sendBuf = 32 * 1024
		recvBuf = 32 * 1024
	} else {
		// Use your custom buffer sizes
		sendBuf = 0
		recvBuf = 0
	}

	values := currentRuntimeValues(c.config.RuntimeSettings, runtimecfg.Values{KeepAlive: c.config.KeepAlive})
	localConnection, err := network.TcpDialer(c.ctx, resolvedAddr, "", c.config.DialTimeOut, values.KeepAlive, true, 1, recvBuf, sendBuf, 0)
	if err != nil {
		c.logger.Errorf("local dialer: %v", err)
		stream.Close()
		return
	}

	c.logger.Debugf("connected to local address %s successfully", remoteAddr)

	handlers.TCPConnectionHandler(c.ctx, false, stream, localConnection, c.logger, c.usageMonitor, int(port), c.config.Sniffer)
}

// launchTunnelDialer reserves one slot across connection establishment and
// the lifetime of the resulting tunnel, bounding every source of pool growth.
func (c *WsMuxTransport) launchTunnelDialer() bool {
	if !reservePoolSlot(&c.poolSlotsInUse) {
		c.logger.Debug("maximum tunnel connection budget reached; ignoring additional request")
		return false
	}
	if !c.launch(func() {
		defer releasePoolSlot(&c.poolSlotsInUse)
		c.tunnelDialer()
	}) {
		releasePoolSlot(&c.poolSlotsInUse)
		return false
	}
	return true
}
