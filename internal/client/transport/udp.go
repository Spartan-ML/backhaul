package transport

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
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
	maxDTLSPayloadSize   = 16 * 1024
	maxUDPReadBufferSize = 65535
)

type UdpTransport struct {
	poolMaintainerOnce      sync.Once
	controlReconnectMu      sync.Mutex
	controlReconnectPending bool
	controlEndpoint         string
	config                  *UdpConfig
	parentctx               context.Context
	ctx                     context.Context
	cancel                  context.CancelFunc
	logger                  *logrus.Logger
	controlChannel          net.Conn
	peerProtocolVersion     int
	controlWriteMu          sync.Mutex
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
type UdpConfig struct {
	EndpointSelector *EndpointSelector
	RemoteAddr       string
	KeepAlive        time.Duration
	SO_RCVBUF        int
	SO_SNDBUF        int
	MSS              int
	TLSConfig        *tls.Config
	DTLSOptions      []dtls.ClientOption
	Token            string
	SnifferLog       string
	TunnelStatus     string
	RetryInterval    time.Duration
	DialTimeOut      time.Duration
	ConnPoolSize     int
	WebPort          int
	Sniffer          bool
	AggressivePool   bool
	RuntimeSettings  *runtimecfg.Manager
}

func NewUDPClient(parentCtx context.Context, config *UdpConfig, logger *logrus.Logger) *UdpTransport {
	// Create a derived context from the parent context
	ctx, cancel := context.WithCancel(parentCtx)

	// Initialize the TcpTransport struct
	client := &UdpTransport{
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

func (c *UdpTransport) launch(task func()) bool {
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

func (c *UdpTransport) Start() {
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
		c.config.TunnelStatus = "Disconnected (UDP)"
		c.usageMonitor.SetTunnelStatus("Disconnected (UDP)")
		c.usageMonitor.SetRecoveryDiagnosticsProvider(func() any {
			c.controlReconnectMu.Lock()
			connected := controlChannelConnected(c.controlChannel != nil, c.controlReconnectPending)
			c.controlReconnectMu.Unlock()
			return buildRecoveryDiagnostics("UDP", connected, c.config.EndpointSelector, &c.recovery, c.config.RuntimeSettings, time.Now())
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

func (c *UdpTransport) Restart() {
	c.controlReconnectMu.Lock()
	current := c.controlChannel
	c.controlReconnectMu.Unlock()
	c.restartControlChannel(current)
}

func (c *UdpTransport) restartControlChannel(expected net.Conn) {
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
	c.logger.WithFields(logrus.Fields{"event": "control_channel_lost", "transport": "UDP"}).Warn("control channel lost; reconnecting without restarting the tunnel pool")
	c.launch(c.channelDialer)
}

func (c *UdpTransport) startPoolMaintainer() {
	c.poolMaintainerOnce.Do(func() {
		c.launch(c.poolMaintainer)
	})
}

func (c *UdpTransport) channelDialer() {
	var selectedEndpoint EndpointAttempt
	defer func() {
		if c.ctx.Err() != nil && c.config.EndpointSelector != nil && selectedEndpoint.ID != 0 {
			c.config.EndpointSelector.ReleaseAttempt(selectedEndpoint)
		}
	}()

	c.logger.Info("attempting to establish a new control channel connection...")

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
			rawConn, err := network.TcpDialer(c.ctx, endpoint, "", dialTimeout, values.KeepAlive, true, 3, values.SocketReceiveBuffer, values.SocketSendBuffer, values.MSS)
			if err != nil {
				if c.config.EndpointSelector != nil {
					completeEndpointAttemptFailure(c.ctx, c.config.EndpointSelector, endpointAttempt, c.config.RuntimeSettings)
				}
				c.logger.Errorf("channel dialer: %v", err)
				if !waitRetryInterval(c.ctx, c.config.RuntimeSettings, values.RetryInterval) {
					return
				}
				continue
			}
			tunnelTCPConn, err := security.ClientTLSConn(c.ctx, rawConn, c.config.TLSConfig)
			if err != nil {
				if c.config.EndpointSelector != nil {
					completeEndpointAttemptFailure(c.ctx, c.config.EndpointSelector, endpointAttempt, c.config.RuntimeSettings)
				}
				c.logger.Errorf("secure UDP control channel handshake failed: %v", err)
				if !waitRetryInterval(c.ctx, c.config.RuntimeSettings, values.RetryInterval) {
					return
				}
				continue
			}

			// Sending security token
			err = utils.SendBinaryTransportString(tunnelTCPConn, c.config.Token, utils.SG_Chan)
			if err != nil {
				if c.config.EndpointSelector != nil {
					completeEndpointAttemptFailure(c.ctx, c.config.EndpointSelector, endpointAttempt, c.config.RuntimeSettings)
				}
				c.logger.Errorf("failed to send security token: %v", err)
				_ = tunnelTCPConn.Close()
				if !waitRetryInterval(c.ctx, c.config.RuntimeSettings, values.RetryInterval) {
					return
				}
				continue
			}

			// Set a read deadline for the token response
			if err := tunnelTCPConn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
				if c.config.EndpointSelector != nil {
					completeEndpointAttemptFailure(c.ctx, c.config.EndpointSelector, endpointAttempt, c.config.RuntimeSettings)
				}
				c.logger.Errorf("failed to set read deadline: %v", err)
				_ = tunnelTCPConn.Close()
				if !waitRetryInterval(c.ctx, c.config.RuntimeSettings, values.RetryInterval) {
					return
				}
				continue
			}

			// Receive response
			message, responseCode, err := utils.ReceiveBinaryTransportString(tunnelTCPConn)
			if err != nil {
				if c.config.EndpointSelector != nil {
					completeEndpointAttemptFailure(c.ctx, c.config.EndpointSelector, endpointAttempt, c.config.RuntimeSettings)
				}
				if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
					c.logger.Warn("timeout while waiting for control channel response")
				} else {
					c.logger.Errorf("failed to receive control channel response: %v", err)
				}
				tunnelTCPConn.Close() // Close connection on error or timeout
				if !waitRetryInterval(c.ctx, c.config.RuntimeSettings, values.RetryInterval) {
					return
				}
				continue
			}
			// Resetting the deadline (removes any existing deadline)
			if err := tunnelTCPConn.SetReadDeadline(time.Time{}); err != nil {
				if c.config.EndpointSelector != nil {
					completeEndpointAttemptFailure(c.ctx, c.config.EndpointSelector, endpointAttempt, c.config.RuntimeSettings)
				}
				c.logger.Errorf("failed to clear control channel read deadline: %v", err)
				_ = tunnelTCPConn.Close()
				if !waitRetryInterval(c.ctx, c.config.RuntimeSettings, values.RetryInterval) {
					return
				}
				continue
			}

			if security.TokenMatches(c.config.Token, message) {
				if c.config.EndpointSelector != nil {
					c.config.EndpointSelector.CompleteSuccess(endpointAttempt)
				}
				switch responseCode {
				case utils.SG_RuntimeUpdateV3:
					c.peerProtocolVersion = runtimecfg.PeerProtocolVersionV3
				case utils.SG_RuntimeUpdateV2:
					c.peerProtocolVersion = runtimecfg.PeerProtocolVersionV2
				case utils.SG_RuntimeUpdate:
					c.peerProtocolVersion = runtimecfg.PeerProtocolVersion
				default:
					c.peerProtocolVersion = 0
				}
				c.controlReconnectMu.Lock()
				c.controlChannel = tunnelTCPConn
				c.controlEndpoint = endpoint
				c.controlReconnectPending = false
				c.controlReconnectMu.Unlock()
				stopClose := closeWhenContextDone(c.ctx, tunnelTCPConn)
				c.logger.WithFields(logrus.Fields{"event": "control_channel_recovered", "transport": "UDP"}).Info("control channel established successfully")

				c.config.TunnelStatus = "Connected (UDP)"
				c.usageMonitor.SetTunnelStatus("Connected (UDP)")

				c.startPoolMaintainer()
				if !c.launch(func() {
					defer stopClose()
					c.channelHandler(tunnelTCPConn)
				}) {
					stopClose()
					_ = tunnelTCPConn.Close()
					return
				}

				return

			} else {
				if c.config.EndpointSelector != nil {
					completeEndpointAttemptFailure(c.ctx, c.config.EndpointSelector, endpointAttempt, c.config.RuntimeSettings)
				}
				c.logger.Error("invalid authentication token received; reconnecting")
				tunnelTCPConn.Close() // Close connection if the token is invalid
				if !waitRetryInterval(c.ctx, c.config.RuntimeSettings, values.RetryInterval) {
					return
				}
				continue
			}
		}
	}
}

func (c *UdpTransport) poolMaintainer() {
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
					c.logger.WithFields(logrus.Fields{"event": "adaptive_settings_updated", "transport": "UDP", "runtime_revision": c.config.RuntimeSettings.Snapshot().Revision}).Info("adaptive runtime controller updated transport settings")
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

func (c *UdpTransport) channelHandler(controlChannel net.Conn) {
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
			return utils.SendControlPayloadLocked(&c.controlWriteMu, controlChannel, utils.SG_RuntimeUpdate, payload)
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
				msg, err := utils.ReceiveControlMessage(controlChannel)
				if err != nil {
					c.logger.Error("failed to read from control channel. ", err)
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

	// Main loop to listen for context cancellation or received messages
	for {
		select {
		case <-controlDone:
			return

		case <-c.ctx.Done():
			_ = utils.SendControlByteLocked(&c.controlWriteMu, controlChannel, utils.SG_Closed)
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
			err := utils.SendControlByteLocked(&c.controlWriteMu, controlChannel, utils.SG_RTT)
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
				case <-c.controlFlow: // Do nothing

				default:
					c.logger.Debug("channel signal received, initiating tunnel dialer")
					c.launchTunnelDialer()
				}

			case utils.SG_HB:
				c.logger.Debug("heartbeat signal received successfully")

			case utils.SG_Closed:
				c.logger.Warn("control channel has been closed by the server")
				c.restartControlChannel(controlChannel)
				return

			case utils.SG_RTT:
				if !pendingRTT.IsZero() {
					if c.config.RuntimeSettings != nil {
						c.config.RuntimeSettings.Telemetry().RecordRTT(time.Since(pendingRTT), time.Now())
					}
					pendingRTT = time.Time{}
				} else {
					// Older peers may still initiate the legacy server-side RTT probe.
					err := utils.SendControlByteLocked(&c.controlWriteMu, controlChannel, utils.SG_RTT)
					if err != nil {
						c.logger.Errorf("failed to echo legacy RTT probe: %v", err)
						c.restartControlChannel(controlChannel)
						return
					}
				}

			default:
				c.logger.Errorf("unexpected response from channel: %v.", msg)
				c.restartControlChannel(controlChannel)
				return
			}
		}
	}
}

func (c *UdpTransport) tunnelDialer() {
	c.logger.Debugf("initiating new DTLS tunnel connection to %s", c.config.RemoteAddr)
	endpointAttempt, endpointOK := selectEndpointAttempt(c.config.RemoteAddr, c.config.EndpointSelector)
	endpoint := endpointAttempt.Address
	if !endpointOK {
		c.logger.Debug("no healthy remote endpoint is currently eligible")
		return
	}
	markDialSuccess, recordDialFailure := beginDialTelemetry(c.config.RuntimeSettings, &c.recovery, c.logger, "UDP")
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
	remoteAddrs, err := network.ResolveUDPAddrCandidatesContext(c.ctx, endpoint)
	if err != nil {
		if c.ctx.Err() == nil {
			c.logger.Errorf("failed to resolve DTLS tunnel address: %v", err)
		}
		return
	}

	dialTimeout := adaptiveDialTimeout(c.config.DialTimeOut, c.config.RuntimeSettings)
	var tunConn *dtls.Conn
	var lastErr error
	for _, remoteAddr := range remoteAddrs {
		if c.ctx.Err() != nil {
			return
		}
		candidate, dialErr := dtls.DialWithOptions("udp", remoteAddr, c.config.DTLSOptions...)
		if dialErr != nil {
			lastErr = fmt.Errorf("dial %s: %w", remoteAddr, dialErr)
			continue
		}

		handshakeCtx, cancel := context.WithTimeout(c.ctx, dialTimeout)
		handshakeErr := candidate.HandshakeContext(handshakeCtx)
		cancel()
		if handshakeErr != nil {
			_ = candidate.Close()
			lastErr = fmt.Errorf("DTLS handshake with %s: %w", remoteAddr, handshakeErr)
			if c.ctx.Err() != nil {
				return
			}
			continue
		}
		tunConn = candidate
		break
	}
	if tunConn == nil {
		if c.ctx.Err() == nil {
			c.logger.Errorf("all DTLS address candidates failed: %v", lastErr)
		}
		return
	}
	defer tunConn.Close()
	stopClose := context.AfterFunc(c.ctx, func() { _ = tunConn.Close() })
	defer stopClose()
	if _, err := tunConn.Write([]byte(c.config.Token)); err != nil {
		c.logger.Errorf("DTLS application authentication message failed: %v", err)
		return
	}
	if c.ctx.Err() != nil {
		return
	}
	markDialSuccess()
	endpointEstablished = true
	if c.config.EndpointSelector != nil {
		c.config.EndpointSelector.CompleteSuccess(endpointAttempt)
	}
	c.handleTunnelConn(runtimecfg.NewMeteredConn(tunConn, telemetryCollector(c.config.RuntimeSettings)))
}

func (c *UdpTransport) handleTunnelConn(tunConn net.Conn) {
	updatePoolConnection(c.config.RuntimeSettings, &c.poolConnections, 1)
	defer updatePoolConnection(c.config.RuntimeSettings, &c.poolConnections, -1)
	buffer := make([]byte, 16*1024)
	for {
		if err := tunConn.SetReadDeadline(time.Now().Add(90 * time.Second)); err != nil {
			c.logger.Debugf("failed to set DTLS read deadline: %v", err)
			return
		}
		n, err := tunConn.Read(buffer)
		if err != nil {
			if c.ctx.Err() == nil {
				c.logger.Debugf("DTLS tunnel closed: %v", err)
			}
			return
		}
		if n == 1 && buffer[0] == utils.SG_Ping {
			continue
		}
		port, remoteAddr, err := network.ResolveRemoteAddr(string(buffer[:n]))
		if err != nil {
			c.logger.Errorf("invalid forwarding target received over DTLS: %v", err)
			return
		}
		c.localDialer(remoteAddr, port, tunConn)
		return
	}
}

func (c *UdpTransport) localDialer(remoteAddr string, port int, tunConn net.Conn) {
	connected, err := (&net.Dialer{}).DialContext(c.ctx, "udp", remoteAddr)
	if err != nil {
		c.logger.Errorf("failed to dial local UDP address: %v", err)
		return
	}
	remoteConn, ok := connected.(*net.UDPConn)
	if !ok {
		c.logger.Errorf("UDP dial to %q returned unexpected connection type %T", remoteAddr, connected)
		_ = connected.Close()
		return
	}
	defer remoteConn.Close()
	stopClose := context.AfterFunc(c.ctx, func() {
		_ = remoteConn.Close()
		_ = tunConn.Close()
	})
	defer stopClose()
	startedAt := time.Now()
	var lastActivity atomic.Int64
	lastActivity.Store(0)
	done := make(chan struct{})
	if !c.launch(func() {
		defer close(done)
		c.udpCopy(remoteConn, tunConn, port, startedAt, &lastActivity)
		_ = tunConn.Close()
		_ = remoteConn.Close()
	}) {
		close(done)
		_ = remoteConn.Close()
		_ = tunConn.Close()
		return
	}
	c.udpCopy(tunConn, remoteConn, port, startedAt, &lastActivity)
	_ = tunConn.Close()
	_ = remoteConn.Close()
	<-done
}

func (c *UdpTransport) udpCopy(srcConn, dstConn net.Conn, port int, startedAt time.Time, lastActivity *atomic.Int64) {
	buf := make([]byte, maxUDPReadBufferSize)
	for {
		lastActive := time.Duration(lastActivity.Load())
		if err := srcConn.SetReadDeadline(startedAt.Add(lastActive + 60*time.Second)); err != nil {
			c.logger.Debugf("failed to set UDP/DTLS read deadline: %v", err)
			return
		}
		n, err := srcConn.Read(buf)
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				if time.Since(startedAt)-time.Duration(lastActivity.Load()) < 60*time.Second {
					continue
				}
				return
			}
			c.logger.Debugf("UDP/DTLS read failed: %v", err)
			return
		}
		if n > maxDTLSPayloadSize {
			c.logger.Warnf("dropping oversized UDP/DTLS datagram (%d bytes, maximum %d)", n, maxDTLSPayloadSize)
			continue
		}
		written, err := dstConn.Write(buf[:n])
		if err != nil {
			c.logger.Debugf("UDP/DTLS write failed: %v", err)
			return
		}
		if written != n {
			c.logger.Warnf("short UDP/DTLS write: wrote %d of %d bytes", written, n)
			return
		}
		if c.config.Sniffer {
			c.usageMonitor.AddOrUpdatePort(port, uint64(written))
		}
		lastActivity.Store(time.Since(startedAt).Nanoseconds())
	}
}

// launchTunnelDialer reserves one slot across connection establishment and
// the lifetime of the resulting tunnel, bounding every source of pool growth.
func (c *UdpTransport) launchTunnelDialer() bool {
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
