package transport

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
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

const maxConsecutiveMissedRTTProbes = 3

func peerCapabilitiesFromHandshake(responseCode byte) (protocolVersion int, supportsRTTAck bool) {
	switch responseCode {
	case utils.SG_RuntimeUpdateV4:
		return runtimecfg.PeerProtocolVersionV3, true
	case utils.SG_RuntimeUpdateV3:
		return runtimecfg.PeerProtocolVersionV3, false
	case utils.SG_RuntimeUpdateV2:
		return runtimecfg.PeerProtocolVersionV2, false
	case utils.SG_RuntimeUpdate:
		return runtimecfg.PeerProtocolVersion, false
	default:
		return 0, false
	}
}

type TcpTransport struct {
	poolMaintainerOnce      sync.Once
	controlReconnectMu      sync.Mutex
	controlReconnectPending bool
	controlEndpoint         string
	config                  *TcpConfig
	parentctx               context.Context
	ctx                     context.Context
	cancel                  context.CancelFunc
	logger                  *logrus.Logger
	controlChannel          net.Conn
	peerProtocolVersion     int
	peerSupportsRTTAck      bool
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
	liveSockets             network.TCPConnRegistry
}
type TcpConfig struct {
	EndpointSelector *EndpointSelector
	RemoteAddr       string
	TLSConfig        *tls.Config
	Token            string
	SnifferLog       string
	TunnelStatus     string
	KeepAlive        time.Duration
	RetryInterval    time.Duration
	DialTimeOut      time.Duration
	ConnPoolSize     int
	WebPort          int
	Nodelay          bool
	Sniffer          bool
	AggressivePool   bool
	MSS              int
	SO_RCVBUF        int
	SO_SNDBUF        int
	RuntimeSettings  *runtimecfg.Manager
}

func NewTCPClient(parentCtx context.Context, config *TcpConfig, logger *logrus.Logger) *TcpTransport {
	// Create a derived context from the parent context
	ctx, cancel := context.WithCancel(parentCtx)

	// Initialize the TcpTransport struct
	client := &TcpTransport{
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

func (c *TcpTransport) launch(task func()) bool {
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

func (c *TcpTransport) Start() {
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
		c.peerProtocolVersion = 0
		c.peerSupportsRTTAck = false
		c.controlReconnectMu.Unlock()
		c.poolMaintainerOnce = sync.Once{}
		c.poolConnections = 0
		c.poolSlotsInUse = 0
		c.loadConnections = 0
		c.controlFlow = make(chan struct{}, 100)
		c.usageMonitor = web.NewDataStore(fmt.Sprintf("127.0.0.1:%v", c.config.WebPort), cycleCtx, c.config.SnifferLog, c.config.Sniffer, c.config.TunnelStatus, c.logger)
		c.config.TunnelStatus = "Disconnected (TCP)"
		c.usageMonitor.SetTunnelStatus("Disconnected (TCP)")
		c.usageMonitor.SetRecoveryDiagnosticsProvider(func() any {
			c.controlReconnectMu.Lock()
			connected := controlChannelConnected(c.controlChannel != nil, c.controlReconnectPending)
			c.controlReconnectMu.Unlock()
			return buildRecoveryDiagnostics("TCP", connected, c.config.EndpointSelector, &c.recovery, c.config.RuntimeSettings, time.Now())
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

func (c *TcpTransport) Restart() {
	c.controlReconnectMu.Lock()
	current := c.controlChannel
	c.controlReconnectMu.Unlock()
	c.restartControlChannel(current)
}

func (c *TcpTransport) restartControlChannel(expected net.Conn) {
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
	c.logger.WithFields(logrus.Fields{"event": "control_channel_lost", "transport": "TCP"}).Warn("control channel lost; reconnecting without restarting the tunnel pool")
	c.launch(c.channelDialer)
}

func (c *TcpTransport) startPoolMaintainer() {
	c.poolMaintainerOnce.Do(func() {
		c.launch(c.poolMaintainer)
	})
}

func (c *TcpTransport) channelDialer() {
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
			dialTimeout := adaptiveDialTimeout(c.config.DialTimeOut, c.config.RuntimeSettings)
			endpointAttempt, endpointOK := selectEndpointAttempt(c.config.RemoteAddr, c.config.EndpointSelector)
			endpoint := endpointAttempt.Address
			selectedEndpoint = endpointAttempt
			if !endpointOK {
				if !waitRetryInterval(c.ctx, c.config.RuntimeSettings, values.RetryInterval) {
					return
				}
				continue
			}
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
				c.logger.Errorf("secure control channel handshake failed: %v", err)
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
				peerProtocolVersion, peerSupportsRTTAck := peerCapabilitiesFromHandshake(responseCode)
				c.controlReconnectMu.Lock()
				c.controlChannel = tunnelTCPConn
				c.controlEndpoint = endpoint
				c.peerProtocolVersion = peerProtocolVersion
				c.peerSupportsRTTAck = peerSupportsRTTAck
				c.controlReconnectPending = false
				c.controlReconnectMu.Unlock()
				stopClose := closeWhenContextDone(c.ctx, tunnelTCPConn)
				c.logger.WithFields(logrus.Fields{"event": "control_channel_recovered", "transport": "TCP"}).Info("control channel established successfully")

				c.config.TunnelStatus = "Connected (TCP)"
				c.usageMonitor.SetTunnelStatus("Connected (TCP)")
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

func (c *TcpTransport) poolMaintainer() {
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
			if updated, err := c.liveSockets.ApplyRuntimeOptions(snapshot.Values.KeepAlive, snapshot.Values.SocketReceiveBuffer, snapshot.Values.SocketSendBuffer); err != nil {
				c.logger.Warnf("applied runtime socket buffers to %d live tunnel sockets with errors: %v", updated, err)
			} else {
				c.logger.Debugf("applied runtime socket buffers to %d live tunnel sockets", updated)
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
					c.logger.WithFields(logrus.Fields{"event": "adaptive_settings_updated", "transport": "TCP", "runtime_revision": c.config.RuntimeSettings.Snapshot().Revision}).Info("adaptive runtime controller updated transport settings")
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

func (c *TcpTransport) channelHandler(controlChannel net.Conn) {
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
	peerSupportsRTTAck := c.peerSupportsRTTAck
	var coordinator *runtimecfg.PeerCoordinator
	if manager := c.config.RuntimeSettings; manager != nil && c.peerProtocolVersion > 0 {
		coordinator = manager.PeerCoordinator()
		peerSession, detachPeer = coordinator.AttachWithCapabilitiesSession(func(payload []byte) error {
			return utils.SendControlPayloadLocked(&c.controlWriteMu, controlChannel, utils.SG_RuntimeUpdate, payload)
		}, runtimecfg.PeerCapabilities{ProtocolVersion: c.peerProtocolVersion})
	}
	c.controlReconnectMu.Unlock()
	defer func() { detachPeer() }()

	rttAckNegotiated := false
	if peerSupportsRTTAck {
		// The server advertises this capability in the control handshake.
		// Echoing SG_Ping completes negotiation before either side probes.
		if err := utils.SendControlByteLocked(&c.controlWriteMu, controlChannel, utils.SG_Ping); err != nil {
			c.logger.Errorf("failed to negotiate distinct RTT acknowledgements: %v", err)
			c.restartControlChannel(controlChannel)
			return
		}
	}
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
	missedRTTProbes := 0
	var runtimeUpdates <-chan runtimecfg.Snapshot
	if c.config.RuntimeSettings != nil {
		runtimeUpdates = c.config.RuntimeSettings.Subscribe(c.ctx)
	}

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

		case snapshot, ok := <-runtimeUpdates:
			if !ok {
				return
			}
			if updated, err := c.liveSockets.ApplyRuntimeOptions(snapshot.Values.KeepAlive, snapshot.Values.SocketReceiveBuffer, snapshot.Values.SocketSendBuffer); err != nil {
				c.logger.Warnf("applied runtime TCP options to %d live tunnel sockets with errors: %v", updated, err)
			} else {
				c.logger.Debugf("applied runtime TCP options to %d live tunnel sockets", updated)
			}

		case <-rttTicker.C:
			if peerSupportsRTTAck && !rttAckNegotiated {
				continue
			}
			if !pendingRTT.IsZero() {
				if time.Since(pendingRTT) < 30*time.Second {
					continue
				}
				if c.config.RuntimeSettings != nil {
					c.config.RuntimeSettings.Telemetry().RecordRTTProbeFailure()
				}
				missedRTTProbes++
				pendingRTT = time.Time{}
				if missedRTTProbes >= maxConsecutiveMissedRTTProbes {
					c.logger.Warnf("control channel stalled: %d consecutive RTT probes unanswered", missedRTTProbes)
					c.restartControlChannel(controlChannel)
					return
				}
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
				if peerSupportsRTTAck {
					// In the negotiated protocol, SG_RTT is always a probe.
					// SG_Ping is its unambiguous acknowledgement.
					if err := utils.SendControlByteLocked(&c.controlWriteMu, controlChannel, utils.SG_Ping); err != nil {
						c.logger.Errorf("failed to acknowledge RTT probe: %v", err)
						c.restartControlChannel(controlChannel)
						return
					}
				} else if !pendingRTT.IsZero() {
					if c.config.RuntimeSettings != nil {
						c.config.RuntimeSettings.Telemetry().RecordRTT(time.Since(pendingRTT), time.Now())
					}
					missedRTTProbes = 0
					pendingRTT = time.Time{}
				} else {
					// Legacy peers use SG_RTT as both probe and acknowledgement.
					if err := utils.SendControlByteLocked(&c.controlWriteMu, controlChannel, utils.SG_RTT); err != nil {
						c.logger.Errorf("failed to echo legacy RTT probe: %v", err)
						c.restartControlChannel(controlChannel)
						return
					}
				}

			case utils.SG_Ping:
				if !peerSupportsRTTAck {
					c.logger.Warn("received RTT acknowledgement without negotiated support")
					c.restartControlChannel(controlChannel)
					return
				}
				if !rttAckNegotiated {
					rttAckNegotiated = true
					c.logger.Debug("distinct RTT probe acknowledgements negotiated")
				} else if !pendingRTT.IsZero() {
					if c.config.RuntimeSettings != nil {
						c.config.RuntimeSettings.Telemetry().RecordRTT(time.Since(pendingRTT), time.Now())
					}
					missedRTTProbes = 0
					pendingRTT = time.Time{}
				}

			default:
				c.logger.Errorf("unexpected response from channel: %v.", msg)
				c.restartControlChannel(controlChannel)
				return
			}
		}
	}
}

// Dialing to the tunnel server, chained functions, without retry
func (c *TcpTransport) tunnelDialer() {
	c.logger.Debugf("initiating new connection to tunnel server at %s", c.config.RemoteAddr)

	values := currentRuntimeValues(c.config.RuntimeSettings, runtimecfg.Values{KeepAlive: c.config.KeepAlive, SocketReceiveBuffer: c.config.SO_RCVBUF, SocketSendBuffer: c.config.SO_SNDBUF, MSS: c.config.MSS})
	// Dial to the tunnel server
	dialTimeout := adaptiveDialTimeout(c.config.DialTimeOut, c.config.RuntimeSettings)
	endpointAttempt, endpointOK := selectEndpointAttempt(c.config.RemoteAddr, c.config.EndpointSelector)
	endpoint := endpointAttempt.Address
	if !endpointOK {
		c.logger.Debug("no healthy remote endpoint is currently eligible")
		return
	}
	markDialSuccess, recordDialFailure := beginDialTelemetry(c.config.RuntimeSettings, &c.recovery, c.logger, "TCP")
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
	rawConn, err := network.TcpDialer(c.ctx, endpoint, "", dialTimeout, values.KeepAlive, c.config.Nodelay, 3, values.SocketReceiveBuffer, values.SocketSendBuffer, values.MSS)
	if err != nil {
		c.logger.Error("tunnel server dialer: ", err)
		return
	}
	var collector *runtimecfg.TelemetryCollector
	if c.config.RuntimeSettings != nil {
		collector = c.config.RuntimeSettings.Telemetry()
	}
	meteredRawConn := runtimecfg.NewMeteredConn(rawConn, collector)
	tcpConn, err := security.ClientTLSConn(c.ctx, meteredRawConn, c.config.TLSConfig)
	if err != nil {
		c.logger.Errorf("secure tunnel handshake failed: %v", err)
		return
	}
	unregisterSocket := c.liveSockets.Register(tcpConn)
	defer unregisterSocket()
	stopClose := context.AfterFunc(c.ctx, func() { _ = tcpConn.Close() })
	defer stopClose()

	// Track the established tunnel for its entire lifetime. Pool
	// telemetry must not drop the connection while it is forwarding traffic.
	updatePoolConnection(c.config.RuntimeSettings, &c.poolConnections, 1)
	defer updatePoolConnection(c.config.RuntimeSettings, &c.poolConnections, -1)

	// Attempt to receive the remote address from the tunnel server
	handshakeTimeout := adaptiveDialTimeout(c.config.DialTimeOut, c.config.RuntimeSettings)
	if handshakeTimeout <= 0 {
		handshakeTimeout = 10 * time.Second
	}
	if err := tcpConn.SetReadDeadline(time.Now().Add(handshakeTimeout)); err != nil {
		c.logger.Debugf("failed to set tunnel handshake deadline: %v", err)
		_ = tcpConn.Close()
		return
	}
	remoteAddr, transport, err := utils.ReceiveBinaryTransportString(tcpConn)
	if err == nil {
		err = tcpConn.SetReadDeadline(time.Time{})
	}

	if err != nil {
		c.logger.Debugf("failed to receive port from tunnel connection %s: %v", tcpConn.RemoteAddr().String(), err)
		tcpConn.Close()
		return
	}

	// Extract the port from the received address
	port, resolvedAddr, err := network.ResolveRemoteAddr(remoteAddr)
	if err != nil {
		c.logger.Infof("failed to resolve remote port: %v", err)
		tcpConn.Close() // Close the connection on error
		return
	}
	markDialSuccess()
	endpointEstablished = true
	if c.config.EndpointSelector != nil {
		c.config.EndpointSelector.CompleteSuccess(endpointAttempt)
	}

	switch transport {
	case utils.SG_TCP:
		// Dial local server using the received address
		c.localDialer(tcpConn, resolvedAddr, port)

	case utils.SG_UDP:
		UDPDialer(c.ctx, tcpConn, resolvedAddr, c.logger, c.usageMonitor, port, c.config.Sniffer)

	default:
		c.logger.Error("undefined transport. close the connection.")
		tcpConn.Close()
	}
}

func (c *TcpTransport) localDialer(tcpConn net.Conn, resolvedAddr string, port int) {
	values := currentRuntimeValues(c.config.RuntimeSettings, runtimecfg.Values{KeepAlive: c.config.KeepAlive, SocketReceiveBuffer: c.config.SO_RCVBUF, SocketSendBuffer: c.config.SO_SNDBUF, MSS: c.config.MSS})
	var sendBuf, recvBuf int

	if strings.Contains(resolvedAddr, "127.0.0.1") {
		// Use 32 KB for localhost
		sendBuf = 32 * 1024
		recvBuf = 32 * 1024
	} else {
		// Use your custom buffer sizes
		sendBuf = values.SocketSendBuffer
		recvBuf = values.SocketReceiveBuffer
	}

	localConnection, err := network.TcpDialer(c.ctx, resolvedAddr, "", c.config.DialTimeOut, values.KeepAlive, true, 1, recvBuf, sendBuf, values.MSS)
	if err != nil {
		c.logger.Errorf("local dialer: %v", err)
		tcpConn.Close()
		return
	}

	c.logger.Debugf("connected to local address %s successfully", resolvedAddr)

	handlers.TCPConnectionHandler(c.ctx, false, tcpConn, localConnection, c.logger, c.usageMonitor, port, c.config.Sniffer)
}

// launchTunnelDialer reserves one slot across connection establishment and
// the lifetime of the resulting tunnel, bounding every source of pool growth.
func (c *TcpTransport) launchTunnelDialer() bool {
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
