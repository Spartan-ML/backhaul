package transport

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/musix/backhaul/internal/security"
	"github.com/musix/backhaul/internal/utils"
	"github.com/musix/backhaul/internal/utils/network"
	"github.com/musix/backhaul/internal/web"
	"github.com/pion/dtls/v3"
	"github.com/sirupsen/logrus"
)

type UdpTransport struct {
	config          *UdpConfig
	parentctx       context.Context
	ctx             context.Context
	cancel          context.CancelFunc
	logger          *logrus.Logger
	controlChannel  net.Conn
	usageMonitor    *web.Usage
	restartMutex    sync.Mutex
	poolConnections int32
	loadConnections int32
	controlFlow     chan struct{}
}
type UdpConfig struct {
	RemoteAddr     string
	TLSConfig      *tls.Config
	DTLSOptions    []dtls.ClientOption
	Token          string
	SnifferLog     string
	TunnelStatus   string
	RetryInterval  time.Duration
	DialTimeOut    time.Duration
	ConnPoolSize   int
	WebPort        int
	Sniffer        bool
	AggressivePool bool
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
		usageMonitor:    web.NewDataStore(fmt.Sprintf("127.0.0.1:%v", config.WebPort), ctx, config.SnifferLog, config.Sniffer, &config.TunnelStatus, logger),
		poolConnections: 0,
		loadConnections: 0,
		controlFlow:     make(chan struct{}, 100),
	}

	return client
}

func (c *UdpTransport) Start() {
	if c.config.WebPort > 0 {
		go c.usageMonitor.Monitor()
	}

	c.config.TunnelStatus = "Disconnected (UDP)"

	go c.channelDialer()
}

func (c *UdpTransport) Restart() {
	if !c.restartMutex.TryLock() {
		c.logger.Warn("client is already restarting")
		return
	}
	defer c.restartMutex.Unlock()

	c.logger.Info("restarting client...")

	// for removing timeout logs
	level := c.logger.Level
	c.logger.SetLevel(logrus.FatalLevel)

	if c.cancel != nil {
		c.cancel()
	}

	// close control channel connection
	if c.controlChannel != nil {
		c.controlChannel.Close()
	}

	time.Sleep(2 * time.Second)

	ctx, cancel := context.WithCancel(c.parentctx)
	c.ctx = ctx
	c.cancel = cancel

	// Re-initialize variables
	c.controlChannel = nil
	c.usageMonitor = web.NewDataStore(fmt.Sprintf("127.0.0.1:%v", c.config.WebPort), ctx, c.config.SnifferLog, c.config.Sniffer, &c.config.TunnelStatus, c.logger)
	c.config.TunnelStatus = ""
	c.poolConnections = 0
	c.loadConnections = 0
	c.controlFlow = make(chan struct{}, 100)

	// set the log level again
	c.logger.SetLevel(level)

	go c.Start()

}

func (c *UdpTransport) channelDialer() {
	c.logger.Info("attempting to establish a new control channel connection...")

	for {
		select {
		case <-c.ctx.Done():
			return
		default:
			rawConn, err := network.TcpDialer(c.ctx, c.config.RemoteAddr, "", c.config.DialTimeOut, 30, true, 3, 0, 0, 0)
			if err != nil {
				c.logger.Errorf("channel dialer: %v", err)
				time.Sleep(c.config.RetryInterval)
				continue
			}
			tunnelTCPConn, err := security.ClientTLSConn(c.ctx, rawConn, c.config.TLSConfig)
			if err != nil {
				c.logger.Errorf("secure UDP control channel handshake failed: %v", err)
				time.Sleep(c.config.RetryInterval)
				continue
			}

			// Sending security token
			err = utils.SendBinaryTransportString(tunnelTCPConn, c.config.Token, utils.SG_Chan)
			if err != nil {
				c.logger.Errorf("failed to send security token: %v", err)
				tunnelTCPConn.Close()
				continue
			}

			// Set a read deadline for the token response
			if err := tunnelTCPConn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
				c.logger.Errorf("failed to set read deadline: %v", err)
				tunnelTCPConn.Close()
				continue
			}

			// Receive response
			message, _, err := utils.ReceiveBinaryTransportString(tunnelTCPConn)
			if err != nil {
				if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
					c.logger.Warn("timeout while waiting for control channel response")
				} else {
					c.logger.Errorf("failed to receive control channel response: %v", err)
				}
				tunnelTCPConn.Close() // Close connection on error or timeout
				time.Sleep(c.config.RetryInterval)
				continue
			}
			// Resetting the deadline (removes any existing deadline)
			tunnelTCPConn.SetReadDeadline(time.Time{})

			if security.TokenMatches(c.config.Token, message) {
				c.controlChannel = tunnelTCPConn
				c.logger.Info("control channel established successfully")

				c.config.TunnelStatus = "Connected (UDP)"

				go c.poolMaintainer()
				go c.channelHandler()

				return

			} else {
				c.logger.Error("invalid authentication token received; reconnecting")
				tunnelTCPConn.Close() // Close connection if the token is invalid
				time.Sleep(c.config.RetryInterval)
				continue
			}
		}
	}
}

func (c *UdpTransport) poolMaintainer() {
	for i := 0; i < c.config.ConnPoolSize; i++ { //initial pool filling
		go c.tunnelDialer()
	}

	// factors
	a := 4
	b := 5
	x := 3
	y := 4.0

	if c.config.AggressivePool {
		c.logger.Info("aggressive pool management enabled")
		a = 1
		b = 2
		x = 0
		y = 0.75
	}

	tickerPool := time.NewTicker(time.Second * 1)
	defer tickerPool.Stop()

	tickerLoad := time.NewTicker(time.Second * 10)
	defer tickerLoad.Stop()

	newPoolSize := c.config.ConnPoolSize // intial value
	var poolConnectionsSum int32 = 0

	for {
		select {
		case <-c.ctx.Done():
			return

		case <-tickerPool.C:
			// Accumulate pool connections over time (every second)
			atomic.AddInt32(&poolConnectionsSum, atomic.LoadInt32(&c.poolConnections))

		case <-tickerLoad.C:
			// Calculate the loadConnections over the last 10 seconds
			loadConnections := (int(atomic.LoadInt32(&c.loadConnections)) + 9) / 10 // +9 for ceil-like logic
			atomic.StoreInt32(&c.loadConnections, 0)                                // Reset

			// Calculate the average pool connections over the last 10 seconds
			poolConnectionsAvg := (int(atomic.LoadInt32(&poolConnectionsSum)) + 9) / 10 // +9 for ceil-like logic
			atomic.StoreInt32(&poolConnectionsSum, 0)                                   // Reset

			// Dynamically adjust the pool size based on current connections
			if (loadConnections + a) > poolConnectionsAvg*b {
				c.logger.Debugf("increasing pool size: %d -> %d, avg pool conn: %d, avg load conn: %d", newPoolSize, newPoolSize+1, poolConnectionsAvg, loadConnections)
				newPoolSize++

				// Add a new connection to the pool
				go c.tunnelDialer()
			} else if float64(loadConnections+x) < float64(poolConnectionsAvg)*y && newPoolSize > c.config.ConnPoolSize {
				c.logger.Debugf("decreasing pool size: %d -> %d, avg pool conn: %d, avg load conn: %d", newPoolSize, newPoolSize-1, poolConnectionsAvg, loadConnections)
				newPoolSize--

				// send a signal to controlFlow
				c.controlFlow <- struct{}{}
			}
		}
	}

}

func (c *UdpTransport) channelHandler() {
	msgChan := make(chan byte, 1000)

	// Goroutine to handle the blocking ReceiveBinaryString
	go func() {
		for {
			select {
			case <-c.ctx.Done():
				return
			default:
				msg, err := utils.ReceiveBinaryByte(c.controlChannel)
				if err != nil {
					if c.cancel != nil {
						c.logger.Error("failed to read from control channel. ", err)
						go c.Restart()
					}
					return
				}
				msgChan <- msg
			}
		}
	}()

	// Main loop to listen for context cancellation or received messages
	for {
		select {
		case <-c.ctx.Done():
			_ = utils.SendBinaryByte(c.controlChannel, utils.SG_Closed)
			return

		case msg := <-msgChan:
			switch msg {
			case utils.SG_Chan:
				atomic.AddInt32(&c.loadConnections, 1)

				select {
				case <-c.controlFlow: // Do nothing

				default:
					c.logger.Debug("channel signal received, initiating tunnel dialer")
					go c.tunnelDialer()
				}

			case utils.SG_HB:
				c.logger.Debug("heartbeat signal received successfully")

			case utils.SG_Closed:
				c.logger.Warn("control channel has been closed by the server")
				go c.Restart()
				return

			case utils.SG_RTT:
				err := utils.SendBinaryByte(c.controlChannel, utils.SG_RTT)
				if err != nil {
					c.logger.Error("failed to send RTT signal, restarting client: ", err)
					go c.Restart()
					return
				}

			default:
				c.logger.Errorf("unexpected response from channel: %v.", msg)
				go c.Restart()
				return
			}
		}
	}
}

func (c *UdpTransport) tunnelDialer() {
	c.logger.Debugf("initiating new DTLS tunnel connection to %s", c.config.RemoteAddr)
	remoteAddr, err := net.ResolveUDPAddr("udp", c.config.RemoteAddr)
	if err != nil {
		c.logger.Errorf("failed to resolve DTLS tunnel address: %v", err)
		return
	}
	tunConn, err := dtls.DialWithOptions("udp", remoteAddr, c.config.DTLSOptions...)
	if err != nil {
		c.logger.Errorf("DTLS dial failed: %v", err)
		return
	}
	handshakeCtx, cancel := context.WithTimeout(c.ctx, c.config.DialTimeOut)
	defer cancel()
	if err := tunConn.HandshakeContext(handshakeCtx); err != nil {
		c.logger.Errorf("DTLS handshake failed: %v", err)
		_ = tunConn.Close()
		return
	}
	defer tunConn.Close()
	if _, err := tunConn.Write([]byte(c.config.Token)); err != nil {
		c.logger.Errorf("DTLS application authentication message failed: %v", err)
		return
	}
	if c.ctx.Err() != nil {
		return
	}
	c.handleTunnelConn(tunConn)
}

func (c *UdpTransport) handleTunnelConn(tunConn net.Conn) {
	atomic.AddInt32(&c.poolConnections, 1)
	defer atomic.AddInt32(&c.poolConnections, -1)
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
	remoteResolvedAddr, err := net.ResolveUDPAddr("udp", remoteAddr)
	if err != nil {
		c.logger.Errorf("failed to resolve local UDP address: %v", err)
		return
	}
	remoteConn, err := net.DialUDP("udp", nil, remoteResolvedAddr)
	if err != nil {
		c.logger.Errorf("failed to dial local UDP address: %v", err)
		return
	}
	defer remoteConn.Close()
	done := make(chan struct{})
	go func() {
		c.udpCopy(remoteConn, tunConn, port)
		close(done)
	}()
	c.udpCopy(tunConn, remoteConn, port)
	_ = tunConn.Close()
	<-done
}

func (c *UdpTransport) udpCopy(srcConn, dstConn net.Conn, port int) {
	buf := make([]byte, 16*1024)
	for {
		if err := srcConn.SetReadDeadline(time.Now().Add(60 * time.Second)); err != nil {
			c.logger.Debugf("failed to set UDP/DTLS read deadline: %v", err)
			return
		}
		n, err := srcConn.Read(buf)
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				return
			}
			c.logger.Debugf("UDP/DTLS read failed: %v", err)
			return
		}
		if n == 0 {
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
	}
}
