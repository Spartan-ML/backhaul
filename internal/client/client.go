package client

import (
	"context"
	"crypto/tls"
	"fmt"
	"sync"
	"time"

	"github.com/musix/backhaul/internal/runtimecfg"
	"github.com/musix/backhaul/internal/security"
	"github.com/musix/backhaul/internal/utils"
	"github.com/pion/dtls/v3"

	"github.com/musix/backhaul/config"

	"github.com/musix/backhaul/internal/client/transport"

	"github.com/sirupsen/logrus"
)

// Client encapsulates the client configuration and state
type Client struct {
	config           *config.ClientConfig
	ctx              context.Context
	cancel           context.CancelFunc
	logger           *logrus.Logger
	tlsConfig        *tls.Config
	dtlsOptions      []dtls.ClientOption
	runtimeSettings  *runtimecfg.Manager
	endpointSelector *transport.EndpointSelector
	wg               sync.WaitGroup
}

func NewClient(cfg *config.ClientConfig, parentCtx context.Context) (*Client, error) {
	if cfg == nil {
		return nil, fmt.Errorf("client configuration must not be nil")
	}
	if parentCtx == nil {
		return nil, fmt.Errorf("client parent context must not be nil")
	}
	if cfg.RemoteAddr == "" && len(cfg.RemoteAddrs) > 0 {
		cfg.RemoteAddr = cfg.RemoteAddrs[0]
		cfg.RemoteAddrs = cfg.RemoteAddrs[1:]
	}
	if cfg.RemoteAddr == "" {
		return nil, fmt.Errorf("client remote_addr or remote_addrs is required")
	}
	endpoints := append([]string{cfg.RemoteAddr}, cfg.RemoteAddrs...)
	endpointSelector := transport.NewEndpointSelector(endpoints)
	tlsConfig, err := security.ClientTLSConfig(cfg.TLSCertFile, cfg.TLSKeyFile, cfg.TLSCAFile, cfg.TLSServerName, cfg.RemoteAddr)
	if err != nil {
		return nil, err
	}
	dtlsOptions, err := security.ClientDTLSOptions(cfg.TLSCertFile, cfg.TLSKeyFile, cfg.TLSCAFile, cfg.TLSServerName, cfg.RemoteAddr)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parentCtx)
	return &Client{
		config:           cfg,
		ctx:              ctx,
		cancel:           cancel,
		logger:           utils.NewLogger(cfg.LogLevel),
		tlsConfig:        tlsConfig,
		dtlsOptions:      dtlsOptions,
		endpointSelector: endpointSelector,
	}, nil
}

func NewClientWithRuntime(cfg *config.ClientConfig, runtimeConfig config.RuntimeConfig, parentCtx context.Context) (*Client, error) {
	client, err := NewClient(cfg, parentCtx)
	if err != nil {
		return nil, err
	}
	if err := client.ConfigureRuntime(runtimeConfig); err != nil {
		client.Stop()
		return nil, err
	}
	return client, nil
}

func (c *Client) ConfigureRuntime(runtimeConfig config.RuntimeConfig) error {
	policy := runtimecfg.PolicyFromConfig(runtimeConfig)
	manager, err := runtimecfg.NewManager(policy, runtimecfg.ClientValues(*c.config, policy))
	if err != nil {
		return err
	}
	c.runtimeSettings = manager
	return nil
}

func (c *Client) ApplyRuntimeSettings(values runtimecfg.Values) error {
	if c.runtimeSettings == nil {
		return fmt.Errorf("runtime settings are not configured")
	}
	ctx, cancel := context.WithTimeout(c.ctx, runtimecfg.PeerOperationTimeout*6)
	defer cancel()
	coordinator := c.runtimeSettings.PeerCoordinator()
	if !coordinator.Connected() {
		if err := coordinator.StartHandshake(); err != nil {
			return err
		}
	}
	return coordinator.Apply(ctx, values)
}

func (c *Client) RuntimeSnapshot() (runtimecfg.Snapshot, bool) {
	if c.runtimeSettings == nil {
		return runtimecfg.Snapshot{}, false
	}
	return c.runtimeSettings.Snapshot(), true
}

// launch tracks a transport worker until its blocking Start method returns.
func (c *Client) launch(task func()) {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		task()
	}()
}

// Start starts the selected transport and waits for all of its workers to stop.
func (c *Client) Start() {
	// for pprof
	if c.config.PPROF {
		c.launch(func() {
			c.logger.Info("pprof started at port 6061")
			utils.ServeHTTP(c.ctx, "127.0.0.1:6061", nil, c.logger)
		})
	}

	c.logger.Infof("client with remote address %s started successfully", c.config.RemoteAddr)

	switch c.config.Transport {
	case config.TCP:
		tcpConfig := &transport.TcpConfig{
			RemoteAddr:       c.config.RemoteAddr,
			EndpointSelector: c.endpointSelector,
			TLSConfig:        c.tlsConfig,
			Nodelay:          c.config.Nodelay,
			KeepAlive:        time.Duration(c.config.Keepalive) * time.Second,
			SO_RCVBUF:        c.config.SO_RCVBUF,
			SO_SNDBUF:        c.config.SO_SNDBUF,
			MSS:              c.config.MSS,
			RetryInterval:    time.Duration(c.config.RetryInterval) * time.Second,
			DialTimeOut:      time.Duration(c.config.DialTimeout) * time.Second,
			ConnPoolSize:     c.config.ConnectionPool,
			Token:            c.config.Token,
			Sniffer:          c.config.Sniffer,
			WebPort:          c.config.WebPort,
			SnifferLog:       c.config.SnifferLog,
			AggressivePool:   c.config.AggressivePool,
			RuntimeSettings:  c.runtimeSettings,
		}
		tcpClient := transport.NewTCPClient(c.ctx, tcpConfig, c.logger)
		c.launch(tcpClient.Start)

	case config.TCPMUX:
		tcpMuxConfig := &transport.TcpMuxConfig{
			RemoteAddr:       c.config.RemoteAddr,
			EndpointSelector: c.endpointSelector,
			TLSConfig:        c.tlsConfig,
			Nodelay:          c.config.Nodelay,
			KeepAlive:        time.Duration(c.config.Keepalive) * time.Second,
			SO_RCVBUF:        c.config.SO_RCVBUF,
			SO_SNDBUF:        c.config.SO_SNDBUF,
			MSS:              c.config.MSS,
			RetryInterval:    time.Duration(c.config.RetryInterval) * time.Second,
			DialTimeOut:      time.Duration(c.config.DialTimeout) * time.Second,
			ConnPoolSize:     c.config.ConnectionPool,
			Token:            c.config.Token,
			MuxVersion:       c.config.MuxVersion,
			MaxFrameSize:     c.config.MaxFrameSize,
			MaxReceiveBuffer: c.config.MaxReceiveBuffer,
			MaxStreamBuffer:  c.config.MaxStreamBuffer,
			Sniffer:          c.config.Sniffer,
			WebPort:          c.config.WebPort,
			SnifferLog:       c.config.SnifferLog,
			AggressivePool:   c.config.AggressivePool,
			RuntimeSettings:  c.runtimeSettings,
		}
		tcpMuxClient := transport.NewMuxClient(c.ctx, tcpMuxConfig, c.logger)
		c.launch(tcpMuxClient.Start)

	case config.WS, config.WSS:
		WsConfig := &transport.WsConfig{
			RemoteAddr:       c.config.RemoteAddr,
			EndpointSelector: c.endpointSelector,
			Nodelay:          c.config.Nodelay,
			KeepAlive:        time.Duration(c.config.Keepalive) * time.Second,
			SO_RCVBUF:        c.config.SO_RCVBUF,
			SO_SNDBUF:        c.config.SO_SNDBUF,
			MSS:              c.config.MSS,
			RetryInterval:    time.Duration(c.config.RetryInterval) * time.Second,
			DialTimeOut:      time.Duration(c.config.DialTimeout) * time.Second,
			ConnPoolSize:     c.config.ConnectionPool,
			Token:            c.config.Token,
			Sniffer:          c.config.Sniffer,
			WebPort:          c.config.WebPort,
			SnifferLog:       c.config.SnifferLog,
			Mode:             c.config.Transport,
			AggressivePool:   c.config.AggressivePool,
			EdgeIP:           c.config.EdgeIP,
			TLSConfig:        c.tlsConfig,
			RuntimeSettings:  c.runtimeSettings,
		}
		WsClient := transport.NewWSClient(c.ctx, WsConfig, c.logger)
		c.launch(WsClient.Start)

	case config.WSMUX, config.WSSMUX:
		wsMuxConfig := &transport.WsMuxConfig{
			RemoteAddr:       c.config.RemoteAddr,
			EndpointSelector: c.endpointSelector,
			Nodelay:          c.config.Nodelay,
			KeepAlive:        time.Duration(c.config.Keepalive) * time.Second,
			SO_RCVBUF:        c.config.SO_RCVBUF,
			SO_SNDBUF:        c.config.SO_SNDBUF,
			MSS:              c.config.MSS,
			RetryInterval:    time.Duration(c.config.RetryInterval) * time.Second,
			DialTimeOut:      time.Duration(c.config.DialTimeout) * time.Second,
			ConnPoolSize:     c.config.ConnectionPool,
			Token:            c.config.Token,
			MuxVersion:       c.config.MuxVersion,
			MaxFrameSize:     c.config.MaxFrameSize,
			MaxReceiveBuffer: c.config.MaxReceiveBuffer,
			MaxStreamBuffer:  c.config.MaxStreamBuffer,
			Sniffer:          c.config.Sniffer,
			WebPort:          c.config.WebPort,
			SnifferLog:       c.config.SnifferLog,
			Mode:             c.config.Transport,
			AggressivePool:   c.config.AggressivePool,
			EdgeIP:           c.config.EdgeIP,
			TLSConfig:        c.tlsConfig,
			RuntimeSettings:  c.runtimeSettings,
		}
		wsMuxClient := transport.NewWSMuxClient(c.ctx, wsMuxConfig, c.logger)
		c.launch(wsMuxClient.Start)

	case config.UDP:
		udpConfig := &transport.UdpConfig{
			RemoteAddr:       c.config.RemoteAddr,
			EndpointSelector: c.endpointSelector,
			KeepAlive:        time.Duration(c.config.Keepalive) * time.Second,
			SO_RCVBUF:        c.config.SO_RCVBUF,
			SO_SNDBUF:        c.config.SO_SNDBUF,
			MSS:              c.config.MSS,
			RetryInterval:    time.Duration(c.config.RetryInterval) * time.Second,
			DialTimeOut:      time.Duration(c.config.DialTimeout) * time.Second,
			ConnPoolSize:     c.config.ConnectionPool,
			Token:            c.config.Token,
			TLSConfig:        c.tlsConfig,
			DTLSOptions:      c.dtlsOptions,
			Sniffer:          c.config.Sniffer,
			WebPort:          c.config.WebPort,
			SnifferLog:       c.config.SnifferLog,
			AggressivePool:   c.config.AggressivePool,
			RuntimeSettings:  c.runtimeSettings,
		}
		udpClient := transport.NewUDPClient(c.ctx, udpConfig, c.logger)
		c.launch(udpClient.Start)

	default:
		c.logger.Errorf("invalid transport type: %q", c.config.Transport)
		c.cancel()
	}

	<-c.ctx.Done()
	c.wg.Wait()

	c.logger.Info("all client transport workers stopped")

	// suppress other logs
	c.logger.SetLevel(logrus.FatalLevel)
}
func (c *Client) Stop() {
	if c.cancel != nil {
		c.cancel()
	}
}
