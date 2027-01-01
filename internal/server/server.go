package server

import (
	"context"
	"crypto/tls"
	"fmt"
	"sync"
	"time"

	"github.com/musix/backhaul/config"
	"github.com/musix/backhaul/internal/runtimecfg"
	"github.com/musix/backhaul/internal/security"
	"github.com/musix/backhaul/internal/server/transport"
	"github.com/musix/backhaul/internal/utils"
	"github.com/pion/dtls/v3"

	"github.com/sirupsen/logrus"
)

type Server struct {
	config          *config.ServerConfig
	ctx             context.Context
	cancel          context.CancelFunc
	logger          *logrus.Logger
	tlsConfig       *tls.Config
	dtlsOptions     []dtls.ServerOption
	runtimeSettings *runtimecfg.Manager
	wg              sync.WaitGroup
}

func NewServer(cfg *config.ServerConfig, parentCtx context.Context) (*Server, error) {
	if cfg == nil {
		return nil, fmt.Errorf("server configuration must not be nil")
	}
	if parentCtx == nil {
		return nil, fmt.Errorf("server parent context must not be nil")
	}
	tlsConfig, err := security.ServerTLSConfig(cfg.TLSCertFile, cfg.TLSKeyFile, cfg.TLSClientCAFile)
	if err != nil {
		return nil, err
	}
	dtlsOptions, err := security.ServerDTLSOptions(cfg.TLSCertFile, cfg.TLSKeyFile, cfg.TLSClientCAFile)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parentCtx)
	return &Server{
		config:      cfg,
		ctx:         ctx,
		cancel:      cancel,
		logger:      utils.NewLogger(cfg.LogLevel),
		tlsConfig:   tlsConfig,
		dtlsOptions: dtlsOptions,
	}, nil
}

func NewServerWithRuntime(cfg *config.ServerConfig, runtimeConfig config.RuntimeConfig, parentCtx context.Context) (*Server, error) {
	server, err := NewServer(cfg, parentCtx)
	if err != nil {
		return nil, err
	}
	if err := server.ConfigureRuntime(runtimeConfig); err != nil {
		server.Stop()
		return nil, err
	}
	return server, nil
}

func (s *Server) ConfigureRuntime(runtimeConfig config.RuntimeConfig) error {
	policy := runtimecfg.PolicyFromConfig(runtimeConfig)
	manager, err := runtimecfg.NewManager(policy, runtimecfg.ServerValues(*s.config, policy))
	if err != nil {
		return err
	}
	s.runtimeSettings = manager
	return nil
}

func (s *Server) ApplyRuntimeSettings(values runtimecfg.Values) error {
	if s.runtimeSettings == nil {
		return fmt.Errorf("runtime settings are not configured")
	}
	ctx, cancel := context.WithTimeout(s.ctx, runtimecfg.PeerOperationTimeout*6)
	defer cancel()
	return s.runtimeSettings.ApplyPeerValues(ctx, values)
}

func (s *Server) RuntimeSnapshot() (runtimecfg.Snapshot, bool) {
	if s.runtimeSettings == nil {
		return runtimecfg.Snapshot{}, false
	}
	return s.runtimeSettings.Snapshot(), true
}

func (s *Server) launch(task func()) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		task()
	}()
}

// Start starts the selected transport and waits for its workers to stop.
func (s *Server) Start() {
	// for pprof and debugging
	if s.config.PPROF {
		s.launch(func() {
			s.logger.Info("pprof started at port 6060")
			utils.ServeHTTP(s.ctx, "127.0.0.1:6060", nil, s.logger)
		})
	}

	switch s.config.Transport {
	case config.TCP:
		tcpConfig := &transport.TcpConfig{
			BindAddr:        s.config.BindAddr,
			TLSConfig:       s.tlsConfig,
			Nodelay:         s.config.Nodelay,
			KeepAlive:       time.Duration(s.config.Keepalive) * time.Second,
			Heartbeat:       time.Duration(s.config.Heartbeat) * time.Second,
			Token:           s.config.Token,
			ChannelSize:     s.config.ChannelSize,
			Ports:           s.config.Ports,
			Sniffer:         s.config.Sniffer,
			WebPort:         s.config.WebPort,
			SnifferLog:      s.config.SnifferLog,
			AcceptUDP:       s.config.AcceptUDP,
			MSS:             s.config.MSS,
			SO_RCVBUF:       s.config.SO_RCVBUF,
			SO_SNDBUF:       s.config.SO_SNDBUF,
			ProxyProtocol:   s.config.ProxyProtocol,
			RuntimeSettings: s.runtimeSettings,
		}

		tcpServer := transport.NewTCPServer(s.ctx, tcpConfig, s.logger)
		s.launch(tcpServer.Start)

	case config.TCPMUX:
		tcpMuxConfig := &transport.TcpMuxConfig{
			BindAddr:         s.config.BindAddr,
			TLSConfig:        s.tlsConfig,
			Nodelay:          s.config.Nodelay,
			KeepAlive:        time.Duration(s.config.Keepalive) * time.Second,
			Heartbeat:        time.Duration(s.config.Heartbeat) * time.Second,
			Token:            s.config.Token,
			ChannelSize:      s.config.ChannelSize,
			Ports:            s.config.Ports,
			MuxCon:           s.config.MuxCon,
			MuxVersion:       s.config.MuxVersion,
			MaxFrameSize:     s.config.MaxFrameSize,
			MaxReceiveBuffer: s.config.MaxReceiveBuffer,
			MaxStreamBuffer:  s.config.MaxStreamBuffer,
			Sniffer:          s.config.Sniffer,
			WebPort:          s.config.WebPort,
			SnifferLog:       s.config.SnifferLog,
			MSS:              s.config.MSS,
			SO_RCVBUF:        s.config.SO_RCVBUF,
			SO_SNDBUF:        s.config.SO_SNDBUF,
			ProxyProtocol:    s.config.ProxyProtocol,
			RuntimeSettings:  s.runtimeSettings,
		}

		tcpMuxServer := transport.NewTcpMuxServer(s.ctx, tcpMuxConfig, s.logger)
		s.launch(tcpMuxServer.Start)

	case config.WS, config.WSS:
		wsConfig := &transport.WsConfig{
			BindAddr:        s.config.BindAddr,
			TLSConfig:       s.tlsConfig,
			Nodelay:         s.config.Nodelay,
			KeepAlive:       time.Duration(s.config.Keepalive) * time.Second,
			Heartbeat:       time.Duration(s.config.Heartbeat) * time.Second,
			Token:           s.config.Token,
			ChannelSize:     s.config.ChannelSize,
			Ports:           s.config.Ports,
			Sniffer:         s.config.Sniffer,
			WebPort:         s.config.WebPort,
			SnifferLog:      s.config.SnifferLog,
			Mode:            s.config.Transport,
			TLSCertFile:     s.config.TLSCertFile,
			TLSKeyFile:      s.config.TLSKeyFile,
			RuntimeSettings: s.runtimeSettings,
		}

		wsServer := transport.NewWSServer(s.ctx, wsConfig, s.logger)
		s.launch(wsServer.Start)

	case config.WSMUX, config.WSSMUX:
		wsMuxConfig := &transport.WsMuxConfig{
			BindAddr:         s.config.BindAddr,
			Nodelay:          s.config.Nodelay,
			KeepAlive:        time.Duration(s.config.Keepalive) * time.Second,
			Heartbeat:        time.Duration(s.config.Heartbeat) * time.Second,
			Token:            s.config.Token,
			ChannelSize:      s.config.ChannelSize,
			Ports:            s.config.Ports,
			MuxCon:           s.config.MuxCon,
			MuxVersion:       s.config.MuxVersion,
			MaxFrameSize:     s.config.MaxFrameSize,
			MaxReceiveBuffer: s.config.MaxReceiveBuffer,
			MaxStreamBuffer:  s.config.MaxStreamBuffer,
			Sniffer:          s.config.Sniffer,
			WebPort:          s.config.WebPort,
			SnifferLog:       s.config.SnifferLog,
			Mode:             s.config.Transport,
			TLSCertFile:      s.config.TLSCertFile,
			TLSKeyFile:       s.config.TLSKeyFile,
			TLSConfig:        s.tlsConfig,
			ProxyProtocol:    s.config.ProxyProtocol,
			RuntimeSettings:  s.runtimeSettings,
		}

		wsMuxServer := transport.NewWSMuxServer(s.ctx, wsMuxConfig, s.logger)
		s.launch(wsMuxServer.Start)

	case config.UDP:
		udpConfig := &transport.UdpConfig{
			BindAddr:        s.config.BindAddr,
			TLSConfig:       s.tlsConfig,
			DTLSOptions:     s.dtlsOptions,
			Heartbeat:       time.Duration(s.config.Heartbeat) * time.Second,
			Token:           s.config.Token,
			ChannelSize:     s.config.ChannelSize,
			Ports:           s.config.Ports,
			Sniffer:         s.config.Sniffer,
			WebPort:         s.config.WebPort,
			SnifferLog:      s.config.SnifferLog,
			RuntimeSettings: s.runtimeSettings,
		}

		udpServer := transport.NewUDPServer(s.ctx, udpConfig, s.logger)
		s.launch(udpServer.Start)

	default:
		s.logger.Errorf("invalid transport type: %q", s.config.Transport)
		s.cancel()
		<-s.ctx.Done()
		s.wg.Wait()
		return
	}

	<-s.ctx.Done()
	s.wg.Wait()

	s.logger.Info("all server transport workers stopped")

}

// Stop shuts down the server gracefully
func (s *Server) Stop() {
	if s.cancel != nil {
		s.cancel()
	}
}
