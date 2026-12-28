package server

import (
	"context"
	"crypto/tls"
	"sync"
	"time"

	"github.com/musix/backhaul/config"
	"github.com/musix/backhaul/internal/security"
	"github.com/musix/backhaul/internal/server/transport"
	"github.com/musix/backhaul/internal/utils"
	"github.com/pion/dtls/v3"

	"github.com/sirupsen/logrus"
)

type Server struct {
	config      *config.ServerConfig
	ctx         context.Context
	cancel      context.CancelFunc
	logger      *logrus.Logger
	tlsConfig   *tls.Config
	dtlsOptions []dtls.ServerOption
	wg          sync.WaitGroup
}

func NewServer(cfg *config.ServerConfig, parentCtx context.Context) (*Server, error) {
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
			BindAddr:      s.config.BindAddr,
			TLSConfig:     s.tlsConfig,
			Nodelay:       s.config.Nodelay,
			KeepAlive:     time.Duration(s.config.Keepalive) * time.Second,
			Heartbeat:     time.Duration(s.config.Heartbeat) * time.Second,
			Token:         s.config.Token,
			ChannelSize:   s.config.ChannelSize,
			Ports:         s.config.Ports,
			Sniffer:       s.config.Sniffer,
			WebPort:       s.config.WebPort,
			SnifferLog:    s.config.SnifferLog,
			AcceptUDP:     s.config.AcceptUDP,
			MSS:           s.config.MSS,
			SO_RCVBUF:     s.config.SO_RCVBUF,
			SO_SNDBUF:     s.config.SO_SNDBUF,
			ProxyProtocol: s.config.ProxyProtocol,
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
		}

		tcpMuxServer := transport.NewTcpMuxServer(s.ctx, tcpMuxConfig, s.logger)
		s.launch(tcpMuxServer.Start)

	case config.WS, config.WSS:
		wsConfig := &transport.WsConfig{
			BindAddr:    s.config.BindAddr,
			TLSConfig:   s.tlsConfig,
			Nodelay:     s.config.Nodelay,
			KeepAlive:   time.Duration(s.config.Keepalive) * time.Second,
			Heartbeat:   time.Duration(s.config.Heartbeat) * time.Second,
			Token:       s.config.Token,
			ChannelSize: s.config.ChannelSize,
			Ports:       s.config.Ports,
			Sniffer:     s.config.Sniffer,
			WebPort:     s.config.WebPort,
			SnifferLog:  s.config.SnifferLog,
			Mode:        s.config.Transport,
			TLSCertFile: s.config.TLSCertFile,
			TLSKeyFile:  s.config.TLSKeyFile,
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
		}

		wsMuxServer := transport.NewWSMuxServer(s.ctx, wsMuxConfig, s.logger)
		s.launch(wsMuxServer.Start)

	case config.UDP:
		udpConfig := &transport.UdpConfig{
			BindAddr:    s.config.BindAddr,
			TLSConfig:   s.tlsConfig,
			DTLSOptions: s.dtlsOptions,
			Heartbeat:   time.Duration(s.config.Heartbeat) * time.Second,
			Token:       s.config.Token,
			ChannelSize: s.config.ChannelSize,
			Ports:       s.config.Ports,
			Sniffer:     s.config.Sniffer,
			WebPort:     s.config.WebPort,
			SnifferLog:  s.config.SnifferLog,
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
