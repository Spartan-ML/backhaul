package transport

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/musix/backhaul/config"
	servertransport "github.com/musix/backhaul/internal/server/transport"
	"github.com/musix/backhaul/internal/utils"
	clientnetwork "github.com/musix/backhaul/internal/utils/network"
	"github.com/sirupsen/logrus"
)

const interoperabilityToken = "backhaul-integration-token-0123456789"

type synchronizedBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *synchronizedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(p)
}

func (b *synchronizedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

type interoperabilityPKI struct {
	certFile string
	keyFile  string
	pair     tls.Certificate
	roots    *x509.CertPool
}

func newInteroperabilityPKI(t *testing.T) interoperabilityPKI {
	t.Helper()
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "localhost"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, publicKey, privateKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(privateKey)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "identity.crt"), filepath.Join(dir, "identity.key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0600); err != nil {
		t.Fatal(err)
	}
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(parsed)
	return interoperabilityPKI{certFile: certFile, keyFile: keyFile, pair: pair, roots: roots}
}

func TestServerControlPlaneInteroperabilityMatrix(t *testing.T) {
	tests := []struct {
		name      string
		transport config.TransportType
	}{
		{"tcp", config.TCP},
		{"tcpmux", config.TCPMUX},
		{"ws", config.WS},
		{"wss", config.WSS},
		{"wsmux", config.WSMUX},
		{"wssmux", config.WSSMUX},
		{"udp", config.UDP},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pki := newInteroperabilityPKI(t)
			probe, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			address := probe.Addr().String()
			if err := probe.Close(); err != nil {
				t.Fatal(err)
			}

			serverTLS := &tls.Config{
				MinVersion:   tls.VersionTLS13,
				Certificates: []tls.Certificate{pki.pair},
				ClientCAs:    pki.roots,
				ClientAuth:   tls.RequireAndVerifyClientCert,
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			var logOutput synchronizedBuffer
			logger := logrus.New()
			logger.SetOutput(&logOutput)
			logger.SetLevel(logrus.DebugLevel)

			switch tt.transport {
			case config.TCP:
				srv := servertransport.NewTCPServer(ctx, &servertransport.TcpConfig{
					BindAddr: address, TLSConfig: serverTLS, Token: interoperabilityToken,
					ChannelSize: 8, KeepAlive: time.Second, Heartbeat: time.Second,
				}, logger)
				go func() { defer close(done); srv.Start() }()
			case config.TCPMUX:
				srv := servertransport.NewTcpMuxServer(ctx, &servertransport.TcpMuxConfig{
					BindAddr: address, TLSConfig: serverTLS, Token: interoperabilityToken,
					ChannelSize: 8, KeepAlive: time.Second, Heartbeat: time.Second,
					MuxVersion: 1, MaxFrameSize: 32768, MaxReceiveBuffer: 4 << 20,
					MaxStreamBuffer: 4 << 20, MuxCon: 1,
				}, logger)
				go func() { defer close(done); srv.Start() }()
			case config.WS, config.WSS:
				srv := servertransport.NewWSServer(ctx, &servertransport.WsConfig{
					BindAddr: address, TLSConfig: serverTLS, TLSCertFile: pki.certFile,
					TLSKeyFile: pki.keyFile, Token: interoperabilityToken, ChannelSize: 8,
					KeepAlive: time.Second, Heartbeat: time.Second, Mode: tt.transport,
				}, logger)
				go func() { defer close(done); srv.Start() }()
			case config.WSMUX, config.WSSMUX:
				srv := servertransport.NewWSMuxServer(ctx, &servertransport.WsMuxConfig{
					BindAddr: address, TLSConfig: serverTLS, TLSCertFile: pki.certFile,
					TLSKeyFile: pki.keyFile, Token: interoperabilityToken, ChannelSize: 8,
					KeepAlive: time.Second, Heartbeat: time.Second, Mode: tt.transport,
					MuxVersion: 1, MaxFrameSize: 32768, MaxReceiveBuffer: 4 << 20,
					MaxStreamBuffer: 4 << 20, MuxCon: 1,
				}, logger)
				go func() { defer close(done); srv.Start() }()
			case config.UDP:
				srv := servertransport.NewUDPServer(ctx, &servertransport.UdpConfig{
					BindAddr: address, TLSConfig: serverTLS, Token: interoperabilityToken,
					ChannelSize: 8, Heartbeat: time.Second,
				}, logger)
				go func() { defer close(done); srv.Start() }()
			}

			clientTLS := &tls.Config{
				MinVersion:   tls.VersionTLS13,
				Certificates: []tls.Certificate{pki.pair},
				RootCAs:      pki.roots,
				ServerName:   "localhost",
			}
			var conn net.Conn
			var wsConn *websocket.Conn
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				if tt.transport == config.WS || tt.transport == config.WSS || tt.transport == config.WSMUX || tt.transport == config.WSSMUX {
					wsConn, err = clientnetwork.WebSocketDialer(ctx, address, "", "/channel", time.Second, time.Second, true, interoperabilityToken, tt.transport, 1, 0, 0, clientTLS)
					if err == nil {
						break
					}
				} else {
					dialer := &net.Dialer{Timeout: time.Second}
					conn, err = tls.DialWithDialer(dialer, "tcp", address, clientTLS)
					if err == nil {
						if err = utils.SendBinaryTransportString(conn, interoperabilityToken, utils.SG_Chan); err == nil {
							var response string
							var transport byte
							_ = conn.SetReadDeadline(time.Now().Add(time.Second))
							response, transport, err = utils.ReceiveBinaryTransportString(conn)
							if err == nil && (response != interoperabilityToken || transport != utils.SG_Chan) {
								err = fmt.Errorf("unexpected authentication response")
							}
						}
						if err == nil {
							break
						}
						_ = conn.Close()
						conn = nil
					}
				}
				time.Sleep(25 * time.Millisecond)
			}
			if err != nil {
				cancel()
				t.Fatalf("%s control-plane handshake failed: %v\ntransport logs:\n%s", tt.transport, err, logOutput.String())
			}
			if conn == nil && wsConn == nil {
				cancel()
				t.Fatalf("%s did not establish a control connection", tt.transport)
			}
			if conn != nil {
				_ = conn.Close()
			}
			if wsConn != nil {
				_ = wsConn.Close()
			}
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatalf("%s server did not stop after control channel closure", tt.transport)
			}
		})
	}
}

func reserveTCPAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

type integrationStarter func(
	context.Context,
	string,
	string,
	string,
	interoperabilityPKI,
	*tls.Config,
	*tls.Config,
	*logrus.Logger,
) (<-chan struct{}, <-chan struct{})

func runTCPServiceIntegration(t *testing.T, start integrationStarter) {
	t.Helper()
	pki := newInteroperabilityPKI(t)
	echoListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	echoDone := make(chan struct{})
	go func() {
		defer close(echoDone)
		for {
			conn, acceptErr := echoListener.Accept()
			if acceptErr != nil {
				return
			}
			go func() {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}()
		}
	}()

	controlAddr := reserveTCPAddress(t)
	publicAddr := reserveTCPAddress(t)
	_, publicPort, err := net.SplitHostPort(publicAddr)
	if err != nil {
		t.Fatal(err)
	}
	serverTLS := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{pki.pair},
		ClientCAs:    pki.roots,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	clientTLS := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{pki.pair},
		RootCAs:      pki.roots,
		ServerName:   "localhost",
	}
	ctx, cancel := context.WithCancel(context.Background())
	var logOutput synchronizedBuffer
	logger := logrus.New()
	logger.SetOutput(&logOutput)
	logger.SetLevel(logrus.DebugLevel)
	serverDone, clientDone := start(ctx, controlAddr, publicPort, echoListener.Addr().String(), pki, serverTLS, clientTLS, logger)

	var publicConn net.Conn
	defer func() {
		if publicConn != nil {
			_ = publicConn.Close()
		}
		cancel()
		for name, done := range map[string]<-chan struct{}{"client": clientDone, "server": serverDone} {
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Errorf("%s transport did not stop after cancellation", name)
			}
		}
		_ = echoListener.Close()
		select {
		case <-echoDone:
		case <-time.After(time.Second):
			t.Error("echo listener did not stop")
		}
	}()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		publicConn, err = net.DialTimeout("tcp", publicAddr, 200*time.Millisecond)
		if err == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("public tunnel listener did not become available: %v\ntransport logs:\n%s", err, logOutput.String())
	}
	if err := publicConn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("backhaul-end-to-end-payload-"), 2048)
	if _, err := publicConn.Write(payload); err != nil {
		t.Fatalf("write tunnel payload: %v\ntransport logs:\n%s", err, logOutput.String())
	}
	response := make([]byte, len(payload))
	if _, err := io.ReadFull(publicConn, response); err != nil {
		t.Fatalf("read echoed tunnel payload: %v\ntransport logs:\n%s", err, logOutput.String())
	}
	if !bytes.Equal(response, payload) {
		t.Fatal("end-to-end tunnel payload did not match")
	}
}

func TestTCPTransportForwardsPayloadEndToEnd(t *testing.T) {
	runTCPServiceIntegration(t, func(ctx context.Context, controlAddr, publicPort, remoteAddr string, _ interoperabilityPKI, serverTLS, clientTLS *tls.Config, logger *logrus.Logger) (<-chan struct{}, <-chan struct{}) {
		server := servertransport.NewTCPServer(ctx, &servertransport.TcpConfig{
			BindAddr: controlAddr, TLSConfig: serverTLS, Token: interoperabilityToken,
			Ports:       []string{fmt.Sprintf("%s=%s", publicPort, remoteAddr)},
			ChannelSize: 8, KeepAlive: time.Second, Heartbeat: time.Second, Nodelay: true,
		}, logger)
		client := NewTCPClient(ctx, &TcpConfig{
			RemoteAddr: controlAddr, TLSConfig: clientTLS, Token: interoperabilityToken,
			KeepAlive: time.Second, RetryInterval: 50 * time.Millisecond,
			DialTimeOut: time.Second, ConnPoolSize: 2, Nodelay: true,
		}, logger)
		serverDone, clientDone := make(chan struct{}), make(chan struct{})
		go func() { defer close(serverDone); server.Start() }()
		go func() { defer close(clientDone); client.Start() }()
		return serverDone, clientDone
	})
}

func TestTCPMuxTransportForwardsPayloadEndToEnd(t *testing.T) {
	runTCPServiceIntegration(t, func(ctx context.Context, controlAddr, publicPort, remoteAddr string, _ interoperabilityPKI, serverTLS, clientTLS *tls.Config, logger *logrus.Logger) (<-chan struct{}, <-chan struct{}) {
		server := servertransport.NewTcpMuxServer(ctx, &servertransport.TcpMuxConfig{
			BindAddr: controlAddr, TLSConfig: serverTLS, Token: interoperabilityToken,
			Ports:       []string{fmt.Sprintf("%s=%s", publicPort, remoteAddr)},
			ChannelSize: 8, KeepAlive: time.Second, Heartbeat: time.Second,
			MuxCon: 1, MuxVersion: 1, MaxFrameSize: 32768,
			MaxReceiveBuffer: 4 << 20, MaxStreamBuffer: 4 << 20,
		}, logger)
		client := NewMuxClient(ctx, &TcpMuxConfig{
			RemoteAddr: controlAddr, TLSConfig: clientTLS, Token: interoperabilityToken,
			KeepAlive: time.Second, RetryInterval: 50 * time.Millisecond,
			DialTimeOut: time.Second, ConnPoolSize: 2, Nodelay: true,
			MuxVersion: 1, MaxFrameSize: 32768,
			MaxReceiveBuffer: 4 << 20, MaxStreamBuffer: 4 << 20,
		}, logger)
		serverDone, clientDone := make(chan struct{}), make(chan struct{})
		go func() { defer close(serverDone); server.Start() }()
		go func() { defer close(clientDone); client.Start() }()
		return serverDone, clientDone
	})
}

func TestWebSocketTransportForwardsPayloadEndToEnd(t *testing.T) {
	for _, mode := range []config.TransportType{config.WS, config.WSS} {
		t.Run(string(mode), func(t *testing.T) {
			runTCPServiceIntegration(t, func(ctx context.Context, controlAddr, publicPort, remoteAddr string, pki interoperabilityPKI, serverTLS, clientTLS *tls.Config, logger *logrus.Logger) (<-chan struct{}, <-chan struct{}) {
				server := servertransport.NewWSServer(ctx, &servertransport.WsConfig{
					BindAddr: controlAddr, TLSConfig: serverTLS, TLSCertFile: pki.certFile,
					TLSKeyFile: pki.keyFile, Token: interoperabilityToken,
					Ports:       []string{fmt.Sprintf("%s=%s", publicPort, remoteAddr)},
					ChannelSize: 8, KeepAlive: time.Second, Heartbeat: time.Second, Mode: mode,
				}, logger)
				client := NewWSClient(ctx, &WsConfig{
					RemoteAddr: controlAddr, TLSConfig: clientTLS, Token: interoperabilityToken,
					KeepAlive: time.Second, RetryInterval: 50 * time.Millisecond,
					DialTimeOut: time.Second, ConnPoolSize: 2, Mode: mode,
				}, logger)
				serverDone, clientDone := make(chan struct{}), make(chan struct{})
				go func() { defer close(serverDone); server.Start() }()
				go func() { defer close(clientDone); client.Start() }()
				return serverDone, clientDone
			})
		})
	}
}

func TestWebSocketMuxTransportForwardsPayloadEndToEnd(t *testing.T) {
	for _, mode := range []config.TransportType{config.WSMUX, config.WSSMUX} {
		t.Run(string(mode), func(t *testing.T) {
			runTCPServiceIntegration(t, func(ctx context.Context, controlAddr, publicPort, remoteAddr string, pki interoperabilityPKI, serverTLS, clientTLS *tls.Config, logger *logrus.Logger) (<-chan struct{}, <-chan struct{}) {
				server := servertransport.NewWSMuxServer(ctx, &servertransport.WsMuxConfig{
					BindAddr: controlAddr, TLSConfig: serverTLS, TLSCertFile: pki.certFile,
					TLSKeyFile: pki.keyFile, Token: interoperabilityToken,
					Ports:       []string{fmt.Sprintf("%s=%s", publicPort, remoteAddr)},
					ChannelSize: 8, KeepAlive: time.Second, Heartbeat: time.Second,
					MuxCon: 1, MuxVersion: 1, MaxFrameSize: 32768,
					MaxReceiveBuffer: 4 << 20, MaxStreamBuffer: 4 << 20, Mode: mode,
				}, logger)
				client := NewWSMuxClient(ctx, &WsMuxConfig{
					RemoteAddr: controlAddr, TLSConfig: clientTLS, Token: interoperabilityToken,
					KeepAlive: time.Second, RetryInterval: 50 * time.Millisecond,
					DialTimeOut: time.Second, ConnPoolSize: 2,
					MuxVersion: 1, MaxFrameSize: 32768,
					MaxReceiveBuffer: 4 << 20, MaxStreamBuffer: 4 << 20, Mode: mode,
				}, logger)
				serverDone, clientDone := make(chan struct{}), make(chan struct{})
				go func() { defer close(serverDone); server.Start() }()
				go func() { defer close(clientDone); client.Start() }()
				return serverDone, clientDone
			})
		})
	}
}
