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
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/musix/backhaul/config"
	"github.com/musix/backhaul/internal/security"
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
			if tt.transport == config.TCPMUX {
				// A peer with a valid certificate but an invalid application token
				// must be rejected without poisoning the next control handshake.
				var rogue *tls.Conn
				var dialErr error
				deadline := time.Now().Add(15 * time.Second)
				for time.Now().Before(deadline) {
					rogue, dialErr = tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", address, clientTLS)
					if dialErr == nil {
						break
					}
					time.Sleep(25 * time.Millisecond)
				}
				if dialErr != nil {
					cancel()
					t.Fatalf("dial TCPMUX unauthenticated peer: %v\ntransport logs:\n%s", dialErr, logOutput.String())
				}
				if sendErr := utils.SendBinaryTransportString(rogue, "incorrect-integration-token-012345", utils.SG_Chan); sendErr != nil {
					_ = rogue.Close()
					cancel()
					t.Fatalf("send invalid TCPMUX token: %v", sendErr)
				}
				_ = rogue.SetReadDeadline(time.Now().Add(time.Second))
				_, _, _ = utils.ReceiveBinaryTransportString(rogue)
				_ = rogue.Close()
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
	_ = publicConn.Close()
	publicConn = nil

	// Exercise concurrent stream creation and teardown over the same tunnel.
	const concurrentStreams = 4
	streamErrors := make(chan error, concurrentStreams)
	var streamWG sync.WaitGroup
	for i := 0; i < concurrentStreams; i++ {
		streamWG.Add(1)
		go func(streamID int) {
			defer streamWG.Done()
			conn, dialErr := net.DialTimeout("tcp", publicAddr, time.Second)
			if dialErr != nil {
				streamErrors <- fmt.Errorf("dial concurrent stream %d: %w", streamID, dialErr)
				return
			}
			defer conn.Close()
			if deadlineErr := conn.SetDeadline(time.Now().Add(10 * time.Second)); deadlineErr != nil {
				streamErrors <- fmt.Errorf("set concurrent stream %d deadline: %w", streamID, deadlineErr)
				return
			}
			streamPayload := bytes.Repeat([]byte(fmt.Sprintf("parallel-stream-%d-", streamID)), 1024)
			if _, writeErr := conn.Write(streamPayload); writeErr != nil {
				streamErrors <- fmt.Errorf("write concurrent stream %d: %w", streamID, writeErr)
				return
			}
			streamResponse := make([]byte, len(streamPayload))
			if _, readErr := io.ReadFull(conn, streamResponse); readErr != nil {
				streamErrors <- fmt.Errorf("read concurrent stream %d: %w", streamID, readErr)
				return
			}
			if !bytes.Equal(streamResponse, streamPayload) {
				streamErrors <- fmt.Errorf("concurrent stream %d payload mismatch", streamID)
				return
			}
			streamErrors <- nil
		}(i)
	}
	streamWG.Wait()
	close(streamErrors)
	for streamErr := range streamErrors {
		if streamErr != nil {
			t.Fatal(streamErr)
		}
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

func newWebSocketReconnectServer(t *testing.T, pki interoperabilityPKI) (*httptest.Server, <-chan *websocket.Conn) {
	t.Helper()
	accepted := make(chan *websocket.Conn, 4)
	upgrader := websocket.Upgrader{}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/channel" || r.Header.Get("Authorization") != "Bearer "+interoperabilityToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		accepted <- conn
	}))
	server.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{pki.pair},
		ClientCAs:    pki.roots,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	server.StartTLS()
	t.Cleanup(func() {
		server.CloseClientConnections()
		server.Close()
	})
	return server, accepted
}

func TestWSClientReconnectsAfterControlChannelDrop(t *testing.T) {
	pki := newInteroperabilityPKI(t)
	server, accepted := newWebSocketReconnectServer(t, pki)
	ctx, cancel := context.WithCancel(context.Background())
	client := NewWSClient(ctx, &WsConfig{
		RemoteAddr: strings.TrimPrefix(server.URL, "https://"),
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{pki.pair},
			RootCAs:      pki.roots,
			ServerName:   "localhost",
		},
		Token: interoperabilityToken, KeepAlive: time.Second,
		RetryInterval: 20 * time.Millisecond, DialTimeOut: time.Second,
		ConnPoolSize: 0, Mode: config.WS,
	}, logrus.New())
	done := make(chan struct{})
	go func() { defer close(done); client.Start() }()

	var first *websocket.Conn
	select {
	case first = <-accepted:
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("WS client did not establish its first control channel")
	}
	_ = first.Close()

	var second *websocket.Conn
	select {
	case second = <-accepted:
	case <-time.After(6 * time.Second):
		cancel()
		t.Fatal("WS client did not reconnect after control channel drop")
	}
	_ = second.Close()
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("WS client did not stop after context cancellation")
	}
}

func TestWSMuxClientReconnectsAfterControlChannelDrop(t *testing.T) {
	pki := newInteroperabilityPKI(t)
	server, accepted := newWebSocketReconnectServer(t, pki)
	ctx, cancel := context.WithCancel(context.Background())
	client := NewWSMuxClient(ctx, &WsMuxConfig{
		RemoteAddr: strings.TrimPrefix(server.URL, "https://"),
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{pki.pair},
			RootCAs:      pki.roots,
			ServerName:   "localhost",
		},
		Token: interoperabilityToken, KeepAlive: time.Second,
		RetryInterval: 20 * time.Millisecond, DialTimeOut: time.Second,
		ConnPoolSize: 0, MuxVersion: 1, MaxFrameSize: 32768,
		MaxReceiveBuffer: 4 << 20, MaxStreamBuffer: 4 << 20, Mode: config.WSMUX,
	}, logrus.New())
	done := make(chan struct{})
	go func() { defer close(done); client.Start() }()

	var first *websocket.Conn
	select {
	case first = <-accepted:
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("WSMUX client did not establish its first control channel")
	}
	_ = first.Close()

	var second *websocket.Conn
	select {
	case second = <-accepted:
	case <-time.After(6 * time.Second):
		cancel()
		t.Fatal("WSMUX client did not reconnect after control channel drop")
	}
	_ = second.Close()
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("WSMUX client did not stop after context cancellation")
	}
}

func TestTCPMuxClientReconnectsAfterControlChannelDrop(t *testing.T) {
	pki := newInteroperabilityPKI(t)
	rawListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverTLS := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{pki.pair},
		ClientCAs:    pki.roots,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	listener := tls.NewListener(rawListener, serverTLS)
	defer listener.Close()

	ctx, cancel := context.WithCancel(context.Background())
	accepted := make(chan int, 2)
	serverDone := make(chan error, 1)
	go func() {
		for attempt := 1; attempt <= 2; attempt++ {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				serverDone <- acceptErr
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			message, transport, readErr := utils.ReceiveBinaryTransportString(conn)
			if readErr != nil {
				_ = conn.Close()
				serverDone <- readErr
				return
			}
			if transport != utils.SG_Chan || message != interoperabilityToken {
				_ = conn.Close()
				serverDone <- fmt.Errorf("unexpected TCPMUX control handshake: transport=%v token_match=%v", transport, message == interoperabilityToken)
				return
			}
			if writeErr := utils.SendBinaryTransportString(conn, interoperabilityToken, utils.SG_Chan); writeErr != nil {
				_ = conn.Close()
				serverDone <- writeErr
				return
			}
			accepted <- attempt
			if attempt == 1 {
				_ = conn.Close()
				continue
			}
			<-ctx.Done()
			_ = conn.Close()
			serverDone <- nil
			return
		}
	}()

	client := NewMuxClient(ctx, &TcpMuxConfig{
		RemoteAddr: listener.Addr().String(),
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{pki.pair},
			RootCAs:      pki.roots,
			ServerName:   "localhost",
		},
		Token: interoperabilityToken, KeepAlive: time.Second,
		RetryInterval: 20 * time.Millisecond, DialTimeOut: time.Second,
		ConnPoolSize: 0, MuxVersion: 1, MaxFrameSize: 32768,
		MaxReceiveBuffer: 4 << 20, MaxStreamBuffer: 4 << 20,
	}, logrus.New())
	clientDone := make(chan struct{})
	go func() { defer close(clientDone); client.Start() }()

	for expected := 1; expected <= 2; expected++ {
		select {
		case got := <-accepted:
			if got != expected {
				cancel()
				t.Fatalf("accepted TCPMUX connection attempt = %d, want %d", got, expected)
			}
		case err := <-serverDone:
			cancel()
			t.Fatalf("TCPMUX server failed before reconnect attempt %d: %v", expected, err)
		case <-time.After(6 * time.Second):
			cancel()
			t.Fatalf("TCPMUX client did not establish control connection attempt %d", expected)
		}
	}
	cancel()
	select {
	case <-clientDone:
	case <-time.After(3 * time.Second):
		t.Fatal("TCPMUX client did not stop after context cancellation")
	}
	select {
	case err := <-serverDone:
		if err != nil {
			t.Fatalf("TCPMUX control server failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("TCPMUX control server did not stop")
	}
}

func reserveUDPAddress(t *testing.T) string {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	address := conn.LocalAddr().String()
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

func TestUDPTransportForwardsDatagramsEndToEnd(t *testing.T) {
	pki := newInteroperabilityPKI(t)
	echoListener, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	echoDone := make(chan struct{})
	go func() {
		defer close(echoDone)
		buffer := make([]byte, 65535)
		packetsReceived := 0
		for {
			n, peer, readErr := echoListener.ReadFromUDP(buffer)
			if readErr != nil {
				return
			}
			packetsReceived++
			if packetsReceived == 1 {
				// Deliberately drop the first datagram to exercise recovery from loss.
				continue
			}
			if _, writeErr := echoListener.WriteToUDP(buffer[:n], peer); writeErr != nil {
				return
			}
		}
	}()

	controlAddr := reserveTCPAddress(t)
	_, publicPort, err := net.SplitHostPort(reserveUDPAddress(t))
	if err != nil {
		t.Fatal(err)
	}
	publicAddr := net.JoinHostPort("127.0.0.1", publicPort)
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
	serverDTLSOptions, err := security.ServerDTLSOptions(pki.certFile, pki.keyFile, pki.certFile)
	if err != nil {
		t.Fatal(err)
	}
	clientDTLSOptions, err := security.ClientDTLSOptions(pki.certFile, pki.keyFile, pki.certFile, "localhost", controlAddr)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	logger := logrus.New()
	logger.SetLevel(logrus.ErrorLevel)
	server := servertransport.NewUDPServer(ctx, &servertransport.UdpConfig{
		BindAddr: controlAddr, TLSConfig: serverTLS, DTLSOptions: serverDTLSOptions,
		Token:     interoperabilityToken,
		Ports:     []string{fmt.Sprintf("%s=%s", publicPort, echoListener.LocalAddr().String())},
		Heartbeat: time.Second, ChannelSize: 8,
	}, logger)
	client := NewUDPClient(ctx, &UdpConfig{
		RemoteAddr: controlAddr, TLSConfig: clientTLS, DTLSOptions: clientDTLSOptions,
		Token: interoperabilityToken, RetryInterval: 50 * time.Millisecond,
		DialTimeOut: time.Second, ConnPoolSize: 2,
	}, logger)
	serverDone, clientDone := make(chan struct{}), make(chan struct{})
	go func() { defer close(serverDone); server.Start() }()
	go func() { defer close(clientDone); client.Start() }()

	defer func() {
		cancel()
		for name, done := range map[string]<-chan struct{}{"client": clientDone, "server": serverDone} {
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Errorf("%s UDP transport did not stop after cancellation", name)
			}
		}
		_ = echoListener.Close()
		select {
		case <-echoDone:
		case <-time.After(time.Second):
			t.Error("UDP echo listener did not stop")
		}
	}()

	remote, err := net.ResolveUDPAddr("udp", publicAddr)
	if err != nil {
		t.Fatal(err)
	}
	local, err := net.ResolveUDPAddr("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialUDP("udp", local, remote)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	payload := bytes.Repeat([]byte("backhaul-dtls-udp-payload-"), 128)
	response := make([]byte, len(payload)+1)
	deadline := time.Now().Add(12 * time.Second)
	for {
		if err := conn.SetDeadline(time.Now().Add(500 * time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		if _, writeErr := conn.Write(payload); writeErr == nil {
			n, readErr := conn.Read(response)
			if readErr == nil {
				if !bytes.Equal(response[:n], payload) {
					t.Fatal("end-to-end UDP tunnel payload did not match")
				}
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("UDP tunnel did not become ready and echo a datagram before timeout")
		}
		time.Sleep(50 * time.Millisecond)
	}
}
