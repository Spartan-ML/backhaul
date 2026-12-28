package transport

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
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
			logger := logrus.New()
			logger.SetOutput(os.Stderr)
			logger.SetLevel(logrus.ErrorLevel)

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
					wsConn, _, err = clientnetwork.WebSocketDialer(ctx, address, "", "/channel", time.Second, time.Second, true, interoperabilityToken, tt.transport, 1, 0, 0, clientTLS)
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
				t.Fatalf("%s control-plane handshake failed: %v", tt.transport, err)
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
