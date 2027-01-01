package transport

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/musix/backhaul/internal/utils"
	"github.com/sirupsen/logrus"
)

func makeReconnectTestCertificate(t *testing.T) (tls.Certificate, *x509.Certificate) {
	t.Helper()

	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate test key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		IsCA:                  true,
		BasicConstraintsValid: true,
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:              []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, publicKey, privateKey)
	if err != nil {
		t.Fatalf("create test certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse test certificate: %v", err)
	}
	key, err := x509.MarshalPKCS8PrivateKey(privateKey)
	if err != nil {
		t.Fatalf("marshal test key: %v", err)
	}
	pair, err := tls.X509KeyPair(
		pemEncode("CERTIFICATE", der),
		pemEncode("PRIVATE KEY", key),
	)
	if err != nil {
		t.Fatalf("load test certificate: %v", err)
	}
	return pair, cert
}

func pemEncode(kind string, data []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data})
}

func TestTCPClientReconnectsAfterControlChannelDrop(t *testing.T) {
	certificate, parsedCertificate := makeReconnectTestCertificate(t)
	rootCAs := x509.NewCertPool()
	rootCAs.AddCert(parsedCertificate)

	rawListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener := tls.NewListener(rawListener, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{certificate},
	})
	defer listener.Close()

	const token = "0123456789abcdef0123456789abcdef"
	parentCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	client := NewTCPClient(parentCtx, &TcpConfig{
		RemoteAddr:    listener.Addr().String(),
		TLSConfig:     &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: rootCAs, ServerName: "localhost"},
		Token:         token,
		RetryInterval: 20 * time.Millisecond,
		DialTimeOut:   time.Second,
		KeepAlive:     time.Second,
		ConnPoolSize:  0,
		WebPort:       0,
	}, logrus.New())

	accepted := make(chan int, 2)
	serverDone := make(chan error, 1)
	go func() {
		for attempt := 1; attempt <= 2; attempt++ {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				serverDone <- acceptErr
				return
			}

			message, transport, readErr := utils.ReceiveBinaryTransportString(conn)
			if readErr != nil {
				_ = conn.Close()
				serverDone <- readErr
				return
			}
			if transport != utils.SG_Chan || message != token {
				_ = conn.Close()
				serverDone <- fmt.Errorf("unexpected control handshake: transport=%v token_match=%v", transport, message == token)
				return
			}
			if writeErr := utils.SendBinaryTransportString(conn, token, utils.SG_Chan); writeErr != nil {
				_ = conn.Close()
				serverDone <- writeErr
				return
			}
			accepted <- attempt

			if attempt == 1 {
				_ = conn.Close()
				continue
			}

			<-parentCtx.Done()
			_ = conn.Close()
			serverDone <- nil
			return
		}
	}()

	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		client.Start()
	}()

	for expected := 1; expected <= 2; expected++ {
		select {
		case got := <-accepted:
			if got != expected {
				t.Fatalf("accepted connection attempt = %d, want %d", got, expected)
			}
		case err := <-serverDone:
			t.Fatalf("server failed before reconnect attempt %d: %v", expected, err)
		case <-time.After(6 * time.Second):
			t.Fatalf("client did not establish control connection attempt %d", expected)
		}
	}

	cancel()
	select {
	case <-clientDone:
	case <-time.After(3 * time.Second):
		t.Fatal("client Start did not stop after parent context cancellation")
	}
	select {
	case err := <-serverDone:
		if err != nil {
			t.Fatalf("control server failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("control server did not stop")
	}
}

func newClientControlWebSocketPair(t *testing.T) (*websocket.Conn, *websocket.Conn) {
	t.Helper()
	upgraded := make(chan *websocket.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		upgraded <- conn
	}))
	t.Cleanup(server.Close)
	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatalf("dial test websocket: %v", err)
	}
	serverConn := <-upgraded
	t.Cleanup(func() {
		_ = client.Close()
		_ = serverConn.Close()
	})
	return serverConn, client
}

func assertClientHandlerKeepsReplacement(t *testing.T, handler func(), closeOldPeer func() error, replacementStillCurrent func() bool) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		handler()
		close(done)
	}()
	if err := closeOldPeer(); err != nil {
		t.Fatalf("close old control peer: %v", err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not exit after its original control connection closed")
	}
	if !replacementStillCurrent() {
		t.Fatal("old control handler disturbed the replacement connection")
	}
}

func TestClientControlHandlersRemainBoundToOriginalConnection(t *testing.T) {
	ctx := context.Background()

	t.Run("TCP", func(t *testing.T) {
		oldConn, oldPeer := net.Pipe()
		newConn, newPeer := net.Pipe()
		defer newConn.Close()
		defer newPeer.Close()
		client := &TcpTransport{ctx: ctx, config: &TcpConfig{}, logger: logrus.New()}
		client.controlReconnectMu.Lock()
		client.controlChannel = newConn
		client.controlReconnectMu.Unlock()
		assertClientHandlerKeepsReplacement(t, func() { client.channelHandler(oldConn) }, oldPeer.Close, func() bool {
			client.controlReconnectMu.Lock()
			defer client.controlReconnectMu.Unlock()
			return client.controlChannel == newConn
		})
	})

	t.Run("TCPMUX", func(t *testing.T) {
		oldConn, oldPeer := net.Pipe()
		newConn, newPeer := net.Pipe()
		defer newConn.Close()
		defer newPeer.Close()
		client := &TcpMuxTransport{ctx: ctx, config: &TcpMuxConfig{}, logger: logrus.New()}
		client.controlReconnectMu.Lock()
		client.controlChannel = newConn
		client.controlReconnectMu.Unlock()
		assertClientHandlerKeepsReplacement(t, func() { client.channelHandler(oldConn) }, oldPeer.Close, func() bool {
			client.controlReconnectMu.Lock()
			defer client.controlReconnectMu.Unlock()
			return client.controlChannel == newConn
		})
	})

	t.Run("UDP", func(t *testing.T) {
		oldConn, oldPeer := net.Pipe()
		newConn, newPeer := net.Pipe()
		defer newConn.Close()
		defer newPeer.Close()
		client := &UdpTransport{ctx: ctx, config: &UdpConfig{}, logger: logrus.New()}
		client.controlReconnectMu.Lock()
		client.controlChannel = newConn
		client.controlReconnectMu.Unlock()
		assertClientHandlerKeepsReplacement(t, func() { client.channelHandler(oldConn) }, oldPeer.Close, func() bool {
			client.controlReconnectMu.Lock()
			defer client.controlReconnectMu.Unlock()
			return client.controlChannel == newConn
		})
	})

	t.Run("WS", func(t *testing.T) {
		oldConn, oldPeer := newClientControlWebSocketPair(t)
		newConn, newPeer := newClientControlWebSocketPair(t)
		defer newConn.Close()
		defer newPeer.Close()
		client := &WsTransport{ctx: ctx, config: &WsConfig{}, logger: logrus.New()}
		client.controlReconnectMu.Lock()
		client.controlChannel = newConn
		client.controlReconnectMu.Unlock()
		assertClientHandlerKeepsReplacement(t, func() { client.channelHandler(oldConn) }, oldPeer.Close, func() bool {
			client.controlReconnectMu.Lock()
			defer client.controlReconnectMu.Unlock()
			return client.controlChannel == newConn
		})
	})

	t.Run("WSMUX", func(t *testing.T) {
		oldConn, oldPeer := newClientControlWebSocketPair(t)
		newConn, newPeer := newClientControlWebSocketPair(t)
		defer newConn.Close()
		defer newPeer.Close()
		client := &WsMuxTransport{ctx: ctx, config: &WsMuxConfig{}, logger: logrus.New()}
		client.controlReconnectMu.Lock()
		client.controlChannel = newConn
		client.controlReconnectMu.Unlock()
		assertClientHandlerKeepsReplacement(t, func() { client.channelHandler(oldConn) }, oldPeer.Close, func() bool {
			client.controlReconnectMu.Lock()
			defer client.controlReconnectMu.Unlock()
			return client.controlChannel == newConn
		})
	})
}
