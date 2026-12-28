package transport

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"net"
	"testing"
	"time"
)

func testServerCertificate(t *testing.T) tls.Certificate {
	t.Helper()

	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate test key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, publicKey, privateKey)
	if err != nil {
		t.Fatalf("create test certificate: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyBytes, err := x509.MarshalPKCS8PrivateKey(privateKey)
	if err != nil {
		t.Fatalf("marshal test key: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyBytes})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("load test key pair: %v", err)
	}
	return cert
}

func TestCompleteServerTLSHandshake(t *testing.T) {
	serverRaw, clientRaw := net.Pipe()
	cert := testServerCertificate(t)

	serverTLS := tls.Server(serverRaw, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
	})
	clientTLS := tls.Client(clientRaw, &tls.Config{
		MinVersion:         tls.VersionTLS13,
		ServerName:         "localhost",
		InsecureSkipVerify: true, // Test only: exercise the handshake, not PKI validation.
	})

	clientDone := make(chan error, 1)
	go func() {
		clientDone <- clientTLS.Handshake()
	}()

	serverConn, err := completeServerTLSHandshake(context.Background(), serverTLS)
	if err != nil {
		t.Fatalf("complete server TLS handshake: %v", err)
	}
	defer serverConn.Close()

	if err := <-clientDone; err != nil {
		t.Fatalf("complete client TLS handshake: %v", err)
	}
	if serverConn.RemoteAddr() == nil || serverConn.LocalAddr() == nil {
		t.Fatal("context-bound TLS connection lost its endpoint addresses")
	}
}

func TestCompleteServerTLSHandshakeStopsOnCancellation(t *testing.T) {
	serverRaw, peer := net.Pipe()
	defer peer.Close()
	serverTLS := tls.Server(serverRaw, &tls.Config{MinVersion: tls.VersionTLS13})

	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		close(started)
		_, err := completeServerTLSHandshake(ctx, serverTLS)
		done <- err
	}()

	<-started
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("TLS handshake succeeded without a peer")
		}
	case <-time.After(time.Second):
		t.Fatal("TLS handshake did not stop after context cancellation")
	}
}

func TestCompleteServerTLSHandshakeRejectsNonTLSConnection(t *testing.T) {
	server, peer := net.Pipe()
	defer peer.Close()

	if _, err := completeServerTLSHandshake(context.Background(), server); err == nil {
		t.Fatal("non-TLS connection was accepted as an authenticated tunnel")
	}
}
