package security

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pion/dtls/v3"
)

type testPKI struct {
	dir        string
	serverName string
}

func newTestPKI(t *testing.T) testPKI {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Backhaul Test CA"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	writePEM(t, filepath.Join(dir, "ca.crt"), "CERTIFICATE", caDER)

	writeIdentity := func(name string, serial int64, extUsage x509.ExtKeyUsage, dnsName string) {
		t.Helper()
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		template := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: name},
			NotBefore:    now.Add(-time.Minute),
			NotAfter:     now.Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{extUsage},
		}
		if dnsName != "" {
			template.DNSNames = []string{dnsName}
		}
		der, err := x509.CreateCertificate(rand.Reader, template, caTemplate, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		keyDER, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		writePEM(t, filepath.Join(dir, name+".crt"), "CERTIFICATE", der)
		writePEM(t, filepath.Join(dir, name+".key"), "PRIVATE KEY", keyDER)
	}

	writeIdentity("server", 2, x509.ExtKeyUsageServerAuth, "example.test")
	writeIdentity("client", 3, x509.ExtKeyUsageClientAuth, "")
	return testPKI{dir: dir, serverName: "example.test"}
}

func writePEM(t *testing.T, path, blockType string, data []byte) {
	t.Helper()
	contents := pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: data})
	if err := os.WriteFile(path, contents, 0600); err != nil {
		t.Fatal(err)
	}
}

func (p testPKI) path(name string) string {
	return filepath.Join(p.dir, name)
}

func TestMutualTLS13Handshake(t *testing.T) {
	pki := newTestPKI(t)
	serverConfig, err := ServerTLSConfig(pki.path("server.crt"), pki.path("server.key"), pki.path("ca.crt"))
	if err != nil {
		t.Fatal(err)
	}
	clientConfig, err := ClientTLSConfig(pki.path("client.crt"), pki.path("client.key"), pki.path("ca.crt"), pki.serverName, "example.test:443")
	if err != nil {
		t.Fatal(err)
	}

	serverRaw, clientRaw := net.Pipe()
	defer serverRaw.Close()
	defer clientRaw.Close()
	_ = serverRaw.SetDeadline(time.Now().Add(5 * time.Second))
	_ = clientRaw.SetDeadline(time.Now().Add(5 * time.Second))

	serverConn := tls.Server(serverRaw, serverConfig)
	clientConn := tls.Client(clientRaw, clientConfig)
	serverErr := make(chan error, 1)
	go func() {
		serverErr <- serverConn.Handshake()
	}()

	if err := clientConn.Handshake(); err != nil {
		t.Fatalf("client TLS handshake failed: %v", err)
	}
	if err := <-serverErr; err != nil {
		t.Fatalf("server TLS handshake failed: %v", err)
	}
	if got := clientConn.ConnectionState().Version; got != tls.VersionTLS13 {
		t.Fatalf("negotiated TLS version = 0x%x, want TLS 1.3", got)
	}
	if got := serverConn.ConnectionState().Version; got != tls.VersionTLS13 {
		t.Fatalf("server negotiated TLS version = 0x%x, want TLS 1.3", got)
	}
}

func TestMutualTLSRejectsMissingClientCertificate(t *testing.T) {
	pki := newTestPKI(t)
	serverConfig, err := ServerTLSConfig(pki.path("server.crt"), pki.path("server.key"), pki.path("ca.crt"))
	if err != nil {
		t.Fatal(err)
	}
	clientConfig, err := ClientTLSConfig(pki.path("client.crt"), pki.path("client.key"), pki.path("ca.crt"), pki.serverName, "example.test:443")
	if err != nil {
		t.Fatal(err)
	}
	clientConfig.Certificates = nil

	serverRaw, clientRaw := net.Pipe()
	defer serverRaw.Close()
	defer clientRaw.Close()
	_ = serverRaw.SetDeadline(time.Now().Add(5 * time.Second))
	_ = clientRaw.SetDeadline(time.Now().Add(5 * time.Second))

	serverConn := tls.Server(serverRaw, serverConfig)
	clientConn := tls.Client(clientRaw, clientConfig)
	serverErr := make(chan error, 1)
	go func() {
		serverErr <- serverConn.Handshake()
	}()

	clientErr := clientConn.Handshake()
	serverHandshakeErr := <-serverErr
	if clientErr == nil && serverHandshakeErr == nil {
		t.Fatal("mutual TLS handshake succeeded without a client certificate")
	}
}

func TestMutualDTLSHandshake(t *testing.T) {
	pki := newTestPKI(t)
	serverOptions, err := ServerDTLSOptions(pki.path("server.crt"), pki.path("server.key"), pki.path("ca.crt"))
	if err != nil {
		t.Fatal(err)
	}
	clientOptions, err := ClientDTLSOptions(pki.path("client.crt"), pki.path("client.key"), pki.path("ca.crt"), pki.serverName, "example.test:443")
	if err != nil {
		t.Fatal(err)
	}

	listener, err := dtls.ListenWithOptions("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0}, serverOptions...)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	serverConnChan := make(chan net.Conn, 1)
	serverErrChan := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverErrChan <- err
			return
		}
		serverConnChan <- conn
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	clientConn, err := dtls.DialWithOptions("udp", listener.Addr().(*net.UDPAddr), clientOptions...)
	if err != nil {
		t.Fatalf("DTLS dial failed: %v", err)
	}
	defer clientConn.Close()

	clientHandshakeErr := make(chan error, 1)
	go func() {
		clientHandshakeErr <- clientConn.HandshakeContext(ctx)
	}()

	var serverConn net.Conn
	select {
	case serverConn = <-serverConnChan:
	case err := <-serverErrChan:
		t.Fatalf("DTLS accept failed: %v", err)
	case <-ctx.Done():
		t.Fatal("timed out waiting for DTLS server accept")
	}
	defer serverConn.Close()

	handshaker, ok := serverConn.(interface {
		HandshakeContext(context.Context) error
	})
	if !ok {
		t.Fatal("accepted DTLS connection does not expose HandshakeContext")
	}
	serverHandshakeErr := make(chan error, 1)
	go func() {
		serverHandshakeErr <- handshaker.HandshakeContext(ctx)
	}()
	if err := <-clientHandshakeErr; err != nil {
		t.Fatalf("DTLS client handshake failed: %v", err)
	}
	if err := <-serverHandshakeErr; err != nil {
		t.Fatalf("DTLS server handshake failed: %v", err)
	}

	if _, err := clientConn.Write([]byte("authenticated datagram")); err != nil {
		t.Fatalf("DTLS write failed: %v", err)
	}
	_ = serverConn.SetReadDeadline(time.Now().Add(5 * time.Second))
	buffer := make([]byte, 128)
	n, err := serverConn.Read(buffer)
	if err != nil {
		t.Fatalf("DTLS read failed: %v", err)
	}
	if got := string(buffer[:n]); got != "authenticated datagram" {
		t.Fatalf("DTLS payload = %q, want %q", got, "authenticated datagram")
	}
}

func TestTokenMatches(t *testing.T) {
	token := "correct-horse-battery-staple-2026"
	if !TokenMatches(token, token) {
		t.Fatal("matching strong token was rejected")
	}
	for _, received := range []string{"wrong-horse-battery-staple-2026", "short", ""} {
		if TokenMatches(token, received) {
			t.Fatalf("incorrect token %q was accepted", received)
		}
	}
	if TokenMatches("short", "short") {
		t.Fatal("weak token was accepted")
	}
	if !BearerTokenMatches(token, "Bearer "+token) {
		t.Fatal("valid bearer token was rejected")
	}
	if BearerTokenMatches(token, "Basic "+token) {
		t.Fatal("non-Bearer authorization scheme was accepted")
	}
}
