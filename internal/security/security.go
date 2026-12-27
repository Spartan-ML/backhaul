package security

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/pion/dtls/v3"
)

// MinimumTokenLength is the minimum byte length for the additional application
// secret. Mutual certificate authentication remains the primary peer identity.
const MinimumTokenLength = 32

// ServerTLSConfig loads the server identity and a CA used to verify client
// certificates. Every stream transport uses TLS 1.3 and requires a trusted
// client certificate.
func ServerTLSConfig(certFile, keyFile, clientCAFile string) (*tls.Config, error) {
	certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load server certificate: %w", err)
	}
	clientCAs, err := loadCertPool(clientCAFile)
	if err != nil {
		return nil, fmt.Errorf("load client CA: %w", err)
	}

	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{certificate},
		ClientCAs:    clientCAs,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}, nil
}

// ClientTLSConfig loads the client identity and the CA used to verify the
// server. A missing explicit server name is derived from the remote address.
func ClientTLSConfig(certFile, keyFile, caFile, serverName, remoteAddr string) (*tls.Config, error) {
	certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load client certificate: %w", err)
	}
	roots, err := loadCertPool(caFile)
	if err != nil {
		return nil, fmt.Errorf("load server CA: %w", err)
	}
	if strings.TrimSpace(serverName) == "" {
		host, _, err := net.SplitHostPort(remoteAddr)
		if err != nil {
			return nil, fmt.Errorf("derive TLS server name from remote address %q: %w", remoteAddr, err)
		}
		serverName = strings.Trim(host, "[]")
	}

	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{certificate},
		RootCAs:      roots,
		ServerName:   serverName,
	}, nil
}

// ServerDTLSOptions requires and verifies a client certificate for every
// datagram association.
func ServerDTLSOptions(certFile, keyFile, clientCAFile string) ([]dtls.ServerOption, error) {
	certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load DTLS server certificate: %w", err)
	}
	clientCAs, err := loadCertPool(clientCAFile)
	if err != nil {
		return nil, fmt.Errorf("load DTLS client CA: %w", err)
	}

	return []dtls.ServerOption{
		dtls.WithCertificates(certificate),
		dtls.WithClientAuth(dtls.RequireAndVerifyClientCert),
		dtls.WithClientCAs(clientCAs),
		dtls.WithExtendedMasterSecret(dtls.RequireExtendedMasterSecret),
	}, nil
}

// ClientDTLSOptions configures mutual certificate authentication and server
// name verification for the UDP transport.
func ClientDTLSOptions(certFile, keyFile, caFile, serverName, remoteAddr string) ([]dtls.ClientOption, error) {
	certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load DTLS client certificate: %w", err)
	}
	roots, err := loadCertPool(caFile)
	if err != nil {
		return nil, fmt.Errorf("load DTLS server CA: %w", err)
	}
	if strings.TrimSpace(serverName) == "" {
		host, _, err := net.SplitHostPort(remoteAddr)
		if err != nil {
			return nil, fmt.Errorf("derive DTLS server name from remote address %q: %w", remoteAddr, err)
		}
		serverName = strings.Trim(host, "[]")
	}

	return []dtls.ClientOption{
		dtls.WithCertificates(certificate),
		dtls.WithRootCAs(roots),
		dtls.WithServerName(serverName),
		dtls.WithExtendedMasterSecret(dtls.RequireExtendedMasterSecret),
	}, nil
}

// ClientTLSConn performs the TLS handshake before exposing the connection to
// the tunnel protocol. On failure it closes the underlying socket.
func ClientTLSConn(ctx context.Context, conn net.Conn, config *tls.Config) (net.Conn, error) {
	if config == nil {
		_ = conn.Close()
		return nil, fmt.Errorf("TLS client configuration is required")
	}
	handshakeCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := conn.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("set TLS handshake deadline: %w", err)
	}
	tlsConn := tls.Client(conn, config.Clone())
	if err := tlsConn.HandshakeContext(handshakeCtx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("TLS 1.3 handshake failed: %w", err)
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("clear TLS handshake deadline: %w", err)
	}
	state := tlsConn.ConnectionState()
	if state.Version != tls.VersionTLS13 {
		_ = tlsConn.Close()
		return nil, fmt.Errorf("unsupported TLS version negotiated: 0x%x", state.Version)
	}
	return tlsConn, nil
}

// TokenMatches compares application secrets without data-dependent byte
// comparisons. Tokens must have equal, non-zero lengths.
func TokenMatches(expected, received string) bool {
	if len(expected) < MinimumTokenLength || len(expected) != len(received) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(expected), []byte(received)) == 1
}

// BearerTokenMatches validates an Authorization header without comparing the
// secret with ordinary string equality.
func BearerTokenMatches(expected, header string) bool {
	const prefix = "Bearer "
	if !strings.HasPrefix(header, prefix) {
		return false
	}
	return TokenMatches(expected, strings.TrimPrefix(header, prefix))
}

func loadCertPool(path string) (*x509.CertPool, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("CA certificate path is required")
	}
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if ok := pool.AppendCertsFromPEM(pemBytes); !ok {
		return nil, fmt.Errorf("no valid CA certificates found in %q", path)
	}
	return pool, nil
}
