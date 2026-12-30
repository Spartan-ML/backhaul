package network

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
	"github.com/musix/backhaul/config"
)

// WebSocketDialer preserves the original API for callers that do not need
// handshake response metadata.
func WebSocketDialer(
	ctx context.Context,
	addr string,
	edgeIP string,
	path string,
	timeout time.Duration,
	keepalive time.Duration,
	nodelay bool,
	token string,
	mode config.TransportType,
	retry int,
	soRcvBuf int,
	soSndBuf int,
	tlsConfig *tls.Config,
) (*websocket.Conn, error) {
	conn, _, err := WebSocketDialerWithResponse(ctx, addr, edgeIP, path, timeout, keepalive, nodelay, token, mode, retry, soRcvBuf, soSndBuf, 0, tlsConfig)
	return conn, err
}

// WebSocketDialerWithResponse returns the HTTP upgrade response so callers
// can inspect negotiated capabilities without adding a WebSocket data frame.
func WebSocketDialerWithResponse(
	ctx context.Context,
	addr string,
	edgeIP string,
	path string,
	timeout time.Duration,
	keepalive time.Duration,
	nodelay bool,
	token string,
	mode config.TransportType,
	retry int,
	soRcvBuf int,
	soSndBuf int,
	mss int,
	tlsConfig *tls.Config,
) (*websocket.Conn, *http.Response, error) {
	_ = mode // WS and WSS are both TLS-only transports.
	if tlsConfig == nil {
		return nil, nil, fmt.Errorf("TLS client configuration is required")
	}
	if retry < 1 {
		retry = 1
	}
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	dialAddress := addr
	if edgeIP != "" {
		_, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid WebSocket address: %w", err)
		}
		dialAddress = net.JoinHostPort(edgeIP, port)
	}

	headers := http.Header{}
	headers.Set("Authorization", "Bearer "+token)
	wsURL := "wss://" + addr + path

	var lastErr error
	backoff := time.Second
	for attempt := 0; attempt < retry; attempt++ {
		dialer := websocket.Dialer{
			HandshakeTimeout: timeout,
			TLSClientConfig:  tlsConfig.Clone(),
			NetDialContext: func(dialCtx context.Context, network, _ string) (net.Conn, error) {
				if network != "tcp" {
					return nil, fmt.Errorf("unsupported WebSocket network %q", network)
				}
				return TcpDialer(dialCtx, dialAddress, "", timeout, keepalive, nodelay, 1, soRcvBuf, soSndBuf, mss)
			},
		}
		conn, response, err := dialer.DialContext(ctx, wsURL, headers)
		if err == nil {
			SetWebSocketReadLimit(conn, path)
			return conn, response, nil
		}
		if response != nil && response.Body != nil {
			_ = response.Body.Close()
		}
		lastErr = err
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		if attempt+1 == retry {
			break
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return nil, nil, ctx.Err()
		case <-timer.C:
		}
		if backoff < 8*time.Second {
			backoff *= 2
		}
	}
	return nil, nil, fmt.Errorf("WebSocket TLS dial failed: %w", lastErr)
}
