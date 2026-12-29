//go:build windows

package network

import (
	"context"
	"net"
	"syscall"
	"time"
)

// ListenWithBuffers configures the portable Winsock buffer and TCP_NODELAY
// options. Windows does not expose TCP_MAXSEG; MSS is negotiated by Winsock.
func ListenWithBuffers(network, address string, rcvBufSize, sndBufSize, _ int, keepAlivePeriod time.Duration, disNodelay bool) (net.Listener, error) {
	listenerConfig := &net.ListenConfig{
		Control: func(_, _ string, raw syscall.RawConn) error {
			if rcvBufSize > 0 {
				if err := setSocketOption(raw, "SO_RCVBUF", syscall.SOL_SOCKET, syscall.SO_RCVBUF, rcvBufSize); err != nil {
					return err
				}
			}
			if sndBufSize > 0 {
				if err := setSocketOption(raw, "SO_SNDBUF", syscall.SOL_SOCKET, syscall.SO_SNDBUF, sndBufSize); err != nil {
					return err
				}
			}
			tcpNoDelay := 0
			if !disNodelay {
				tcpNoDelay = 1
			}
			return setSocketOption(raw, "TCP_NODELAY", syscall.IPPROTO_TCP, syscall.TCP_NODELAY, tcpNoDelay)
		},
		KeepAliveConfig: net.KeepAliveConfig{
			Enable:   true,
			Interval: keepAlivePeriod,
			Count:    9,
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return listenerConfig.Listen(ctx, network, address)
}
