//go:build !windows
// +build !windows

package network

import (
	"context"
	"fmt"
	"net"
	"syscall"
	"time"
)

// listenWithBuffers creates a TCP listener with specified SO_RCVBUF and SO_SNDBUF sizes.
// It returns a net.Listener and an error if any.
func ListenWithBuffers(network, address string, rcvBufSize, sndBufSize, mss int, keepAlivePeriod time.Duration, dis_nodelay bool) (net.Listener, error) {
	// Options
	listenerCfg := &net.ListenConfig{
		Control: func(network, address string, raw syscall.RawConn) error {
			if err := ReusePortControl(network, address, raw); err != nil {
				return err
			}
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
			if mss > 0 {
				if err := setSocketOption(raw, "MSS", syscall.IPPROTO_TCP, syscall.TCP_MAXSEG, mss); err != nil {
					return err
				}
			}

			tcpNoDelay := 0
			if !dis_nodelay {
				tcpNoDelay = 1
			}
			return setSocketOption(raw, "TCP_NODELAY", syscall.IPPROTO_TCP, syscall.TCP_NODELAY, tcpNoDelay)

		},
		KeepAliveConfig: net.KeepAliveConfig{Enable: true, Interval: keepAlivePeriod, Count: 9, Idle: 0},
	}

	// Dial the TCP connection with a timeout
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	listener, err := listenerCfg.Listen(ctx, network, address)
	if err != nil {
		return nil, err
	}

	return listener, err
}
