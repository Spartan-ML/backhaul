package network

import (
	"crypto/tls"
	"fmt"
	"net"
	"time"
)

func UnderlyingTCPConn(conn net.Conn) *net.TCPConn {
	switch c := conn.(type) {
	case *net.TCPConn:
		return c
	case *tls.Conn:
		tcpConn, _ := c.NetConn().(*net.TCPConn)
		return tcpConn
	default:
		return nil
	}
}

func ApplyTCPOptions(conn *net.TCPConn, keepAlive time.Duration, receiveBuffer, sendBuffer, mss int) error {
	if conn == nil {
		return fmt.Errorf("TCP connection is nil")
	}
	if keepAlive > 0 {
		if err := conn.SetKeepAlive(true); err != nil {
			return fmt.Errorf("enable TCP keepalive: %w", err)
		}
		if err := conn.SetKeepAlivePeriod(keepAlive); err != nil {
			return fmt.Errorf("set TCP keepalive period: %w", err)
		}
	}
	if receiveBuffer > 0 {
		if err := conn.SetReadBuffer(receiveBuffer); err != nil {
			return fmt.Errorf("set TCP receive buffer: %w", err)
		}
	}
	if sendBuffer > 0 {
		if err := conn.SetWriteBuffer(sendBuffer); err != nil {
			return fmt.Errorf("set TCP send buffer: %w", err)
		}
	}
	if mss > 0 {
		raw, err := conn.SyscallConn()
		if err != nil {
			return fmt.Errorf("get raw TCP socket for MSS: %w", err)
		}
		if err := setTCPMaxSegment(raw, mss); err != nil {
			return err
		}
	}
	return nil
}
