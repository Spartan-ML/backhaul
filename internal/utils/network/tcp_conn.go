package network

import (
	"crypto/tls"
	"net"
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
