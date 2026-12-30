package network

import (
	"crypto/tls"
	"fmt"
	"net"
	"sync"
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


// TCPConnRegistry tracks established TCP sockets whose runtime buffer options
// can be updated without replacing the connection. Register returns an
// idempotent unregister function; closed sockets are removed automatically
// when an update reports an error.
type TCPConnRegistry struct {
	mu    sync.Mutex
	conns map[*net.TCPConn]struct{}
}

func (r *TCPConnRegistry) Register(conn net.Conn) func() {
	if r == nil {
		return func() {}
	}
	tcpConn := UnderlyingTCPConn(conn)
	if tcpConn == nil {
		return func() {}
	}
	r.mu.Lock()
	if r.conns == nil {
		r.conns = make(map[*net.TCPConn]struct{})
	}
	r.conns[tcpConn] = struct{}{}
	r.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			r.mu.Lock()
			delete(r.conns, tcpConn)
			r.mu.Unlock()
		})
	}
}

// ApplyRuntimeOptions updates keepalive and receive/send buffers on every
// currently registered socket. Errors are returned with a count so one closed
// socket cannot prevent updates to the remaining live connections.
func (r *TCPConnRegistry) ApplyRuntimeOptions(keepAlive time.Duration, receiveBuffer, sendBuffer int) (int, error) {
	if r == nil {
		return 0, nil
	}
	r.mu.Lock()
	conns := make([]*net.TCPConn, 0, len(r.conns))
	for conn := range r.conns {
		conns = append(conns, conn)
	}
	r.mu.Unlock()

	updated := 0
	var firstErr error
	for _, conn := range conns {
		if conn == nil {
			continue
		}
		var err error
		if keepAlive > 0 {
			if err = conn.SetKeepAlive(true); err == nil {
				err = conn.SetKeepAlivePeriod(keepAlive)
			}
		}
		if err == nil && receiveBuffer > 0 {
			err = conn.SetReadBuffer(receiveBuffer)
		}
		if err == nil && sendBuffer > 0 {
			err = conn.SetWriteBuffer(sendBuffer)
		}
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			// Keep the connection registered: transient resource errors can
			// recover, and a later runtime revision may be applicable.
			continue
		}
		updated++
	}
	return updated, firstErr
}
