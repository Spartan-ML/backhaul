package transport

import (
	"net"
	"sync"

	"github.com/gorilla/websocket"
)

type TunnelChannel struct {
	conn *websocket.Conn
	ping chan struct{}
	mu   *sync.Mutex
}

type LocalTCPConn struct {
	conn        net.Conn
	remoteAddr  string
	timeCreated int64
}

type LocalAcceptUDPConn struct {
	timeCreated int64
	payload     chan []byte
	remoteAddr  string
	listener    *net.UDPConn
	clientAddr  *net.UDPAddr
	IsCongested bool
	closeOnce   sync.Once
	onClose     func()
}

func (c *LocalAcceptUDPConn) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		if c.payload != nil {
			close(c.payload)
		}
		if c.onClose != nil {
			c.onClose()
		}
	})
}

type LocalUDPConn struct {
	key         string
	timeCreated int64
	payload     chan []byte
	remoteAddr  string
	listener    *net.UDPConn
	addr        *net.UDPAddr
}

type TunnelUDPConn struct {
	timeCreated int64
	payload     chan []byte
	conn        net.Conn
	key         string
	ping        chan struct{}
	done        chan struct{}
	mu          *sync.Mutex
	closeOnce   sync.Once
	stopClose   func() bool
}

func (c *TunnelUDPConn) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		if c.stopClose != nil {
			c.stopClose()
		}
		close(c.done)
		_ = c.conn.Close()
	})
}
