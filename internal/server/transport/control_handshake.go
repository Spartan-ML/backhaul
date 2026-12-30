package transport

import (
	"bytes"
	"errors"
	"io"
	"net"
	"time"

	"github.com/musix/backhaul/internal/utils"
)

const controlHandshakePeekTimeout = 250 * time.Millisecond

type replayConn struct {
	net.Conn
	reader io.Reader
}

func (c *replayConn) Read(p []byte) (int, error) {
	return c.reader.Read(p)
}

// inspectControlHandshake identifies a control-channel preamble without
// consuming bytes from ordinary tunnel or SMUX connections.
func inspectControlHandshake(conn net.Conn) (bool, net.Conn, error) {
	if conn == nil {
		return false, nil, errors.New("nil connection")
	}
	if err := conn.SetReadDeadline(time.Now().Add(controlHandshakePeekTimeout)); err != nil {
		return false, nil, err
	}
	var header [3]byte
	n, readErr := io.ReadFull(conn, header[:])
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		return false, nil, err
	}
	if readErr != nil && n == 0 {
		if netErr, ok := readErr.(net.Error); ok && netErr.Timeout() {
			return false, conn, nil
		}
		return false, nil, readErr
	}

	replayed := &replayConn{
		Conn:   conn,
		reader: io.MultiReader(bytes.NewReader(header[:n]), conn),
	}
	if n == len(header) && header[2] == utils.SG_Chan {
		return true, replayed, nil
	}
	return false, replayed, nil
}
