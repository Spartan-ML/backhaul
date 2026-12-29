package handlers

import (
	"context"
	"errors"
	"io"
	"net"

	"github.com/gorilla/websocket"
	"github.com/musix/backhaul/internal/web"
	"github.com/sirupsen/logrus"
)

// WSConnectionHandler bridges WebSocket messages and a TCP byte stream. Both
// endpoints are closed on cancellation and on exit, unblocking both directions.
func WSConnectionHandler(ctx context.Context, wsConn *websocket.Conn, tcpConn net.Conn, logger *logrus.Logger, usage *web.Usage, remotePort int, sniffer bool) {
	stopClose := context.AfterFunc(ctx, func() {
		_ = wsConn.Close()
		_ = tcpConn.Close()
	})
	defer stopClose()
	defer wsConn.Close()
	defer tcpConn.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		transferWebSocketToTCP(wsConn, tcpConn, logger, usage, remotePort, sniffer)
		// A WebSocket read ending must also unblock the TCP-to-WebSocket
		// direction; otherwise an idle TCP read can retain this handler forever.
		_ = wsConn.Close()
		_ = tcpConn.Close()
	}()

	transferTCPToWebSocket(tcpConn, wsConn, logger, usage, remotePort, sniffer)
	_ = wsConn.Close()
	_ = tcpConn.Close()
	<-done
}

// transferWebSocketToTCP transfers complete WebSocket messages to the TCP byte stream.
func transferWebSocketToTCP(wsConn *websocket.Conn, tcpConn net.Conn, logger *logrus.Logger, usage *web.Usage, remotePort int, sniffer bool) {
	for {
		messageType, message, err := wsConn.ReadMessage()
		if err != nil {
			if !errors.Is(err, websocket.ErrCloseSent) && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				logger.Trace("unable to read from WebSocket connection: ", err)
			}
			return
		}
		if messageType != websocket.TextMessage && messageType != websocket.BinaryMessage {
			continue
		}

		written := 0
		for written < len(message) {
			n, writeErr := tcpConn.Write(message[written:])
			if n > 0 {
				written += n
			}
			if writeErr != nil {
				logger.Trace("unable to write to TCP connection: ", writeErr)
				return
			}
			if n == 0 {
				logger.Trace("short write to TCP connection: ", io.ErrShortWrite)
				return
			}
		}
		if sniffer && written > 0 {
			usage.AddOrUpdatePort(remotePort, uint64(written))
		}
	}
}

// transferTCPToWebSocket transfers TCP byte-stream data as binary WebSocket messages.
func transferTCPToWebSocket(tcpConn net.Conn, wsConn *websocket.Conn, logger *logrus.Logger, usage *web.Usage, remotePort int, sniffer bool) {
	buf := make([]byte, 16*1024)
	for {
		n, err := tcpConn.Read(buf)
		if n > 0 {
			if writeErr := wsConn.WriteMessage(websocket.BinaryMessage, buf[:n]); writeErr != nil {
				if !errors.Is(writeErr, websocket.ErrCloseSent) && !errors.Is(writeErr, io.EOF) && !errors.Is(writeErr, net.ErrClosed) {
					logger.Trace("unable to write to WebSocket connection: ", writeErr)
				}
				return
			}
			if sniffer {
				usage.AddOrUpdatePort(remotePort, uint64(n))
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				logger.Trace("unable to read from TCP connection: ", err)
			}
			return
		}
	}
}
