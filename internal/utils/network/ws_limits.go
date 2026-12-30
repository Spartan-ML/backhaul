package network

import "github.com/gorilla/websocket"

const (
	MaxWebSocketMessageSize int64 = 2 * 1024 * 1024
	MaxWebSocketControlSize int64 = 16*1024 + 1
)

// SetWebSocketReadLimit bounds control messages, including versioned peer
// runtime payloads, and tunnel data messages to their respective limits.
func SetWebSocketReadLimit(conn *websocket.Conn, path string) {
	if path == "/channel" {
		conn.SetReadLimit(MaxWebSocketControlSize)
		return
	}
	conn.SetReadLimit(MaxWebSocketMessageSize)
}
