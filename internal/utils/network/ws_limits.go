package network

import "github.com/gorilla/websocket"

const MaxWebSocketMessageSize int64 = 2 * 1024 * 1024

// SetWebSocketReadLimit bounds control messages to one byte and tunnel data
// messages to a bounded size compatible with the transport's framing.
func SetWebSocketReadLimit(conn *websocket.Conn, path string) {
	if path == "/channel" {
		conn.SetReadLimit(1)
		return
	}
	conn.SetReadLimit(MaxWebSocketMessageSize)
}
