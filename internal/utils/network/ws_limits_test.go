package network

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestSetWebSocketReadLimitRejectsOversizedControlMessage(t *testing.T) {
	serverRead := make(chan error, 1)
	upgrader := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			serverRead <- err
			return
		}
		defer conn.Close()
		SetWebSocketReadLimit(conn, "/channel")
		_, _, err = conn.ReadMessage()
		serverRead <- err
	}))
	defer server.Close()

	url := "ws" + server.URL[len("http"):]
	client, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	oversized := make([]byte, MaxWebSocketControlSize+1)
	if err := client.WriteMessage(websocket.BinaryMessage, oversized); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-serverRead:
		if err != websocket.ErrReadLimit {
			t.Fatalf("ReadMessage error = %v, want ErrReadLimit", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not finish reading oversized control message")
	}
}
