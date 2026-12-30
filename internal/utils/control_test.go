package utils

import (
	"bytes"
	"net"
	"testing"
)

func TestParseWebSocketControlMessage(t *testing.T) {
	legacy, err := ParseWebSocketControlMessage([]byte{SG_HB})
	if err != nil {
		t.Fatal(err)
	}
	if legacy.Code != SG_HB || len(legacy.Payload) != 0 {
		t.Fatalf("legacy message = %+v", legacy)
	}

	payload := []byte(`{"version":1,"kind":"prepare"}`)
	frame, err := WebSocketControlFrame(SG_RuntimeUpdate, payload)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseWebSocketControlMessage(frame)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Code != SG_RuntimeUpdate || !bytes.Equal(parsed.Payload, payload) {
		t.Fatalf("parsed message = %+v", parsed)
	}
}

func TestControlPayloadStreamRoundTrip(t *testing.T) {
	sender, receiver := net.Pipe()
	defer sender.Close()
	defer receiver.Close()

	payload := []byte(`{"version":1,"kind":"commit","id":"0123456789abcdef0123456789abcdef"}`)
	done := make(chan error, 1)
	go func() {
		done <- SendControlPayload(sender, SG_RuntimeUpdate, payload)
	}()

	message, err := ReceiveControlMessage(receiver)
	if err != nil {
		t.Fatal(err)
	}
	if message.Code != SG_RuntimeUpdate || !bytes.Equal(message.Payload, payload) {
		t.Fatalf("received message = %+v", message)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestControlPayloadRejectsInvalidSizesAndCommands(t *testing.T) {
	if _, err := WebSocketControlFrame(SG_HB, []byte("unexpected")); err == nil {
		t.Fatal("expected legacy command with payload to be rejected")
	}
	if _, err := WebSocketControlFrame(SG_RuntimeUpdate, nil); err == nil {
		t.Fatal("expected empty payload to be rejected")
	}
	if _, err := WebSocketControlFrame(SG_RuntimeUpdate, make([]byte, MaxControlPayloadSize+1)); err == nil {
		t.Fatal("expected oversized payload to be rejected")
	}
	if _, err := ParseWebSocketControlMessage([]byte{SG_HB, 1}); err == nil {
		t.Fatal("expected trailing legacy command data to be rejected")
	}
}
