package utils

import (
	"net"
	"testing"
)

func TestBinaryStringRoundTrip(t *testing.T) {
	writer, reader := net.Pipe()
	defer writer.Close()
	defer reader.Close()

	sendErr := make(chan error, 1)
	go func() {
		sendErr <- SendBinaryString(writer, "backhaul-frame")
	}()

	got, err := ReceiveBinaryString(reader)
	if err != nil {
		t.Fatalf("ReceiveBinaryString() error = %v", err)
	}
	if got != "backhaul-frame" {
		t.Fatalf("ReceiveBinaryString() = %q, want %q", got, "backhaul-frame")
	}
	if err := <-sendErr; err != nil {
		t.Fatalf("SendBinaryString() error = %v", err)
	}
}

func TestBinaryTransportStringRoundTrip(t *testing.T) {
	writer, reader := net.Pipe()
	defer writer.Close()
	defer reader.Close()

	sendErr := make(chan error, 1)
	go func() {
		sendErr <- SendBinaryTransportString(writer, "127.0.0.1:8080", SG_TCP)
	}()

	got, transport, err := ReceiveBinaryTransportString(reader)
	if err != nil {
		t.Fatalf("ReceiveBinaryTransportString() error = %v", err)
	}
	if got != "127.0.0.1:8080" || transport != SG_TCP {
		t.Fatalf("received (%q, %d), want (%q, %d)", got, transport, "127.0.0.1:8080", SG_TCP)
	}
	if err := <-sendErr; err != nil {
		t.Fatalf("SendBinaryTransportString() error = %v", err)
	}
}

func TestBinaryIntRoundTrip(t *testing.T) {
	writer, reader := net.Pipe()
	defer writer.Close()
	defer reader.Close()

	sendErr := make(chan error, 1)
	go func() {
		sendErr <- SendBinaryInt(writer, 443)
	}()

	got, err := ReceiveBinaryInt(reader)
	if err != nil {
		t.Fatalf("ReceiveBinaryInt() error = %v", err)
	}
	if got != 443 {
		t.Fatalf("ReceiveBinaryInt() = %d, want 443", got)
	}
	if err := <-sendErr; err != nil {
		t.Fatalf("SendBinaryInt() error = %v", err)
	}
}

func TestBinaryHelpersRejectUnsupportedConnections(t *testing.T) {
	if err := SendBinaryString(nil, "payload"); err == nil {
		t.Fatal("SendBinaryString(nil, ...) returned nil error")
	}
	if _, err := ReceiveBinaryString(nil); err == nil {
		t.Fatal("ReceiveBinaryString(nil) returned nil error")
	}
	if err := SendBinaryTransportString(nil, "payload", SG_TCP); err == nil {
		t.Fatal("SendBinaryTransportString(nil, ...) returned nil error")
	}
	if _, _, err := ReceiveBinaryTransportString(nil); err == nil {
		t.Fatal("ReceiveBinaryTransportString(nil) returned nil error")
	}
}
