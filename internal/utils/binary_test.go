package utils

import (
	"net"
	"strings"
	"testing"
	"time"
)

type limitedWriteConn struct {
	net.Conn
	maxWrite int
}

func (c limitedWriteConn) Write(data []byte) (int, error) {
	if len(data) > c.maxWrite {
		data = data[:c.maxWrite]
	}
	return c.Conn.Write(data)
}

func TestBinaryStringHandlesPartialWrites(t *testing.T) {
	writer, reader := net.Pipe()
	defer writer.Close()
	defer reader.Close()

	done := make(chan error, 1)
	go func() {
		done <- SendBinaryTransportString(limitedWriteConn{Conn: writer, maxWrite: 1}, "partial writes are normal", SG_TCP)
	}()
	message, transport, err := ReceiveBinaryTransportString(reader)
	if err != nil {
		t.Fatalf("receive framed message: %v", err)
	}
	if message != "partial writes are normal" || transport != SG_TCP {
		t.Fatalf("received (%q, %d), want (%q, %d)", message, transport, "partial writes are normal", SG_TCP)
	}
	if err := <-done; err != nil {
		t.Fatalf("send framed message: %v", err)
	}
}

type delayedConn struct {
	net.Conn
	delay time.Duration
}

func (c delayedConn) Read(data []byte) (int, error) {
	time.Sleep(c.delay)
	return c.Conn.Read(data)
}

func (c delayedConn) Write(data []byte) (int, error) {
	time.Sleep(c.delay)
	return c.Conn.Write(data)
}

func TestBinaryStringHandlesDelayedFragmentedIO(t *testing.T) {
	writer, reader := net.Pipe()
	defer writer.Close()
	defer reader.Close()

	done := make(chan error, 1)
	go func() {
		conn := delayedConn{
			Conn:  limitedWriteConn{Conn: writer, maxWrite: 2},
			delay: time.Millisecond,
		}
		done <- SendBinaryTransportString(conn, "latency and fragmentation", SG_TCP)
	}()

	readerConn := delayedConn{Conn: reader, delay: time.Millisecond}
	message, transport, err := ReceiveBinaryTransportString(readerConn)
	if err != nil {
		t.Fatalf("receive delayed framed message: %v", err)
	}
	if message != "latency and fragmentation" || transport != SG_TCP {
		t.Fatalf("received (%q, %d), want (%q, %d)", message, transport, "latency and fragmentation", SG_TCP)
	}
	if err := <-done; err != nil {
		t.Fatalf("send delayed framed message: %v", err)
	}
}

func TestBinaryStringRejectsOversizedMessages(t *testing.T) {
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()

	message := strings.Repeat("x", maxBinaryStringLength+1)
	if err := SendBinaryString(conn, message); err == nil {
		t.Fatal("oversized binary string was accepted")
	}
	if err := SendBinaryTransportString(conn, message, SG_TCP); err == nil {
		t.Fatal("oversized transport string was accepted")
	}
}
