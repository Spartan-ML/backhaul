package handlers

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"testing"
)

type shortWriteConn struct {
	net.Conn
	maxWrite int
}

func (c shortWriteConn) Write(p []byte) (int, error) {
	if len(p) > c.maxWrite {
		p = p[:c.maxWrite]
	}
	return c.Conn.Write(p)
}

func TestWriteProxyProtocolV2HandlesShortWrites(t *testing.T) {
	fromClient, fromHandler := newTCPPair(t)
	toHandler, toService := newTCPPair(t)
	defer fromClient.Close()
	defer fromHandler.Close()
	defer toHandler.Close()
	defer toService.Close()

	done := make(chan error, 1)
	go func() {
		done <- WriteProxyProtocol(fromHandler, shortWriteConn{Conn: toHandler, maxWrite: 2})
	}()

	// Both peers are IPv4 loopback sockets, so the PROXY v2 IPv4 header is 28 bytes.
	header := make([]byte, 28)
	if _, err := io.ReadFull(toService, header); err != nil {
		t.Fatalf("read complete PROXY header: %v", err)
	}
	if got := header[:12]; string(got) != string([]byte{0x0d, 0x0a, 0x0d, 0x0a, 0x00, 0x0d, 0x0a, 0x51, 0x55, 0x49, 0x54, 0x0a}) {
		t.Fatalf("invalid PROXY v2 signature: %x", got)
	}
	if header[12] != 0x21 || header[13] != 0x11 {
		t.Fatalf("unexpected PROXY v2 version/family: %x %x", header[12], header[13])
	}
	if got := binary.BigEndian.Uint16(header[14:16]); got != 12 {
		t.Fatalf("PROXY v2 address length = %d, want 12", got)
	}

	source := fromHandler.RemoteAddr().(*net.TCPAddr)
	destination := fromHandler.LocalAddr().(*net.TCPAddr)
	if !bytes.Equal(header[16:20], source.IP.To4()) || !bytes.Equal(header[20:24], destination.IP.To4()) {
		t.Fatalf("PROXY v2 IPs = source %v destination %v, want source %v destination %v",
			net.IP(header[16:20]), net.IP(header[20:24]), source.IP, destination.IP)
	}
	if got := binary.BigEndian.Uint16(header[24:26]); got != uint16(source.Port) {
		t.Fatalf("PROXY v2 source port = %d, want %d", got, source.Port)
	}
	if got := binary.BigEndian.Uint16(header[26:28]); got != uint16(destination.Port) {
		t.Fatalf("PROXY v2 destination port = %d, want %d", got, destination.Port)
	}

	if err := <-done; err != nil {
		t.Fatalf("write PROXY header: %v", err)
	}
}

func TestBuildProxyProtocolV2RejectsInvalidPorts(t *testing.T) {
	for _, ports := range [][2]int{{0, 1}, {1, 0}, {65536, 1}, {1, 65536}} {
		if _, err := buildProxyProtocolV2Header("127.0.0.1", "127.0.0.1", ports[0], ports[1]); err == nil {
			t.Fatalf("accepted invalid source/destination ports %v", ports)
		}
	}
}
