package transport

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"time"

	"github.com/musix/backhaul/internal/web"
	"github.com/sirupsen/logrus"
)

const BufferSize = 16 * 1024

const maxTCPUDPPayloadSize = BufferSize - 6

func UDPDialer(ctx context.Context, tcp net.Conn, remoteAddr string, logger *logrus.Logger, usage *web.Usage, remotePort int, sniffer bool) {
	connected, err := (&net.Dialer{}).DialContext(ctx, "udp", remoteAddr)
	if err != nil {
		logger.Errorf("failed to dial remote UDP address %q: %v", remoteAddr, err)
		_ = tcp.Close()
		return
	}
	remoteConn, ok := connected.(*net.UDPConn)
	if !ok {
		logger.Errorf("UDP dial to %q returned unexpected connection type %T", remoteAddr, connected)
		_ = connected.Close()
		_ = tcp.Close()
		return
	}

	handlerCtx, cancel := context.WithCancel(ctx)
	stopClose := context.AfterFunc(handlerCtx, func() {
		_ = tcp.Close()
		_ = remoteConn.Close()
	})
	defer stopClose()
	defer cancel()
	defer tcp.Close()
	defer remoteConn.Close()

	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		tcpToUDP(tcp, remoteConn, logger, usage, remotePort, sniffer)
		cancel()
	}()

	udpToTCP(handlerCtx, tcp, remoteConn, logger, usage, remotePort, sniffer)
	cancel()
	_ = tcp.Close()
	_ = remoteConn.Close()
	<-readerDone
}

func tcpToUDP(tcp net.Conn, udp *net.UDPConn, logger *logrus.Logger, usage *web.Usage, remotePort int, sniffer bool) {
	buf := make([]byte, maxTCPUDPPayloadSize)
	var lenBuf [2]byte

	for {
		if _, err := io.ReadFull(tcp, lenBuf[:]); err != nil {
			logger.Debugf("failed to read UDP packet size from TCP: %v", err)
			return
		}

		packetSize := int(binary.BigEndian.Uint16(lenBuf[:]))
		if packetSize > len(buf) {
			logger.Warnf("UDP packet size %d exceeds supported buffer size %d", packetSize, len(buf))
			return
		}
		if _, err := io.ReadFull(tcp, buf[:packetSize]); err != nil {
			logger.Debugf("failed to read UDP packet from TCP: %v", err)
			return
		}

		n, err := udp.Write(buf[:packetSize])
		if err != nil {
			logger.Debugf("failed to write UDP packet: %v", err)
			return
		}
		if sniffer {
			usage.AddOrUpdatePort(remotePort, uint64(n))
		}
	}
}

func udpToTCP(ctx context.Context, tcp net.Conn, udp *net.UDPConn, logger *logrus.Logger, usage *web.Usage, remotePort int, sniffer bool) {
	buf := make([]byte, maxTCPUDPPayloadSize+1)
	var lenHeader [2]byte
	var timestampHeader [4]byte
	packetBuffer := bytes.NewBuffer(make([]byte, 0, BufferSize))

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		n, err := udp.Read(buf)
		if err != nil {
			if ctx.Err() == nil {
				logger.Debugf("failed to read from remote UDP socket: %v", err)
			}
			return
		}

		if n > maxTCPUDPPayloadSize {
			logger.Warnf("dropping oversized remote UDP datagram (%d bytes, maximum %d)", n, maxTCPUDPPayloadSize)
			continue
		}

		now := time.Now().UnixMilli()
		lastMillis := now % (10 * 60 * 1000)
		binary.BigEndian.PutUint32(timestampHeader[:], uint32(lastMillis))
		binary.BigEndian.PutUint16(lenHeader[:], uint16(n))

		packetBuffer.Reset()
		_, _ = packetBuffer.Write(timestampHeader[:])
		_, _ = packetBuffer.Write(lenHeader[:])
		_, _ = packetBuffer.Write(buf[:n])
		packet := packetBuffer.Bytes()

		for written := 0; written < len(packet); {
			count, writeErr := tcp.Write(packet[written:])
			if count > 0 {
				written += count
			}
			if writeErr != nil {
				logger.Debugf("failed to write remote UDP response over TCP: %v", writeErr)
				return
			}
			if count == 0 {
				logger.Debug("failed to write remote UDP response over TCP: zero-byte write")
				return
			}
		}

		if sniffer {
			usage.AddOrUpdatePort(remotePort, uint64(n))
		}
	}
}
