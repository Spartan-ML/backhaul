package transport

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/musix/backhaul/internal/utils"
	"github.com/musix/backhaul/internal/web"
	"github.com/sirupsen/logrus"
)

const BufferSize = 16 * 1024

const (
	maxTCPUDPFlows        = 256
	maxTCPUDPPayloadQueue = 64
)

func (s *TcpTransport) udpListener(localAddr, remoteAddr string) {
	localUDPAddr, err := net.ResolveUDPAddr("udp", localAddr)
	if err != nil {
		s.logger.Errorf("failed to resolve local UDP address %s: %v", localAddr, err)
		s.Restart()
		return
	}

	listener, err := net.ListenUDP("udp", localUDPAddr)
	if err != nil {
		s.logger.Errorf("failed to listen on local UDP port %s: %v", localAddr, err)
		s.Restart()
		return
	}
	defer listener.Close()
	stopClose := context.AfterFunc(s.ctx, func() { _ = listener.Close() })
	defer stopClose()

	s.logger.Infof("UDP listener started successfully, listening on address: %s", listener.LocalAddr())

	activeConnections := make(map[string]*LocalAcceptUDPConn)
	udpChan := make(chan *LocalAcceptUDPConn, s.config.ChannelSize)
	mu := &sync.Mutex{}

	s.launch(func() { s.handleUDPLoop(udpChan, &activeConnections, mu) })
	s.launch(func() {
		buf := make([]byte, BufferSize-2)
		for {
			n, addr, err := listener.ReadFromUDP(buf)
			if err != nil {
				if s.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
					return
				}
				s.logger.Warnf("failed to read from UDP listener %s: %v", listener.LocalAddr(), err)
				continue
			}

			key := addr.String()
			mu.Lock()
			existing, exists := activeConnections[key]
			if exists && !existing.IsCongested {
				select {
				case existing.payload <- append([]byte(nil), buf[:n]...):
				default:
					s.logger.Warnf("payload queue for UDP peer %s is full; dropping packet", key)
				}
				mu.Unlock()
				continue
			}

			if !exists && len(activeConnections) >= maxTCPUDPFlows {
				mu.Unlock()
				s.logger.Warnf("TCP-carried UDP flow limit reached; dropping packet from %s", key)
				continue
			}

			localConn := &LocalAcceptUDPConn{
				timeCreated: time.Now().UnixNano(),
				payload:     make(chan []byte, maxTCPUDPPayloadQueue),
				remoteAddr:  remoteAddr,
				listener:    listener,
				clientAddr:  addr,
			}
			activeConnections[key] = localConn
			mu.Unlock()

			select {
			case udpChan <- localConn:
				localConn.payload <- append([]byte(nil), buf[:n]...)
				select {
				case s.reqNewConnChan <- struct{}{}:
				default:
					s.logger.Warn("channel is full, cannot request a new TCP-carried UDP connection")
				}
			case <-s.ctx.Done():
				mu.Lock()
				if activeConnections[key] == localConn {
					delete(activeConnections, key)
					close(localConn.payload)
				}
				mu.Unlock()
				return
			default:
				mu.Lock()
				if activeConnections[key] == localConn {
					delete(activeConnections, key)
					close(localConn.payload)
				}
				mu.Unlock()
				s.logger.Warnf("UDP dispatch queue is full; dropping packet from %s", key)
			}
		}
	})

	<-s.ctx.Done()
}

func (s *TcpTransport) handleUDPLoop(udpChan chan *LocalAcceptUDPConn, activeConnections *map[string]*LocalAcceptUDPConn, mu *sync.Mutex) {
	for {
		select {
		case <-s.ctx.Done():
			return
		case localConn := <-udpChan:
			if localConn == nil {
				continue
			}
			for {
				select {
				case <-s.ctx.Done():
					return
				case tunnelConn := <-s.tunnelChannel:
					if err := utils.SendBinaryTransportString(tunnelConn, localConn.remoteAddr, utils.SG_UDP); err != nil {
						s.logger.Errorf("failed to assign TCP-carried UDP flow: %v", err)
						_ = tunnelConn.Close()
						continue
					}

					s.launch(func() {
						UDPConnectionHandler(s.ctx, localConn, tunnelConn, s.logger, s.usageMonitor,
							localConn.listener.LocalAddr().(*net.UDPAddr).Port, s.config.Sniffer, s.rtt, activeConnections, mu)
					})
					s.logger.Debugf("started TCP-carried UDP handler for %s", localConn.clientAddr)
					goto assigned
				}
			}
		assigned:
		}
	}
}

func UDPConnectionHandler(ctx context.Context, udp *LocalAcceptUDPConn, tcp net.Conn, logger *logrus.Logger, usage *web.Usage, remotePort int, sniffer bool, rtt int64, activeConnections *map[string]*LocalAcceptUDPConn, mu *sync.Mutex) {
	handlerCtx, cancel := context.WithCancel(ctx)
	stopClose := context.AfterFunc(handlerCtx, func() { _ = tcp.Close() })
	defer stopClose()
	defer cancel()
	defer tcp.Close()

	if rtt <= 0 {
		// A zero RTT means measurement was unavailable; use a conservative
		// default so congestion detection remains bounded and meaningful.
		rtt = 100
	}

	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		udpToTCP(handlerCtx, udp, tcp, logger, usage, remotePort, sniffer)
		cancel()
		_ = tcp.Close()
	}()

	tcpToUDP(handlerCtx, tcp, udp, logger, usage, remotePort, sniffer, rtt, activeConnections, mu)
	cancel()
	_ = tcp.Close()
	<-readerDone

	mu.Lock()
	if current, ok := (*activeConnections)[udp.clientAddr.String()]; ok && current == udp {
		delete(*activeConnections, udp.clientAddr.String())
	}
	close(udp.payload)
	mu.Unlock()
}

func udpToTCP(ctx context.Context, udp *LocalAcceptUDPConn, tcp net.Conn, logger *logrus.Logger, usage *web.Usage, remotePort int, sniffer bool) {
	header := make([]byte, 2)
	timer := time.NewTimer(60 * time.Second)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			logger.Debugf("TCP-carried UDP flow from %s was idle for 60 seconds", udp.clientAddr)
			return
		case data, ok := <-udp.payload:
			if !ok {
				return
			}
			if len(data) > 65535 {
				logger.Warnf("dropping oversized UDP packet (%d bytes) from %s", len(data), udp.clientAddr)
				continue
			}

			binary.BigEndian.PutUint16(header, uint16(len(data)))
			packet := make([]byte, len(header)+len(data))
			copy(packet, header)
			copy(packet[len(header):], data)
			for written := 0; written < len(packet); {
				n, err := tcp.Write(packet[written:])
				if n > 0 {
					written += n
				}
				if err != nil {
					logger.Debugf("failed to forward UDP payload over TCP: %v", err)
					return
				}
				if n == 0 {
					logger.Debug("failed to forward UDP payload over TCP: zero-byte write")
					return
				}
			}

			if sniffer {
				usage.AddOrUpdatePort(remotePort, uint64(len(data)))
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(60 * time.Second)
		}
	}
}

func tcpToUDP(ctx context.Context, tcp net.Conn, udp *LocalAcceptUDPConn, logger *logrus.Logger, usage *web.Usage, remotePort int, sniffer bool, rtt int64, activeConnections *map[string]*LocalAcceptUDPConn, mu *sync.Mutex) {
	buf := make([]byte, BufferSize)
	var timestampBuf [4]byte
	var lenBuf [2]byte
	const timestampWindowMS = int64(10 * 60 * 1000)

	for {
		if ctx.Err() != nil {
			return
		}
		if _, err := io.ReadFull(tcp, timestampBuf[:]); err != nil {
			if ctx.Err() == nil {
				logger.Debugf("failed to read timestamp from TCP-carried UDP flow: %v", err)
			}
			return
		}

		packetTimestamp := int64(binary.BigEndian.Uint32(timestampBuf[:]))
		lastMillis := time.Now().UnixMilli() % timestampWindowMS
		packetAge := (lastMillis - packetTimestamp + timestampWindowMS) % timestampWindowMS
		if packetAge > 3*rtt {
			mu.Lock()
			udp.IsCongested = true
			mu.Unlock()
		}

		if _, err := io.ReadFull(tcp, lenBuf[:]); err != nil {
			if ctx.Err() == nil {
				logger.Debugf("failed to read UDP packet length: %v", err)
			}
			return
		}

		packetSize := int(binary.BigEndian.Uint16(lenBuf[:]))
		if packetSize > len(buf) {
			logger.Warnf("UDP packet size %d exceeds maximum supported size %d", packetSize, len(buf))
			return
		}
		if _, err := io.ReadFull(tcp, buf[:packetSize]); err != nil {
			if ctx.Err() == nil {
				logger.Debugf("failed to read UDP packet payload: %v", err)
			}
			return
		}

		n, err := udp.listener.WriteToUDP(buf[:packetSize], udp.clientAddr)
		if err != nil {
			logger.Debugf("failed to forward TCP response to UDP peer %s: %v", udp.clientAddr, err)
			return
		}
		if sniffer {
			usage.AddOrUpdatePort(remotePort, uint64(n))
		}
	}
}
func tcpToUDP(tcp net.Conn, udp *LocalAcceptUDPConn, logger *logrus.Logger, usage *web.Usage, remotePort int, sniffer bool, rtt int64) {
	buf := make([]byte, BufferSize)
	lenBuf := make([]byte, 2)       // Buffer to store the 2-byte packet length
	timestampBuf := make([]byte, 4) // Buffer for timestamp (4 bytes)

	for {
		// First, read the 4-byte timestamp from the packet
		_, err := io.ReadFull(tcp, timestampBuf)
		if err != nil {
			if err == io.EOF {
				logger.Debug("TCP connection closed.")
			} else {
				logger.Debugf("failed to read timestamp from TCP connection: %v", err)
			}
			return
		}

		// 4-byte timestamp header
		packetTimestamp := int64(binary.BigEndian.Uint32(timestampBuf))

		// Get the current time and calculate the time difference
		timestamp := time.Now().UnixMilli()
		lastMillis := timestamp % (10 * 60 * 1000)

		packetAge := lastMillis - packetTimestamp

		// If the packet age exceeds the threshold (3x RTT), flag the connection as congested
		if packetAge > 3*rtt {
			udp.IsCongested = true
		}

		// Read the 2-byte packet length header from the TCP connection
		_, err = io.ReadFull(tcp, lenBuf)
		if err != nil {
			if err == io.EOF {
				logger.Debug("TCP connection closed.")
			} else {
				logger.Errorf("failed to read packet length from TCP connection: %v", err)
			}
			return
		}

		// Convert the 2-byte length header into an integer
		packetSize := int(binary.BigEndian.Uint16(lenBuf))

		// Check if the packet size is valid
		if packetSize > len(buf) {
			logger.Errorf("packet size exceeds buffer size: %d bytes", packetSize)
			return
		}

		// Now use io.ReadFull to read the actual packet data from TCP based on the packetSize
		_, err = io.ReadFull(tcp, buf[:packetSize])
		if err != nil {
			if err == io.EOF {
				logger.Debug("TCP connection closed.")
			} else {
				logger.Errorf("failed to read from TCP connection: %v", err)
			}
			return
		}

		// Forward the data to the UDP client address
		if udp.clientAddr != nil {
			totalWritten := 0
			for totalWritten < packetSize {
				w, err := udp.listener.WriteToUDP(buf[totalWritten:packetSize], udp.clientAddr)
				if err != nil {
					logger.Errorf("failed to forward TCP response to UDP client: %v", err)
					return
				}

				totalWritten += w
			}

			if sniffer {
				usage.AddOrUpdatePort(remotePort, uint64(totalWritten))
			}

			logger.Tracef("read %d bytes from TCP, forwarded %d bytes to UDP", packetSize, totalWritten)
		}
	}
}
