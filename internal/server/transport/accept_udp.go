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

const maxTCPUDPPayloadSize = BufferSize - 6

const (
	maxTCPUDPFlows        = 256
	maxTCPUDPPayloadQueue = 32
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
		buf := make([]byte, maxTCPUDPPayloadSize+1)
		for {
			n, addr, err := listener.ReadFromUDP(buf)
			if err != nil {
				if s.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
					return
				}
				s.logger.Warnf("failed to read from UDP listener %s: %v", listener.LocalAddr(), err)
				continue
			}

			if n > maxTCPUDPPayloadSize {
				s.logger.Warnf("dropping oversized TCP-carried UDP datagram (%d bytes, maximum %d) from %s", n, maxTCPUDPPayloadSize, addr)
				continue
			}

			key := addr.String()
			mu.Lock()
			existing, exists := activeConnections[key]
			if exists && !existing.IsCongested {
				select {
				case existing.payload <- append([]byte(nil), buf[:n]...):
				default:
					// Queue pressure is measured locally; it does not depend on clock synchronization.
					existing.IsCongested = true
					s.logger.Warnf("payload queue for UDP peer %s is full; marking flow congested", key)
				}
				mu.Unlock()
				continue
			}

			if exists {
				// A congested flow is being replaced. Close it idempotently so
				// its handler releases the shared flow slot when it exits.
				delete(activeConnections, key)
				existing.Close()
			}

			if active := s.activeUDPFlows.Add(1); active > maxTCPUDPFlows {
				s.activeUDPFlows.Add(-1)
				mu.Unlock()
				s.logger.Warnf("TCP-carried UDP transport flow limit reached; dropping packet from %s", key)
				continue
			}

			localConn := &LocalAcceptUDPConn{
				timeCreated: time.Now().UnixNano(),
				payload:     make(chan []byte, maxTCPUDPPayloadQueue),
				remoteAddr:  remoteAddr,
				listener:    listener,
				clientAddr:  addr,
				onClose:     func() { s.activeUDPFlows.Add(-1) },
			}
			// Queue the first datagram before publishing the flow so shutdown
			// cleanup cannot close the payload channel between dispatch and send.
			localConn.payload <- append([]byte(nil), buf[:n]...)
			activeConnections[key] = localConn
			mu.Unlock()

			select {
			case udpChan <- localConn:
				select {
				case s.reqNewConnChan <- struct{}{}:
				default:
					s.logger.Warn("channel is full, cannot request a new TCP-carried UDP connection")
				}
			case <-s.ctx.Done():
				mu.Lock()
				if activeConnections[key] == localConn {
					delete(activeConnections, key)
				}
				localConn.Close()
				mu.Unlock()
				return
			default:
				mu.Lock()
				if activeConnections[key] == localConn {
					delete(activeConnections, key)
				}
				localConn.Close()
				mu.Unlock()
				s.logger.Warnf("UDP dispatch queue is full; dropping packet from %s", key)
			}
		}
	})

	<-s.ctx.Done()
	mu.Lock()
	for key, localConn := range activeConnections {
		delete(activeConnections, key)
		localConn.Close()
	}
	mu.Unlock()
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

			remaining := 3*time.Second - time.Since(time.Unix(0, localConn.timeCreated))
			if remaining <= 0 {
				mu.Lock()
				if current, ok := (*activeConnections)[localConn.clientAddr.String()]; ok && current == localConn {
					delete(*activeConnections, localConn.clientAddr.String())
				}
				localConn.Close()
				mu.Unlock()
				s.logger.Debugf("timed out waiting for a tunnel connection for UDP peer %s", localConn.clientAddr)
				continue
			}

			timer := time.NewTimer(remaining)
			assigned := false
			for !assigned {
				select {
				case <-s.ctx.Done():
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					return
				case <-timer.C:
					mu.Lock()
					if current, ok := (*activeConnections)[localConn.clientAddr.String()]; ok && current == localConn {
						delete(*activeConnections, localConn.clientAddr.String())
					}
					localConn.Close()
					mu.Unlock()
					s.logger.Debugf("timed out waiting for tunnel capacity for UDP peer %s", localConn.clientAddr)
					assigned = true
				case tunnelConn := <-s.tunnelChannel:
					if err := utils.SendBinaryTransportString(tunnelConn, localConn.remoteAddr, utils.SG_UDP); err != nil {
						s.logger.Errorf("failed to assign TCP-carried UDP flow: %v", err)
						_ = tunnelConn.Close()
						continue
					}

					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					if !s.launch(func() {
						UDPConnectionHandler(s.ctx, localConn, tunnelConn, s.logger, s.usageMonitor,
							localConn.listener.LocalAddr().(*net.UDPAddr).Port, s.config.Sniffer, activeConnections, mu)
					}) {
						_ = tunnelConn.Close()
						mu.Lock()
						if current, ok := (*activeConnections)[localConn.clientAddr.String()]; ok && current == localConn {
							delete(*activeConnections, localConn.clientAddr.String())
						}
						localConn.Close()
						mu.Unlock()
						assigned = true
						continue
					}
					s.logger.Debugf("started TCP-carried UDP handler for %s", localConn.clientAddr)
					assigned = true
				}
			}
		}
	}
}

func UDPConnectionHandler(ctx context.Context, udp *LocalAcceptUDPConn, tcp net.Conn, logger *logrus.Logger, usage *web.Usage, remotePort int, sniffer bool, activeConnections *map[string]*LocalAcceptUDPConn, mu *sync.Mutex) {
	handlerCtx, cancel := context.WithCancel(ctx)
	stopClose := context.AfterFunc(handlerCtx, func() { _ = tcp.Close() })
	defer stopClose()
	defer cancel()
	defer tcp.Close()

	readerDone := make(chan struct{})
	activity := make(chan struct{}, 1)
	go func() {
		defer close(readerDone)
		udpToTCP(handlerCtx, udp, tcp, logger, usage, remotePort, sniffer, activity)
		cancel()
		_ = tcp.Close()
	}()

	tcpToUDP(handlerCtx, tcp, udp, logger, usage, remotePort, sniffer, activity)
	cancel()
	_ = tcp.Close()
	<-readerDone

	mu.Lock()
	if current, ok := (*activeConnections)[udp.clientAddr.String()]; ok && current == udp {
		delete(*activeConnections, udp.clientAddr.String())
	}
	udp.Close()
	mu.Unlock()
}

func udpToTCP(ctx context.Context, udp *LocalAcceptUDPConn, tcp net.Conn, logger *logrus.Logger, usage *web.Usage, remotePort int, sniffer bool, activity <-chan struct{}) {
	header := make([]byte, 2)
	timer := time.NewTimer(60 * time.Second)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-activity:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(60 * time.Second)
		case <-timer.C:
			logger.Debugf("TCP-carried UDP flow from %s was idle for 60 seconds", udp.clientAddr)
			return
		case data, ok := <-udp.payload:
			if !ok {
				return
			}
			if len(data) > maxTCPUDPPayloadSize {
				logger.Warnf("dropping oversized UDP packet (%d bytes, maximum %d) from %s", len(data), maxTCPUDPPayloadSize, udp.clientAddr)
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

func tcpToUDP(ctx context.Context, tcp net.Conn, udp *LocalAcceptUDPConn, logger *logrus.Logger, usage *web.Usage, remotePort int, sniffer bool, activity chan<- struct{}) {
	buf := make([]byte, maxTCPUDPPayloadSize)
	var legacyTimestamp [4]byte
	var lenBuf [2]byte

	for {
		if ctx.Err() != nil {
			return
		}
		// Retain the four-byte field for wire compatibility, but ignore its value:
		// it is produced by the remote host and cannot be compared with this clock.
		if _, err := io.ReadFull(tcp, legacyTimestamp[:]); err != nil {
			if ctx.Err() == nil {
				logger.Debugf("failed to read legacy timestamp from TCP-carried UDP flow: %v", err)
			}
			return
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
		select {
		case activity <- struct{}{}:
		default:
		}
	}
}
