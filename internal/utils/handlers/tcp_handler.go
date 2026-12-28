package handlers

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"

	"github.com/musix/backhaul/internal/web"
	"github.com/sirupsen/logrus"
)

func TCPConnectionHandler(ctx context.Context, proxyProtocol bool, from net.Conn, to net.Conn, logger *logrus.Logger, usage *web.Usage, remotePort int, sniffer bool) {
	defer from.Close()
	defer to.Close()

	// Install cancellation before writing the optional PROXY header as well as
	// before starting the bidirectional copy. A blocked header write must not
	// hold shutdown or configuration reload open.
	stopClose := context.AfterFunc(ctx, func() {
		_ = from.Close()
		_ = to.Close()
	})
	defer stopClose()

	if proxyProtocol {
		if err := WriteProxyProtocol(from, to); err != nil {
			logger.Error(err)
			_ = from.Close()
			_ = to.Close()
			return
		}
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		transferData(from, to, logger, usage, remotePort, sniffer)
	}()
	go func() {
		defer wg.Done()
		transferData(to, from, logger, usage, remotePort, sniffer)
	}()
	wg.Wait()
}

// transferData copies one direction. EOF is propagated as a write-half-close
// where the destination supports it, allowing the reverse direction to finish.
func transferData(from net.Conn, to net.Conn, logger *logrus.Logger, usage *web.Usage, remotePort int, sniffer bool) {
	buf := make([]byte, 16*1024)
	for {
		n, err := from.Read(buf)
		if n > 0 {
			written := 0
			for written < n {
				w, writeErr := to.Write(buf[written:n])
				if w > 0 {
					written += w
				}
				if writeErr != nil {
					logger.Trace("unable to write to the connection: ", writeErr)
					_ = from.Close()
					_ = to.Close()
					return
				}
				if w == 0 {
					logger.Trace("unable to write to the connection: ", io.ErrShortWrite)
					_ = from.Close()
					_ = to.Close()
					return
				}
			}
			if sniffer {
				usage.AddOrUpdatePort(remotePort, uint64(written))
			}
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				if closeWriter, ok := to.(interface{ CloseWrite() error }); ok {
					if closeErr := closeWriter.CloseWrite(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
						logger.Trace("unable to half-close destination: ", closeErr)
						_ = from.Close()
						_ = to.Close()
					}
				} else {
					// Multiplexed streams without half-close support must be fully
					// closed so the opposite copy direction is not left hanging.
					_ = to.Close()
				}
				return
			}
			if !errors.Is(err, net.ErrClosed) {
				logger.Trace("unable to read from the connection: ", err)
			}
			_ = from.Close()
			_ = to.Close()
			return
		}
	}
}
