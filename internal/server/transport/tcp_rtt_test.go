package transport

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/musix/backhaul/internal/runtimecfg"
	"github.com/musix/backhaul/internal/utils"
	"github.com/musix/backhaul/internal/web"
	"github.com/sirupsen/logrus"
)

func TestTCPRTTAcknowledgementCode(t *testing.T) {
	tests := []struct {
		name       string
		negotiated bool
		want       byte
	}{
		{name: "legacy peer", negotiated: false, want: utils.SG_RTT},
		{name: "negotiated peer", negotiated: true, want: utils.SG_Ping},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tcpRTTAcknowledgementCode(tt.negotiated); got != tt.want {
				t.Fatalf("acknowledgement code = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestControlHandshakeCapabilitiesRemainTransportSpecific(t *testing.T) {
	manager := &runtimecfg.Manager{}

	if got := controlHandshakeCapability(nil); got != utils.SG_Chan {
		t.Fatalf("legacy handshake capability = %d, want %d", got, utils.SG_Chan)
	}
	if got := controlHandshakeCapability(manager); got != utils.SG_RuntimeUpdateV3 {
		t.Fatalf("non-TCP handshake capability = %d, want %d", got, utils.SG_RuntimeUpdateV3)
	}
	if got := tcpControlHandshakeCapability(nil); got != utils.SG_Chan {
		t.Fatalf("legacy TCP handshake capability = %d, want %d", got, utils.SG_Chan)
	}
	if got := tcpControlHandshakeCapability(manager); got != utils.SG_RuntimeUpdateV4 {
		t.Fatalf("modern TCP handshake capability = %d, want %d", got, utils.SG_RuntimeUpdateV4)
	}
}

func TestTCPControlRTTNegotiationUsesDistinctAcknowledgements(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	serverConn, clientConn := net.Pipe()
	logger := logrus.New()
	logger.SetOutput(io.Discard)
	server := &TcpTransport{
		ctx:          ctx,
		parentctx:    ctx,
		config:       &TcpConfig{Heartbeat: time.Hour},
		logger:       logger,
		usageMonitor: web.NewDataStore("", ctx, "", false, "", logger),
	}
	server.setControlChannel(serverConn)

	done := make(chan struct{})
	go func() {
		server.channelHandler(serverConn)
		close(done)
	}()

	writeMu := &sync.Mutex{}
	if err := utils.SendControlByteLocked(writeMu, clientConn, utils.SG_Ping); err != nil {
		t.Fatalf("send RTT capability marker: %v", err)
	}
	_ = clientConn.SetReadDeadline(time.Now().Add(time.Second))
	message, err := utils.ReceiveControlMessage(clientConn)
	if err != nil {
		t.Fatalf("receive RTT capability acknowledgement: %v", err)
	}
	if message.Code != utils.SG_Ping {
		t.Fatalf("capability acknowledgement = %d, want %d", message.Code, utils.SG_Ping)
	}

	if err := utils.SendControlByteLocked(writeMu, clientConn, utils.SG_RTT); err != nil {
		t.Fatalf("send RTT probe: %v", err)
	}
	message, err = utils.ReceiveControlMessage(clientConn)
	if err != nil {
		t.Fatalf("receive RTT probe acknowledgement: %v", err)
	}
	if message.Code != utils.SG_Ping {
		t.Fatalf("RTT acknowledgement = %d, want %d", message.Code, utils.SG_Ping)
	}

	cancel()
	_ = clientConn.Close()
	_ = serverConn.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("TCP control handler did not stop")
	}
}
