package transport

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/xtaci/smux"
)

func TestTunnelDialerReleasesPoolSlotAfterSetupFailure(t *testing.T) {
	ctx := context.Background()
	logger := logrus.New()

	tests := []struct {
		name   string
		launch func() bool
		wait   func()
		slots  *int32
	}{
		{
			name: "tcp",
			slots: func() *int32 { c := &TcpTransport{config: &TcpConfig{RemoteAddr: "127.0.0.1:1"}, ctx: ctx, logger: logger}; return &c.poolSlotsInUse }(),
		},
	}

	tcp := &TcpTransport{config: &TcpConfig{RemoteAddr: "127.0.0.1:1"}, ctx: ctx, logger: logger}
	tcpMux := &TcpMuxTransport{config: &TcpMuxConfig{RemoteAddr: "127.0.0.1:1"}, smuxConfig: smux.DefaultConfig(), ctx: ctx, logger: logger}
	ws := &WsTransport{config: &WsConfig{RemoteAddr: "127.0.0.1:1"}, ctx: ctx, logger: logger}
	wsMux := &WsMuxTransport{config: &WsMuxConfig{RemoteAddr: "127.0.0.1:1"}, smuxConfig: smux.DefaultConfig(), ctx: ctx, logger: logger}

	tests = []struct {
		name   string
		launch func() bool
		wait   func()
		slots  *int32
	}{
		{name: "tcp", launch: tcp.launchTunnelDialer, wait: tcp.wg.Wait, slots: &tcp.poolSlotsInUse},
		{name: "tcpmux", launch: tcpMux.launchTunnelDialer, wait: tcpMux.wg.Wait, slots: &tcpMux.poolSlotsInUse},
		{name: "ws", launch: ws.launchTunnelDialer, wait: ws.wg.Wait, slots: &ws.poolSlotsInUse},
		{name: "wsmux", launch: wsMux.launchTunnelDialer, wait: wsMux.wg.Wait, slots: &wsMux.poolSlotsInUse},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for attempt := 0; attempt < 3; attempt++ {
				if !test.launch() {
					t.Fatalf("launch attempt %d was rejected", attempt+1)
				}
				test.wait()
				if got := atomic.LoadInt32(test.slots); got != 0 {
					t.Fatalf("pool slots after failed dial attempt %d = %d, want 0", attempt+1, got)
				}
			}
		})
	}
}
