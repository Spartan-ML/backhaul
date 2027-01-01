package transport

import (
	"testing"

	"github.com/musix/backhaul/internal/runtimecfg"
	"github.com/musix/backhaul/internal/utils"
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
