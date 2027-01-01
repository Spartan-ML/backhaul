package transport

import (
	"testing"

	"github.com/musix/backhaul/internal/runtimecfg"
	"github.com/musix/backhaul/internal/utils"
)

func TestPeerCapabilitiesFromHandshake(t *testing.T) {
	tests := []struct {
		name             string
		code             byte
		wantVersion      int
		wantRTTAck       bool
	}{
		{name: "RTT acknowledgement protocol v4", code: utils.SG_RuntimeUpdateV4, wantVersion: runtimecfg.PeerProtocolVersionV3, wantRTTAck: true},
		{name: "runtime protocol v3 legacy RTT", code: utils.SG_RuntimeUpdateV3, wantVersion: runtimecfg.PeerProtocolVersionV3},
		{name: "runtime protocol v2", code: utils.SG_RuntimeUpdateV2, wantVersion: runtimecfg.PeerProtocolVersionV2},
		{name: "runtime protocol v1", code: utils.SG_RuntimeUpdate, wantVersion: runtimecfg.PeerProtocolVersion},
		{name: "legacy peer", code: utils.SG_Chan},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotVersion, gotRTTAck := peerCapabilitiesFromHandshake(tt.code)
			if gotVersion != tt.wantVersion || gotRTTAck != tt.wantRTTAck {
				t.Fatalf("peerCapabilitiesFromHandshake(%d) = (%d, %t), want (%d, %t)",
					tt.code, gotVersion, gotRTTAck, tt.wantVersion, tt.wantRTTAck)
			}
		})
	}
}
