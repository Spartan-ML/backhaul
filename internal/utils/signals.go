package utils

const (
	SG_HB              byte = iota // for heartbeat
	SG_Chan                        // for channel, req a new conn
	SG_Ping                        // for ping
	SG_Closed                      // for closed channel
	SG_TCP                         // TCP Transport ID
	SG_UDP                         // TCP Transport ID
	SG_RTT                         // For RTT measurment
	SG_RuntimeUpdate               // Versioned peer runtime payload
	SG_RuntimeUpdateV2             // Versioned peer runtime protocol v2 capability marker
	SG_RuntimeUpdateV3             // Versioned peer runtime protocol v3 host telemetry capability marker
	SG_RuntimeUpdateV4             // Distinct TCP RTT probe acknowledgement capability marker
)
