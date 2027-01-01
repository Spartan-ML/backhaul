package cmd

import (
	"github.com/musix/backhaul/config"

	"github.com/sirupsen/logrus"
)

const ( // Default values
	defaultChannelSize    = 2048
	defaultRetryInterval  = 3 // only for client
	defaultConnectionPool = 8
	defaultLogLevel       = "info"
	defaultKeepAlive      = 75
	deafultHeartbeat      = 40 // 40 seconds
	defaultDialTimeout    = 10 // 10 seconds
	// related to smux
	defaultMuxVersion             = 1
	defaultMaxFrameSize           = 32768   // 32KB
	defaultMaxReceiveBuffer       = 4194304 // 4MB
	defaultMaxStreamBuffer        = 65536   // 64KB
	defaultSnifferLog             = "backhaul.json"
	defaultMuxCon                 = 8
	defaultRuntimeProfile         = "balanced"
	defaultRuntimeMinPool         = 1
	defaultRuntimeMaxPool         = 128
	defaultRuntimeMinRetry        = 1
	defaultRuntimeMaxRetry        = 3600
	defaultRuntimeMinKeep         = 1
	defaultRuntimeMaxKeep         = 86400
	defaultRuntimeMinHeart        = 1
	defaultRuntimeMaxHeart        = 3600
	defaultRuntimeMinSocketBuffer = 64 << 10
	defaultRuntimeMaxSocketBuffer = 8 << 20
	defaultRuntimeCooldown        = 15
)

func applyDefaults(cfg *config.Config) {
	if cfg.Runtime.Profile == "" {
		cfg.Runtime.Profile = defaultRuntimeProfile
	}
	if cfg.Runtime.MinPoolTarget == 0 {
		cfg.Runtime.MinPoolTarget = defaultRuntimeMinPool
	}
	if cfg.Runtime.MaxPoolTarget == 0 {
		cfg.Runtime.MaxPoolTarget = defaultRuntimeMaxPool
	}
	if cfg.Runtime.MinRetryInterval == 0 {
		cfg.Runtime.MinRetryInterval = defaultRuntimeMinRetry
	}
	if cfg.Runtime.MaxRetryInterval == 0 {
		cfg.Runtime.MaxRetryInterval = defaultRuntimeMaxRetry
	}
	if cfg.Runtime.MinKeepAlive == 0 {
		cfg.Runtime.MinKeepAlive = defaultRuntimeMinKeep
	}
	if cfg.Runtime.MaxKeepAlive == 0 {
		cfg.Runtime.MaxKeepAlive = defaultRuntimeMaxKeep
	}
	if cfg.Runtime.MinHeartbeat == 0 {
		cfg.Runtime.MinHeartbeat = defaultRuntimeMinHeart
	}
	if cfg.Runtime.MaxHeartbeat == 0 {
		cfg.Runtime.MaxHeartbeat = defaultRuntimeMaxHeart
	}
	if cfg.Runtime.MinSocketBufferSize == 0 {
		cfg.Runtime.MinSocketBufferSize = defaultRuntimeMinSocketBuffer
	}
	if cfg.Runtime.MaxSocketBufferSize == 0 {
		cfg.Runtime.MaxSocketBufferSize = defaultRuntimeMaxSocketBuffer
	}
	if cfg.Runtime.Cooldown == 0 {
		cfg.Runtime.Cooldown = defaultRuntimeCooldown
	}

	// Nodelay default is false if not valid value found

	// Channel size
	if cfg.Server.ChannelSize == 0 {
		cfg.Server.ChannelSize = defaultChannelSize
	}

	// Loglevel
	if _, err := logrus.ParseLevel(cfg.Client.LogLevel); err != nil {
		cfg.Client.LogLevel = defaultLogLevel
	}

	if _, err := logrus.ParseLevel(cfg.Server.LogLevel); err != nil {
		cfg.Server.LogLevel = defaultLogLevel
	}

	// Retry interval
	if cfg.Client.RetryInterval == 0 {
		cfg.Client.RetryInterval = defaultRetryInterval
	}

	// Connection pool
	if cfg.Client.ConnectionPool == 0 {
		cfg.Client.ConnectionPool = defaultConnectionPool
	}

	// PPROF default is false if not valid value found

	// keep alive
	if cfg.Server.Keepalive == 0 {
		cfg.Server.Keepalive = defaultKeepAlive
	}
	if cfg.Client.Keepalive == 0 {
		cfg.Client.Keepalive = defaultKeepAlive
	}

	// Mux version
	if cfg.Server.MuxVersion == 0 {
		cfg.Server.MuxVersion = defaultMuxVersion
	}
	if cfg.Client.MuxVersion == 0 {
		cfg.Client.MuxVersion = defaultMuxVersion
	}
	// MaxFrameSize
	if cfg.Server.MaxFrameSize == 0 {
		cfg.Server.MaxFrameSize = defaultMaxFrameSize
	}
	if cfg.Client.MaxFrameSize == 0 {
		cfg.Client.MaxFrameSize = defaultMaxFrameSize
	}
	// MaxReceiveBuffer
	if cfg.Server.MaxReceiveBuffer == 0 {
		cfg.Server.MaxReceiveBuffer = defaultMaxReceiveBuffer
	}
	if cfg.Client.MaxReceiveBuffer == 0 {
		cfg.Client.MaxReceiveBuffer = defaultMaxReceiveBuffer
	}
	// MaxStreamBuffer
	if cfg.Server.MaxStreamBuffer == 0 {
		cfg.Server.MaxStreamBuffer = defaultMaxStreamBuffer
	}
	if cfg.Client.MaxStreamBuffer == 0 {
		cfg.Client.MaxStreamBuffer = defaultMaxStreamBuffer
	}
	// WebPort returns 0 if not exists

	// SnifferLog
	if cfg.Server.SnifferLog == "" {
		cfg.Server.SnifferLog = defaultSnifferLog
	}
	if cfg.Client.SnifferLog == "" {
		cfg.Client.SnifferLog = defaultSnifferLog
	}
	// Heartbeat
	if cfg.Server.Heartbeat == 0 { // Minimum accepted interval is 1 second
		cfg.Server.Heartbeat = deafultHeartbeat
	}
	if cfg.Client.Heartbeat == 0 {
		cfg.Client.Heartbeat = deafultHeartbeat
	}

	// Timeout
	if cfg.Client.DialTimeout == 0 { // Minimum accepted value is 1 second
		cfg.Client.DialTimeout = defaultDialTimeout
	}

	// Mux concurrancy
	if cfg.Server.MuxCon == 0 {
		cfg.Server.MuxCon = defaultMuxCon
	}
}
