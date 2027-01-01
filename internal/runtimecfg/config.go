package runtimecfg

import (
	"time"

	"github.com/musix/backhaul/config"
)

func DefaultPolicy() Policy {
	return Policy{
		Enabled:             false,
		Profile:             ProfileBalanced,
		MinPoolTarget:       1,
		MaxPoolTarget:       MaxPoolTarget,
		MinRetryInterval:    100 * time.Millisecond,
		MaxRetryInterval:    time.Hour,
		MinKeepAlive:        time.Second,
		MaxKeepAlive:        24 * time.Hour,
		MinHeartbeat:        time.Second,
		MaxHeartbeat:        time.Hour,
		MinSocketBufferSize: DefaultMinAdaptiveSocketBuffer,
		MaxSocketBufferSize: DefaultMaxAdaptiveSocketBuffer,
		Cooldown:            15 * time.Second,
	}
}

func PolicyFromConfig(cfg config.RuntimeConfig) Policy {
	policy := DefaultPolicy()
	policy.Enabled = cfg.Adaptive
	if cfg.Profile != "" {
		policy.Profile = Profile(cfg.Profile)
	}
	if cfg.MinPoolTarget > 0 {
		policy.MinPoolTarget = cfg.MinPoolTarget
	}
	if cfg.MaxPoolTarget > 0 {
		policy.MaxPoolTarget = cfg.MaxPoolTarget
	}
	if cfg.MinRetryInterval > 0 {
		policy.MinRetryInterval = time.Duration(cfg.MinRetryInterval) * time.Second
	}
	if cfg.MaxRetryInterval > 0 {
		policy.MaxRetryInterval = time.Duration(cfg.MaxRetryInterval) * time.Second
	}
	if cfg.MinKeepAlive > 0 {
		policy.MinKeepAlive = time.Duration(cfg.MinKeepAlive) * time.Second
	}
	if cfg.MaxKeepAlive > 0 {
		policy.MaxKeepAlive = time.Duration(cfg.MaxKeepAlive) * time.Second
	}
	if cfg.MinHeartbeat > 0 {
		policy.MinHeartbeat = time.Duration(cfg.MinHeartbeat) * time.Second
	}
	if cfg.MaxHeartbeat > 0 {
		policy.MaxHeartbeat = time.Duration(cfg.MaxHeartbeat) * time.Second
	}
	if cfg.MinSocketBufferSize > 0 {
		policy.MinSocketBufferSize = cfg.MinSocketBufferSize
	}
	if cfg.MaxSocketBufferSize > 0 {
		policy.MaxSocketBufferSize = cfg.MaxSocketBufferSize
	}
	if cfg.Cooldown > 0 {
		policy.Cooldown = time.Duration(cfg.Cooldown) * time.Second
	}
	return policy
}

func ClientValues(cfg config.ClientConfig, policy Policy) Values {
	poolTarget := cfg.ConnectionPool
	if poolTarget <= 0 {
		poolTarget = policy.MinPoolTarget
	}
	retryInterval := time.Duration(cfg.RetryInterval) * time.Second
	if retryInterval <= 0 {
		retryInterval = policy.MinRetryInterval
	}
	keepAlive := time.Duration(cfg.Keepalive) * time.Second
	if keepAlive <= 0 {
		keepAlive = policy.MinKeepAlive
	}
	heartbeat := time.Duration(cfg.Heartbeat) * time.Second
	if heartbeat <= 0 {
		heartbeat = 40 * time.Second
	}
	if heartbeat < policy.MinHeartbeat {
		heartbeat = policy.MinHeartbeat
	}
	return Values{
		PoolTarget:          poolTarget,
		RetryInterval:       retryInterval,
		KeepAlive:           keepAlive,
		Heartbeat:           heartbeat,
		SocketReceiveBuffer: cfg.SO_RCVBUF,
		SocketSendBuffer:    cfg.SO_SNDBUF,
		MSS:                 cfg.MSS,
	}
}

func ServerValues(cfg config.ServerConfig, policy Policy) Values {
	keepAlive := time.Duration(cfg.Keepalive) * time.Second
	if keepAlive <= 0 {
		keepAlive = policy.MinKeepAlive
	}
	heartbeat := time.Duration(cfg.Heartbeat) * time.Second
	if heartbeat <= 0 {
		heartbeat = policy.MinHeartbeat
	}
	return Values{
		PoolTarget:          policy.MinPoolTarget,
		RetryInterval:       policy.MinRetryInterval,
		KeepAlive:           keepAlive,
		Heartbeat:           heartbeat,
		SocketReceiveBuffer: cfg.SO_RCVBUF,
		SocketSendBuffer:    cfg.SO_SNDBUF,
		MSS:                 cfg.MSS,
	}
}
