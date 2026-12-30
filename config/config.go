package config

// TransportType defines the type of transport.
type TransportType string

const (
	TCP    TransportType = "tcp"
	TCPMUX TransportType = "tcpmux"
	WS     TransportType = "ws"
	WSS    TransportType = "wss"
	WSMUX  TransportType = "wsmux"
	WSSMUX TransportType = "wssmux"
	UDP    TransportType = "udp"
)

// ServerConfig represents the configuration for the server.
type ServerConfig struct {
	BindAddr         string        `toml:"bind_addr"`
	Transport        TransportType `toml:"transport"`
	Token            string        `toml:"token"`
	TokenEnv         string        `toml:"token_env"`
	Nodelay          bool          `toml:"nodelay"`
	Keepalive        int           `toml:"keepalive_period"`
	ChannelSize      int           `toml:"channel_size"`
	LogLevel         string        `toml:"log_level"`
	Ports            []string      `toml:"ports"`
	PPROF            bool          `toml:"pprof"`
	// MuxSession is retained for configuration compatibility; it is deprecated and ignored.
	MuxSession       int           `toml:"mux_session"`
	MuxVersion       int           `toml:"mux_version"`
	MaxFrameSize     int           `toml:"mux_framesize"`
	MaxReceiveBuffer int           `toml:"mux_recievebuffer"`
	MaxStreamBuffer  int           `toml:"mux_streambuffer"`
	Sniffer          bool          `toml:"sniffer"`
	WebPort          int           `toml:"web_port"`
	SnifferLog       string        `toml:"sniffer_log"`
	TLSCertFile      string        `toml:"tls_cert"`
	TLSKeyFile       string        `toml:"tls_key"`
	TLSClientCAFile  string        `toml:"tls_client_ca"`
	Heartbeat        int           `toml:"heartbeat"`
	MuxCon           int           `toml:"mux_con"`
	AcceptUDP        bool          `toml:"accept_udp"`
	SkipOptz         bool          `toml:"skip_optz"` // deprecated; host tuning is now opt-in
	ApplyHostTuning  bool          `toml:"apply_host_tuning"`
	MSS              int           `toml:"mss"`
	SO_RCVBUF        int           `toml:"so_rcvbuf"`
	SO_SNDBUF        int           `toml:"so_sndbuf"`
	ProxyProtocol    bool          `toml:"proxy_protocol"`
}

// ClientConfig represents the configuration for the client.
type ClientConfig struct {
	RemoteAddr       string        `toml:"remote_addr"`
	RemoteAddrs      []string      `toml:"remote_addrs"`
	Transport        TransportType `toml:"transport"`
	Token            string        `toml:"token"`
	TokenEnv         string        `toml:"token_env"`
	TLSCertFile      string        `toml:"tls_cert"`
	TLSKeyFile       string        `toml:"tls_key"`
	TLSCAFile        string        `toml:"tls_ca"`
	TLSServerName    string        `toml:"tls_server_name"`
	ConnectionPool   int           `toml:"connection_pool"`
	RetryInterval    int           `toml:"retry_interval"`
	Nodelay          bool          `toml:"nodelay"`
	Keepalive        int           `toml:"keepalive_period"`
	Heartbeat        int           `toml:"heartbeat"`
	LogLevel         string        `toml:"log_level"`
	PPROF            bool          `toml:"pprof"`
	// MuxSession is retained for configuration compatibility; it is deprecated and ignored.
	MuxSession       int           `toml:"mux_session"`
	MuxVersion       int           `toml:"mux_version"`
	MaxFrameSize     int           `toml:"mux_framesize"`
	MaxReceiveBuffer int           `toml:"mux_recievebuffer"`
	MaxStreamBuffer  int           `toml:"mux_streambuffer"`
	Sniffer          bool          `toml:"sniffer"`
	WebPort          int           `toml:"web_port"`
	SnifferLog       string        `toml:"sniffer_log"`
	DialTimeout      int           `toml:"dial_timeout"`
	AggressivePool   bool          `toml:"aggressive_pool"`
	EdgeIP           string        `toml:"edge_ip"`
	SkipOptz         bool          `toml:"skip_optz"` // deprecated; host tuning is now opt-in
	ApplyHostTuning  bool          `toml:"apply_host_tuning"`
	MSS              int           `toml:"mss"`
	SO_RCVBUF        int           `toml:"so_rcvbuf"`
	SO_SNDBUF        int           `toml:"so_sndbuf"`
}

// RuntimeConfig controls bounded live adaptation for an active tunnel.
type RuntimeConfig struct {
	Adaptive         bool   `toml:"adaptive"`
	Profile          string `toml:"profile"`
	MinPoolTarget    int    `toml:"min_pool_target"`
	MaxPoolTarget    int    `toml:"max_pool_target"`
	MinRetryInterval int    `toml:"min_retry_interval"`
	MaxRetryInterval int    `toml:"max_retry_interval"`
	MinKeepAlive     int    `toml:"min_keepalive"`
	MaxKeepAlive     int    `toml:"max_keepalive"`
	MinHeartbeat        int `toml:"min_heartbeat"`
	MaxHeartbeat        int `toml:"max_heartbeat"`
	MinSocketBufferSize int `toml:"min_socket_buffer_size"`
	MaxSocketBufferSize int `toml:"max_socket_buffer_size"`
	Cooldown            int `toml:"cooldown"`
}

// Config represents the complete configuration, including both server and client settings.
type Config struct {
	Server  ServerConfig  `toml:"server"`
	Client  ClientConfig  `toml:"client"`
	Runtime RuntimeConfig `toml:"runtime"`
}
