# Backhaul

Welcome to the **`Backhaul`** project! This project provides a high-performance reverse tunneling solution optimized for handling massive concurrent connections through NAT and firewalls. This README will guide you through setting up and configuring both server and client components, including details on different transport protocols.

---

## Table of Contents

1. [Introduction](#introduction)
2. [Features](#features)
3. [Installation](#installation)
4. [Usage](#usage)
   - [Configuration Options](#configuration-options)
   - [Detailed Configuration](#detailed-configuration)
      - [TCP Configuration](#tcp-configuration)
      - [TCP Multiplexing Configuration](#tcp-multiplexing-configuration)
      - [UDP Configuration](#udp-configuration)
      - [WebSocket Configuration](#websocket-configuration)
      - [Secure WebSocket Configuration](#secure-websocket-configuration)
      - [WS Multiplexing Configuration](#ws-multiplexing-configuration)
      - [WSS Multiplexing Configuration](#wss-multiplexing-configuration)
5. [Certificate provisioning](#certificate-provisioning)
6. [Running backhaul as a service](#running-backhaul-as-a-service)
7. [FAQ](#faq)
8. [Benchmark](#benchmark)
9. [License](#license)
10. [Donation](#donation)

---

## Introduction

This project offers a robust reverse tunneling solution to overcome NAT and firewall restrictions, supporting various transport protocols. It’s engineered for high efficiency and concurrency.


## Features

* **High Performance**: Optimized for handling massive concurrent connections efficiently.
* **Protocol Flexibility**: Supports TCP, WebSocket (WS), and Secure WebSocket (WSS) transports.
* **UDP tunneling over DTLS**: Carries UDP payloads over mutually authenticated, encrypted DTLS associations.
* **Multiplexing**: Enables multiple connections over a single transport with SMUX.
* **NAT & Firewall Bypass**: Overcomes restrictions with reverse tunneling.
* **Traffic Sniffing**: Optional network traffic monitoring with logging support.
* **Configurable Keepalive**: Adjustable keep-alive and heartbeat intervals for stable connections.
* **Mutual TLS 1.3**: All stream transports authenticate both peers and verify certificates.
* **Web Interface**: Real-time monitoring through a lightweight web interface.
* **Hot Reload Configuration**: Supports dynamic configuration reloading without server restarts.
* **Adaptive Runtime Tuning**: Adjusts client pool size and retry cadence, and coordinates bounded socket-buffer updates from live tunnel and host telemetry.
* **Client Endpoint Failover**: Supports an ordered list of remote endpoints, quarantines failed endpoints with bounded cooldowns, probes recovery, and preserves already-established tunnel connections when only new pool dials need to move.
* **Independent Control Recovery**: Re-establishes failed control channels without restarting TCP, multiplexed, WebSocket, or UDP tunnel pools and their server-side listeners.


## Mandatory secure transport

All tunnel transports require authenticated encryption. TCP, TCP multiplexing, WebSocket, and WebSocket multiplexing use TLS 1.3 with mutual certificate authentication. UDP uses DTLS 1.2 with mutual certificate authentication. The legacy `ws` and `wsmux` transport names are retained, but they now use TLS; there is no plaintext mode or fallback. A TLS-terminating CDN or HTTP reverse proxy breaks end-to-end client-certificate identity; use a direct connection or transparent Layer-4 TCP/UDP pass-through when end-to-end mTLS/DTLS is required. See [SECURITY.md](SECURITY.md) for the trust model and deployment limitations.

Every peer also requires the same application token (at least 32 bytes). Generate it with `openssl rand -base64 48`, export it as `BACKHAUL_TOKEN` for both services, and set `token_env = "BACKHAUL_TOKEN"` in each config. Do not commit the token.

Generate a private CA and server/client certificates with:

```bash
./scripts/generate-pki.sh ./pki tunnel.example.net
```

For manual provisioning, keep `pki/ca.key` offline. The managed installer keeps the CA private key in the server instance directory with restrictive permissions and never includes it in the client bundle. Provision the server with `server.crt`, `server.key`, and `ca.crt`; provision the client with `client.crt`, `client.key`, and `ca.crt`. See [SECURITY.md](SECURITY.md) for full provisioning, firewall, and certificate rotation instructions, and the [TCP example](examples/server.toml) / [UDP examples](examples/server-udp.toml).

## Installation

### One-command installer (Linux with systemd)

On a supported Linux VPS (amd64 or arm64), run:

```bash
bash <(curl -fsSL https://raw.githubusercontent.com/Spartan-ML/backhaul/main/install.sh)
```

The installer downloads the latest GitHub release, verifies its SHA-256 checksum, installs the shared binary and the `backhaulctl` manager, and registers a systemd template service. It requires root privileges, systemd, curl, Python 3, tar, and sha256sum. The installer does not configure or reset a firewall and does not modify existing TLS certificates, ACME data, 3x-ui, or Xray.

> The one-line command requires this GitHub repository to be public. If the repository is private, GitHub's unauthenticated raw-file and release endpoints cannot be used by this command.

### Create a server and enroll a client

Run `backhaulctl add` on the server VPS and select the `server` role. The manager asks for the certificate hostname/IP, bind address, transport, public client endpoint, and optional forwarded port mappings. It creates a separate CA and server identity under that instance's directory, creates a strong shared token, and prints a Base64 client-enrollment bundle.

Copy the complete single-line bundle to the client VPS using a secure channel. Install Backhaul there using the same installer, run `backhaulctl add`, select `client`, and paste the bundle when prompted. The client bundle contains the client certificate/private key, public CA certificate, token, and client configuration. It does **not** contain the CA private key or server private key. Base64 is encoding, not encryption; treat the bundle as a secret.

Each instance has its own directory under `/etc/backhaul/instances/<name>/` and runs as `backhaul@<name>.service`. The manager uses dedicated Backhaul paths and does not replace system-wide certificates.

### Instance management

```bash
backhaulctl list
backhaulctl status
backhaulctl status primary
backhaulctl start primary
backhaulctl stop primary
backhaulctl restart primary
backhaulctl logs primary
backhaulctl remove primary
backhaulctl update
backhaulctl backup
backhaulctl doctor
```

- `add`: interactively create a server instance or enroll a client instance.
- `remove <name>`: stop and remove only the named instance.
- `update`: download the latest release, verify its checksum, replace the shared binary, and restart currently active Backhaul instances.
- `backup`: create a protected archive of instance configurations and credentials. Keep backups private; they contain private keys and tokens.
- `doctor`: show local service, instance, and listening-socket information without changing the system.
- `uninstall`: after an explicit confirmation, remove Backhaul-managed instances, binary, manager, and systemd unit. It does not modify firewall rules, 3x-ui, Xray, ACME, or unrelated certificates.

The manager does not automatically open ports or change UFW/nftables rules. Configure the required TCP or UDP control port and forwarded listener ports in your provider firewall and host firewall as appropriate. Review `SECURITY.md` before exposing any forwarded services.

### Manual installation

For manual operation without the manager, download the appropriate archive from the [GitHub releases page](https://github.com/Spartan-ML/backhaul/releases), verify it against `checksums.txt`, extract it, and run the binary with a configuration file:

```bash
tar -xzf backhaul_linux_amd64.tar.gz
./backhaul -c config.toml
```

You can also build from source:

```bash
git clone https://github.com/Spartan-ML/backhaul.git
cd backhaul
go build
./backhaul -c config.toml
```

## Development

The project requires Go 1.26 or newer. Run the following checks before submitting changes:

```bash
go mod verify
go vet ./...
go test -race ./...
go build ./...
```

Cross-platform release builds target Linux and macOS on amd64 and arm64. See [OPERATIONS.md](OPERATIONS.md) for the monitoring endpoints, usage persistence behavior, and operational checks.

## Usage

The main executable for this project is `backhaul`. It requires a TOML configuration file for both the server and client components.

### Configuration Options

To start using the solution, you'll need to configure both server and client components. Here’s how to set up basic configurations:

* **Server Configuration**

   Create a configuration file named `config.toml`:

    ```toml
    [server]# Local, IRAN
    bind_addr = "0.0.0.0:3080"    # Address and port for the server to listen on (mandatory).
    transport = "tcp"             # Protocol to use ("tcp", "tcpmux", "ws", "wss", "wsmux", "wssmux". mandatory).
    accept_udp = false             # Enable transferring UDP connections over TCP transport. (optional, default: false)
    token_env = "BACKHAUL_TOKEN"          # Required shared application secret; load it from the process environment.
    keepalive_period = 75         # Interval in seconds to send keep-alive packets.(optional, default: 75s)
    nodelay = false               # Enable TCP_NODELAY (optional, default: false).
    channel_size = 2048           # Tunnel and Local channel size. Excess connections are discarded. (optional, default: 2048).
    heartbeat = 40                # In seconds. Ping interval for tunnel stability. Min: 1s. (Optional, default: 40s)
    mux_con = 8                   # Mux concurrency. Number of connections that can be multiplexed into a single stream (optional, default: 8).
    mux_version = 1               # SMUX protocol version (1 or 2). Version 2 may have extra features. (optional)
    mux_framesize = 32768         # 32 KB. The maximum size of a frame that can be sent over a connection. (optional)
    mux_recievebuffer = 4194304   # 4 MB. The maximum buffer size for incoming data per connection. (optional)
    mux_streambuffer = 65536      # 64 KB. The maximum buffer size per individual stream within a connection. (optional)
    sniffer = false               # Enable or disable network sniffing for monitoring data. (optional, default false)
    web_port = 2060               # Port number for the web interface or monitoring interface. (optional, set to 0 to disable).
    sniffer_log ="/root/log.json" # Filename used to store network traffic and usage data logs. (optional, default backhaul.json)
    tls_cert = "/root/server.crt" # Server certificate for all transport modes. (mandatory).
    tls_key = "/root/server.key"  # Server private key for all transport modes. (mandatory).
    tls_client_ca = "/etc/backhaul/ca.crt" # CA used to verify the client certificate.
    log_level = "info"            # Log level ("panic", "fatal", "error", "warn", "info", "debug", "trace", optional, default: "info").
    apply_host_tuning = false     # Optional Linux host-wide tuning; disabled by default
    mss = 1360                    # TCP/TCPMux: Maximum Segment Size in bytes; controls max TCP payload size to avoid fragmentation. (default: system-defined)
    so_rcvbuf = 4194304           # TCP/TCPMux: Socket receive buffer size (bytes); larger buffer allows higher throughput on receive side. (default: system-defined)
    so_sndbuf = 1048576           # TCP/TCPMux: Socket send buffer size (bytes); controls send queue size to manage outgoing data flow. (default: system-defined)



    ports = [
    "443-600",                  # Listen on all ports in the range 443 to 600
    "443-600=5201",             # Listen on all ports in the range 443 to 600 and forward traffic to remote port 5201
    "443-600=1.1.1.1:5201",     # Listen on all ports in the range 443 to 600 and forward traffic to 1.1.1.1:5201
    "443",                      # Listen on local port 443 and forward to remote port 443 (default forwarding).
    "4000=5000",                # Listen on local port 4000 (bind to all local IPs) and forward to remote port 5000.
    "127.0.0.2:443=5201",       # Bind to specific local IP (127.0.0.2), listen on port 443, and forward to remote port 5201.
    "443=1.1.1.1:5201",         # Listen on local port 443 and forward to a specific remote IP (1.1.1.1) on port 5201.
    "127.0.0.2:443=1.1.1.1:5201",  # Bind to specific local IP (127.0.0.2), listen on port 443, and forward to remote IP (1.1.1.1) on port 5201.
   ]

    ```

   To start the `server`:

   ```sh
   ./backhaul -c config.toml
   ```
* **Client Configuration**

   Create a configuration file named `config.toml` for the client:
   ```toml
   [client]  # Behind NAT, firewall-blocked
   remote_addr = "tunnel.example.net:3080"  # Server address and port (mandatory).
   edge_ip = ""                  # Optional destination IP override. Only use with a transparent L4 pass-through; TLS-terminating proxies break mTLS.
   transport = "tcp"             # Protocol to use ("tcp", "tcpmux", "ws", "wss", "wsmux", "wssmux". mandatory).
   token_env = "BACKHAUL_TOKEN"          # Required shared secret read from BACKHAUL_TOKEN.
   tls_cert = "/etc/backhaul/client.crt"
   tls_key = "/etc/backhaul/client.key"
   tls_ca = "/etc/backhaul/ca.crt"
   tls_server_name = "tunnel.example.net"
   connection_pool = 8           # Number of pre-established connections.(optional, default: 8).
   aggressive_pool = false       # Enables aggressive connection pool management.(optional, default: false).
   keepalive_period = 75         # Interval in seconds to send keep-alive packets. (optional, default: 75s)
   nodelay = false               # Use TCP_NODELAY (optional, default: false).
   retry_interval = 3            # Retry interval in seconds (optional, default: 3s).
   dial_timeout = 10             # Sets the max wait time for establishing a network connection. (optional, default: 10s)
   mux_version = 1               # SMUX protocol version (1 or 2). Version 2 may have extra features. (optional)
   mux_framesize = 32768         # 32 KB. The maximum size of a frame that can be sent over a connection. (optional)
   mux_recievebuffer = 4194304   # 4 MB. The maximum buffer size for incoming data per connection. (optional)
   mux_streambuffer = 65536      # 64 KB. The maximum buffer size per individual stream within a connection. (optional)
   sniffer = false               # Enable or disable network sniffing for monitoring data. (optional, default false)
   web_port = 2060               # Port number for the web interface or monitoring interface. (optional, set to 0 to disable).
   sniffer_log ="/root/log.json" # Filename used to store network traffic and usage data logs. (optional, default backhaul.json)
   log_level = "info"            # Log level ("panic", "fatal", "error", "warn", "info", "debug", "trace", optional, default: "info").
   apply_host_tuning = false     # Optional Linux host-wide tuning; disabled by default
   mss = 1360                    # TCP/TCPMux: Maximum Segment Size in bytes; controls max TCP payload size to avoid fragmentation. (default: system-defined)
   so_rcvbuf = 1048576           # TCP/TCPMux: Socket receive buffer size (bytes); larger buffer allows higher throughput on receive side. (default: system-defined)
   so_sndbuf = 4194304           # TCP/TCPMux: Socket send buffer size (bytes); controls send queue size to manage outgoing data flow. (default: system-defined)
   ```

   To start the `client`:

   ```sh
   ./backhaul -c config.toml
   ```

### Detailed Configuration
#### TCP Configuration
* **Server**:

   ```toml
   [server]
   bind_addr = "0.0.0.0:3080"
   transport = "tcp"
   accept_udp = false 
   token_env = "BACKHAUL_TOKEN"
tls_cert = "/etc/backhaul/server.crt"
tls_key = "/etc/backhaul/server.key"
tls_client_ca = "/etc/backhaul/ca.crt"
   keepalive_period = 75  
   nodelay = true 
   heartbeat = 40 
   channel_size = 2048
   sniffer = false 
   web_port = 2060
   sniffer_log = "/root/backhaul.json"
   log_level = "info"
   ports = []
   ```
* **Client**:

   ```toml
   [client]
   remote_addr = "0.0.0.0:3080"
   transport = "tcp"
   token_env = "BACKHAUL_TOKEN" 
tls_cert = "/etc/backhaul/client.crt"
tls_key = "/etc/backhaul/client.key"
tls_ca = "/etc/backhaul/ca.crt"
tls_server_name = "tunnel.example.net"
   connection_pool = 8
   aggressive_pool = false
   keepalive_period = 75
   dial_timeout = 10
   nodelay = true 
   retry_interval = 3
   sniffer = false
   web_port = 2060 
   sniffer_log = "/root/backhaul.json"
   log_level = "info"

   ```
* **Details**:

   `remote_addr`: The IPv4, IPv6, or domain address of the server to which the client connects.

   `token` / `token_env`: The shared application secret used in addition to mutual certificate authentication. Prefer `token_env` so the secret stays out of the TOML file. The value must contain between 32 and 1024 bytes.

   `channel_size`: The queue size for forwarding packets from server to the client. If the limit is exceeded, packets will be dropped.

   `connection_pool`: Set the number of pre-established connections for better latency.
   
   `nodelay`: Refers to a TCP socket option (TCP_NODELAY) that improve the latency but decrease the bandwidth


#### TCP Multiplexing Configuration
* **Server**:

   ```toml
   [server]
   bind_addr = "0.0.0.0:3080"
   transport = "tcpmux"
   token_env = "BACKHAUL_TOKEN" 
tls_cert = "/etc/backhaul/server.crt"
tls_key = "/etc/backhaul/server.key"
tls_client_ca = "/etc/backhaul/ca.crt"
   keepalive_period = 75
   nodelay = true 
   heartbeat = 40 
   channel_size = 2048
   mux_con = 8
   mux_version = 1
   mux_framesize = 32768 
   mux_recievebuffer = 4194304
   mux_streambuffer = 65536 
   sniffer = false 
   web_port = 2060
   sniffer_log = "/root/backhaul.json"
   log_level = "info"
   ports = []
   ```
* **Client**:

   ```toml
   [client]
   remote_addr = "0.0.0.0:3080"
   transport = "tcpmux"
   token_env = "BACKHAUL_TOKEN" 
tls_cert = "/etc/backhaul/client.crt"
tls_key = "/etc/backhaul/client.key"
tls_ca = "/etc/backhaul/ca.crt"
tls_server_name = "tunnel.example.net"
   connection_pool = 8
   aggressive_pool = false
   keepalive_period = 75
   dial_timeout = 10
   retry_interval = 3
   nodelay = true 
   mux_version = 1
   mux_framesize = 32768 
   mux_recievebuffer = 4194304
   mux_streambuffer = 65536 
   sniffer = false 
   web_port = 2060
   sniffer_log = "/root/backhaul.json"
   log_level = "info"
   ```
* **Details**:

   `mux_session`: Legacy setting retained so older configuration files continue to load. It is deprecated and has no effect. Use the client-side `connection_pool` to set the number of tunnel sessions, and `mux_con` to set the maximum concurrent streams per server-side session.
   
   * Refer to TCP configuration for more information.


#### UDP Configuration
* **Server**:

   ```toml
   [server]
   bind_addr = "0.0.0.0:3080"
   transport = "udp"
   token_env = "BACKHAUL_TOKEN"
tls_cert = "/etc/backhaul/server.crt"
tls_key = "/etc/backhaul/server.key"
tls_client_ca = "/etc/backhaul/ca.crt"
   heartbeat = 20 
   channel_size = 2048
   sniffer = false 
   web_port = 2060
   sniffer_log = "/root/backhaul.json"
   log_level = "info"
   ports = []
   ```
* **Client**:

   ```toml
   [client]
   remote_addr = "0.0.0.0:3080"
   transport = "udp"
   token_env = "BACKHAUL_TOKEN" 
tls_cert = "/etc/backhaul/client.crt"
tls_key = "/etc/backhaul/client.key"
tls_ca = "/etc/backhaul/ca.crt"
tls_server_name = "tunnel.example.net"
   connection_pool = 8
   aggressive_pool = false
   retry_interval = 3
   sniffer = false
   web_port = 2060 
   sniffer_log = "/root/backhaul.json"
   log_level = "info"

   ```
   
#### WebSocket Configuration
* **Server**:

   ```toml
   [server]
   bind_addr = "0.0.0.0:8080"
   transport = "ws"
   token_env = "BACKHAUL_TOKEN" 
tls_cert = "/etc/backhaul/server.crt"
tls_key = "/etc/backhaul/server.key"
tls_client_ca = "/etc/backhaul/ca.crt"
   channel_size = 2048
   keepalive_period = 75 
   heartbeat = 40
   nodelay = true 
   sniffer = false 
   web_port = 2060
   sniffer_log = "/root/backhaul.json"
   log_level = "info"
   ports = []
   ```

* **Client**:

   ```toml
   [client]
   remote_addr = "0.0.0.0:8080"
   edge_ip = "" 
   transport = "ws"
   token_env = "BACKHAUL_TOKEN" 
tls_cert = "/etc/backhaul/client.crt"
tls_key = "/etc/backhaul/client.key"
tls_ca = "/etc/backhaul/ca.crt"
tls_server_name = "tunnel.example.net"
   connection_pool = 8
   aggressive_pool = false
   keepalive_period = 75 
   dial_timeout = 10
   retry_interval = 3
   nodelay = true 
   sniffer = false 
   web_port = 2060
   sniffer_log = "/root/backhaul.json"
   log_level = "info"
   ```

* **Details**:

   * Refer to TCP configuration for more information.

#### Secure WebSocket Configuration
* **Server**:

   ```toml
   [server]
   bind_addr = "0.0.0.0:8443"
   transport = "wss"
   token_env = "BACKHAUL_TOKEN" 
tls_client_ca = "/etc/backhaul/ca.crt"
   channel_size = 2048
   keepalive_period = 75 
   nodelay = true 
   tls_cert = "/root/server.crt"      
   tls_key = "/root/server.key"
   sniffer = false 
   web_port = 2060
   sniffer_log = "/root/backhaul.json"
   log_level = "info"
   ports = []
   ```

* **Client**:

   ```toml
   [client]
   remote_addr = "0.0.0.0:8443"
   edge_ip = "" 
   transport = "wss"
   token_env = "BACKHAUL_TOKEN" 
tls_cert = "/etc/backhaul/client.crt"
tls_key = "/etc/backhaul/client.key"
tls_ca = "/etc/backhaul/ca.crt"
tls_server_name = "tunnel.example.net"
   connection_pool = 8
   aggressive_pool = false
   keepalive_period = 75
   dial_timeout = 10
   retry_interval = 3  
   nodelay = true 
   sniffer = false 
   web_port = 2060
   sniffer_log = "/root/backhaul.json"
   log_level = "info"
   ```

* **Details**:

   * Use the PKI generator in the Certificate provisioning section. Both peers must present trusted certificates.


#### WS Multiplexing Configuration
* **Server**:

   ```toml
   [server]
   bind_addr = "0.0.0.0:3080"
   transport = "wsmux"
   token_env = "BACKHAUL_TOKEN" 
tls_cert = "/etc/backhaul/server.crt"
tls_key = "/etc/backhaul/server.key"
tls_client_ca = "/etc/backhaul/ca.crt"
   keepalive_period = 75
   nodelay = true 
   heartbeat = 40 
   channel_size = 2048
   mux_con = 8
   mux_version = 1
   mux_framesize = 32768 
   mux_recievebuffer = 4194304
   mux_streambuffer = 65536 
   sniffer = false 
   web_port = 2060
   sniffer_log = "/root/backhaul.json"
   log_level = "info"
   ports = []
   ```
* **Client**:

   ```toml
   [client]
   remote_addr = "0.0.0.0:3080"
   edge_ip = "" 
   transport = "wsmux"
   token_env = "BACKHAUL_TOKEN" 
tls_cert = "/etc/backhaul/client.crt"
tls_key = "/etc/backhaul/client.key"
tls_ca = "/etc/backhaul/ca.crt"
tls_server_name = "tunnel.example.net"
   connection_pool = 8
   aggressive_pool = false
   keepalive_period = 75
   dial_timeout = 10
   nodelay = true
   retry_interval = 3
   mux_version = 1
   mux_framesize = 32768 
   mux_recievebuffer = 4194304
   mux_streambuffer = 65536 
   sniffer = false 
   web_port = 2060
   sniffer_log = "/root/backhaul.json"
   log_level = "info"
   ```

#### WSS Multiplexing Configuration
* **Server**:

   ```toml
   [server]
   bind_addr = "0.0.0.0:443"
   transport = "wssmux"
   token_env = "BACKHAUL_TOKEN" 
tls_client_ca = "/etc/backhaul/ca.crt"
   keepalive_period = 75
   nodelay = true 
   heartbeat = 40 
   channel_size = 2048
   mux_con = 8
   mux_version = 1
   mux_framesize = 32768 
   mux_recievebuffer = 4194304
   mux_streambuffer = 65536 
   tls_cert = "/root/server.crt"      
   tls_key = "/root/server.key"
   sniffer = false 
   web_port = 2060
   sniffer_log = "/root/backhaul.json"
   log_level = "info"
   ports = []
   ```
* **Client**:

   ```toml
   [client]
   remote_addr = "0.0.0.0:443"
   edge_ip = "" 
   transport = "wssmux"
   token_env = "BACKHAUL_TOKEN" 
tls_cert = "/etc/backhaul/client.crt"
tls_key = "/etc/backhaul/client.key"
tls_ca = "/etc/backhaul/ca.crt"
tls_server_name = "tunnel.example.net"
   keepalive_period = 75
   dial_timeout = 10
   nodelay = true
   retry_interval = 3
   connection_pool = 8
   aggressive_pool = false
   mux_version = 1
   mux_framesize = 32768 
   mux_recievebuffer = 4194304
   mux_streambuffer = 65536  
   sniffer = false 
   web_port = 2060
   sniffer_log = "/root/backhaul.json"
   log_level = "info"
   ```



## Certificate provisioning

Use the mutual-TLS PKI generator described in [SECURITY.md](SECURITY.md). A self-signed server-only certificate is not sufficient: both peers need certificates signed by the trusted private CA.

## Running backhaul as a service

To create a service file for your backhaul project that ensures the service restarts automatically, you can use the following template for a systemd service file. Assuming your project runs a reverse tunnel and the main executable file is located in a certain path, here's a basic example:

1. Create the service file `/etc/systemd/system/backhaul.service`:

```ini
[Unit]
Description=Backhaul Reverse Tunnel Service
After=network.target

[Service]
Type=simple
ExecStart=/root/backhaul -c /root/config.toml
Restart=always
RestartSec=3
LimitNOFILE=1048576

[Install]
WantedBy=multi-user.target
```
2. After creating the service file, enable and start the service:

```bash
sudo systemctl daemon-reload
sudo systemctl enable backhaul.service
sudo systemctl start backhaul.service
```
3. To verify if the service is running:
```bash
sudo systemctl status backhaul.service
```
4. View the most recent log entries for the backhaul.service unit:
```bash
journalctl -u backhaul.service -e -f
```

## FAQ

**Q: How do I decide which transport protocol to use?**

* `tcp`: Use if you need straightforward TCP connections.
* `tcpmux`: Use if you need to handle multiple sessions over a single connection.
* `ws`: The legacy name for the TLS WebSocket transport. It does not use plaintext WebSocket; a TLS-terminating HTTP proxy cannot preserve end-to-end client-certificate authentication.
* `wss`: The explicit name for the same TLS WebSocket transport.


## Benchmark

For in-depth information, please visit the dedicated [Benchmark page](./benchmark/).


## License

This project is licensed under the AGPL-3.0 license. See the LICENSE file for details.

## Donation

Donate TRX (TRC-20) to support our project:
``` wallet
TMVBGzX4qpt12R1qWsJMpT1ttoKH1kus1H
```
Thanks for your support! 

## Stargazers over time
[![Stargazers over time](https://starchart.cc/Musixal/Backhaul.svg?variant=light)](https://starchart.cc/Musixal/Backhaul)



## Host TCP tuning

Backhaul does not modify system-wide network settings or process file-descriptor limits by default. To opt in, add `apply_host_tuning = true` to the active `[server]` or `[client]` section. The setting is Linux-only and applies a small, conservative set of socket/backlog defaults. It is best-effort and logs failures without preventing startup. It raises the process soft file-descriptor limit only up to the hard limit already configured by the operating system; it never changes the hard limit.

The legacy `skip_optz` option is deprecated and no longer enables or disables automatic tuning. Omit `apply_host_tuning` (or set it to `false`) to leave host settings unchanged.
