# Operations and monitoring

## Monitoring interface

The monitoring HTTP interface binds to the configured loopback address (`127.0.0.1:<web_port>`). It is not intended to be exposed directly to the public network. Use an authenticated local management channel or a separately secured reverse proxy if remote access is required.

The interface exposes:

- `GET /`: the monitoring dashboard.
- `GET /stats`: host and tunnel statistics. Network throughput is measured over a one-second sample interval.
- `GET /healthz`: a lightweight liveness response (`{"status":"ok"}`).
- `GET /data`: per-port traffic totals, available only when `sniffer = true`.

Non-GET requests are rejected. The health endpoint checks whether the local monitoring handler is responsive; it does not prove that the peer tunnel is connected. Check the reported tunnel status separately.

Set `web_port = 0` to disable the HTTP interface. Usage accounting remains active when `sniffer = true`; it is persisted by the transport lifecycle worker without opening an HTTP listener.

## Traffic accounting

When `sniffer = true`, per-port counters are accumulated in memory and flushed every 15 seconds. A final flush is attempted during normal shutdown and configuration reload.

The usage file is written using a temporary file in the destination directory, synced, and renamed into place. This prevents readers from observing a partially written JSON file. Newly written usage files use mode `0600`.

A sidecar `<sniffer_log>.lock` file serializes the complete read/merge/write transaction across processes on Linux, macOS, BSD, and Windows. The lock file is also created with mode `0600`. Processes that intentionally share a usage file must point to the same path. Other operating systems retain atomic replacement but do not currently have the platform-specific inter-process lock implementation.

Pending counters are retained in memory until the atomic write succeeds. A failed write is logged and retried on the next flush; it does not clear the unsaved counters. Ensure the configured `sniffer_log` directory exists and is writable by the Backhaul service account.

Traffic totals are cumulative across restarts. Existing valid JSON data is loaded at startup and merged with new counters. If the existing file is malformed or unreadable, Backhaul logs the failure and does not overwrite it, so an operator can recover the file instead of losing its contents.

## Resource limits and transport options

The server enforces bounded UDP resource usage:

- TCP-carried UDP and DTLS UDP each allow up to 256 active local UDP peer flows per transport.
- The DTLS listener accepts up to 256 authenticated DTLS associations.
- Per-flow UDP payload queues hold up to 32 datagrams. Excess datagrams are dropped and logged when a queue is full.
- DTLS UDP datagrams are limited to 16,384 bytes. TCP-carried UDP datagrams are limited to 16,378 bytes to leave room for framing headers. Larger datagrams are dropped and logged rather than silently truncated.
- UDP peers waiting for an available tunnel or DTLS association are expired after three seconds.
- Port mappings may expand to no more than 4,096 local listeners across the entire configuration.

These are fixed safety limits, not per-customer quotas or tunable throughput settings. Excess new flows or listener mappings are rejected rather than allocating unbounded resources.

Additional transport protections include:

- Dynamic client connection pools cannot grow beyond 128 connections. Pool maintenance never blocks while signaling a decrease.
- Server-side TCP, TCPMUX, and DTLS handshakes run in bounded workers (64 simultaneous tunnel handshakes). The UDP control listener permits up to eight simultaneous application handshakes.
- Legacy WebSocket control commands are one byte; versioned peer runtime payloads may carry up to 16 KiB after the command byte. Tunnel messages are limited to 2 MiB.
- Configuration validation caps `channel_size` at 65,536, connection pools at 128, MUX session/concurrency counts at 64, MUX frames at 65,535 bytes, MUX buffers at 64 MiB, socket buffers at 64 MiB, keepalive at 24 hours, heartbeat/retry at one hour, and client dial timeout at five minutes. MUX frame size must be at least 512 bytes; MUX buffers must be at least 1 KiB.
- Unknown TOML keys are rejected, so misspelled or obsolete options cannot silently fall back to defaults.

The `accept_udp` option is supported only with `transport = "tcp"`. The `proxy_protocol` option is supported with `tcp`, `tcpmux`, `wsmux`, and `wssmux`. Unsupported combinations are rejected during configuration validation instead of being silently ignored.

## Multi-endpoint client recovery

A client may keep the legacy `remote_addr` as its preferred endpoint and add up to seven ordered fallback addresses with `remote_addrs = ["backup-1.example.net:3080", "backup-2.example.net:3080"]`. Alternatively, `remote_addrs` may contain the primary as its first item when `remote_addr` is omitted. Duplicate addresses are rejected.

When endpoint hostnames differ, configure an explicit `tls_server_name` shared by the server certificates. The same identity is used for TLS and DTLS verification; endpoint failover does not disable certificate validation. Every listed endpoint must be a compatible replica of the same logical Backhaul server: use the same transport, application token, TLS/DTLS identity, and compatible port mappings/forwarding behavior. This list is not a way to combine unrelated server configurations or to discover the user's three VPS pairings automatically.

Failed TCP, TLS, DTLS, or WebSocket establishment attempts quarantine only the selected endpoint with exponential cooldown from one second to a one-minute cap. New control-channel and tunnel connections select the preferred healthy endpoint, use ordered fallbacks while it is unavailable, and allow a single half-open probe after cooldown. A successful probe restores preference for the primary. Existing established tunnel connections are not migrated or closed merely because another endpoint is selected for new connections.

Control-channel recovery is now independent of the tunnel-pool/listener lifecycle across TCP, TCPMUX, WS, WSMUX, and UDP. For TCP and TCPMUX, the server identifies a reconnecting control preamble with a bounded 250 ms read-ahead and replays those bytes into the original connection stream, so normal tunnel/SMUX handshakes are not consumed. This adds up to 250 ms of classification wait to TCP tunnel connections that send no initial client preamble. When the authenticated control connection fails, the client quarantines that endpoint and reconnects through the endpoint selector; the server accepts a replacement control session. The existing client pool workers, established TCP/SMUX sessions, WebSocket tunnel connections, and active UDP/DTLS flows are not deliberately torn down by a control-only failure. A replacement control session reattaches peer runtime coordination and resumes control signaling. Full transport-cycle restart remains reserved for local listener failure, process shutdown, or other fatal transport lifecycle errors. This is endpoint failover within one client configuration, not cross-process coordination or automatic reconfiguration of 3x-ui/Xray.

## Unified congestion-aware recovery policy

Endpoint cooldowns and tunnel-pool replacement backoff use the same network-degradation classification. RTT and RTT-variation thresholds follow the active adaptive profile: latency (300 ms / 100 ms), balanced (500 ms / 200 ms), and throughput (750 ms / 300 ms). TCP retransmission rates of at least 3% and interface-drop rates of at least 1% also qualify when the host counter sample has at least 20 packets/segments.

Fresh authenticated peer host-network metrics are considered alongside local counters using the controller's validated maximum-rate selection. Peer samples use local receipt-time freshness and expire after 30 seconds. CPU and memory pressure are deliberately excluded from network retry backoff; they continue to suppress pool and socket-buffer growth through the adaptive controller. This prevents a busy host from being misclassified as a congested network path.

The congestion multiplier doubles the base endpoint cooldown or pool recovery backoff, bounded by the relevant cap. Endpoint cooldown remains capped at 60 seconds; pool replacement backoff remains capped at 60 seconds (with a 30-second uncongested exponential base). Recovery is process-local. It does not coordinate separate VPS combinations or modify 3x-ui/Xray.

## Recovery diagnostics

Client transports expose a read-only `GET /recovery` endpoint through the existing monitoring listener. The listener is bound to `127.0.0.1`; the endpoint is available when the client monitoring HTTP interface is enabled (`web_port > 0`). Query it locally, for example:

```sh
curl --fail --silent http://127.0.0.1:2060/recovery
```

The JSON response reports the transport type, control-channel connectivity, configured endpoint count and priority indexes, endpoint health states, cooldown time remaining, half-open probe state, in-flight dial count, pool-recovery backoff, runtime revision, adaptive profile, and validity-marked telemetry. Endpoint addresses, remote hostnames, ports, tokens, certificates, peer identifiers, and traffic payloads are intentionally excluded. Missing or stale measurements are represented by validity flags rather than being presented as zero.

The endpoint is diagnostic only: it does not trigger probes, change retry timers, alter runtime settings, or restart connections. It returns HTTP 503 until a transport has installed its diagnostics provider and HTTP 405 for methods other than GET. Responses use `Cache-Control: no-store`.

Keep the monitoring listener loopback-only. Do not expose it through a public reverse proxy or bind it to a public interface without adding an authenticated access layer at the deployment boundary. The endpoint has no independent authentication because the transport monitoring listener is intentionally local-only.

## Endpoint health and concurrent dial attempts

Each configured remote endpoint has independent cooldown and half-open recovery state. A failed endpoint is temporarily skipped while eligible backups remain available; cooldown grows exponentially from one second to a one-minute ceiling. After cooldown, only one worker may hold the half-open probe at a time. A successful probe restores preference for the configured endpoint without interrupting already-established sessions.

Every control-channel and tunnel dial receives an attempt ID and the endpoint health generation observed at selection. Completion is accepted only for the matching generation. A successful attempt invalidates older in-flight failures, and a half-open probe result is accepted only from the worker holding that probe. Concurrent failures in the same generation contribute to backoff; a late result from a previous generation cannot overwrite a newer recovery decision. Cancellation releases only the matching half-open probe and does not alter health for unrelated attempts.

Endpoint health is process-local and shared by the five client transport workers that use the same selector. It is not a cross-VPS coordinator. If all configured endpoints are cooling down or undergoing half-open probes, new dial workers wait for the normal retry loop rather than bypassing endpoint health state. Established tunnels remain attached to their original endpoint until their own session ends.

## Configuration reload

The configuration manager reads a stable file snapshot and validates it before stopping the active instance. Validation includes TOML keys, role/transport compatibility, resource limits, and TLS/DTLS certificate loading. Invalid or incomplete edits are rejected while the last-known-good instance continues running. A candidate snapshot is passed to the new instance so it cannot change between validation and startup. If a replacement instance fails immediately during startup, Backhaul makes one attempt to restore the previous validated snapshot.

Configuration reload still replaces the process's transport instance for structural settings such as transport mode, listener addresses, TLS credentials, and port mappings. The in-process runtime settings manager separates three layers:

- **Startup baseline:** the values derived from the loaded TOML configuration. This snapshot is immutable for the lifetime of the manager.
- **Adaptive policy:** the enabled flag, profile, bounds, and cooldown that constrain automatic changes.
- **Effective runtime values:** the current revisioned values consumed by transport workers. Updates are published to subscribers without replacing the transport instance. The manager can restore the effective values to the startup baseline using a revision-guarded reset.

The public `Client.ApplyRuntimeSettings` and `Server.ApplyRuntimeSettings` methods perform a peer-coordinated runtime update. Both endpoints must have a runtime settings manager configured and advertise peer runtime protocol support over the authenticated control channel. TCP-family transports advertise the protocol version in the authentication response; WebSocket transports advertise it in the HTTP upgrade response. New peers advertise protocol v3, while updated clients continue accepting protocol v1 and v2 from older runtime-enabled peers. The client initiates the versioned hello; the server acknowledges it and does not initiate runtime-settings transactions. Protocol v3 additionally permits the server to publish host-metrics snapshots to the client. A reciprocal capability handshake must complete before versioned messages are accepted. Peers without the capability marker continue operating with the legacy one-byte control protocol.

Updates use a bounded, versioned prepare/commit/confirm exchange with a random transaction ID. Protocol v2 adds the server's configured per-session MUX stream capacity to the capability acknowledgement; protocol v1 remains usable but does not supply that information. Protocol v3 retains the v2 MUX capability and adds a separate, strictly validated host-metrics message; the v1/v2 JSON message schemas remain unchanged. The receiving endpoint validates the proposed shared values against its own policy before preparing them. It applies them provisionally at commit and retains a revision-guarded rollback until confirmation. Rejections and prepare/commit timeouts abort the transaction. If final confirmation cannot be established after retry, the caller receives an explicit unconfirmed-commit error; it must treat the outcome as uncertain rather than assume both endpoints rolled back. The receiver expires unconfirmed provisional commits after 30 seconds.

The peer-shared fields are KeepAlive, Heartbeat, socket receive/send buffers, and MSS. PoolTarget and RetryInterval remain endpoint-local because client pool sizing and reconnect cadence are not symmetric settings. The negotiated MUX capacity is read-only peer capability data, not a runtime setting. Pool-target changes apply to client pool supervisors; retry-interval changes reset an in-progress client reconnect wait; heartbeat changes reset active server control-channel tickers and supported per-tunnel WebSocket/DTLS ping loops. New TCP, TCP-MUX, WebSocket, and WebSocket-MUX connections inherit current keepalive, buffer, and MSS values. Tracked established TCP tunnel sockets also receive live keepalive and buffer updates; the TCP control connection used by UDP mode receives live keepalive updates. MSS and TCP listener-level socket options remain tied to connection/listener creation. UDP/DTLS data sockets do not consume the TCP MSS/keepalive/buffer settings; heartbeat updates still apply to active DTLS ping loops. The peer validates its own policy bounds, so a setting accepted locally may still be rejected remotely.

Transport mode, listener addresses, TLS credentials, port mappings, listener-level socket options, and other structural settings require a configuration reload. Runtime updates remain revisioned and are published to local subscribers; slow consumers receive the latest snapshot rather than a backlog of obsolete revisions.

## Adaptive transport telemetry

Each client runtime settings manager owns an in-memory telemetry collector shared by its transport workers. The pool supervisor samples it on the existing 10-second load interval, including when the adaptive policy is disabled. Counters are reset when the transport manager/process is recreated; they are not persisted or exposed by the HTTP monitoring endpoint.

The collector currently records:

- **Active connections:** established outer Backhaul tunnel sessions in the client pool. For MUX transports this counts MUX sessions, not individual streams. MUX active streams are tracked separately as accepted streams currently being handled by the client.
- **Connection demand:** new-connection requests received by the pool, retained as a fractional average request rate (requests per second) over the latest 10-second interval. For example, one request in ten seconds is 0.1 requests/second, not one request/second. This is kept separate from the active-session gauge and is used alongside pool occupancy.
- **Dial attempts and failures:** cumulative pool tunnel-dial operations and operations that fail before the tunnel handshake/authentication completes. Raw bytes received and sent are also retained as separate cumulative counters.
- **Throughput:** receive and send rates separately, plus their aggregate, reported in bits per second over the interval between samples. Stream transports meter the underlying tunnel stream; the WebSocket bridge meters forwarded payload; DTLS meters decrypted tunnel data. These boundaries are not a packet-level wire-rate measurement.
- **RTT and variation:** cumulative probe attempts and failures, plus a client-initiated control-channel probe every 10 seconds. The peer echoes the probe; the client applies an exponentially smoothed RTT and variation estimate. Samples expire after 30 seconds without a successful reply. A missed or failed probe is counted separately from a tunnel-dial failure.

The adaptive controller adjusts endpoint-local `PoolTarget` and `RetryInterval`, and coordinates peer-shared `SocketReceiveBuffer` and `SocketSendBuffer` updates over the authenticated runtime channel.

- Socket-buffer targets use twice the estimated bandwidth-delay product: `2 × max(receive throughput, send throughput) × RTT / 8`. A fresh RTT sample, a throughput sample interval of at least five seconds, and a directional rate of at least 256 kbit/s are required.
- Growth requires three consecutive observations at least 25% above the current buffer; reduction requires six consecutive observations at least 25% below it. Each growth step is capped at 25%; each reduction step is capped at 10%. Values stay within the configured adaptive bounds.
- Buffer growth is suppressed when either endpoint reports high CPU or memory pressure. Degraded network health suspends buffer changes. The default adaptive range is 64 KiB through 8 MiB; configure `min_socket_buffer_size` and `max_socket_buffer_size` under `[runtime]` on both peers. The two peers must use matching adaptive bounds.
- The controller keeps the operating-system default when a configured socket buffer is zero and the measured target does not justify overriding it. It does not force an OS-managed buffer down to an explicit value.
- Peer-shared updates use the authenticated prepare/commit/confirm exchange and run outside the pool supervisor. They are skipped until the peer capability handshake is ready. The peer-shared startup settings (`keepalive_period`, `heartbeat`, `so_rcvbuf`, `so_sndbuf`, and `mss`) should be aligned in both configurations, because the existing transaction mirrors the complete shared-settings snapshot.
- Socket-buffer values are updated in the runtime manager without restarting the tunnel process. Both endpoints track established TCP tunnel sockets and apply receive/send buffer changes to those sockets when a runtime snapshot arrives; newly created sockets continue to receive the latest values during connection setup. A socket that closes concurrently with an update may return a kernel error; the update continues for the remaining sockets and the closed connection is removed when its owner exits. Kernel buffer limits and accounting may cause the effective value to differ from the requested value.
- Keepalive and heartbeat are now eligible for conservative RTT-based adaptation. The controller uses the immutable startup values as lower bounds, requires three consecutive eligible samples before lengthening, and eight before recovering toward baseline. Keepalive targets use approximately `3 × RTT + 2 × RTT variation`; heartbeat targets use `4 × RTT + 2 × RTT variation`. Both remain within the configured `min_keepalive`/`max_keepalive` and `min_heartbeat`/`max_heartbeat` bounds. Invalid RTT samples do not change either timer.
- Timer changes are coordinated over the authenticated peer transaction, so the remote endpoint accepts the same shared values before the local runtime state is committed. Live TCP tunnel sockets receive updated keepalive periods; newly created sockets inherit the current value. The server control heartbeat ticker follows the updated heartbeat interval without restarting the tunnel.
- Keepalive and heartbeat are lengthened only when measured RTT warrants it and recover gradually after sustained lower RTT. MSS remains operator-controlled: RTT and throughput alone do not establish path MTU, so the controller does not infer or change MSS.

When `adaptive = false`, the controller makes no automatic changes, but telemetry collection remains active.

For TCP-MUX and WebSocket-MUX, protocol-v2 and protocol-v3 peers advertise the server's configured per-session stream capacity (`MuxCon`) during the authenticated capability handshake. The controller estimates aggregate pool utilization as active client streams divided by `PoolTarget × MuxCon`. It can then grow the session pool after sustained high utilization and shrink it after sustained low utilization. Severe-failure reductions require known peer capacity, low demand, and sufficient headroom in the remaining pool. With protocol-v1 peers, a missing capability, or an unknown capacity, MUX pool resizing remains disabled; retry adaptation continues.

The controller uses consecutive 10-second observations and a cooldown after every successful change:

- It does not adapt while network health is unknown. A recent valid RTT sample or a sufficiently large dial/probe counter window is required.
- Dial failure rates of at least 25% or RTT-probe failure rates of at least 50% count as degraded health. Both rates use a rolling six-sample (approximately 60-second) window and require at least two attempts, so sparse links are still measured without treating a single isolated event as a full window. RTT thresholds depend on profile: latency uses 300 ms RTT / 100 ms variation, balanced uses 500 ms / 200 ms, and throughput uses 750 ms / 300 ms.
- Two consecutive degraded observations increase the retry interval by 25%, bounded by policy. A non-MUX pool reduction requires three further consecutive severe observations after the previous successful change/cooldown: at least 50% dial failures across three or more attempts, or at least 75% RTT-probe failures across three or more attempts. A MUX severe-failure reduction additionally requires negotiated protocol-v2 or protocol-v3 peer capacity, demand at or below 0.2 requests/second, and projected utilization no greater than 25% after reducing the pool by one session.
- Pool growth requires three consecutive healthy high-pressure observations. Occupancy thresholds are 90% for latency, 80% for balanced, and 70% for throughput. Throughput profile lowers its threshold to 60% at an aggregate rate of 10 MiB/s or higher. Demand must be at least 0.5 requests/second unless pool occupancy reaches 95%.
- Pool reduction for low utilization requires six consecutive healthy observations with occupancy at or below 25% and demand at or below 0.2 requests/second.
- Six consecutive healthy observations allow the retry interval to decrease by 10%, bounded by policy. Every successful update resets the hysteresis counters and starts the configured cooldown.
- Client control-channel reconnect waits apply independent ±20% jitter to the current endpoint-local retry interval. Runtime retry-interval changes still reset an in-progress wait, and cancellation remains immediate. Jitter changes only the scheduled wait, not the configured or adaptive retry value.
- Outbound client TCP connect, WebSocket handshake, and DTLS handshake timeouts use the latest fresh RTT estimate: `max(configured timeout, 3 × RTT + 2 × RTT variation)`, capped at four times the configured timeout. Missing or stale RTT leaves the configured timeout unchanged. The local-service dial timeout is not modified by remote tunnel RTT.
- The client bounds the initial tunnel address/transport handshake with the same RTT-informed timeout (10 seconds when no positive dial timeout is configured). A peer that accepts a tunnel socket but does not complete this handshake is closed, releasing its pool slot.
- The client control channel is considered stalled after three consecutive RTT probes remain unanswered for 30 seconds each. It is then restarted through the existing lifecycle path. A successful RTT response resets the consecutive-miss counter; isolated delayed probes do not trigger a restart.
- Pool replacement after failed connection establishment is paced independently for each TCP, TCPMUX, UDP/DTLS, WS, and WSMUX client transport. Consecutive dial/handshake failures use exponential backoff from 1 second to a 30-second ceiling; when fresh RTT, retransmission, or packet-drop telemetry indicates network congestion, the wait is doubled up to 60 seconds. CPU and memory pressure suppress pool growth but do not independently extend network retry delays. Only one replacement worker is admitted per maintenance tick. A successfully established connection clears the accumulated backoff. Normal completion of an established non-multiplexed user session does not count as a failed dial. Initial pool creation and deliberate pool resizing are not delayed by this recovery gate.
- Recovery pacing is local to each Backhaul client process/transport. Separate VPS combinations remain independently recoverable; this does not coordinate or fail over between external VPS endpoints.

A first throughput sample establishes the byte-counter baseline and is not considered a valid rate. Invalid or stale RTT samples are not interpreted as zero latency. Directional throughput is recorded independently, while the current pool profile threshold uses aggregate throughput.

Periodic RTT sampling requires both peers to implement the probe-echo behavior. Mixed older/newer deployments may not produce valid RTT samples until both ends are upgraded; the tunnel data protocol is otherwise unchanged by these control-channel probes.

The client and server samplers record system-wide CPU utilization and memory usage, plus interval TCP retransmission and network-interface drop ratios where the operating system exposes those counters. Protocol-v3 servers publish their host snapshot to the authenticated client every 10 seconds. The client timestamps samples on receipt, expires them after 30 seconds without an update, and clears them when the peer control channel disconnects. Protocol-v1/v2 sessions retain local-only host telemetry. The first CPU/counter sample establishes a baseline; counter resets, zero-traffic windows, and unsupported platform APIs remain unknown rather than being reported as zero. TCP retransmission ratio uses the change in `RetransSegs` divided by the change in `OutSegs`; the interface drop ratio uses the change in incoming/outgoing drops divided by the change in packets sent/received. Both network ratios require at least 20 corresponding packets/segments in the interval before the controller uses them.

TCP retransmissions of at least 3% or interface drops of at least 1% count as degraded network health. Rates of at least 10% TCP retransmissions or 5% interface drops count as severe. Host CPU utilization of at least 85% or memory usage of at least 90% suppresses pool growth; host pressure alone does not trigger network retry backoff. The controller evaluates valid network-degradation signals from either endpoint and suppresses pool growth when either endpoint reports high CPU or memory pressure. These readings are system-wide and include other workloads and interfaces on each VPS, not just Backhaul. They are not process-specific measurements, end-to-end packet-loss measurements, or estimates of network-interface link capacity; those still require separate telemetry.

## Control-channel replacement and peer-session consistency

Control-channel recovery is independent of the established tunnel pool and listeners. Each authenticated control handler is bound to a monotonically increasing, process-local peer-session generation. Peer runtime messages are accepted only from the generation attached to that handler; messages already queued by an obsolete connection are rejected after replacement. Detaching an older handler cannot detach or clear the newer peer session. The generation is local coordination metadata and does not change the on-wire peer protocol or tunnel data framing.

Peer attach, detach, and inbound message processing are serialized so a replacement cannot interleave with a transaction or capability handshake from the previous session. Pending peer runtime transactions are failed or rolled back when the session changes. The next authenticated control session performs a fresh capability handshake before peer-shared runtime updates resume. Endpoint-local retry and pool settings remain local to each Backhaul process; this mechanism does not coordinate the user's separate VPS combinations.

## Operational checks

Run the test suite with the race detector and validate the static build before updating a deployed service:

```bash
go mod verify
go vet ./...
go test -race ./...
go build ./...
```

The CI workflow also cross-compiles Linux and macOS binaries for AMD64 and ARM64.

## Performance measurements

Run the pool and usage-merge benchmarks on the same host and Go toolchain when comparing changes:

```bash
go test ./internal/client/transport ./internal/web -run '^$' -bench . -benchmem -count=5
```

Record the Go version, operating system, architecture, CPU model, and benchmark output with each comparison. Compare repeated runs from the same machine; CI does not enforce absolute benchmark thresholds because shared runner performance is noisy.


## Recovery logs

Recovery lifecycle events are emitted through the configured Backhaul logger and written to standard output. Structured fields support filtering by `event` and `transport`:

- `control_channel_lost` and `control_channel_recovered`: independent control-channel replacement.
- `pool_dial_failed`: failed pool connection establishment, with consecutive failures, backoff, and remaining delay where available.
- `pool_recovery_reset`: a successful connection cleared prior recovery backoff.
- `adaptive_settings_updated`: the adaptive controller published a changed runtime snapshot.

The formatter sorts structured fields and quotes values. These events intentionally omit endpoint addresses, hostnames, ports, peer identifiers, tokens, certificates, and traffic payloads. Collect stdout using the service manager or container runtime used for the deployment; no separate monitoring dashboard is required.
