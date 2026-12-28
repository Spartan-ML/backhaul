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

The `accept_udp` option is supported only with `transport = "tcp"`. The `proxy_protocol` option is supported with `tcp`, `tcpmux`, `wsmux`, and `wssmux`. Unsupported combinations are rejected during configuration validation instead of being silently ignored.

## Operational checks

Run the test suite with the race detector and validate the static build before updating a deployed service:

```bash
go mod verify
go vet ./...
go test -race ./...
go build ./...
```

The CI workflow also cross-compiles Linux and macOS binaries for AMD64 and ARM64.
