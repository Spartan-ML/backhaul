# Operations and monitoring

## Monitoring interface

The monitoring HTTP interface binds to the configured loopback address (\x60127.0.0.1:<web_port>\x60). It is not intended to be exposed directly to the public network. Use an authenticated local management channel or a separately secured reverse proxy if remote access is required.

The interface exposes:

- \x60GET /\x60: the monitoring dashboard.
- \x60GET /stats\x60: host and tunnel statistics. Network throughput is measured over a one-second sample interval.
- \x60GET /healthz\x60: a lightweight liveness response (\x60{"status":"ok"}\x60).
- \x60GET /data\x60: per-port traffic totals, available only when \x60sniffer = true\x60.

Non-GET requests are rejected. The health endpoint checks whether the local monitoring handler is responsive; it does not prove that the peer tunnel is connected. Check the reported tunnel status separately.

Set \x60web_port = 0\x60 to disable the HTTP interface. Usage accounting remains active when \x60sniffer = true\x60; it is persisted by the transport lifecycle worker without opening an HTTP listener.

## Traffic accounting

When \x60sniffer = true\x60, per-port counters are accumulated in memory and flushed every 15 seconds. A final flush is attempted during normal shutdown and configuration reload.

The usage file is written using a temporary file in the destination directory, synced, and renamed into place. This prevents readers from observing a partially written JSON file. Newly written usage files use mode \x600600\x60.

Pending counters are retained in memory until the atomic write succeeds. A failed write is logged and retried on the next flush; it does not clear the unsaved counters. Ensure the configured \x60sniffer_log\x60 directory exists and is writable by the Backhaul service account.

Traffic totals are cumulative across restarts. Existing valid JSON data is loaded at startup and merged with new counters. If the existing file is malformed or unreadable, Backhaul logs the failure and does not overwrite it, so an operator can recover the file instead of losing its contents.

## Operational checks

Run the test suite with the race detector and validate the static build before updating a deployed service:

\x60\x60\x60bash
go mod verify
go vet ./...
go test -race ./...
go build ./...
\x60\x60\x60

The CI workflow also cross-compiles Linux and macOS binaries for AMD64 and ARM64.
