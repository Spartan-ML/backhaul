# Security and deployment

Backhaul now requires authenticated encryption for every tunnel transport. Existing plaintext configurations are intentionally rejected; configure both peers and restart them together.

## Security controls

- TCP and TCP multiplexing use TLS 1.3 with mutual certificate authentication.
- WebSocket and WebSocket multiplexing are TLS-only. The legacy `ws` and `wsmux` names are retained for configuration compatibility, but they no longer create plaintext WebSocket connections.
- UDP tunnels use Pion DTLS 1.2 with mutual certificate authentication. The UDP application's initial shared-secret message is carried inside the encrypted DTLS association. The server caps concurrent authenticated DTLS associations at 256, caps local UDP peer flows at 256, and bounds per-association payload queues.
- Every mode also requires a shared application token between 32 and 1024 bytes. The token is compared without ordinary data-dependent string comparison and is never written to logs.
- Server and client pprof endpoints and the monitoring web interface bind to loopback. Set `web_port = 0` to disable the monitoring server.

This protects traffic between the two Backhaul peers and authenticates both peers. A TLS-terminating CDN or HTTP reverse proxy breaks this end-to-end client-certificate identity: use direct connections or a transparent Layer-4 TCP/UDP pass-through when end-to-end mTLS/DTLS is required. Backhaul does not currently implement a separate mTLS re-origination trust model for TLS-terminating proxies. It also does not disguise the protocol, prevent blocking, prevent denial-of-service against the VPS, or turn Backhaul into a full-device VPN. The service ports published by the server remain exposed according to their bind addresses and firewall rules.

## Create the private CA and peer certificates

For manual provisioning, run the generator on a trusted administration machine. The managed installer instead generates the CA on the Backhaul server and keeps the CA private key in that instance's protected PKI directory:

```bash
./scripts/generate-pki.sh ./pki tunnel.example.net
```

It creates:

- `ca.crt`: CA certificate distributed to both peers.
- `ca.key`: CA private key; keep offline and never copy it to either VPS.
- `server.crt` and `server.key`: server identity.
- `client.crt` and `client.key`: client identity.

The server certificate includes a DNS SAN for the supplied hostname, or an IP SAN when an IP address is supplied. The name in `tls_server_name` must match the certificate SAN.

Provision the server with `server.crt`, `server.key`, and `ca.crt`. Provision the client with `client.crt`, `client.key`, and `ca.crt`. Keep the private key files readable only by the Backhaul service account.

## Configure the application token

Generate one strong token and set the same value in the environment of both processes:

```bash
openssl rand -base64 48
export BACKHAUL_TOKEN='paste-the-generated-value-here'
```

Use `token_env = "BACKHAUL_TOKEN"` in both TOML files. Do not commit the token or place it in source control. A literal `token` setting is also supported, but an environment variable or secret manager is preferred. Do not set both `token` and `token_env`.

## Example configs

Start with [examples/server.toml](examples/server.toml) and [examples/client.toml](examples/client.toml). They use TCP. To use UDP, set `transport = "udp"` on both peers; the rest of the certificate and token settings remain the same. For WebSocket modes, select the same mode on both ends; configure a valid server certificate name and TLS CA as usual.

The client connects outbound to the server. The server's `ports` entries define the local ports exposed to users and the remote destinations reached through the client.

## Certificate rotation

For routine leaf-certificate rotation, issue new server and client certificates from the existing CA, atomically replace the files, and restart both peers. The application loads certificates at startup; it does not hot-reload them.

For CA rotation, use an overlap period: distribute a CA bundle containing both the old and new CA certificates to both peers, restart them, issue and deploy the new leaf certificates, verify both directions, then remove the old CA certificate from the trust bundles and restart again. Never distribute the CA private key.

## Host tuning

No system-wide sysctl or file-descriptor changes are made by default. Optional Linux host tuning can be enabled explicitly with `apply_host_tuning = true` in the active role section. It is best-effort, uses conservative buffer/backlog values, and only raises the process soft descriptor limit to the existing hard limit. The legacy `skip_optz` setting is deprecated and has no effect.

## Operational notes

- Allow the configured TCP control/tunnel port on the server. UDP mode also needs the corresponding UDP port open for DTLS.
- Use firewall rules to limit access to the server's tunnel port to expected client addresses where possible.
- Keep public application ports separate from the private tunnel control port.
- Monitoring and pprof are loopback-only; use an SSH tunnel for local diagnostics rather than exposing them publicly.
- Backhaul does not implement certificate revocation. Remove a compromised peer by rotating the CA or replace the trust material on both peers and restart them.
