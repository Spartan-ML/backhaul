#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="/etc/backhaul"
INSTANCES="$ROOT/instances"
BIN="/usr/local/bin/backhaul"
CTL="/usr/local/sbin/backhaulctl"
LIB="/usr/local/lib/backhaul"
UNIT="/etc/systemd/system/backhaul@.service"
PKI="$LIB/generate-pki.sh"

fail() { printf 'Error: %s\n' "$*" >&2; exit 1; }
need_root() { [[ $EUID -eq 0 ]] || fail "Run as root."; }
valid_name() { [[ "$1" =~ ^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$ ]]; }
instance_dir() {
  valid_name "$1" || fail "Invalid instance name. Use 1-32 letters, numbers, _ or -."
  printf '%s/%s' "$INSTANCES" "$1"
}
prompt() {
  local __var="$1" label="$2" default="${3:-}" value
  if [[ -n "$default" ]]; then
    read -r -p "$label [$default]: " value
    value="${value:-$default}"
  else
    read -r -p "$label: " value
  fi
  printf -v "$__var" '%s' "$value"
}
choose_transport() {
  local value
  read -r -p "Transport (tcp/tcpmux/ws/wss/wsmux/wssmux/udp) [tcp]: " value
  value="${value:-tcp}"
  case "$value" in tcp|tcpmux|ws|wss|wsmux|wssmux|udp) ;; *) fail "Unsupported transport: $value" ;; esac
  printf '%s' "$value"
}
check_control_port() {
  local bind="$1" transport="$2" port="${1##*:}" proto="tcp"
  [[ "$transport" == "udp" ]] && proto="udp"
  if command -v ss >/dev/null 2>&1; then
    if { if [[ "$proto" == "udp" ]]; then ss -H -lnu; else ss -H -lnt; fi; } 2>/dev/null | awk -v suffix=":$port" '$4 ~ (suffix "$") { found=1 } END { exit !found }'; then
      fail "The $proto control port $port is already in use. Choose another port."
    fi
  fi
}
write_runtime() {
  cat >> "$1" <<'RUNTIME'

[runtime]
adaptive = true
profile = "balanced"
min_pool_target = 1
max_pool_target = 16
min_retry_interval = 1
max_retry_interval = 300
min_keepalive = 10
max_keepalive = 300
min_heartbeat = 5
max_heartbeat = 120
min_socket_buffer_size = 65536
max_socket_buffer_size = 8388608
cooldown = 15
RUNTIME
}
service_exists() { [[ -f "$UNIT" && -x "$BIN" ]]; }
list_instances() {
  [[ -d "$INSTANCES" ]] || return 0
  for d in "$INSTANCES"/*; do
    [[ -d "$d" && -f "$d/config.toml" ]] || continue
    printf '%-20s ' "${d##*/}"
    systemctl is-active "backhaul@${d##*/}.service" 2>/dev/null || true
  done
}
make_bundle() {
  local d="$1" endpoint="$2" transport="$3" server_name="$4" token="$5" out="$1/client-enrollment"
  mkdir -p "$out/pki"
  install -m 0644 "$d/pki/ca.crt" "$out/pki/ca.crt"
  install -m 0644 "$d/pki/client.crt" "$out/pki/client.crt"
  install -m 0600 "$d/pki/client.key" "$out/pki/client.key"
  printf "BACKHAUL_TOKEN='%s'\n" "$token" > "$out/environment"
  chmod 0600 "$out/environment"
  cat > "$out/config.toml" <<EOF
[client]
remote_addr = "$endpoint"
transport = "$transport"
token_env = "BACKHAUL_TOKEN"
tls_cert = "$ROOT/instances/__INSTANCE__/pki/client.crt"
tls_key = "$ROOT/instances/__INSTANCE__/pki/client.key"
tls_ca = "$ROOT/instances/__INSTANCE__/pki/ca.crt"
tls_server_name = "$server_name"
connection_pool = 8
retry_interval = 3
keepalive_period = 75
heartbeat = 40
dial_timeout = 10
log_level = "info"
apply_host_tuning = false
web_port = 0
EOF
  write_runtime "$out/config.toml"
  tar -czf "$d/client-enrollment.tar.gz" -C "$out" config.toml environment pki
  chmod 0600 "$d/client-enrollment.tar.gz"
  rm -rf "$out"
  printf '\nCLIENT ENROLLMENT BUNDLE (Base64; paste this on the client VPS):\n'
  base64 -w 0 "$d/client-enrollment.tar.gz"
  printf '\n\n'
  rm -f "$d/pki/client.key"
  rm -f "$d/client-enrollment.tar.gz"
}
add_server() {
  local name="$1" d host bind transport endpoint endpoint_default token mappings mapping
  prompt host "Public DNS name or IP (certificate identity)"
  [[ -n "$host" ]] || fail "A public hostname/IP is required."
  prompt bind "Server bind address" "0.0.0.0:3080"
  [[ "$bind" =~ ^[^[:space:]]+:[0-9]{1,5}$ ]] || fail "Bind address must be host:port."
  transport="$(choose_transport)"
  check_control_port "$bind" "$transport"
  endpoint_default="$host:${bind##*:}"
  [[ "$host" == *:* ]] && endpoint_default="[$host]:${bind##*:}"
  prompt endpoint "Client connection endpoint (public-host:port)" "$endpoint_default"
  [[ "$endpoint" =~ ^[^[:space:]]+:[0-9]{1,5}$ ]] || fail "Endpoint must be host:port."
  prompt mappings "Forwarded listener mappings, comma-separated (blank for none)" ""
  token="$(openssl rand -hex 48)"
  d="$(instance_dir "$name")"
  mkdir -p "$d/pki"
  chmod 0700 "$d" "$d/pki"
  "$PKI" "$d/pki" "$host"
  printf "BACKHAUL_TOKEN='%s'\n" "$token" > "$d/environment"
  chmod 0600 "$d/environment"
  cat > "$d/config.toml" <<EOF
[server]
bind_addr = "$bind"
transport = "$transport"
token_env = "BACKHAUL_TOKEN"
tls_cert = "$d/pki/server.crt"
tls_key = "$d/pki/server.key"
tls_client_ca = "$d/pki/ca.crt"
keepalive_period = 75
heartbeat = 40
channel_size = 2048
log_level = "info"
apply_host_tuning = false
web_port = 0
ports = [
EOF
  if [[ -n "$mappings" ]]; then
    IFS=',' read -ra items <<< "$mappings"
    for mapping in "${items[@]}"; do
      mapping="$(printf '%s' "$mapping" | xargs)"
      [[ -n "$mapping" ]] || continue
      mapping="${mapping//\\/\\\\}"
      mapping="${mapping//\"/\\\"}"
      printf '  "%s",\n' "$mapping" >> "$d/config.toml"
    done
  fi
  printf ']\n' >> "$d/config.toml"
  write_runtime "$d/config.toml"
  make_bundle "$d" "$endpoint" "$transport" "$host" "$token"
  systemctl enable --now "backhaul@$name.service"
  printf '\nServer instance %s created and started.\n' "$name"
  printf 'The CA private key remains at %s/pki/ca.key. Do not copy it.\n' "$d"
}
add_client() {
  local name="$1" d tmp encoded
  d="$(instance_dir "$name")"
  [[ ! -e "$d" ]] || fail "Instance already exists: $name"
  printf 'Paste the complete single-line Base64 enrollment bundle, then press Enter:\n'
  IFS= read -r encoded
  [[ -n "$encoded" ]] || fail "No enrollment bundle supplied."
  tmp="$(mktemp -d)"
  trap 'rm -rf "$tmp"' RETURN
  printf '%s' "$encoded" | base64 -d > "$tmp/bundle.tar.gz" || fail "Invalid Base64 enrollment bundle."
  python3 - "$tmp/bundle.tar.gz" <<'PY'
import sys,tarfile
p=sys.argv[1]
with tarfile.open(p,"r:gz") as t:
    names=set(t.getnames())
    required={"config.toml","environment","pki","pki/ca.crt","pki/client.crt","pki/client.key"}
    if not required.issubset(names): raise SystemExit("Enrollment archive is missing required files.")
    for m in t.getmembers():
        if m.name.startswith("/") or ".." in m.name.split("/") or not (m.isfile() or m.isdir()):
            raise SystemExit("Unsafe path or archive entry in enrollment bundle.")
PY
  mkdir -p "$d"
  tar -xzf "$tmp/bundle.tar.gz" -C "$d" --no-same-owner
  chmod 0700 "$d" "$d/pki"
  chmod 0600 "$d/environment" "$d/pki/client.key"
  sed -i "s/__INSTANCE__/$name/g" "$d/config.toml"
  chmod 0644 "$d/config.toml" "$d/pki/ca.crt" "$d/pki/client.crt"
  rm -rf "$tmp"
  trap - RETURN
  systemctl enable --now "backhaul@$name.service"
  printf 'Client instance %s created and started.\n' "$name"
}
add_instance() {
  need_root
  service_exists || fail "Install Backhaul first: bash install.sh"
  local name role
  prompt name "Instance name"
  valid_name "$name" || fail "Invalid instance name."
  [[ ! -e "$(instance_dir "$name")" ]] || fail "Instance already exists."
  read -r -p "Role (server/client) [server]: " role
  role="${role:-server}"
  case "$role" in server) add_server "$name" ;; client) add_client "$name" ;; *) fail "Role must be server or client." ;; esac
}
remove_instance() {
  need_root
  local name d
  name="${1:-}"; [[ -n "$name" ]] || fail "Usage: backhaulctl remove <name>"
  d="$(instance_dir "$name")"
  [[ -d "$d" ]] || fail "No such instance: $name"
  read -r -p "Remove instance '$name' and its Backhaul files? [y/N] " answer
  [[ "$answer" == [yY] ]] || exit 0
  systemctl disable --now "backhaul@$name.service" 2>/dev/null || true
  rm -rf -- "$d"
  printf 'Removed instance %s. Other instances were not changed.\n' "$name"
}
update_binary() {
  need_root
  local arch asset tmp api backup name d
  local -a urls active
  case "$(uname -m)" in x86_64|amd64) asset=backhaul_linux_amd64.tar.gz ;; aarch64|arm64) asset=backhaul_linux_arm64.tar.gz ;; *) fail "Unsupported architecture." ;; esac
  tmp="$(mktemp -d)"
  api="$tmp/release.json"
  curl -fsSL https://api.github.com/repos/Spartan-ML/backhaul/releases/latest -o "$api" || fail "Cannot fetch release metadata."
  mapfile -t urls < <(python3 - "$api" "$asset" <<'PY'
import json,sys
d=json.load(open(sys.argv[1])); a={x["name"]:x["browser_download_url"] for x in d.get("assets",[])}
print(a.get(sys.argv[2],"")); print(a.get("checksums.txt",""))
PY
)
  [[ -n "${urls[0]:-}" && -n "${urls[1]:-}" ]] || fail "Release assets missing."
  curl -fsSL "${urls[0]}" -o "$tmp/$asset"
  curl -fsSL "${urls[1]}" -o "$tmp/checksums.txt"
  (cd "$tmp" && grep -E "[[:space:]]${asset//./\\.}$" checksums.txt | sha256sum -c --status) || fail "Checksum verification failed."
  tar -xzf "$tmp/$asset" -C "$tmp"
  [[ -x "$tmp/backhaul" ]] || fail "Archive missing executable."
  backup="$BIN.backhaul-backup-$(date +%s)"
  cp -a "$BIN" "$backup"
  install -m 0755 "$tmp/backhaul" "$BIN.new"
  mv -f "$BIN.new" "$BIN"
  for d in "$INSTANCES"/*; do
    [[ -d "$d" ]] || continue
    name="${d##*/}"
    if systemctl is-active --quiet "backhaul@$name.service"; then
      active+=("$name")
      if ! systemctl restart "backhaul@$name.service"; then
        install -m 0755 "$backup" "$BIN.rollback"
        mv -f "$BIN.rollback" "$BIN"
        for rollback_name in "${active[@]}"; do
          systemctl restart "backhaul@$rollback_name.service" 2>/dev/null || true
        done
        rm -f "$backup"
        rm -rf "$tmp"
        fail "An instance failed to restart. The previous binary was restored."
      fi
    fi
  done
  rm -f "$backup"
  printf 'Updated Backhaul binary: '; "$BIN" -v
  rm -rf "$tmp"
}
backup_all() {
  need_root
  local dest
  mkdir -p "$ROOT/backups"
  dest="$ROOT/backups/backhaul-$(date -u +%Y%m%dT%H%M%SZ).tar.gz"
  tar -czf "$dest" -C "$ROOT" instances
  chmod 0600 "$dest"
  printf 'Backup created: %s\nProtect this archive: it contains private keys and tokens.\n' "$dest"
}
doctor() {
  printf 'Backhaul binary: '
  if [[ -x "$BIN" ]]; then "$BIN" -v; else printf 'missing\n'; fi
  printf 'systemd template: '
  [[ -f "$UNIT" ]] && printf 'present\n' || printf 'missing\n'
  printf 'Instance directory: %s\n' "$INSTANCES"
  list_instances
  printf '\nListening sockets (for port-conflict diagnosis):\n'
  command -v ss >/dev/null && ss -lntup || true
  printf '\nNo firewall or certificate changes are made by doctor.\n'
}
uninstall_all() {
  need_root
  printf 'This removes Backhaul-managed instances, binary, manager and systemd unit. It does not modify UFW/nftables, 3x-ui, Xray, ACME or other certificates.\n'
  read -r -p "Type UNINSTALL to continue: " answer
  [[ "$answer" == UNINSTALL ]] || exit 0
  for d in "$INSTANCES"/*; do
    [[ -d "$d" ]] || continue
    name="${d##*/}"
    systemctl disable --now "backhaul@$name.service" 2>/dev/null || true
  done
  rm -f "$UNIT"
  systemctl daemon-reload
  rm -f "$BIN" "$CTL"
  rm -rf "$LIB"
  rm -rf "$INSTANCES" "$ROOT/backups"
  rmdir "$ROOT" 2>/dev/null || true
  printf 'Backhaul-managed files removed. Unrelated services and firewall rules were left unchanged.\n'
}
usage() {
  cat <<'HELP'
Backhaul manager

  backhaulctl add                 Add a server or enroll a client instance
  backhaulctl list                List configured instances
  backhaulctl status [name]       Show service status
  backhaulctl start <name>        Start an instance
  backhaulctl stop <name>         Stop an instance
  backhaulctl restart <name>      Restart an instance
  backhaulctl logs <name>         Follow instance logs
  backhaulctl remove <name>       Remove one instance only
  backhaulctl update              Update the shared binary (verified release checksum)
  backhaulctl backup              Back up instance configs and credentials
  backhaulctl doctor              Read-only diagnostics
  backhaulctl uninstall           Remove all Backhaul-managed files
HELP
}
cmd="${1:-help}"; shift || true
case "$cmd" in
  add) add_instance ;;
  list) list_instances ;;
  status) if [[ -n "${1:-}" ]]; then valid_name "$1" || fail "Invalid instance name."; systemctl status "backhaul@$1.service" --no-pager; else list_instances; fi ;;
  start|stop|restart|logs) need_root; [[ -n "${1:-}" ]] || fail "Usage: backhaulctl $cmd <name>"; valid_name "$1" || fail "Invalid instance name."; case "$cmd" in logs) journalctl -u "backhaul@$1.service" -f ;; *) systemctl "$cmd" "backhaul@$1.service" ;; esac ;;
  remove) remove_instance "${1:-}" ;;
  update) update_binary ;;
  backup) backup_all ;;
  doctor) doctor ;;
  uninstall) uninstall_all ;;
  help|-h|--help) usage ;;
  *) usage; fail "Unknown command: $cmd" ;;
esac
