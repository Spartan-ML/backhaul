#!/usr/bin/env bash
set -Eeuo pipefail

REPO="Spartan-ML/backhaul"
BIN="/usr/local/bin/backhaul"
CTL="/usr/local/sbin/backhaulctl"
LIB="/usr/local/lib/backhaul"
UNIT="/etc/systemd/system/backhaul@.service"
TMP=""
RAW_BASE=""

fail() { printf 'Error: %s\\n' "$*" >&2; exit 1; }
cleanup() { [[ -z "${TMP:-}" ]] || rm -rf -- "$TMP"; }
trap cleanup EXIT

[[ $EUID -eq 0 ]] || fail "Run as root: sudo bash install.sh"
command -v systemctl >/dev/null || fail "systemd is required."
command -v curl >/dev/null || fail "curl is required."
command -v python3 >/dev/null || fail "python3 is required."
command -v sha256sum >/dev/null || fail "sha256sum is required."
command -v openssl >/dev/null || fail "openssl is required for certificate provisioning."
command -v tar >/dev/null || fail "tar is required."

arch="$(uname -m)"
case "$arch" in
  x86_64|amd64) asset="backhaul_linux_amd64.tar.gz" ;;
  aarch64|arm64) asset="backhaul_linux_arm64.tar.gz" ;;
  *) fail "Unsupported architecture: $arch" ;;
esac

TMP="$(mktemp -d)"
api="$TMP/release.json"
printf 'Fetching latest Backhaul release metadata...\\n'
curl --fail --silent --show-error --location "https://api.github.com/repos/$REPO/releases/latest" -o "$api" || fail "Cannot access the GitHub release API. If the repository is private, make it public before using this installer."

readarray -t metadata < <(python3 - "$api" "$asset" <<'PY'
import json,sys
d=json.load(open(sys.argv[1]))
assets={a["name"]:a["browser_download_url"] for a in d.get("assets",[])}
print(d.get("tag_name",""))
for n in (sys.argv[2],"checksums.txt"):
    print(assets.get(n,""))
PY
)
[[ ${#metadata[@]} -eq 3 && -n "${metadata[0]}" ]] || fail "Latest release metadata is invalid."
tag="${metadata[0]}"
[[ "$tag" =~ ^v[0-9]+\\.[0-9]+\\.[0-9]+([.-][0-9A-Za-z.-]+)?$ ]] || fail "Latest release has an invalid version tag: $tag"
[[ -n "${metadata[1]}" && -n "${metadata[2]}" ]] || fail "Release $tag is missing $asset or checksums.txt."
RAW_BASE="https://raw.githubusercontent.com/$REPO/$tag"

curl --fail --silent --show-error --location "${metadata[1]}" -o "$TMP/$asset"
curl --fail --silent --show-error --location "${metadata[2]}" -o "$TMP/checksums.txt"
(
  cd "$TMP"
  grep -E "[[:space:]]${asset//./\\\\.}$" checksums.txt | sha256sum --check --status
) || fail "Release checksum verification failed."

mkdir -p /usr/local/bin /usr/local/sbin "$LIB" /etc/backhaul/instances /etc/backhaul/backups
tar -xzf "$TMP/$asset" -C "$TMP"
[[ -f "$TMP/backhaul" ]] || fail "Release archive does not contain the backhaul executable."
install -m 0755 "$TMP/backhaul" "$BIN.new"
mv -f "$BIN.new" "$BIN"

curl --fail --silent --show-error --location "$RAW_BASE/scripts/backhaulctl.sh" -o "$TMP/backhaulctl"
curl --fail --silent --show-error --location "$RAW_BASE/scripts/generate-pki.sh" -o "$TMP/generate-pki.sh"
bash -n "$TMP/backhaulctl"
bash -n "$TMP/generate-pki.sh"
install -m 0750 "$TMP/backhaulctl" "$CTL"
install -m 0750 "$TMP/generate-pki.sh" "$LIB/generate-pki.sh"

cat > "$UNIT" <<'UNITFILE'
[Unit]
Description=Backhaul tunnel instance %i
Wants=network-online.target
After=network-online.target
ConditionPathExists=/etc/backhaul/instances/%i/config.toml

[Service]
Type=simple
User=root
Group=root
WorkingDirectory=/etc/backhaul/instances/%i
EnvironmentFile=/etc/backhaul/instances/%i/environment
ExecStart=/usr/local/bin/backhaul -c /etc/backhaul/instances/%i/config.toml
Restart=on-failure
RestartSec=3
LimitNOFILE=1048576
UMask=0077

[Install]
WantedBy=multi-user.target
UNITFILE

chmod 0644 "$UNIT"
systemctl daemon-reload
printf '\\nBackhaul %s installed: ' "$tag"
"$BIN" -v
printf 'Manager: backhaulctl\\n'
printf 'Create your first tunnel: backhaulctl add\\n'
printf 'Documentation: https://github.com/%s#installation\\n' "$REPO"
