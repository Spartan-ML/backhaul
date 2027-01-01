#!/usr/bin/env bash
set -euo pipefail

if [[ "$#" -ne 2 ]]; then
  echo "Usage: $0 <output-directory> <server-DNS-name-or-IP>" >&2
  exit 2
fi

out_dir="$1"
server_name="$2"

is_ipv4() {
  local -a octets
  local octet
  IFS='.' read -r -a octets <<< "$1"
  [[ "${#octets[@]}" -eq 4 ]] || return 1
  for octet in "${octets[@]}"; do
    [[ "$octet" =~ ^[0-9]{1,3}$ ]] || return 1
    [[ "${#octet}" -eq 1 || "$octet" != 0* ]] || return 1
    (( 10#$octet <= 255 )) || return 1
  done
}

is_dns_name() {
  local -a labels
  local label
  [[ "${#1}" -le 253 && "$1" != .* && "$1" != *. && "$1" != *..* ]] || return 1
  IFS='.' read -r -a labels <<< "$1"
  for label in "${labels[@]}"; do
    [[ "${#label}" -ge 1 && "${#label}" -le 63 ]] || return 1
    [[ "$label" =~ ^[A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?$ ]] || return 1
  done
}

if [[ "$server_name" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  if ! is_ipv4 "$server_name"; then
    echo "IPv4 address must contain four canonical octets between 0 and 255." >&2
    exit 2
  fi
  san="IP:$server_name"
elif [[ "$server_name" == *:* && "$server_name" =~ ^[0-9A-Fa-f:.]+$ ]]; then
  san="IP:$server_name"
elif [[ "$server_name" =~ ^[A-Za-z0-9.-]+$ ]]; then
  if ! is_dns_name "$server_name"; then
    echo "DNS name must use labels of 1-63 characters, without leading or trailing hyphens, and be at most 253 characters." >&2
    exit 2
  fi
  san="DNS:$server_name"
else
  echo "Server identity must be a DNS name, IPv4 address, or IPv6 address." >&2
  exit 2
fi

mkdir -p "$out_dir"
for name in ca.key ca.crt server.key server.crt client.key client.crt; do
  if [[ -e "$out_dir/$name" ]]; then
    echo "Refusing to overwrite existing PKI material: $out_dir/$name" >&2
    exit 1
  fi
done

umask 077
tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT

openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$tmp_dir/ca.key"
openssl req -new -x509 -sha256 -key "$tmp_dir/ca.key" -days 3650 \
  -subj "/CN=Backhaul Private CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -out "$tmp_dir/ca.crt"

openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$tmp_dir/server.key"
openssl req -new -sha256 -key "$tmp_dir/server.key" -subj "/CN=$server_name" \
  -out "$tmp_dir/server.csr"

cat > "$tmp_dir/server.ext" <<EOF
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=serverAuth
subjectAltName=$san
EOF

openssl x509 -req -sha256 -in "$tmp_dir/server.csr" \
  -CA "$tmp_dir/ca.crt" -CAkey "$tmp_dir/ca.key" -CAcreateserial \
  -days 825 -extfile "$tmp_dir/server.ext" -out "$tmp_dir/server.crt"

openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$tmp_dir/client.key"
openssl req -new -sha256 -key "$tmp_dir/client.key" -subj "/CN=Backhaul Tunnel Client" \
  -out "$tmp_dir/client.csr"

cat > "$tmp_dir/client.ext" <<EOF
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=clientAuth
EOF

openssl x509 -req -sha256 -in "$tmp_dir/client.csr" \
  -CA "$tmp_dir/ca.crt" -CAkey "$tmp_dir/ca.key" -CAserial "$tmp_dir/ca.srl" \
  -days 825 -extfile "$tmp_dir/client.ext" -out "$tmp_dir/client.crt"

install -m 0600 "$tmp_dir/ca.key" "$out_dir/ca.key"
install -m 0600 "$tmp_dir/server.key" "$out_dir/server.key"
install -m 0600 "$tmp_dir/client.key" "$out_dir/client.key"
install -m 0644 "$tmp_dir/ca.crt" "$out_dir/ca.crt"
install -m 0644 "$tmp_dir/server.crt" "$out_dir/server.crt"
install -m 0644 "$tmp_dir/client.crt" "$out_dir/client.crt"

echo "Created Backhaul CA, server identity, and client identity in: $out_dir"
echo "Keep ca.key protected on the server (mode 0600). Never include it in a client enrollment bundle or copy it to the client VPS."
echo "Server files: server.crt, server.key, ca.crt"
echo "Client files: client.crt, client.key, ca.crt"
