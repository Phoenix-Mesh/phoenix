#!/usr/bin/env bash
#
# Exercises deploy/mosquitto/gen-certs.sh and renew-server-cert.sh against a
# temporary directory. Run from the repository root.
set -euo pipefail

scripts=deploy/mosquitto
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
certs="$dir/certs"

covers() { # host-or-ip
    local opt=-checkhost
    if [[ "$1" =~ ^[0-9.]+$ ]]; then
        opt=-checkip
    fi
    [[ "$(openssl x509 -in "$certs/server.pem" -noout "$opt" "$1")" == *" does match "* ]]
}

fail() {
    echo "::error::$*"
    exit 1
}

"$scripts/gen-certs.sh" "$certs" 192.0.2.10 >/dev/null
ca_before=$(openssl x509 -in "$certs/ca.pem" -noout -fingerprint -sha256)
key_before=$(sha256sum < "$certs/server.key")

# Two addresses and a host name; the old address is dropped.
"$scripts/renew-server-cert.sh" "$certs" 198.51.100.7 203.0.113.5 broker.lan >/dev/null

openssl verify -CAfile "$certs/ca.pem" "$certs/server.pem" >/dev/null || fail "renewed certificate does not verify"
for host in 198.51.100.7 203.0.113.5 broker.lan; do
    covers "$host" || fail "$host not covered"
done
if covers 192.0.2.10; then
    fail "old address is still covered"
fi
ca_end=$(openssl x509 -in "$certs/ca.pem" -noout -enddate | cut -d= -f2)
server_end=$(openssl x509 -in "$certs/server.pem" -noout -enddate | cut -d= -f2)
[ "$(date -d "$server_end" +%s)" -le "$(date -d "$ca_end" +%s)" ] || fail "certificate outlives the CA"
[ "$(openssl x509 -in "$certs/ca.pem" -noout -fingerprint -sha256)" = "$ca_before" ] || fail "CA changed"
[ "$(sha256sum < "$certs/server.key")" = "$key_before" ] || fail "server key changed"
ls "$certs"/server.pem.*.bak >/dev/null 2>&1 || fail "no backup of the old certificate"
[ ! -e "$certs/ca.srl" ] || fail "serial file left in the certificate directory"

# The CA key may live elsewhere.
mv "$certs/ca.key" "$dir/ca.key"
if "$scripts/renew-server-cert.sh" "$certs" 192.0.2.20 >/dev/null 2>&1; then
    fail "renewed without a CA key"
fi
PHOENIX_CA_KEY="$dir/ca.key" "$scripts/renew-server-cert.sh" "$certs" 192.0.2.20 >/dev/null
covers 192.0.2.20 || fail "PHOENIX_CA_KEY renewal failed"

# A key from another CA is refused, and nothing is replaced.
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$dir/other.key" 2>/dev/null
before=$(sha256sum < "$certs/server.pem")
if PHOENIX_CA_KEY="$dir/other.key" "$scripts/renew-server-cert.sh" "$certs" 192.0.2.30 >/dev/null 2>&1; then
    fail "accepted a CA key that does not match ca.pem"
fi
[ "$(sha256sum < "$certs/server.pem")" = "$before" ] || fail "server.pem changed after a refused renewal"

# Without addresses it only reports.
[[ "$("$scripts/renew-server-cert.sh" "$certs")" == *"IPAddress:192.0.2.20"* ]] || fail "show mode does not list the address"

echo "Certificate scripts: OK"
