#!/usr/bin/env bash
#
# Re-issues the broker certificate for a new set of addresses, keeping the CA.
#
#   ./renew-server-cert.sh CERT_DIR                        show what the certificate covers
#   ./renew-server-cert.sh CERT_DIR BROKER_HOST [BROKER_HOST ...]
#
# Use it when the control node's address changes (a new Wi-Fi network, a new
# DHCP lease) or to add an address. BROKER_HOST is every name or IP address
# nodes use to reach the broker; the new certificate lists exactly these, so
# name the addresses you still use as well as the new one.
#
# CERT_DIR is the directory gen-certs.sh wrote. The CA (ca.pem) and the
# broker key (server.key) are kept, so agents keep trusting the broker and
# only need the new address. The old server.pem is kept as
# server.pem.<timestamp>.bak. Restart Mosquitto afterwards.
#
# Environment: PHOENIX_CA_KEY   the CA key, if it is not CERT_DIR/ca.key
#              PHOENIX_CERT_DAYS validity in days (default 825, never past
#                                the CA's own expiry)
set -euo pipefail

usage() {
    sed -n '3,20p' "$0" | sed 's/^# \{0,1\}//'
    exit 2
}

[ "$#" -ge 1 ] || usage
case $1 in -h | --help) usage ;; esac

dir=$1
shift

die() {
    echo "renew-server-cert: $*" >&2
    exit 1
}

matches() { # certificate host-or-ip
    local opt=-checkhost
    if [[ "$2" =~ ^[0-9.]+$ || "$2" == *:* ]]; then
        opt=-checkip
    fi
    [[ "$(openssl x509 -in "$1" -noout "$opt" "$2")" == *" does match "* ]]
}

covers() { # certificate
    openssl x509 -in "$1" -noout -ext subjectAltName 2>/dev/null |
        sed -n 's/^ *//; 2,$p' | tr -d ' ' | tr ',' '\n' | sed 's/^/  /'
}

[ -d "$dir" ] || die "$dir is not a directory"
[ -r "$dir/ca.pem" ] || die "$dir/ca.pem not found or not readable (try sudo)"

if [ "$#" -eq 0 ]; then
    [ -r "$dir/server.pem" ] || die "$dir/server.pem not found or not readable (try sudo)"
    echo "$dir/server.pem covers:"
    covers "$dir/server.pem"
    openssl x509 -in "$dir/server.pem" -noout -enddate | sed 's/^notAfter=/valid until: /'
    exit 0
fi

ca_key=${PHOENIX_CA_KEY:-$dir/ca.key}
days=${PHOENIX_CERT_DAYS:-825}

[ -r "$dir/server.key" ] || die "$dir/server.key not found or not readable (try sudo)"
[ -r "$ca_key" ] || die "CA key $ca_key not found or not readable (set PHOENIX_CA_KEY if it is kept elsewhere)"
[[ "$days" =~ ^[1-9][0-9]*$ ]] || die "PHOENIX_CERT_DAYS must be a positive number of days"

# A certificate must not outlive the CA that signed it.
ca_end=$(openssl x509 -in "$dir/ca.pem" -noout -enddate | cut -d= -f2)
# Whole days left, less one for a margin.
ca_days=$((($(date -d "$ca_end" +%s) - $(date +%s)) / 86400 - 1))
if [ "$ca_days" -lt 1 ]; then
    die "the CA expires on $ca_end; create a new one with gen-certs.sh and give agents the new ca.pem"
fi
if [ "$days" -gt "$ca_days" ]; then
    days=$ca_days
fi

if ! diff -q <(openssl x509 -in "$dir/ca.pem" -noout -pubkey) \
    <(openssl pkey -in "$ca_key" -pubout) >/dev/null; then
    die "$ca_key is not the key of $dir/ca.pem"
fi

san=""
for host in "$@"; do
    if [[ "$host" =~ ^[0-9.]+$ || "$host" == *:* ]]; then
        san="${san:+$san,}IP:$host"
    else
        san="${san:+$san,}DNS:$host"
    fi
done

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# Same extensions as gen-certs.sh.
printf '%s\n' "subjectAltName=$san" "extendedKeyUsage=serverAuth" \
    "keyUsage=critical,digitalSignature" > "$tmp/server.ext"
openssl req -new -key "$dir/server.key" -out "$tmp/server.csr" -subj "/CN=$1"
openssl x509 -req -in "$tmp/server.csr" -CA "$dir/ca.pem" -CAkey "$ca_key" \
    -CAserial "$tmp/ca.srl" -CAcreateserial -sha256 -days "$days" \
    -out "$tmp/server.pem" -extfile "$tmp/server.ext" 2>/dev/null

# Check the result before it replaces anything.
openssl verify -CAfile "$dir/ca.pem" "$tmp/server.pem" >/dev/null ||
    die "the new certificate does not verify against $dir/ca.pem"
for host in "$@"; do
    matches "$tmp/server.pem" "$host" || die "the new certificate does not cover $host"
done

if [ -e "$dir/server.pem" ]; then
    echo "Replacing $dir/server.pem, which covered:"
    covers "$dir/server.pem"
    backup="$dir/server.pem.$(date +%Y%m%d-%H%M%S).bak"
    cp -p "$dir/server.pem" "$backup"
    # Overwrite in place, so the file keeps its owner and mode.
    cat "$tmp/server.pem" > "$dir/server.pem"
    echo "Previous certificate saved as $backup"
else
    cp "$tmp/server.pem" "$dir/server.pem"
    chmod 644 "$dir/server.pem"
fi

echo "$dir/server.pem now covers:"
covers "$dir/server.pem"
openssl x509 -in "$dir/server.pem" -noout -enddate | sed 's/^notAfter=/valid until: /'
if [ "$ca_days" -lt 90 ]; then
    echo "Note: the CA itself expires on $ca_end. Before then, create a new one with" \
        "gen-certs.sh and give every agent the new ca.pem."
fi
cat <<EOF

Next:
  1. Restart the broker:  sudo systemctl restart mosquitto
  2. Point agents at the address they use, e.g. ssl://$1:8883.
     ca.pem, device ids, passwords and the enrollment token stay as they are.
  3. Start Core with -Dphoenix.advertiseAddress=<the address agents use>.
EOF
