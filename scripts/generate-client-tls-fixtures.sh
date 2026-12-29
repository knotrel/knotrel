#!/usr/bin/env bash
# Generates the throwaway client certificates of the client certificate tests
# (ADR 0055) into crates/knotrel-server/tests/fixtures/client-tls. The JSON
# maps beside them are written by hand.
#
# Needs OpenSSL 3.4 or later (for -not_before/-not_after). Every certificate
# is valid for 100 years except feeder-expired; the CA keys are deleted after
# signing. The certificates protect nothing: never use them outside tests.
set -euo pipefail

out="$(cd "$(dirname "$0")/.." && pwd)/crates/knotrel-server/tests/fixtures/client-tls"
work="$(mktemp -d)"
trap 'rm -rf "${work:?}"' EXIT
mkdir -p "$out"

days=36500
serial=2000

ca() { # name, subject
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
    -keyout "$work/$1-key.pem" -out "$out/$1.pem" -days "$days" -subj "/CN=$2" \
    -addext basicConstraints=critical,CA:TRUE \
    -addext keyUsage=critical,keyCertSign,cRLSign 2>/dev/null
}

# leaf NAME CA USAGE NAMES [extra x509 options...]; without extra options the
# certificate is valid for $days. NAMES is a subjectAltName, or empty.
leaf() {
  local name=$1 issuer=$2 usage=$3 names=$4
  shift 4
  [ $# -gt 0 ] || set -- -days "$days"
  serial=$((serial + 1))
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$out/$name-key.pem"
  openssl req -new -key "$out/$name-key.pem" -subj "/CN=reports.example.org" -out "$work/$name.csr"
  {
    echo "basicConstraints=critical,CA:FALSE"
    echo "keyUsage=critical,digitalSignature"
    echo "extendedKeyUsage=$usage"
    [ -z "$names" ] || echo "subjectAltName=$names"
  } >"$work/$name.ext"
  openssl x509 -req -in "$work/$name.csr" -CA "$out/$issuer.pem" -CAkey "$work/$issuer-key.pem" \
    -set_serial "$serial" -extfile "$work/$name.ext" -out "$out/$name.pem" "$@" 2>/dev/null
}

feeder=URI:spiffe://example.org/feeder/orders
reports=DNS:reports.example.org

ca ca "Knotrel test client CA"
ca ca2 "Knotrel test client CA 2"
ca other "Untrusted test CA"

leaf feeder ca clientAuth "$feeder"
leaf feeder-renewed ca clientAuth "$feeder"
leaf feeder-ca2 ca2 clientAuth "$feeder"
leaf feeder-untrusted other clientAuth "$feeder"
leaf feeder-server-only ca serverAuth "$feeder"
leaf feeder-expired ca clientAuth "$feeder" -not_before 20200101000000Z -not_after 20210101000000Z
leaf reports ca clientAuth DNS:Reports.Example.ORG
leaf admin ca clientAuth DNS:admin.example.org
leaf probe ca clientAuth DNS:probe.example.org
leaf two-identities ca clientAuth "$reports,$feeder"
leaf two-uris ca clientAuth "$feeder,URI:https://example.org/other"
leaf unknown ca clientAuth DNS:unknown.example.org
leaf wildcard ca clientAuth 'DNS:*.example.org'
leaf cn-only ca clientAuth ""

cat "$out/ca.pem" "$out/ca2.pem" >"$out/ca-bundle.pem"
echo "fixtures written to $out"
