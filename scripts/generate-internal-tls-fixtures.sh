#!/usr/bin/env bash
# Generates the throwaway certificates of the internal mutual TLS tests
# (ADR 0033, ADR 0034) into crates/knotrel-server/tests/fixtures/internal-tls.
#
# Needs OpenSSL 3.4 or later (for -not_before/-not_after). Every
# certificate is valid for 100 years except n1-expired; the CA keys are
# deleted after signing. The certificates protect nothing: never use them
# outside tests.
set -euo pipefail

out="$(cd "$(dirname "$0")/.." && pwd)/crates/knotrel-server/tests/fixtures/internal-tls"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir -p "$out"
rm -f "$out"/*.pem

days=36500
serial=1000

ca() { # name, subject
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
    -keyout "$work/$1-key.pem" -out "$out/$1.pem" -days "$days" -subj "/CN=$2" \
    -addext basicConstraints=critical,CA:TRUE \
    -addext keyUsage=critical,keyCertSign,cRLSign 2>/dev/null
}

# leaf NAME CA SUBJECT "EXTENSIONS" [KEYKIND] [extra x509 options...]
leaf() {
  local name=$1 issuer=$2 subject=$3 ext=$4 kind=${5:-ec}
  shift 5
  serial=$((serial + 1))
  if [ "$kind" = rsa1024 ]; then
    openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:1024 -out "$out/$name-key.pem" 2>/dev/null
  else
    openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$out/$name-key.pem"
  fi
  openssl req -new -key "$out/$name-key.pem" -subj "$subject" -out "$work/$name.csr"
  printf '%b\n' "$ext" >"$work/$name.ext"
  openssl x509 -req -in "$work/$name.csr" -CA "$out/$issuer.pem" -CAkey "$work/$issuer-key.pem" \
    -set_serial "$serial" -extfile "$work/$name.ext" -out "$out/$name.pem" "$@" 2>/dev/null
}

both='basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth'
org='/O=knotrel-test'

ca ca "Knotrel test internal CA"
ca ca2 "Knotrel test internal CA 2"
ca other "Untrusted test CA"

leaf n1 ca "$org" "$both\nsubjectAltName=DNS:n1.knotrel.test" ec -days "$days"
leaf n1-rotated ca "$org" "$both\nsubjectAltName=DNS:n1.knotrel.test" ec -days "$days"
leaf n1-alt ca "$org" "$both\nsubjectAltName=DNS:n1.knotrel.test,DNS:n1-alt.knotrel.test" ec -days "$days"
leaf n2 ca "$org" "$both\nsubjectAltName=DNS:n2.knotrel.test" ec -days "$days"
leaf n2-rotated ca "$org" "$both\nsubjectAltName=DNS:n2.knotrel.test" ec -days "$days"
leaf n3 ca "$org" "$both\nsubjectAltName=DNS:n3.knotrel.test" ec -days "$days"
leaf n1-n2 ca "$org" "$both\nsubjectAltName=DNS:n1.knotrel.test,DNS:n2.knotrel.test" ec -days "$days"
leaf wildcard ca "$org" "$both\nsubjectAltName=DNS:*.knotrel.test" ec -days "$days"
leaf wildcard-label ca "$org" "$both\nsubjectAltName=DNS:*.test" ec -days "$days"
leaf wildcard-extra ca "$org" "$both\nsubjectAltName=DNS:n1.knotrel.test,DNS:*.other.test" ec -days "$days"
leaf cn-only ca "/CN=n1.knotrel.test" "$both" ec -days "$days"
leaf n1-expired ca "$org" "$both\nsubjectAltName=DNS:n1.knotrel.test" ec \
  -not_before 20200101000000Z -not_after 20210101000000Z
leaf n1-server-only ca "$org" \
  'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:n1.knotrel.test' \
  ec -days "$days"
leaf n1-untrusted other "$org" "$both\nsubjectAltName=DNS:n1.knotrel.test" ec -days "$days"
leaf n1-ca2 ca2 "$org" "$both\nsubjectAltName=DNS:n1.knotrel.test" ec -days "$days"
leaf ip ca "$org" "$both\nsubjectAltName=IP:127.0.0.1" ec -days "$days"
leaf n1-rsa1024 ca "$org" "$both\nsubjectAltName=DNS:n1.knotrel.test" rsa1024 -days "$days"

cat "$out/ca.pem" "$out/ca2.pem" >"$out/ca-bundle.pem"
echo "fixtures written to $out"
