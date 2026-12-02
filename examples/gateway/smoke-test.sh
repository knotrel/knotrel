#!/usr/bin/env bash
# Validates the gateway example end to end (roadmap 0.9.5, readiness
# criterion 7): TLS only, authentication required, operator and feeder
# credentials separated, Knotrel unreachable except through the gateway, and
# (ADR 0017, #185) the gateway-verified identity: client-supplied
# X-Knotrel-Auth-* headers never reach Knotrel, roles are enforced by Knotrel,
# probes included; through the console (#226) the operator's identity reaches
# Knotrel and other reserved headers are dropped. A second phase restarts
# Knotrel with KNOTREL_AUTH=none and checks the console API path.
#
#   examples/gateway/smoke-test.sh            # builds, starts, checks, stops
#   KEEP_RUNNING=1 examples/gateway/smoke-test.sh
set -euo pipefail
cd "$(dirname "$0")"
for dir in /usr/local/bin /opt/homebrew/bin /Applications/Docker.app/Contents/Resources/bin "$HOME/.docker/bin"; do
  [[ -d "$dir" && ":$PATH:" != *":$dir:"* ]] && PATH="$PATH:$dir"
done
./setup.sh
compose=(docker compose -f compose.yaml)
# Credentials go to curl in config files, never on its command line.
auth_dir="$(mktemp -d)"
echo_cid=""
cleanup() {
  rm -rf "$auth_dir"
  [[ -n "$echo_cid" ]] && docker rm -f "$echo_cid" >/dev/null 2>&1 || true
  if [[ "${KEEP_RUNNING:-0}" != "1" ]]; then
    "${compose[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

"${compose[@]}" up -d --build --wait

base=https://localhost:8443
ca=.generated/tls/ca.crt
read -r _ operator_pw < <(grep '^operator ' .generated/credentials)
read -r _ feeder_pw < <(grep '^feeder ' .generated/credentials)
(umask 077
 printf 'user = "operator:%s"\n' "$operator_pw" > "$auth_dir/operator"
 printf 'user = "feeder:%s"\n' "$feeder_pw" > "$auth_dir/feeder"
 printf 'user = "operator:wrong"\n' > "$auth_dir/wrong")
unset operator_pw feeder_pw
as_operator=(-K "$auth_dir/operator")
as_feeder=(-K "$auth_dir/feeder")
failures=0
check() {
  local name="$1" expected="$2" actual="$3"
  if [[ "$actual" == "$expected" ]]; then
    echo "PASS  $name ($actual)"
  else
    echo "FAIL  $name: expected $expected, got $actual"
    failures=$((failures + 1))
  fi
}
status() { curl -s -o /dev/null -w '%{http_code}' --cacert "$ca" "$@"; }
# Status and Knotrel error code ("-" when the body is not a Knotrel error, for
# example a gateway 401 page).
coded() {
  local reply
  reply="$(curl -s -w '\n%{http_code}' --cacert "$ca" "$@")"
  local code
  code="$(printf '%s' "$reply" | sed '$d' | grep -o '"code":"[a-z_]*"' | head -1 | cut -d'"' -f4)"
  printf '%s %s' "$(printf '%s' "$reply" | tail -n 1)" "${code:--}"
}

# Wait until the gateway answers.
for _ in $(seq 1 60); do
  [[ "$(status "${as_operator[@]}" "$base/health")" == "200" ]] && break
  sleep 1
done

check "health over TLS with operator credentials" 200 "$(status "${as_operator[@]}" "$base/health")"
check "no credentials refused" 401 "$(status "$base/v1/info")"
check "wrong password refused" 401 "$(status -K "$auth_dir/wrong" "$base/v1/info")"
check "operator reads /v1/info" 200 "$(status "${as_operator[@]}" "$base/v1/info")"
check "operator links two nodes" 200 "$(status "${as_operator[@]}" -H 'content-type: application/json' \
  -d '{"op":"link","source":"1","target":"2"}' "$base/v1/operations")"
connected="$(curl -s --cacert "$ca" "${as_operator[@]}" -H 'content-type: application/json' \
  -d '{"op":"connected","source":"1","target":"2"}' "$base/v1/operations")"
check "operator query answered by Knotrel" true "$(printf '%s' "$connected" | grep -o '"connected":true' | head -1 | cut -d: -f2)"
check "operator cannot use feeder routes" 401 "$(status "${as_operator[@]}" -H 'content-type: application/json' \
  -d '{}' "$base/v1/feeder/heartbeat")"
feeder_reply="$(curl -s -o /dev/null -w '%{http_code}' --cacert "$ca" "${as_feeder[@]}" \
  -H 'content-type: application/json' -d '{}' "$base/v1/feeder/heartbeat")"
# Knotrel itself answers (standalone mode refuses feeder routes with 409, or
# 422 for the empty body): not the gateway's 401.
if [[ "$feeder_reply" == "409" || "$feeder_reply" == "422" ]]; then
  echo "PASS  feeder credentials reach the feeder routes ($feeder_reply from Knotrel)"
else
  echo "FAIL  feeder credentials reach the feeder routes: got $feeder_reply"
  failures=$((failures + 1))
fi
check "feeder cannot use the operator API" 401 "$(status "${as_feeder[@]}" "$base/v1/info")"
check "feeder can read readiness" 200 "$(status "${as_feeder[@]}" "$base/ready")"
check "console UI for operators" 200 "$(status "${as_operator[@]}" "$base/")"
check "console UI refused without credentials" 401 "$(status "$base/")"

# Gateway-verified identity (KNOTREL_AUTH=gateway-identity).
check "Knotrel reports gateway identity" '"authentication":"gateway-identity"' \
  "$(curl -s --cacert "$ca" "${as_operator[@]}" "$base/v1/info" | grep -o '"authentication":"[a-z-]*"')"
check "Knotrel reports its rate limit" '"rate_limit":{"requests":6000,"per":"minute","burst":6000}' \
  "$(curl -s --cacert "$ca" "${as_operator[@]}" "$base/v1/info" | grep -o '"rate_limit":{[^}]*}')"
# Each forged value below would make Knotrel refuse the request if it arrived
# (malformed subject or tenant, unknown role, or a role set without the one the
# route needs), so a success proves the gateway overwrote it.
check "client identity headers overwritten (read)" 200 "$(status "${as_operator[@]}" \
  -H 'X-Knotrel-Auth-Subject:  forged' -H 'X-Knotrel-Auth-Roles: not-a-role' \
  -H 'X-Knotrel-Auth-Tenant: FORGED' "$base/v1/info")"
check "client identity headers overwritten (mutate)" 200 "$(status "${as_operator[@]}" \
  -H 'X-Knotrel-Auth-Roles: read' -H 'content-type: application/json' \
  -d '{"op":"link","source":"3","target":"4"}' "$base/v1/operations")"
check "client identity headers overwritten (probe)" 200 "$(status "${as_feeder[@]}" \
  -H 'X-Knotrel-Auth-Roles: read' "$base/ready")"
check "client identity headers overwritten (metrics)" 200 "$(status "${as_operator[@]}" \
  -H 'X-Knotrel-Auth-Subject: forged' -H 'X-Knotrel-Auth-Subject: twice' "$base/metrics")"
# KNOTREL_AUDIT=changes: the operator's mutations are audited under the
# identity the gateway verified, never under a client-supplied one.
audit_lines="$("${compose[@]}" logs --no-log-prefix knotrel 2>&1 | grep '"target":"knotrel::audit"' || true)"
check "audit records the operator's mutation" present "$(printf '%s\n' "$audit_lines" | \
  grep '"action":"mutate"' | grep -q '"actor":"operator"' && echo present || echo absent)"
check "audit never names a forged subject" absent "$(printf '%s\n' "$audit_lines" | \
  grep -q 'forged' && echo present || echo absent)"
check "other reserved identity header fails closed in Knotrel" "401 unauthenticated" \
  "$(coded "${as_operator[@]}" -H 'X-Knotrel-Auth-Groups: admin' "$base/v1/info")"
# Inside the shared namespace (where only trusted processes run), Knotrel
# itself enforces roles: the feeder's role set lacks read, and a probe needs an
# identity.
check "feeder identity has no read role in Knotrel" "403 forbidden" \
  "$("${compose[@]}" exec -T knotrel bash -c "exec 3<>/dev/tcp/127.0.0.1/9080 && printf 'GET /v1/info HTTP/1.1\\r\\nHost: localhost\\r\\nX-Knotrel-Auth-Subject: feeder\\r\\nX-Knotrel-Auth-Roles: feeder-control,feeder-data,import,probe\\r\\nConnection: close\\r\\n\\r\\n' >&3 && cat <&3" | \
     awk 'NR==1 {status=$2} /"code"/ {match($0, /"code":"[a-z_]*"/); code=substr($0, RSTART+8, RLENGTH-9)} END {print status, code}')"
check "probe without identity refused by Knotrel" "401 unauthenticated" \
  "$("${compose[@]}" exec -T knotrel bash -c "exec 3<>/dev/tcp/127.0.0.1/9080 && printf 'GET /health HTTP/1.1\\r\\nHost: localhost\\r\\nConnection: close\\r\\n\\r\\n' >&3 && cat <&3" | \
     awk 'NR==1 {status=$2} /"code"/ {match($0, /"code":"[a-z_]*"/); code=substr($0, RSTART+8, RLENGTH-9)} END {print status, code}')"
# Through the console (#226): the gateway sets the operator's identity on the
# console location and the console relays exactly the three identity headers.
check "console API carries the operator's identity" 200 "$(status "${as_operator[@]}" "$base/api/v1/stats")"
check "console graph list with the operator's tenant" 200 "$(status "${as_operator[@]}" "$base/api/v1/graphs")"
check "console: client identity headers overwritten" 200 "$(status "${as_operator[@]}" \
  -H 'X-Knotrel-Auth-Subject:  forged' -H 'X-Knotrel-Auth-Roles: not-a-role' \
  -H 'X-Knotrel-Auth-Tenant: FORGED' "$base/api/v1/stats")"
check "console refuses graph creation (read-only), forged roles or not" 405 "$(status "${as_operator[@]}" \
  -H 'X-Knotrel-Auth-Roles: graph-admin' -H 'content-type: application/json' -d '{}' "$base/api/v1/graphs")"
check "console drops other reserved identity headers" 200 "$(status "${as_operator[@]}" \
  -H 'X-Knotrel-Auth-Groups: admin' "$base/api/v1/stats")"
check "plain HTTP on the TLS port refused" 400 "$(curl -s -o /dev/null -w '%{http_code}' "http://localhost:8443/health")"
# Negotiated protocol, with OpenSSL (some curl builds cannot do TLS 1.3).
negotiated() {
  openssl s_client -connect localhost:8443 -servername localhost -CAfile "$ca" "$1" </dev/null 2>/dev/null |
    grep -Eo 'Protocol *: *TLSv1\.[0-9]|New, TLSv1\.[0-9]' | grep -Eo 'TLSv1\.[0-9]' | head -1
}
check "TLS 1.2 accepted" TLSv1.2 "$(negotiated -tls1_2)"
check "TLS 1.3 accepted" TLSv1.3 "$(negotiated -tls1_3)"
# Older versions: a client probe cannot prove a refusal (current clients
# refuse TLS 1.0/1.1 themselves), so the gateway's effective configuration is
# checked instead.
check "gateway allows only TLS 1.2 and 1.3" "ssl_protocols TLSv1.2 TLSv1.3;" \
  "$("${compose[@]}" exec -T gateway nginx -T -c /etc/knotrel-gateway/nginx.conf 2>/dev/null | grep -o 'ssl_protocols[^;]*;' | sort -u | tr -s ' ')"
check "CA key not present in the gateway" absent \
  "$("${compose[@]}" exec -T gateway sh -c 'ls /etc/knotrel-gateway/tls/ca.key >/dev/null 2>&1 && echo present || echo absent')"
if curl -s -o /dev/null --max-time 3 "http://127.0.0.1:9080/health"; then
  echo "FAIL  Knotrel not reachable from the host"
  failures=$((failures + 1))
else
  echo "PASS  Knotrel not reachable from the host"
fi
network="$(docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}' "$("${compose[@]}" ps -q knotrel)")"
gateway_image="$(docker inspect -f '{{.Config.Image}}' "$("${compose[@]}" ps -q gateway)")"
if docker run --rm --network "$network" --entrypoint wget "$gateway_image" -q -T 3 -O /dev/null \
  "http://knotrel:9080/health" >/dev/null 2>&1; then
  echo "FAIL  Knotrel not reachable from another container on the network"
  failures=$((failures + 1))
else
  echo "PASS  Knotrel not reachable from another container on the network"
fi
if docker run --rm --network "$network" --entrypoint wget "$gateway_image" -q -T 3 -O /dev/null \
  --header 'Host: localhost' "http://knotrel:8080/healthz" >/dev/null 2>&1; then
  echo "FAIL  console not reachable from another container on the network"
  failures=$((failures + 1))
else
  echo "PASS  console not reachable from another container on the network"
fi

# What reaches the upstream through gateway and console, observed directly: an
# nginx in the shared namespace answers with the X-Knotrel-Auth-* headers it
# received (a joined value if one arrived twice), and the console is recreated
# to use it as its upstream. Whatever identity the client sends, forged or
# duplicated, only the gateway's identity for the operator arrives.
knotrel_cid="$("${compose[@]}" ps -q knotrel)"
console_image="$(docker inspect -f '{{.Config.Image}}' "$("${compose[@]}" ps -q console)")"
echo_conf='pid /tmp/echo.pid;
error_log /dev/stderr;
events {}
http {
    access_log off;
    client_body_temp_path /tmp/echo-body;
    proxy_temp_path /tmp/echo-proxy;
    fastcgi_temp_path /tmp/echo-fastcgi;
    uwsgi_temp_path /tmp/echo-uwsgi;
    scgi_temp_path /tmp/echo-scgi;
    server {
        listen 127.0.0.1:9090;
        location / {
            default_type text/plain;
            return 200 "subject=[$http_x_knotrel_auth_subject] tenant=[$http_x_knotrel_auth_tenant] roles=[$http_x_knotrel_auth_roles] groups=[$http_x_knotrel_auth_groups]";
        }
    }
}'
echo_cid="$(docker run -d --rm --network "container:$knotrel_cid" --read-only --tmpfs /tmp \
  --cap-drop ALL --security-opt no-new-privileges:true -e ECHO_CONF="$echo_conf" --entrypoint sh "$console_image" \
  -c 'printf "%s\n" "$ECHO_CONF" > /tmp/echo.conf && exec nginx -c /tmp/echo.conf -g "daemon off;"')"
KNOTREL_EXAMPLE_CONSOLE_UPSTREAM=http://127.0.0.1:9090 "${compose[@]}" up -d --wait --no-deps --force-recreate console
gateway_identity='subject=[operator] tenant=[example] roles=[read,inspect,mutate,metrics,probe] groups=[]'
for _ in $(seq 1 60); do
  [[ "$(curl -s --cacert "$ca" "${as_operator[@]}" "$base/api/v1/info")" == subject=* ]] && break
  sleep 1
done
check "upstream gets the gateway's identity (no client headers)" "$gateway_identity" \
  "$(curl -s --cacert "$ca" "${as_operator[@]}" "$base/api/v1/info")"
check "upstream gets the gateway's identity (forged client values)" "$gateway_identity" \
  "$(curl -s --cacert "$ca" "${as_operator[@]}" -H 'X-Knotrel-Auth-Subject: forged' \
     -H 'X-Knotrel-Auth-Tenant: other' -H 'X-Knotrel-Auth-Roles: graph-admin,tenant-admin' \
     -H 'X-Knotrel-Auth-Groups: admin' "$base/api/v1/graphs")"
check "upstream gets the gateway's identity (duplicated client values)" "$gateway_identity" \
  "$(curl -s --cacert "$ca" "${as_operator[@]}" -H 'X-Knotrel-Auth-Subject: forged' -H 'X-Knotrel-Auth-Subject: twice' \
     -H 'X-Knotrel-Auth-Roles: graph-admin' -H 'X-Knotrel-Auth-Roles: tenant-admin' \
     -H 'X-Knotrel-Auth-Tenant: a' -H 'X-Knotrel-Auth-Tenant: b' "$base/api/health")"
docker rm -f "$echo_cid" >/dev/null 2>&1 || true
"${compose[@]}" up -d --wait --no-deps --force-recreate console

# Second phase: without the extension, the console API path works and Knotrel
# ignores identity headers.
KNOTREL_EXAMPLE_AUTH=none KNOTREL_EXAMPLE_RATE_LIMIT=off KNOTREL_EXAMPLE_AUDIT=off \
  "${compose[@]}" up -d --wait --force-recreate
for _ in $(seq 1 60); do
  [[ "$(status "${as_operator[@]}" "$base/health")" == "200" ]] && break
  sleep 1
done
check "no authentication field without the extension" "" \
  "$(curl -s --cacert "$ca" "${as_operator[@]}" "$base/v1/info" | grep -o '"authentication"')"
check "no rate limit without the extension" "" \
  "$(curl -s --cacert "$ca" "${as_operator[@]}" "$base/v1/info" | grep -o '"rate_limit"')"
check "identity headers ignored without the extension" 200 "$(status "${as_operator[@]}" \
  -H 'X-Knotrel-Auth-Groups: admin' "$base/v1/info")"
check "console API through the gateway" 200 "$(status "${as_operator[@]}" "$base/api/v1/stats")"

if [[ "$failures" -gt 0 ]]; then
  echo "$failures check(s) failed"
  "${compose[@]}" logs --tail 50 gateway || true
  exit 1
fi
echo "all gateway checks passed"
