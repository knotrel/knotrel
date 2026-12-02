#!/usr/bin/env bash
# Smoke-tests a knotrel-console image against a real knotrel-server container.
#
#   scripts/smoke-container.sh <console-image> <server-image> [<dist-dir>]
#
# With <dist-dir>, also checks that the image serves byte-identical assets
# (for example the files of the released static archive).
set -euo pipefail
# Checks pipe a producer into grep. Under pipefail, `grep -q` would exit at the first match and
# the producer (docker logs, curl) could die of SIGPIPE, failing a check whose line was found;
# a plain grep reads all its input, so only its own status decides.

console_image="$1"
server_image="$2"
dist_dir="${3:-}"
suffix="$$-$RANDOM"
network="knotrel-console-smoke-$suffix"
server="knotrel-smoke-server-$suffix"
console="knotrel-smoke-console-$suffix"
auth_server="knotrel-smoke-auth-server-$suffix"
auth_console="knotrel-smoke-auth-console-$suffix"
default_auth_console="knotrel-smoke-default-auth-console-$suffix"
echo_upstream="knotrel-smoke-echo-$suffix"
echo_off_console="knotrel-smoke-echo-off-console-$suffix"
echo_on_console="knotrel-smoke-echo-on-console-$suffix"
port="${SMOKE_PORT:-17381}"
auth_port="$((port + 1))"
base="http://127.0.0.1:$port"
auth_base="http://127.0.0.1:$auth_port"
default_auth_base="http://127.0.0.1:$((port + 2))"
echo_off_base="http://127.0.0.1:$((port + 3))"
echo_on_base="http://127.0.0.1:$((port + 4))"

cleanup() {
    docker rm -f "$console" "$server" "$auth_console" "$auth_server" "$default_auth_console" \
        "$echo_upstream" "$echo_off_console" "$echo_on_console" >/dev/null 2>&1 || true
    docker network rm "$network" >/dev/null 2>&1 || true
}
trap cleanup EXIT

pass() { echo "ok - $*"; }
fail() {
    echo "FAIL - $*" >&2
    docker logs "$console" >&2 2>/dev/null || true
    exit 1
}
# status <curl args...>: prints the HTTP status only.
status() { curl -s -o /dev/null -w '%{http_code}' "$@"; }
header() { curl -s -D - -o /dev/null "${@:2}" | tr -d '\r' | awk -v h="$1" 'tolower($1) == tolower(h)":" { $1 = ""; sub(/^ /, ""); print }'; }

docker network create "$network" >/dev/null
docker run -d --name "$server" --network "$network" --network-alias knotrel \
    -e KNOTREL_MODE=standalone -e KNOTREL_TOPOLOGY_LIFECYCLE=true \
    -e KNOTREL_INSPECTION=true -e KNOTREL_METRICS_ENABLED=true \
    --read-only --cap-drop ALL "$server_image" >/dev/null
docker run -d --name "$console" --network "$network" -p "127.0.0.1:$port:8080" \
    -e KNOTREL_CONSOLE_UPSTREAM=http://knotrel:8080 -e KNOTREL_CONSOLE_SERVER_LABEL="smoke server" \
    --read-only --tmpfs /tmp --cap-drop ALL --security-opt no-new-privileges:true \
    "$console_image" >/dev/null

for _ in $(seq 1 100); do
    if [[ "$(status "$base/api/health")" == 200 ]]; then break; fi
    sleep 0.2
done
[[ "$(status "$base/api/health")" == 200 ]] || fail "console did not reach the server"
pass "console started read-only and reached the server"

curl -sf "$base/" | grep '<div id="root">' >/dev/null || fail "index.html"
[[ "$(header content-security-policy "$base/")" == *"frame-ancestors 'none'"* ]] || fail "CSP header"
asset="$(curl -sf "$base/" | grep -o 'assets/[^"]*\.js' | head -n 1)"
[[ "$(status "$base/$asset")" == 200 ]] || fail "asset $asset"
[[ "$(header cache-control "$base/$asset")" == *immutable* ]] || fail "asset caching"
pass "static console, assets and security headers"

[[ "$(curl -sf "$base/console-config.json")" == '{"serverLabel":"smoke server","deployment":"container"}' ]] || fail "console-config.json"
curl -sf "$base/api/v1/info" | grep '"topology_lifecycle":true' >/dev/null || fail "info"
op() { curl -s -X POST -H 'content-type: application/json' -H "origin: $base" -H 'sec-fetch-site: same-origin' -d "$1" "$base/api/v1/operations"; }
[[ "$(op '{"op":"link","source":"1","target":"18446744073709551615"}')" == '{"result":"changed","changed":true}' ]] || fail "link"
[[ "$(op '{"op":"connected","source":"18446744073709551615","target":"1"}')" == '{"result":"connected","connected":true}' ]] || fail "connected"
[[ "$(header x-knotrel-state-version -X POST -H 'content-type: application/json' -d '{"op":"connected","source":"1","target":"18446744073709551615"}' "$base/api/v1/operations")" == 1 ]] || fail "version header"
[[ "$(op '{"op":"link","source":"2","target":"2"}')" == *'"code":"self_loop"'* ]] || fail "server error passthrough"
curl -sf "$base/api/v1/nodes?limit=1" | grep '"next_after":"18446744073709551615"\|"node":"1"' >/dev/null || fail "node listing"
curl -sf "$base/api/v1/nodes/18446744073709551615/edges" | grep '"neighbor":"1"' >/dev/null || fail "incident listing"
curl -sf "$base/api/v1/edges" | grep '"source":"1"' >/dev/null || fail "edge listing"
[[ "$(status "$base/api/v1/nodes/999")" == 404 ]] || fail "unknown node passes through"
[[ "$(header x-knotrel-console-proxy "$base/api/v1/nodes/999")" == "" ]] || fail "server 404 is not a gateway answer"
# Consume the full metrics response: grep -q can close the pipe early and
# make curl fail under pipefail even when the expected metric is present.
# A few short retries absorb a slow first scrape on shared CI runners; a real
# failure prints the status and the start of the response for diagnosis.
metrics_ok=false
for _ in 1 2 3 4 5; do
    if curl -sf "$base/api/metrics" | grep '^knotrel_http_requests_total' >/dev/null; then
        metrics_ok=true
        break
    fi
    sleep 1
done
if [[ "$metrics_ok" != true ]]; then
    echo "metrics: HTTP $(status "$base/api/metrics")" >&2
    curl -s "$base/api/metrics" | head -n 20 >&2 || true
    fail "metrics forwarded"
fi
big_batch="$(python3 -c 'import json;print(json.dumps({"operations":[{"op":"connected","source":"1","target":"18446744073709551615"}]*1024}))')"
[[ "$(status -X POST -H 'content-type: application/json' --data-binary "$big_batch" "$base/api/v1/batch")" == 200 ]] || fail "full batch accepted"
pass "API forwarding with exact IDs, version headers and server errors"
pass "inspection routes, batch (1 MiB limit) and metrics forwarded"

# Graph resources (server 1.3): only GET of the list and of one graph is
# forwarded. The graph is created directly on the server, from inside its
# container: the console never forwards POST /v1/graphs.
# server_request <container> <method> <path> [<extra header lines>] [<body>]:
# one raw HTTP/1.1 exchange with the server on its own loopback.
server_request() {
    docker exec "$1" bash -c 'exec 3<>/dev/tcp/127.0.0.1/8080 &&
        printf "%s %s HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: %s\r\n%sConnection: close\r\n\r\n%s" \
            "$1" "$2" "${#4}" "$3" "$4" >&3 && cat <&3' _ "$2" "$3" "${4:-}" "${5:-}"
}
graph_id="$(server_request "$server" POST /v1/graphs '' '{"name":"smoke"}' | grep -o '"id":"g_[0-9a-f-]*"' | cut -d'"' -f4)"
[[ -n "$graph_id" ]] || fail "graph created on the server"
curl -sf "$base/api/v1/graphs?limit=1" | grep "\"id\":\"$graph_id\"" >/dev/null || fail "graph list forwarded with its paging parameters"
curl -sf "$base/api/v1/graphs/$graph_id" | grep '"object":"graph"' >/dev/null || fail "graph resource forwarded"
[[ "$(status "$base/api/v1/graphs/g_00000000-0000-4000-8000-000000000000")" == 404 ]] || fail "unknown graph passes through"
[[ "$(header x-knotrel-console-proxy "$base/api/v1/graphs/g_00000000-0000-4000-8000-000000000000")" == "" ]] || fail "server graph 404 is not a gateway answer"
[[ "$(status -X POST -H 'content-type: application/json' -d '{}' "$base/api/v1/graphs")" == 405 ]] || fail "graph creation not forwarded"
[[ "$(header x-knotrel-console-proxy -X POST -H 'content-type: application/json' -d '{}' "$base/api/v1/graphs")" == rejected ]] || fail "graph creation refused by the gateway"
[[ "$(status -X PATCH -H 'content-type: application/merge-patch+json' -d '{"name":"x"}' "$base/api/v1/graphs/$graph_id")" == 405 ]] || fail "graph change not forwarded"
[[ "$(status -X DELETE "$base/api/v1/graphs/$graph_id")" == 405 ]] || fail "graph deletion not forwarded"
[[ "$(header x-knotrel-console-proxy "$base/api/v1/graphs/$graph_id/nodes")" == rejected ]] || fail "path below a graph rejected"
[[ "$(header x-knotrel-console-proxy "$base/api/v1/graphs/default")" == rejected ]] || fail "malformed graph identifier rejected"
server_request "$server" GET "/v1/graphs/$graph_id" | grep '"name":"smoke"' >/dev/null || fail "graph unchanged after refused PATCH and DELETE"
pass "graph resources: GET list and GET one forwarded; POST, PATCH, DELETE and subpaths refused"

# Gateway-verified identity (KNOTREL_AUTH=gateway-identity): a second server
# and a console with KNOTREL_CONSOLE_FORWARD_GATEWAY_IDENTITY=on. That console
# relays exactly X-Knotrel-Auth-Subject, -Tenant and -Roles (as the
# authenticating gateway in front of it set them) and drops any other header
# with the reserved prefix, which Knotrel would refuse with 401.
docker run -d --name "$auth_server" --network "$network" --network-alias knotrel-auth \
    -e KNOTREL_MODE=standalone -e KNOTREL_AUTH=gateway-identity \
    --read-only --cap-drop ALL "$server_image" >/dev/null
docker run -d --name "$auth_console" --network "$network" -p "127.0.0.1:$auth_port:8080" \
    -e KNOTREL_CONSOLE_UPSTREAM=http://knotrel-auth:8080 -e KNOTREL_CONSOLE_FORWARD_GATEWAY_IDENTITY=on \
    --read-only --tmpfs /tmp --cap-drop ALL --security-opt no-new-privileges:true \
    "$console_image" >/dev/null
probe=(-H 'X-Knotrel-Auth-Subject: smoke' -H 'X-Knotrel-Auth-Roles: probe')
for _ in $(seq 1 100); do
    if [[ "$(status "${probe[@]}" "$auth_base/api/health")" == 200 ]]; then break; fi
    sleep 0.2
done
[[ "$(status "${probe[@]}" "$auth_base/api/health")" == 200 ]] || fail "identity forwarded to a gateway-identity server (probe)"
reader=(-H 'X-Knotrel-Auth-Subject: smoke operator' -H 'X-Knotrel-Auth-Roles: read,inspect')
[[ "$(curl -s "$auth_base/api/v1/info")" == *'"code":"unauthenticated"'* ]] || fail "request without identity refused by Knotrel (401)"
[[ "$(status "$auth_base/api/v1/info")" == 401 ]] || fail "401 status passed through"
[[ "$(header x-knotrel-console-proxy "$auth_base/api/v1/info")" == "" ]] || fail "401 is Knotrel's answer, not the gateway's"
curl -sf "${reader[@]}" "$auth_base/api/v1/info" | grep '"authentication":"gateway-identity"' >/dev/null || fail "subject and roles forwarded"
[[ "$(curl -s "${probe[@]}" "$auth_base/api/v1/info")" == *'"code":"forbidden"'* ]] || fail "roles value forwarded unchanged (403 without read)"
[[ "$(status "${reader[@]}" "$auth_base/api/v1/graphs")" == 403 ]] || fail "graph list refused without a tenant"
[[ "$(status "${reader[@]}" -H 'X-Knotrel-Auth-Tenant: smoke' "$auth_base/api/v1/graphs")" == 200 ]] || fail "tenant forwarded"
[[ "$(status "${reader[@]}" -H 'X-Knotrel-Auth-Groups: admin' -H 'X-Knotrel-Auth-Debug: 1' "$auth_base/api/v1/info")" == 200 ]] || fail "other X-Knotrel-Auth-* headers not forwarded"
[[ "$(status "${reader[@]}" -H 'X-Knotrel-Auth-Groups: admin' -H 'X-Knotrel-Auth-Tenant: smoke' "$auth_base/api/v1/graphs")" == 200 ]] || fail "other X-Knotrel-Auth-* headers not forwarded (graphs)"
[[ "$(status "${reader[@]}" -H 'content-type: application/json' -d '{"op":"link","source":"1","target":"2"}' "$auth_base/api/v1/operations")" == 403 ]] || fail "mutation refused without the mutate role"
pass "identity: exactly Subject, Tenant and Roles forwarded; other X-Knotrel-Auth-* headers dropped; 401/403 from Knotrel passed through"

# Default configuration (relay off): no client identity reaches Knotrel. A
# console with the default settings in front of the gateway-identity server
# turns even a complete, valid identity into Knotrel's own 401.
docker run -d --name "$default_auth_console" --network "$network" -p "127.0.0.1:$((port + 2)):8080" \
    -e KNOTREL_CONSOLE_UPSTREAM=http://knotrel-auth:8080 \
    --read-only --tmpfs /tmp --cap-drop ALL --security-opt no-new-privileges:true \
    "$console_image" >/dev/null
for _ in $(seq 1 100); do
    if [[ "$(status "$default_auth_base/healthz")" == 200 ]]; then break; fi
    sleep 0.2
done
docker logs "$default_auth_console" 2>&1 | grep 'gateway identity relay: off' >/dev/null || fail "relay off by default (startup log)"
full=(-H 'X-Knotrel-Auth-Subject: smoke operator' -H 'X-Knotrel-Auth-Roles: read,inspect,probe' -H 'X-Knotrel-Auth-Tenant: smoke')
[[ "$(curl -s "${full[@]}" "$default_auth_base/api/v1/info")" == *'"code":"unauthenticated"'* ]] || fail "default console: identity not relayed (401 from Knotrel)"
[[ "$(status "${full[@]}" "$default_auth_base/api/health")" == 401 ]] || fail "default console: probe identity not relayed"
[[ "$(status "${full[@]}" "$default_auth_base/api/v1/graphs")" == 401 ]] || fail "default console: tenant identity not relayed"

# What the upstream receives, observed directly: an nginx that answers every
# request with the X-Knotrel-Auth-* headers it got (a joined value if a header
# arrived twice) stands in for Knotrel behind two consoles, relay off and on.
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
        listen 8080;
        location / {
            default_type text/plain;
            return 200 "subject=[$http_x_knotrel_auth_subject] tenant=[$http_x_knotrel_auth_tenant] roles=[$http_x_knotrel_auth_roles] groups=[$http_x_knotrel_auth_groups] debug=[$http_x_knotrel_auth_debug]";
        }
    }
}'
docker run -d --name "$echo_upstream" --network "$network" --network-alias identity-echo \
    --read-only --tmpfs /tmp --cap-drop ALL --security-opt no-new-privileges:true \
    -e ECHO_CONF="$echo_conf" --entrypoint sh "$console_image" \
    -c 'printf "%s\n" "$ECHO_CONF" > /tmp/echo.conf && exec nginx -c /tmp/echo.conf -g "daemon off;"' >/dev/null
for pair in "$echo_off_console:3:off" "$echo_on_console:4:on"; do
    IFS=: read -r name offset mode <<< "$pair"
    docker run -d --name "$name" --network "$network" -p "127.0.0.1:$((port + offset)):8080" \
        -e KNOTREL_CONSOLE_UPSTREAM=http://identity-echo:8080 -e KNOTREL_CONSOLE_FORWARD_GATEWAY_IDENTITY="$mode" \
        --read-only --tmpfs /tmp --cap-drop ALL --security-opt no-new-privileges:true \
        "$console_image" >/dev/null
done
for base_url in "$echo_off_base" "$echo_on_base"; do
    for _ in $(seq 1 100); do
        if [[ "$(status "$base_url/api/health")" == 200 ]]; then break; fi
        sleep 0.2
    done
done
forged=(-H 'X-Knotrel-Auth-Subject: forged' -H 'X-Knotrel-Auth-Subject: twice'
        -H 'X-Knotrel-Auth-Tenant: other' -H 'X-Knotrel-Auth-Roles: graph-admin,tenant-admin'
        -H 'X-Knotrel-Auth-Groups: admin' -H 'X-Knotrel-Auth-Debug: 1')
nothing='subject=[] tenant=[] roles=[] groups=[] debug=[]'
for route in health v1/info v1/graphs; do
    [[ "$(curl -s "${forged[@]}" "$echo_off_base/api/$route")" == "$nothing" ]] ||
        fail "relay off: upstream received an identity header on /api/$route: $(curl -s "${forged[@]}" "$echo_off_base/api/$route")"
done
[[ "$(curl -s -H 'X-Knotrel-Auth-Subject: smoke' -H 'X-Knotrel-Auth-Tenant: t1' -H 'X-Knotrel-Auth-Roles: read' \
      -H 'X-Knotrel-Auth-Groups: admin' -H 'X-Knotrel-Auth-Debug: 1' "$echo_on_base/api/v1/info")" == \
   'subject=[smoke] tenant=[t1] roles=[read] groups=[] debug=[]' ]] || fail "relay on: exactly Subject, Tenant and Roles relayed"
[[ "$(curl -s "$echo_on_base/api/v1/info")" == "$nothing" ]] || fail "relay on: an absent identity header stays absent"
pass "default console relays no identity (401 from Knotrel; upstream saw no X-Knotrel-Auth-* header); relay on passes exactly Subject, Tenant and Roles"

[[ "$(status -H 'Host: attacker.example' "$base/api/v1/info")" == 421 ]] || fail "Host check"
[[ "$(status -X POST -H 'content-type: application/json' -H 'origin: http://evil.example' -d '{}' "$base/api/v1/operations")" == 403 ]] || fail "Origin check"
[[ "$(header x-knotrel-console-proxy -H 'sec-fetch-site: cross-site' "$base/api/v1/stats")" == rejected ]] || fail "Sec-Fetch-Site check"
[[ "$(status -X POST -H 'content-type: application/json' -d '{}' "$base/api/v1/feeder/session")" == 404 ]] || fail "feeder route hidden"
[[ "$(status -X POST -H 'content-type: application/json' -d '{"operations":[]}' "$base/api/v1/batch")" == 422 ]] || fail "batch forwarded (server validates size)"
[[ "$(status "$base/api/v1/nodes/12a")" == 404 ]] || fail "non-numeric node path rejected"
[[ "$(header x-knotrel-console-proxy "$base/api/v1/nodes/1/other")" == rejected ]] || fail "unknown node subpath rejected"
[[ "$(status "$base/api/v1/operations")" == 405 ]] || fail "method check"
big="$(head -c 70000 /dev/zero | tr '\0' ' ')"
[[ "$(status -X POST -H 'content-type: application/json' --data-binary "$big" "$base/api/v1/operations")" == 413 ]] || fail "body limit"
pass "Host, Origin, route, method and size restrictions"

docker stop -t 1 "$server" >/dev/null
[[ "$(header x-knotrel-console-proxy "$base/api/health")" == upstream_unreachable ]] || fail "unreachable classification"
[[ "$(status "$base/api/health")" =~ ^50[24]$ ]] || fail "unreachable status"
pass "stopped server reported as upstream_unreachable (not delivered)"

if docker run --rm -e KNOTREL_CONSOLE_UPSTREAM='http://user:pw@knotrel:8080' "$console_image" >/dev/null 2>&1; then
    fail "credentials in KNOTREL_CONSOLE_UPSTREAM accepted"
fi
if docker run --rm -e KNOTREL_UPSTREAM='http://user:pw@knotrel:8080' "$console_image" >/dev/null 2>&1; then
    fail "credentials in the alias KNOTREL_UPSTREAM accepted"
fi
if docker run --rm "$console_image" >/dev/null 2>&1; then
    fail "missing KNOTREL_CONSOLE_UPSTREAM accepted"
fi
if docker run --rm -e KNOTREL_CONSOLE_UPSTREAM=http://knotrel:8080 -e KNOTREL_CONSOLE_LISTEN='0.0.0.0:8080; evil' "$console_image" >/dev/null 2>&1; then
    fail "invalid KNOTREL_CONSOLE_LISTEN accepted"
fi
pass "invalid configuration stops the container"

# Deprecated aliases (docs/console.md, "Container configuration"): the image's
# entrypoint runs, then nginx -T prints the effective configuration. IP literals
# keep nginx from resolving upstream names that exist only on the smoke network.
config() { docker run --rm --read-only --tmpfs /tmp --cap-drop ALL "$@" "$console_image" nginx -T 2>&1; }
deprecated='warning: KNOTREL_UPSTREAM is deprecated'
out="$(config -e KNOTREL_CONSOLE_UPSTREAM=http://127.0.0.1:9081)" || fail "new name only: $out"
[[ "$out" == *'proxy_pass http://127.0.0.1:9081/health;'* && "$out" != *'is deprecated'* && "$out" == *'proxy_read_timeout 35s;'* ]] || fail "new name only: $out"
out="$(config -e KNOTREL_UPSTREAM=http://127.0.0.2:9082 -e KNOTREL_UPSTREAM_TIMEOUT=40s)" || fail "alias only: $out"
[[ "$out" == *'proxy_pass http://127.0.0.2:9082/health;'* && "$out" == *"$deprecated"* && "$out" == *'proxy_read_timeout 40s;'* ]] || fail "alias only: $out"
out="$(config -e KNOTREL_CONSOLE_UPSTREAM=http://127.0.0.1:9081 -e KNOTREL_UPSTREAM=http://127.0.0.1:9081)" || fail "both equal: $out"
[[ "$out" == *'proxy_pass http://127.0.0.1:9081/health;'* && "$out" == *"$deprecated"* ]] || fail "both equal: $out"
if out="$(config -e KNOTREL_CONSOLE_UPSTREAM=http://127.0.0.1:9081 -e KNOTREL_UPSTREAM=http://127.0.0.2:9082)"; then
    fail "both names with different values accepted: $out"
fi
[[ "$out" == *'both set, with different values'* ]] || fail "both different: $out"
pass "deprecated aliases: alias only and both equal warn, different values refused"

if [[ -n "$dist_dir" ]]; then
    expected="$(cd "$dist_dir" && find . -type f | LC_ALL=C sort | xargs sha256sum 2>/dev/null || (cd "$dist_dir" && find . -type f | LC_ALL=C sort | xargs shasum -a 256))"
    actual="$(docker run --rm --entrypoint sh "$console_image" -c 'cd /usr/share/nginx/html && find . -type f | LC_ALL=C sort | xargs sha256sum')"
    [[ "$(echo "$expected" | awk '{print $1, $2}')" == "$(echo "$actual" | awk '{print $1, $2}')" ]] || fail "image assets differ from $dist_dir"
    pass "image assets identical to $dist_dir"
fi
echo "Container smoke test passed."
