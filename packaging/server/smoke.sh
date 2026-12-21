#!/usr/bin/env bash
# Smoke-test the three server images against one Postgres server:
#
#   1. each image runs `--version` (and names EXPECT_COMMIT when set);
#   2. intentd-server: `migrate`, then serve one tenant until GET /ready is 200;
#   3. intentd-router: start with internal mTLS client certs (a throwaway CA)
#      until GET /health and GET /ready are 200;
#   4. intentd-accounts: `migrate` its own database, then serve until
#      GET /readyz is 200;
#   5. SIGTERM the server and router: each must exit 0 (a clean drain).
#
# Usage: packaging/server/smoke.sh <image prefix> <tag>
#   e.g. packaging/server/smoke.sh ghcr.io/intent-hq <sha>   (images
#   <prefix>/intentd-server:<tag>, <prefix>/intentd-router:<tag>, ...)
#
# Environment:
#   PG_URL         a superuser URL reachable from the host network
#                  (default postgres://postgres:postgres@127.0.0.1:5432/postgres)
#   DOCKER         docker or podman (default docker)
#   EXPECT_COMMIT  the build commit `--version` must print (optional)
#   SMOKE_TIMEOUT  seconds to wait for each endpoint (default 120)
#
# Containers use the host network, so they reach PG_URL as the host does and
# the probes reach their ports on 127.0.0.1. Needs curl and openssl.
set -euo pipefail

prefix=${1:?usage: smoke.sh <image prefix> <tag>}
tag=${2:?usage: smoke.sh <image prefix> <tag>}
DOCKER=${DOCKER:-docker}
PG_URL=${PG_URL:-postgres://postgres:postgres@127.0.0.1:5432/postgres}
SMOKE_TIMEOUT=${SMOKE_TIMEOUT:-120}
PG_IMAGE=${PG_IMAGE:-docker.io/library/postgres:18}

server_image="$prefix/intentd-server:$tag"
router_image="$prefix/intentd-router:$tag"
accounts_image="$prefix/intentd-accounts:$tag"
repos_image="$prefix/intentd-repos:$tag"

run_id="smoke$$"
server_port=${SMOKE_SERVER_PORT:-15191}
router_port=${SMOKE_ROUTER_PORT:-15192}
accounts_port=${SMOKE_ACCOUNTS_PORT:-18080}
repos_port=${SMOKE_REPOS_PORT:-18444}
repos_health_port=${SMOKE_REPOS_HEALTH_PORT:-18081}
tenant_db="intentd_${run_id}"
accounts_db="accounts_${run_id}"
# A throwaway tenant-secrets key (32 bytes, base64), shared by server and router.
secrets_key=$(openssl rand -base64 32)
accounts_key=$(openssl rand -base64 32)

work=$(mktemp -d)
containers=()

with_database() { # url name -> url naming database `name`
  local url=$1 name=$2 head query=""
  head=${url%%\?*}
  [[ $url == *\?* ]] && query="?${url#*\?}"
  printf '%s/%s%s' "${head%/*}" "$name" "$query"
}

psql_admin() {
  "$DOCKER" run --rm --network host "$PG_IMAGE" psql "$PG_URL" -v ON_ERROR_STOP=1 -qc "$1" >/dev/null
}

cleanup() {
  local status=$?
  for c in "${containers[@]}"; do
    if [[ $status -ne 0 ]]; then
      echo "::group::logs of $c"
      "$DOCKER" logs "$c" 2>&1 | tail -n 200 || true
      echo "::endgroup::"
    fi
    "$DOCKER" rm -f "$c" >/dev/null 2>&1 || true
  done
  psql_admin "DROP DATABASE IF EXISTS $tenant_db WITH (FORCE)" || true
  psql_admin "DROP DATABASE IF EXISTS $accounts_db WITH (FORCE)" || true
  rm -rf "$work"
  exit "$status"
}
trap cleanup EXIT

step() { printf '\n== %s\n' "$*"; }

# wait_for <name> <url> [curl args...]: poll until the URL answers 200.
wait_for() {
  local name=$1 url=$2 deadline code body
  shift 2
  deadline=$((SECONDS + SMOKE_TIMEOUT))
  while :; do
    code=$(curl --silent --show-error --max-time 3 --output "$work/body" --write-out '%{http_code}' "$@" "$url" 2>/dev/null || true)
    if [[ $code == 200 ]]; then
      body=$(cat "$work/body")
      echo "$name: 200 $body"
      return 0
    fi
    if ((SECONDS >= deadline)); then
      echo "::error::$name never answered 200 within ${SMOKE_TIMEOUT}s (last: ${code:-no answer})"
      return 1
    fi
    sleep 1
  done
}

# stop_cleanly <container>: SIGTERM, wait up to 60 s, require exit 0.
stop_cleanly() {
  local c=$1 code
  "$DOCKER" stop --time 60 "$c" >/dev/null
  code=$("$DOCKER" inspect --format '{{.State.ExitCode}}' "$c")
  if [[ $code != 0 ]]; then
    echo "::error::$c exited $code on SIGTERM"
    return 1
  fi
  echo "$c: exit 0 on SIGTERM"
}

step "--version"
for image in "$server_image" "$router_image" "$accounts_image" "$repos_image"; do
  line=$("$DOCKER" run --rm "$image" --version)
  echo "$image: $line"
  if [[ -n ${EXPECT_COMMIT:-} && $line != *"($EXPECT_COMMIT)"* ]]; then
    echo "::error::$image reports '$line', expected commit $EXPECT_COMMIT"
    exit 1
  fi
done

step "databases"
psql_admin "CREATE DATABASE $tenant_db"
psql_admin "CREATE DATABASE $accounts_db"
tenant_url=$(with_database "$PG_URL" "$tenant_db")
accounts_url=$(with_database "$PG_URL" "$accounts_db")

step "intentd-server migrate"
"$DOCKER" run --rm --network host -e INTENTD_POSTGRES_URL="$tenant_url" "$server_image" migrate

step "intentd-server serve"
containers+=("$run_id-server")
"$DOCKER" run -d --name "$run_id-server" --network host \
  -e INTENTD_POSTGRES_URL="$tenant_url" \
  -e INTENTD_POSTGRES_TENANTS=smoke \
  -e INTENTD_SERVER_INSTANCE="$run_id-server" \
  -e INTENTD_SERVER_BIND=127.0.0.1 \
  -e INTENTD_SERVER_WS_PORT="$server_port" \
  -e INTENTD_SECRETS_KEY="$secrets_key" \
  -e INTENTD_SECRETS_KEY_ID=smoke \
  "$server_image" >/dev/null
wait_for "intentd-server /ready" "https://127.0.0.1:$server_port/ready" --insecure
wait_for "intentd-server /health" "https://127.0.0.1:$server_port/health" --insecure

step "intentd-router serve"
certs="$work/certs"
mkdir -p "$certs"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 \
  -subj /CN=smoke-internal-ca -keyout "$certs/ca.key" -out "$certs/ca.pem" 2>/dev/null
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -subj /CN=smoke-router -keyout "$certs/router.key" -out "$work/router.csr" 2>/dev/null
printf 'subjectAltName=URI:urn:intent:peer:router\nextendedKeyUsage=clientAuth\n' >"$work/router.ext"
openssl x509 -req -in "$work/router.csr" -CA "$certs/ca.pem" -CAkey "$certs/ca.key" \
  -CAcreateserial -days 1 -extfile "$work/router.ext" -out "$certs/router.pem" 2>/dev/null
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -subj /CN=smoke-repos -keyout "$certs/repos.key" -out "$work/repos.csr" 2>/dev/null
printf 'subjectAltName=DNS:localhost,URI:urn:intent:peer:repos\nextendedKeyUsage=serverAuth\n' >"$work/repos.ext"
openssl x509 -req -in "$work/repos.csr" -CA "$certs/ca.pem" -CAkey "$certs/ca.key" \
  -CAcreateserial -days 1 -extfile "$work/repos.ext" -out "$certs/repos.pem" 2>/dev/null
rm -f "$certs/ca.key"
# The runtime user (uid 65532) reads them through the bind mount.
chmod 0755 "$certs"
chmod 0644 "$certs"/*
containers+=("$run_id-router")
"$DOCKER" run -d --name "$run_id-router" --network host \
  -v "$certs:/certs:ro" \
  -e INTENTD_POSTGRES_URL="$tenant_url" \
  -e INTENTD_ROUTER_BIND=127.0.0.1 \
  -e INTENTD_ROUTER_PORT="$router_port" \
  -e INTENTD_ROUTER_INTERNAL_CERT=/certs/router.pem \
  -e INTENTD_ROUTER_INTERNAL_KEY=/certs/router.key \
  -e INTENTD_ROUTER_INTERNAL_CA=/certs/ca.pem \
  -e INTENTD_SECRETS_KEY="$secrets_key" \
  -e INTENTD_SECRETS_KEY_ID=smoke \
  "$router_image" >/dev/null
wait_for "intentd-router /health" "https://127.0.0.1:$router_port/health" --insecure
wait_for "intentd-router /ready" "https://127.0.0.1:$router_port/ready" --insecure

step "intentd-accounts migrate"
"$DOCKER" run --rm --network host -e INTENTD_ACCOUNTS_DATABASE_URL="$accounts_url" "$accounts_image" migrate

step "intentd-accounts serve"
containers+=("$run_id-accounts")
"$DOCKER" run -d --name "$run_id-accounts" --network host \
  -e INTENTD_ACCOUNTS_DATABASE_URL="$accounts_url" \
  -e INTENTD_ACCOUNTS_LISTEN="127.0.0.1:$accounts_port" \
  -e INTENTD_ACCOUNTS_GITHUB_CLIENT_ID=smoke \
  -e INTENTD_ACCOUNTS_GITHUB_CLIENT_SECRET=smoke \
  -e INTENTD_ACCOUNTS_KEY="$accounts_key" \
  -e INTENTD_ACCOUNTS_KEY_ID=smoke \
  "$accounts_image" >/dev/null
wait_for "intentd-accounts /readyz" "http://127.0.0.1:$accounts_port/readyz"

step "intentd-repos serve"
repos_fs="$work/repos-fs"
repos_cache="$work/repos-cache"
mkdir -p "$repos_fs" "$repos_cache"
chmod 0777 "$repos_fs" "$repos_cache"
containers+=("$run_id-repos")
"$DOCKER" run -d --name "$run_id-repos" --network host \
  -v "$certs:/certs:ro" \
  -v "$repos_fs:/var/lib/intentd-repos" \
  -v "$repos_cache:/var/cache/intentd-repos" \
  -e INTENTD_POSTGRES_URL="$tenant_url" \
  -e INTENTD_REPOS_LISTEN="127.0.0.1:$repos_port" \
  -e INTENTD_REPOS_HEALTH_LISTEN="127.0.0.1:$repos_health_port" \
  -e INTENTD_REPOS_TLS_CERT=/certs/repos.pem \
  -e INTENTD_REPOS_TLS_KEY=/certs/repos.key \
  -e INTENTD_REPOS_TLS_CA=/certs/ca.pem \
  -e INTENTD_REPOS_CACHE_DIR=/var/cache/intentd-repos \
  -e INTENTD_REPOS_FS_DIR=/var/lib/intentd-repos \
  "$repos_image" >/dev/null
wait_for "intentd-repos /health" "http://127.0.0.1:$repos_health_port/health"
wait_for "intentd-repos /ready" "http://127.0.0.1:$repos_health_port/ready"
wait_for "intentd-repos /metrics" "http://127.0.0.1:$repos_health_port/metrics"

step "SIGTERM"
stop_cleanly "$run_id-router"
stop_cleanly "$run_id-server"
stop_cleanly "$run_id-accounts"
stop_cleanly "$run_id-repos"

echo
echo "smoke: all four images passed"
