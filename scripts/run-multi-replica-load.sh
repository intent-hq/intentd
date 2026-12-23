#!/usr/bin/env bash
# Repeatable L1 multi-replica load benchmark runner.
#
# Runs 3 intentd-server processes (dynamic placement), 1 intentd-router
# (cloud wildcard TLS), real nats-server, and real Postgres under a CPU cap
# (taskset), writing report.md + CSVs to L1_REPORT_DIR.
#
# Usage:
#   L1_TENANTS=100 L1_REPORT_DIR=/tmp/l1-100 bash scripts/run-multi-replica-load.sh
#
# Environment variables:
#   L1_TENANTS            Number of cloud tenants (default: 100)
#   L1_REPLICAS           Number of intentd-server processes (default: 3)
#   L1_MAX_TENANTS        INTENTD_SERVER_MAX_TENANTS per server (default: ceil(2*N/R))
#   L1_ACTIVE_CLIENTS     Active WSS clients (default: L1_TENANTS)
#   L1_OBSERVER_CLIENTS   Passive observer WSS clients for event lag (default: 20)
#   L1_STEADY_SECS        Steady-state measurement duration in seconds (default: 30)
#   L1_REQ_INTERVAL_MS    Per-client request pacing in ms (default: 500)
#   L1_SKIP_FAILOVER      Set to 1 to skip the SIGKILL failover phase (default: 0)
#   L1_REPORT_DIR         Output directory for report.md and CSVs (optional; files written only when set)
#   L1_EXTRA_SERVER_ENV   Comma-separated K=V extra env vars for each intentd-server
#   L1_CPU_MASK           CPU mask for taskset on Linux (default: 0-7)
#   L1_PROFILE            Cargo profile: release (default) or debug
#   L1_BUILD_JOBS         Cargo parallel build jobs (default: 8)
#   INTENT_STORE_TEST_PG_URL  Existing Postgres URL; if unset, uses monorepo scratch_postgres.py
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
INTENTD_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
CPU_MASK="${L1_CPU_MASK-0-7}"
PROFILE="${L1_PROFILE:-release}"
BUILD_JOBS="${L1_BUILD_JOBS:-8}"

# Resolve relative L1_REPORT_DIR against the caller's cwd before cd'ing into INTENTD_DIR.
if [ -n "${L1_REPORT_DIR:-}" ] && [[ "${L1_REPORT_DIR}" != /* ]]; then
  L1_REPORT_DIR="$(pwd)/${L1_REPORT_DIR}"
  export L1_REPORT_DIR
fi

export CARGO_TERM_PROGRESS_WHEN=never
export INTENT_STORE_REQUIRE_PG=1
export INTENTD_REQUIRE_NATS=1

CARGO_PROFILE_ARGS=()
if [ "${PROFILE}" = "release" ]; then
  CARGO_PROFILE_ARGS+=(--release)
elif [ "${PROFILE}" != "debug" ]; then
  echo "ERROR: L1_PROFILE must be 'release' or 'debug', got '${PROFILE}'" >&2
  exit 2
fi

TASKSET_PREFIX=()
if command -v taskset >/dev/null 2>&1 && [ -n "${CPU_MASK}" ]; then
  TASKSET_PREFIX=(taskset -c "${CPU_MASK}")
fi

echo "[l1] building intentd-router, intentd-server, and multi_replica_load (${PROFILE}, jobs=${BUILD_JOBS})..." >&2
(
  cd "${INTENTD_DIR}"
  ${TASKSET_PREFIX[@]+"${TASKSET_PREFIX[@]}"} cargo build ${CARGO_PROFILE_ARGS[@]+"${CARGO_PROFILE_ARGS[@]}"} -j "${BUILD_JOBS}" \
    -p intentd-router --bin intentd-router --features postgres
  ${TASKSET_PREFIX[@]+"${TASKSET_PREFIX[@]}"} cargo build ${CARGO_PROFILE_ARGS[@]+"${CARGO_PROFILE_ARGS[@]}"} -j "${BUILD_JOBS}" \
    -p intentd-server --bin intentd-server --features postgres
  ${TASKSET_PREFIX[@]+"${TASKSET_PREFIX[@]}"} cargo test ${CARGO_PROFILE_ARGS[@]+"${CARGO_PROFILE_ARGS[@]}"} -j "${BUILD_JOBS}" \
    --no-run -p intentd-server --features postgres --test multi_replica_load
)

run_bench() {
  (
    cd "${INTENTD_DIR}"
    ${TASKSET_PREFIX[@]+"${TASKSET_PREFIX[@]}"} cargo test ${CARGO_PROFILE_ARGS[@]+"${CARGO_PROFILE_ARGS[@]}"} \
      -p intentd-server --features postgres --test multi_replica_load \
      -- --ignored --nocapture --test-threads=1
  )
}

if [ -n "${INTENT_STORE_TEST_PG_URL:-}" ]; then
  run_bench
  exit $?
fi

# Locate scratch_postgres.py from the monorepo checkout or explicit override.
SCRATCH_PG=""
for candidate in \
  "${SCRATCH_POSTGRES_SCRIPT:-}" \
  "${INTENTD_DIR}/../../scripts/scratch_postgres.py"; do
  if [ -n "${candidate}" ] && [ -f "${candidate}" ]; then
    SCRATCH_PG="${candidate}"
    break
  fi
done

if [ -z "${SCRATCH_PG}" ]; then
  echo "ERROR: INTENT_STORE_TEST_PG_URL is unset and scratch_postgres.py was not found; set INTENT_STORE_TEST_PG_URL or SCRATCH_POSTGRES_SCRIPT" >&2
  exit 2
fi

exec ${TASKSET_PREFIX[@]+"${TASKSET_PREFIX[@]}"} python3 "${SCRATCH_PG}" --label l1-load -- bash -c '
  set -euo pipefail
  cd "$1"
  shift
  exec "$@"
' _ "${INTENTD_DIR}" cargo test ${CARGO_PROFILE_ARGS[@]+"${CARGO_PROFILE_ARGS[@]}"} \
  -p intentd-server --features postgres --test multi_replica_load \
  -- --ignored --nocapture --test-threads=1
