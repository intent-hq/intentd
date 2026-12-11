#!/usr/bin/env bash
set -euo pipefail

# Combined coverage script
# Measures line coverage from ALL workspace tests (unit + integration + e2e)
# auggie_context_e2e test is env-gated (INTENTD_AUGGIE_E2E) and self-skips when the env var is unset

cd "$(dirname "$0")/.."

echo "Installing cargo-llvm-cov, cargo-nextest and llvm-tools..."
if ! command -v cargo-llvm-cov >/dev/null 2>&1; then
    cargo install cargo-llvm-cov --locked
fi
if ! command -v cargo-nextest >/dev/null 2>&1; then
    cargo install cargo-nextest --locked
fi
if ! rustup component list --installed | grep -q llvm-tools; then
    rustup component add llvm-tools-preview
fi

echo "Cleaning coverage data..."
cargo llvm-cov clean --workspace
rm -f coverage-summary.txt

echo "Running all workspace tests with coverage instrumentation (nextest)..."

# Run all workspace tests (unit + integration + e2e) under nextest for parallelism
# auggie_context_e2e test is env-gated (INTENTD_AUGGIE_E2E) and skips cleanly in CI
# STAB-40, STAB-42, STAB-43, STAB-44 fixed (file sync, multi-threaded runtime, timeout multiplier)
# Note: nextest does not run doctests; the workspace has none, so nothing is lost
# --max-fail=25: keep running after a failure, so one merge-queue run lists
# every failing test instead of one per ejection (intentd#2543: the first
# failure left 10424/15393 tests unrun), yet stop a systemic break (every e2e
# test hanging to its 180s kill) well before the step timeout. The exit
# status still fails the job.
# In CI, ci-killed-rustc-retry.sh retries the build once when the runner
# kills rustc with no compiler error (an out-of-memory kill); locally it
# runs the command unchanged.
if [ -n "${COVERAGE_ARCHIVE_FILE:-}" ]; then
    NEXTEST_ARGS=(--archive-file "$COVERAGE_ARCHIVE_FILE" --workspace-remap "$PWD" --max-fail=25)
    if [ -n "${COVERAGE_PARTITION:-}" ]; then
        NEXTEST_ARGS+=(--partition "$COVERAGE_PARTITION")
    fi
    INTENTD_TEST_TIMEOUT_MULTIPLIER=3 "$BASH" scripts/with-test-policy.sh cargo llvm-cov --no-report nextest "${NEXTEST_ARGS[@]}"
else
    NEXTEST_ARGS=(--max-fail=25 --workspace)
    if [ -n "${COVERAGE_PARTITION:-}" ]; then
        NEXTEST_ARGS+=(--partition "$COVERAGE_PARTITION")
    fi
    INTENTD_TEST_TIMEOUT_MULTIPLIER=3 "$BASH" scripts/ci-killed-rustc-retry.sh "$BASH" scripts/with-test-policy.sh cargo llvm-cov --no-report nextest "${NEXTEST_ARGS[@]}"
fi

# Generate lcov.info if requested (for CI artifact upload)
# Do this BEFORE the floor check so the artifact is available even on failure
if [ "${GENERATE_LCOV:-}" = "1" ]; then
    echo ""
    echo "Generating lcov.info..."
    "$BASH" scripts/coverage-report.sh --lcov --output-path lcov.info
fi

# Sharded CI runs merge all shard lcov.info files in a dedicated report job
# that prints the combined summary and enforces the line floor once.
if [ "${SKIP_SUMMARY:-}" = "1" ]; then
    exit 0
fi

# One report invocation prints the summary AND enforces the floor (if a numeric
# floor is provided as first argument): every `cargo llvm-cov report` re-merges
# the whole workspace's profdata (~30s in CI), so summary, floor check and the
# CI step summary used to cost three passes (intent-hq/monorepo#4260). The
# summary is tee'd to coverage-summary.txt for CI to reuse; `set -o pipefail`
# keeps a floor failure fatal through the pipe (cargo-llvm-cov exits 1 without
# a message on a floor miss, hence the explicit diagnostic).
REPORT_ARGS=(--summary-only)
FLOOR=""
echo ""
if [ $# -gt 0 ]; then
    FLOOR="$1"
    echo "Generating coverage report and enforcing line coverage floor: ${FLOOR}%"
    REPORT_ARGS+=(--fail-under-lines "$FLOOR")
else
    echo "Generating coverage report..."
fi
if ! "$BASH" scripts/coverage-report.sh "${REPORT_ARGS[@]}" | tee coverage-summary.txt; then
    # Only a floor miss leaves a rendered summary behind; other report failures
    # (coverage tooling faults, missing llvm-tools) already print their own error.
    if [ -n "$FLOOR" ] && grep -q '^TOTAL' coverage-summary.txt; then
        echo "ERROR: line coverage is below the ${FLOOR}% floor (see TOTAL above)" >&2
    fi
    exit 1
fi
