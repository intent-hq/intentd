#!/usr/bin/env bash
set -euo pipefail

# E2E coverage script
# Measures line coverage from ALL daemon-level integration tests in crates/intentd/tests/
# Explicitly skips the auggie_context_e2e module (a suite_e2e module) via the nextest filterset below (requires real auggie binary)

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

echo "Running e2e tests with coverage instrumentation (nextest)..."

# Run intentd's integration-test binaries (crates/intentd/tests/*)
# under nextest so the test binaries execute in parallel instead of one at a time.
# Skip auggie_context_e2e (needs real auggie binary)
# STAB-40, STAB-42, STAB-44 fixed (monitoring-only, multi-threaded runtime, timeout multiplier)
# Note: capture_login_shell_path_with_fake_shell (STAB-43) is an intent-core unit test,
# not an intentd integration test, so it runs in coverage-all.sh but not here
# --max-fail=25: report every failing test in one run, bounded, as
# coverage-all.sh explains.
# In CI, ci-killed-rustc-retry.sh retries the build once when the runner
# kills rustc with no compiler error (an out-of-memory kill); locally it
# runs the command unchanged.
if [ -n "${COVERAGE_ARCHIVE_FILE:-}" ]; then
    INTENTD_TEST_TIMEOUT_MULTIPLIER=3 "$BASH" scripts/with-test-policy.sh cargo llvm-cov --no-report nextest \
        --archive-file "$COVERAGE_ARCHIVE_FILE" --workspace-remap "$PWD" --max-fail=25 \
        -E 'package(intentd) and kind(test) and not binary(intentd) and not test(/^auggie_context_e2e::/)'
else
    INTENTD_TEST_TIMEOUT_MULTIPLIER=3 "$BASH" scripts/ci-killed-rustc-retry.sh "$BASH" scripts/with-test-policy.sh cargo llvm-cov --no-report nextest --max-fail=25 -p intentd \
        -E 'kind(test) and not binary(intentd) and not test(/^auggie_context_e2e::/)'
fi

# Generate lcov.info if requested (for CI artifact upload)
# Do this BEFORE the floor check so the artifact is available even on failure
if [ "${GENERATE_LCOV:-}" = "1" ]; then
    echo ""
    echo "Generating lcov.info..."
    "$BASH" scripts/coverage-report.sh --lcov --output-path lcov.info
fi

# One report invocation prints the summary AND enforces the floor (if a numeric
# floor is provided as first argument) — same consolidation as coverage-all.sh
# (intent-hq/monorepo#4260). The summary is tee'd to coverage-summary.txt for
# CI to reuse; `set -o pipefail` keeps a floor failure fatal through the pipe
# (cargo-llvm-cov exits 1 without a message on a floor miss, hence the explicit
# diagnostic).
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
