#!/usr/bin/env bash
# Regression tests for the repo-root Makefile (the make-gate forwarder): runs
# the real Makefile as packages/intentd inside a fixture monorepo whose root
# Makefile is a stub that logs the target it was asked for and the RESUME /
# BASE / GATE_FORCE values it saw, then asserts the forwarding, the variable
# pass-through, the standalone-clone refusal, and that unrelated parents are
# never forwarded to. No cargo, no network. Bash 3.2 compatible.
#
# Run directly: ./scripts/test-makefile-forwarder.sh
set -euo pipefail

# The caller's environment must not steer make under test.
unset RESUME BASE GATE_FORCE DRY_RUN ARGS E MAKEFLAGS MFLAGS MAKELEVEL ROOT_EXIT

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
forwarder="$here/../Makefile"
make_bin=${FORWARDER_TEST_MAKE:-make}
temp_dir=$(cd "$(mktemp -d)" && pwd -P)
trap 'rm -rf "$temp_dir"' EXIT

fail() {
  echo "makefile-forwarder test failed: $*" >&2
  exit 1
}

[[ -f "$forwarder" ]] || fail "forwarder Makefile not found at $forwarder"
"$make_bin" --version 2>/dev/null | grep 'GNU Make' >/dev/null || fail "$make_bin is not GNU make"

# The targets the forwarder claims to forward, read from the Makefile itself
# so the stub root covers exactly that list; the spec's gate names must be in
# it.
targets=$(grep -E '^FORWARDED_TARGETS[[:space:]]*:=' "$forwarder" | sed 's/^[^=]*:=[[:space:]]*//')
[[ -n "$targets" ]] || fail "could not read FORWARDED_TARGETS from $forwarder"
for required in check check-changed test test-changed test-select test-stress gate list-tests update-method-goldens update-surface-goldens coverage-changed coverage-e2e coverage-all fmt shear clippy clippy-postgres check-windows check-macos lint-sources; do
  [[ " $targets " == *" $required "* ]] || fail "FORWARDED_TARGETS lacks '$required': $targets"
done

# Stub root Makefile: every forwarded target appends
# "<target> RESUME=<v> BASE=<v> GATE_FORCE=<v>" to ROOT_LOG and exits with
# ROOT_EXIT (both read from the environment; default success). It also logs
# the origin and raw value of E (apostrophes escaped for the quoted printf), so
# a test-select filterset can be checked byte-for-byte.
root_log="$temp_dir/root.log"
root_goals_log="$temp_dir/root-goals.log"
root_e_log="$temp_dir/root-e.log"
export ROOT_LOG="$root_log" ROOT_GOALS_LOG="$root_goals_log" ROOT_E_LOG="$root_e_log"
write_stub_root() {
  cat >"$1/Makefile" <<MK
ROOT_EXIT ?= 0
E_QUOTED = \$(subst ','\\'',\$(value E))
\$(shell printf '%s\\n' '\$(MAKECMDGOALS)' >>"\$(ROOT_GOALS_LOG)")
.PHONY: $targets
$targets:
	@printf '%s\\n' '\$@ RESUME=\$(RESUME) BASE=\$(BASE) GATE_FORCE=\$(GATE_FORCE)' >>"\$(ROOT_LOG)"
	@printf '%s\\n' '\$(origin E) E=\$(E_QUOTED)' >>"\$(ROOT_E_LOG)"
	@exit \$(ROOT_EXIT)
MK
}

# Fixture 1: the monorepo layout — stub root, .gitmodules naming
# packages/intentd, and the real forwarder at packages/intentd/Makefile.
monorepo="$temp_dir/monorepo"
mkdir -p "$monorepo/packages/intentd"
write_stub_root "$monorepo"
printf '[submodule "packages/intentd"]\n\tpath = packages/intentd\n\turl = https://github.com/intent-hq/intentd\n' >"$monorepo/.gitmodules"
cp "$forwarder" "$monorepo/packages/intentd/Makefile"

# Fixture 2: a standalone clone — nothing two levels up.
standalone="$temp_dir/alone/clone/intentd"
mkdir -p "$standalone"
cp "$forwarder" "$standalone/Makefile"

# Fixture 3: an unrelated Makefile two levels up, first with no .gitmodules,
# then with one naming a different path. Neither may be forwarded to.
unrelated="$temp_dir/unrelated/x"
mkdir -p "$unrelated/y/intentd"
write_stub_root "$unrelated"
cp "$forwarder" "$unrelated/y/intentd/Makefile"

# run_make <dir> [make args...]: runs make in <dir> with a fresh root log,
# capturing status, stdout, stderr and the root log.
run_make() {
  local dir=$1
  shift
  : >"$root_log"
  : >"$root_goals_log"
  : >"$root_e_log"
  set +e
  (cd "$dir" && "$make_bin" "$@") >"$temp_dir/stdout" 2>"$temp_dir/stderr"
  status=$?
  set -e
  stdout=$(<"$temp_dir/stdout")
  stderr=$(<"$temp_dir/stderr")
  log=$(<"$root_log")
  goals_log=$(<"$root_goals_log")
  e_log=$(<"$root_e_log")
}

expect_status() {
  [[ "$status" -eq "$1" ]] || fail "$case_name: exited $status, expected $1"$'\n'"stdout: $stdout"$'\n'"stderr: $stderr"
}

expect_log() {
  [[ "$log" == "$1" ]] || fail "$case_name: root log was"$'\n'"$log"$'\n'"expected"$'\n'"$1"
}

expect_standalone_refusal() {
  expect_status 2
  expect_log ""
  [[ "$stderr" == *"make -C"* && "$stderr" == *"intent"* ]] || fail "$case_name: stderr does not name the monorepo command: $stderr"
  [[ "$stderr" == *"make $1:"* ]] || fail "$case_name: stderr does not name the target: $stderr"
}

# (1) Each forwarded target reaches the root Makefile under the same name.
for target in $targets; do
  case_name="forward $target"
  run_make "$monorepo/packages/intentd" "$target"
  expect_status 0
  expect_log "$target RESUME= BASE= GATE_FORCE="
done

# (2) Command-line variables on the submodule invocation reach the root make.
case_name="variables pass through"
run_make "$monorepo/packages/intentd" RESUME=1 BASE=abc GATE_FORCE=1 test-changed
expect_status 0
expect_log "test-changed RESUME=1 BASE=abc GATE_FORCE=1"

case_name="check-changed variables pass through"
run_make "$monorepo/packages/intentd" BASE=abc check-changed
expect_status 0
expect_log "check-changed RESUME= BASE=abc GATE_FORCE="

# A test-select filterset reaches the root as a command-line variable with
# regex anchors, spaces and apostrophes intact (the root requires that origin).
case_name="test-select filterset passes through"
filterset="test(/it's a \$/) | package(intent-acp)"
run_make "$monorepo/packages/intentd" test-select "E=$filterset"
expect_status 0
expect_log "test-select RESUME= BASE= GATE_FORCE="
[[ "$e_log" == "command line E=$filterset" ]] || fail "$case_name: root saw E as: $e_log"

case_name="test-stress filterset passes through"
run_make "$monorepo/packages/intentd" test-stress "E=$filterset" COUNT=200 LOAD=1
expect_status 0
expect_log "test-stress RESUME= BASE= GATE_FORCE="
[[ "$e_log" == "command line E=$filterset" ]] || fail "$case_name: root saw E as: $e_log"

# The root recipe's failure is the forwarder's failure.
case_name="root failure propagates"
ROOT_EXIT=3 run_make "$monorepo/packages/intentd" check
expect_log "check RESUME= BASE= GATE_FORCE="
[[ "$status" -ne 0 ]] || fail "$case_name: exited 0 although the root recipe failed"

# (3) A standalone clone exits 2 and names the monorepo command.
case_name="standalone clone"
run_make "$standalone" check
expect_standalone_refusal check

# (4) An unrelated parent Makefile takes the standalone path.
case_name="unrelated parent without .gitmodules"
run_make "$unrelated/y/intentd" check
expect_standalone_refusal check

case_name="unrelated parent with non-matching .gitmodules"
printf '[submodule "packages/other"]\n\tpath = packages/other\n\turl = https://example.invalid/other\n' >"$unrelated/.gitmodules"
run_make "$unrelated/y/intentd" test
expect_standalone_refusal test

# (5) Unknown targets keep make's ordinary failure and never reach the root.
case_name="unknown target"
run_make "$monorepo/packages/intentd" nosuchtarget
expect_status 2
expect_log ""
[[ "$stderr" == *"No rule to make target"* ]] || fail "$case_name: unexpected stderr: $stderr"

# (6) Bare make is help only: exit 0, nothing forwarded.
case_name="bare make"
run_make "$monorepo/packages/intentd"
expect_status 0
expect_log ""
[[ "$stdout" == *"Targets:"* ]] || fail "$case_name: help text missing from stdout: $stdout"

# (7) Mixed goals share one root invocation, in caller order, even under -j.
# Root prerequisites can then order all goals before any compilation starts.
for goals in 'gate check' 'check gate'; do
  for parallel in '' '-j4'; do
    case_name="combined $goals $parallel"
    # Intentional splitting of this fixed list into make goals and flags.
    # shellcheck disable=SC2086
    run_make "$monorepo/packages/intentd" $goals $parallel RESUME=1 BASE=abc GATE_FORCE=1
    expect_status 0
    [[ "$goals_log" == "$goals" ]] || fail "$case_name: root invocations: $goals_log"
    [[ $(printf '%s\n' "$log" | sort) == $'check RESUME=1 BASE=abc GATE_FORCE=1\ngate RESUME=1 BASE=abc GATE_FORCE=1' ]] || fail "$case_name: duplicate or missing goals: $log"
  done
done

case_name="combined failure propagates without retrying"
ROOT_EXIT=3 run_make "$monorepo/packages/intentd" -k -j4 gate check
expect_status 2
[[ "$goals_log" == 'gate check' ]] || fail "$case_name: root invocations: $goals_log"

bash -n "${BASH_SOURCE[0]}" || fail "test-makefile-forwarder.sh does not parse"
echo "makefile-forwarder tests passed"
