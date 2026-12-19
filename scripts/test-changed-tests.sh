#!/usr/bin/env bash
# Regression tests for changed-tests.sh: runs the real script against a
# fixture git checkout with stubbed cargo / runner binaries (no toolchain, no
# network) and asserts the plans it prints, the argv it hands to cargo or the
# runner, its exit codes, and the --instrumented (llvm-cov) command shape.
# Ends with a Bash 3.2 compatibility pass (stock macOS bash; the monorepo
# Makefile runs this script there).
#
# Run directly: ./scripts/test-changed-tests.sh
set -euo pipefail

# The caller's environment must not steer the script under test (a shell with
# BASE=HEAD or DRY_RUN=1 exported would change every expected argv).
unset BASE DRY_RUN BUILD_JOBS TEST_THREADS NEXTEST_SHOW_PROGRESS CARGO_TERM_PROGRESS_WHEN
unset NEXTEST_RUNNER INTENTD_TEST_TIMEOUT_MULTIPLIER
unset RUN_STDIN INTENTD_ASSERT_BOUND_CALLER COVERAGE_STORAGE_DIR
unset CARGO_LOCALE_LOG RUNNER_LOCALE_LOG RUN_LOCALE

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
script="$here/changed-tests.sh"
# The interpreter that runs the script under test defaults to the one running
# this suite; the Bash 3.2 compatibility pass at the end re-executes the suite
# with it set to a real Bash 3.
script_bash=${CHANGED_TESTS_TEST_BASH:-$BASH}
temp_dir=$(cd "$(mktemp -d)" && pwd -P)
bin_dir="$temp_dir/bin"
trap 'rm -rf "$temp_dir"' EXIT
# The fixture checkout carries a copy of the script at scripts/ so the script
# resolves the repo root from its own location, as the real one does, plus
# every scripts/ helper it calls. script_helpers.py derives that list from the
# script itself, so a new helper call cannot break this suite with exit 127
# deep inside a case (intentd#2896), and a call to a missing helper fails here
# naming it.
repo="$temp_dir/repo"
mkdir -p "$bin_dir" "$repo/scripts"
if ! helpers=$(python3 -I -B "$here/script_helpers.py" changed-tests.sh); then
  echo "changed-tests test failed: cannot list the helpers changed-tests.sh calls (see the error above)" >&2
  exit 1
fi
for helper in $helpers; do
  cp "$here/$helper" "$repo/scripts/"
done
script="$repo/scripts/changed-tests.sh"
# Under GitHub Actions each plan's run goes through ci-killed-rustc-retry.sh,
# which tees the plan's output (merging its stderr) and needs tools the
# bin_dir below leaves out. This suite pins changed-tests.sh's own contract,
# so run it as a local caller would; scripts/test-ci-killed-rustc-retry.sh
# covers the wrapper.
unset GITHUB_ACTIONS

fail() {
  echo "changed-tests test failed: $*" >&2
  exit 1
}

for command in bash dirname env grep mktemp rm sort python3; do
  ln -s "$(command -v "$command")" "$bin_dir/$command"
done

# glibc's en_US.UTF-8 collation ignores '-' and '_' (intentd sorts before
# intent-services, ab before a_z), which is what the locale cases below run
# the script under. A host that has no compiled en_US.UTF-8 gets a private build in the
# temp dir, reached through LOCPATH, when localedef and the en_US source
# exist (glibc ignores an empty LOCPATH). Without either (macOS collates
# by code point), those cases are skipped with a notice. RUN_LOCALE=<name>
# run_script hands the locale to the script alone, through env: a prefix
# LC_ALL on the function would switch this shell too, which cannot see
# LOCPATH and warns.
real_env=$(command -v env)
ignores_punctuation() {
  [[ "$(printf 'intent-services\nintentd\na_z\nab\n' | LOCPATH="$1" LC_ALL=en_US.UTF-8 sort 2>/dev/null)" == $'ab\na_z\nintentd\nintent-services' ]]
}
en_us_locpath=""
en_us=1
if ! ignores_punctuation ""; then
  en_us_locpath="$temp_dir/locale"
  mkdir -p "$en_us_locpath"
  localedef -i en_US -f UTF-8 "$en_us_locpath/en_US.UTF-8" >/dev/null 2>&1 || true
  ignores_punctuation "$en_us_locpath" || en_us=""
fi
[[ -n "$en_us" ]] ||
  echo "changed-tests tests: no en_US.UTF-8 locale that ignores '-' and '_' (glibc's) is available; en_US.UTF-8 cases skipped"

# git wrapper: the subcommand named by GIT_STUB_FAIL fails like a broken
# checkout would; everything else reaches the real git.
real_git=$(command -v git)
cat >"$bin_dir/git" <<SH
#!/usr/bin/env bash
if [[ -n "\${GIT_STUB_FAIL-}" && "\${1-}" == "\$GIT_STUB_FAIL" ]]; then
  echo "fatal: stubbed git \$1 failure" >&2
  exit 128
fi
exec "$real_git" "\$@"
SH
chmod +x "$bin_dir/git"

# Stub cargo: every invocation is appended to CARGO_TEST_LOG as
# "<cwd>: [INTENTD_TEST_TIMEOUT_MULTIPLIER=N ]<argv>", the LC_ALL it got
# ("<unset>" when none) to CARGO_LOCALE_LOG, and it exits with
# CARGO_STUB_EXIT (default 0). It drains stdin like a real nextest child
# could, so the script must not feed it the remaining plans.
# CARGO_STUB_NO_TESTS=1 models a selection with zero runnable tests (every
# selected test #[ignore]) the way nextest reports it: "error: no tests to
# run" and exit 4, unless argv carries --no-tests=warn (a warning, exit 0).
cat >"$bin_dir/cargo" <<'SH'
#!/usr/bin/env bash
[[ "${INTENTD_ASSERT_BOUND_CALLER-}" == 1 ]] || { echo "cargo: caller policy is not armed" >&2; exit 91; }
printf '%s: %s%s\n' "$PWD" "${INTENTD_TEST_TIMEOUT_MULTIPLIER:+INTENTD_TEST_TIMEOUT_MULTIPLIER=$INTENTD_TEST_TIMEOUT_MULTIPLIER }" "$*" >>"$CARGO_TEST_LOG"
printf '%s\n' "${LC_ALL-<unset>}" >>"$CARGO_LOCALE_LOG"
while IFS= read -r line; do printf '%s\n' "$line" >>"$CARGO_STDIN_LOG"; done
if [[ -n "${CARGO_STUB_NO_TESTS-}" ]]; then
  if [[ " $* " == *" --no-tests=warn "* ]]; then
    echo "warning: no tests to run" >&2
    exit 0
  fi
  echo "error: no tests to run" >&2
  exit 4
fi
exit "${CARGO_STUB_EXIT:-0}"
SH
chmod +x "$bin_dir/cargo"

# Stub runner: appends "call:" plus one line per argv word to RUNNER_TEST_LOG,
# its cwd to RUNNER_CWD_LOG, the LC_ALL it got to RUNNER_LOCALE_LOG, and exits
# with RUNNER_STUB_EXIT (default 0).
cat >"$bin_dir/runner" <<'SH'
#!/usr/bin/env bash
[[ "${INTENTD_ASSERT_BOUND_CALLER-}" == 1 ]] || { echo "runner: caller policy is not armed" >&2; exit 91; }
{ echo "call:"; printf '%s\n' "$@"; } >>"$RUNNER_TEST_LOG"
printf '%s\n' "$PWD" >>"$RUNNER_CWD_LOG"
printf '%s\n' "${LC_ALL-<unset>}" >>"$RUNNER_LOCALE_LOG"
exit "${RUNNER_STUB_EXIT:-0}"
SH
chmod +x "$bin_dir/runner"

export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
export GIT_AUTHOR_NAME=test GIT_AUTHOR_EMAIL=test@example.invalid
export GIT_COMMITTER_NAME=test GIT_COMMITTER_EMAIL=test@example.invalid

g() {
  git -C "$repo" "$@"
}

# Fixture workspace: alpha has a lib and two integration tests with shared
# helpers, beta is a binary-only crate, gamma mirrors alpha's smoke test name,
# intentd carries suite targets (tests/suite_*.rs roots declaring file
# modules, like the real crate): suite_e2e holds the auggie_context_e2e module
# the instrumented run excludes, e2e_core (with a module directory) and
# e2e_shared (whose directory another target #[path]-includes); suite_wss
# holds e2e_wss_x; e2e_wss_agent_lifecycle stays a standalone target.
# delta's src files are named by .config/e2e-test-map.txt, which maps them to
# intentd end-to-end modules: a nested module (e2e_core::inner), a #[path]
# module of a non-root file (e2e_shared::helper), a #[path] module of a
# standalone target (helper) and a whole binary (suite_wss).
write() {
  mkdir -p "$repo/$(dirname "$1")"
  printf '%s\n' "${2:-$1}" >"$repo/$1"
}
write Cargo.toml '[workspace]'
write Cargo.lock
write rust-toolchain.toml
write .config/nextest.toml
write .cargo/config.toml
write crates/alpha/Cargo.toml $'[package]\nname = "alpha"\n\n[dependencies]\nintent-core = { path = "../intent-core", version = "0.1" }'
write crates/alpha/src/lib.rs
write crates/alpha/src/util/mod.rs
write crates/alpha/tests/one.rs
write crates/alpha/tests/two.rs
write crates/alpha/tests/common/mod.rs
write crates/alpha/tests/fixtures/data.json
write crates/alpha/tests/fixtures/café.json
write crates/alpha/benches/bench.rs
write crates/alpha/examples/demo.rs
write crates/beta/Cargo.toml $'[package]\nname = "beta"\n\n[dependencies]\n# intent-core = { path = "../intent-core" }\nserde = "1"'
write crates/beta/build.rs
write crates/beta/src/main.rs
write crates/beta/tests/smoke.rs
write crates/beta/migrations/001.sql
write crates/gamma/Cargo.toml $'[package]\nname = "gamma"\n\n[dev-dependencies]\ncore = { package = "intent-core", path = "../intent-core/" }'
write crates/gamma/src/lib.rs
write crates/gamma/tests/smoke.rs
write crates/intent-core/Cargo.toml $'[package]\nname = "intent-core"'
write crates/intent-core/src/lib.rs
write crates/intent-core/tests/core.rs
write crates/intent-core/resources/data.txt
write crates/intent-services/Cargo.toml $'[package]\nname = "intent-services"\n\n[target."cfg(unix)".dependencies]\nintent-core.workspace = true'
write crates/intent-services/src/lib.rs
write crates/intent-services/tests/smoke.rs
write crates/intent-svc-transfer/Cargo.toml $'[package]\nname = "intent-svc-transfer"\n\n[dependencies]\nintent-services = { path = "../intent-services" }'
write crates/intent-svc-transfer/src/lib.rs
write crates/intent-svc-transfer/tests/smoke.rs
write crates/intent-app/Cargo.toml $'[package]\nname = "intent-app"\n\n[dependencies]\nintent-services = { path = "../intent-services" }'
write crates/intent-app/src/lib.rs
write crates/intent-app/tests/smoke.rs
write crates/intentd/Cargo.toml $'[package]\nname = "intentd"\n\n[dependencies.intent-services]\nworkspace = true'
write crates/intentd/src/main.rs
write crates/intentd/tests/auggie_context_e2e.rs
write crates/intentd/tests/e2e_core.rs $'//! fixture module\n\nmod inner;'
write crates/intentd/tests/e2e_core/inner.rs
write crates/intentd/tests/e2e_shared.rs $'#[path = "e2e_shared/helper.rs"]\n#[allow(dead_code)]\npub(crate) mod helper;'
write crates/intentd/tests/e2e_shared/helper.rs
write crates/intentd/tests/e2e_wss_x.rs
write crates/intentd/tests/suite_e2e.rs $'//! fixture suite\nmod common;\n\nmod auggie_context_e2e;\nmod e2e_core;\nmod e2e_shared;'
write crates/intentd/tests/suite_wss.rs $'mod common;\nmod e2e_wss_x;'
write crates/intentd/tests/common/mod.rs
write crates/intentd/tests/e2e_wss_agent_lifecycle.rs $'mod common;\n#[path = "e2e_shared/helper.rs"]\nmod helper;'
write crates/delta/Cargo.toml $'[package]\nname = "delta"\n\n[build-dependencies.alpha]\npath = "../alpha"'
write crates/delta/src/lib.rs
write crates/delta/src/script.rs
write crates/delta/src/monitor.rs
write crates/delta/src/whole.rs
write .config/e2e-test-map.txt '# Fixture end-to-end map.
# <source glob>              <crate>::<test binary>            [<module path>]

crates/delta/src/script.rs   intentd::suite_e2e                e2e_core::inner
crates/delta/src/script.rs   intentd::e2e_wss_agent_lifecycle  helper
crates/delta/src/monitor*.rs intentd::suite_e2e                e2e_shared::helper
crates/delta/src/whole.rs    intentd::suite_wss'
write README.md
write docs/guide.md
write scripts/tool.sh
g init -q
g add -A
g commit -q -m base
base_sha=$(g rev-parse HEAD)
g update-ref refs/remotes/origin/main HEAD
g checkout -q -b feature

clear_logs() {
  local log
  for log in cargo cargo-stdin cargo-locale runner runner-cwd runner-locale; do
    : >"$temp_dir/$log.log"
  done
}

reset_repo() {
  g reset -q --hard refs/remotes/origin/main
  g clean -fdq
  clear_logs
}

edit() {
  echo "// changed" >>"$repo/$1"
}

commit_all() {
  g add -A
  g commit -q -m "${1:-change}"
}

# Env prefixes on the call (DRY_RUN=1 run_script ...) reach the script; the
# inputs it reads default to unset here so the suite's own environment cannot
# leak into the expected argv. The script runs from RUN_CWD (default: the
# fixture checkout); it must find its repo root on its own. Ordinary calls
# get EOF, even when this suite inherits an open terminal. Only the explicit
# stdin-drain control supplies finite input through RUN_STDIN, and
# RUN_LOCALE=en_US.UTF-8 runs it under that locale (see ignores_punctuation).
run_script() {
  set +e
  (
    if [[ -n "${RUN_LOCALE-}" ]]; then
      set -- "$real_env" LOCPATH="$en_us_locpath" LC_ALL="$RUN_LOCALE" "$script_bash" "$script" "$@"
    else
      set -- "$script_bash" "$script" "$@"
    fi
    cd "${RUN_CWD:-$repo}" &&
      PATH="$bin_dir" BASE="${BASE-}" BUILD_JOBS="${BUILD_JOBS-}" TEST_THREADS="${TEST_THREADS-}" \
        DRY_RUN="${DRY_RUN-}" NEXTEST_RUNNER="${NEXTEST_RUNNER-}" \
        CARGO_TEST_LOG="$temp_dir/cargo.log" CARGO_STDIN_LOG="$temp_dir/cargo-stdin.log" \
        RUNNER_TEST_LOG="$temp_dir/runner.log" \
        RUNNER_CWD_LOG="$temp_dir/runner-cwd.log" \
        CARGO_LOCALE_LOG="$temp_dir/cargo-locale.log" RUNNER_LOCALE_LOG="$temp_dir/runner-locale.log" \
        "$@"
  ) <"${RUN_STDIN:-/dev/null}" >"$temp_dir/stdout" 2>"$temp_dir/stderr"
  status=$?
  set -e
  stdout=$(<"$temp_dir/stdout")
  stderr=$(<"$temp_dir/stderr")
  cargo_log=$(<"$temp_dir/cargo.log")
  runner_log=$(<"$temp_dir/runner.log")
  cargo_locale_log=$(<"$temp_dir/cargo-locale.log")
  runner_locale_log=$(<"$temp_dir/runner-locale.log")
}

expect_cargo() {
  local expected="" line
  for line in "$@"; do
    expected+="$repo: nextest run $line"$'\n'
  done
  [[ "$cargo_log" == "${expected%$'\n'}" ]] || fail "$case_name: cargo argv was"$'\n'"$cargo_log"$'\n'"expected"$'\n'"${expected%$'\n'}"
}

# The instrumented argv: same env and trailing filterset as coverage-e2e.sh.
expect_cov() {
  local expected="" line
  for line in "$@"; do
    expected+="$repo: INTENTD_TEST_TIMEOUT_MULTIPLIER=3 llvm-cov --no-report nextest $line --no-tests=warn -E not test(/^auggie_context_e2e::/)"$'\n'
  done
  [[ "$cargo_log" == "${expected%$'\n'}" ]] || fail "$case_name: cargo argv was"$'\n'"$cargo_log"$'\n'"expected"$'\n'"${expected%$'\n'}"
}

expect_plan() {
  local line
  for line in "$@"; do
    [[ "$stdout" == *"[test-changed] cargo nextest run $line"* ]] || fail "$case_name: plan is missing '$line':"$'\n'"$stdout"
  done
  [[ "$(grep -c '^\[test-changed\] cargo nextest run ' <<<"$stdout")" -eq $# ]] || fail "$case_name: expected $# plan line(s):"$'\n'"$stdout"
}

expect_cov_plan() {
  local line
  for line in "$@"; do
    [[ "$stdout" == *"[coverage-changed] INTENTD_TEST_TIMEOUT_MULTIPLIER=3 cargo llvm-cov --no-report nextest $line --no-tests=warn -E 'not test(/^auggie_context_e2e::/)'"* ]] || fail "$case_name: plan is missing '$line':"$'\n'"$stdout"
  done
  [[ "$(grep -c '^\[coverage-changed\] INTENTD_TEST_TIMEOUT_MULTIPLIER=3 cargo llvm-cov ' <<<"$stdout")" -eq $# ]] || fail "$case_name: expected $# plan line(s):"$'\n'"$stdout"
}

expect_ok() {
  [[ "$status" -eq 0 ]] || fail "$case_name: exited $status: $stderr"
  [[ -z "$stderr" ]] || fail "$case_name: unexpected stderr: $stderr"
}

case_name="clean tree"
reset_repo
run_script
expect_ok
[[ "$stdout" == "[test-changed] nothing to test (no Rust changes vs origin/main)" ]] || fail "$case_name printed '$stdout'"
[[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"

case_name="committed single test file"
reset_repo
edit crates/alpha/tests/one.rs
commit_all
run_script
expect_ok
expect_plan "-p alpha --test one"
expect_cargo "-p alpha --test one"
[[ "$stdout" != *"note:"* ]] || fail "$case_name printed the src note: $stdout"

case_name="script invoked from another cwd still runs cargo from the repo root"
reset_repo
edit crates/alpha/tests/one.rs
RUN_CWD="$temp_dir" run_script
expect_ok
expect_cargo "-p alpha --test one"

case_name="unstaged, staged and untracked edits"
reset_repo
edit crates/alpha/tests/one.rs
edit crates/alpha/tests/two.rs
g add crates/alpha/tests/two.rs
write crates/gamma/tests/fresh.rs
run_script
expect_ok
expect_cargo "-p alpha --test one --test two" "-p gamma --test fresh"

case_name="committed change under a feature branch with main moved on"
reset_repo
edit crates/alpha/tests/one.rs
commit_all
g checkout -q --detach refs/remotes/origin/main
edit crates/beta/tests/smoke.rs
commit_all "main moved on"
g update-ref refs/remotes/origin/main HEAD
g checkout -q feature
run_script
expect_ok
expect_cargo "-p alpha --test one"
g update-ref refs/remotes/origin/main "$base_sha"

case_name="shared test helpers select every integration test of the crate"
reset_repo
edit crates/alpha/tests/common/mod.rs
edit crates/alpha/tests/one.rs
run_script
expect_ok
expect_plan "-p alpha --tests"
expect_cargo "-p alpha --tests"

case_name="test fixture selects every integration test of the crate"
reset_repo
edit crates/alpha/tests/fixtures/data.json
run_script
expect_ok
expect_cargo "-p alpha --tests"

# Git C-quotes such names in line-oriented output; the script must read raw
# NUL-delimited paths.
case_name="untracked fixture with a space in its name"
reset_repo
write "crates/alpha/tests/fixtures/new fixture.json"
run_script
expect_ok
expect_cargo "-p alpha --tests"

case_name="tracked fixture with a non-ASCII name"
reset_repo
edit crates/alpha/tests/fixtures/café.json
run_script
expect_ok
expect_cargo "-p alpha --tests"

# Both sides of a rename count as changed (rename detection is off), so a
# moved test is a deleted one plus a new one.
case_name="renamed integration test counts the old and new path"
reset_repo
g mv crates/alpha/tests/one.rs crates/alpha/tests/moved.rs
run_script
expect_ok
expect_cargo "-p alpha --tests"

case_name="file moved from src into tests keeps the src selection"
reset_repo
g mv crates/alpha/src/util/mod.rs crates/alpha/tests/old.rs
run_script
expect_ok
expect_plan "-p alpha --lib --bins --tests"
expect_cargo "-p alpha --lib --bins --tests"
[[ "$stdout" == *"note: crates/alpha/src changed"* ]] || fail "$case_name: no src note: $stdout"

case_name="deleted integration test falls back to --tests"
reset_repo
g rm -q crates/alpha/tests/two.rs
run_script
expect_ok
expect_cargo "-p alpha --tests"

case_name="src change selects lib, bins and integration tests with a note"
reset_repo
edit crates/alpha/src/util/mod.rs
edit crates/alpha/tests/one.rs
run_script
expect_ok
expect_plan "-p alpha --lib --bins --tests"
expect_cargo "-p alpha --lib --bins --tests"
[[ "$stdout" == *"[test-changed] note: crates/alpha/src changed; only alpha's own tests run (downstream crates are not selected)"* ]] || fail "$case_name: no src note: $stdout"
[[ "$(grep -c 'note:' <<<"$stdout")" -eq 1 ]] || fail "$case_name: note printed more than once: $stdout"

case_name="intent-services src change also selects the feature crates and intent-app above it"
reset_repo
edit crates/intent-services/src/lib.rs
run_script
expect_ok
expect_plan "-p intent-app -p intent-services -p intent-svc-transfer --lib --bins --tests"
expect_cargo "-p intent-app -p intent-services -p intent-svc-transfer --lib --bins --tests"
[[ "$stdout" == *"[test-changed] note: crates/intent-services/src changed; its feature crates and intent-app (intent-svc-transfer, intent-app) run too, other downstream crates are not selected"* ]] || fail "$case_name: no src note: $stdout"
[[ "$(grep -c 'note:' <<<"$stdout")" -eq 1 ]] || fail "$case_name: expected one note: $stdout"

case_name="intent-services test-only change does not select the feature crates"
reset_repo
edit crates/intent-services/tests/smoke.rs
run_script
expect_ok
expect_cargo "-p intent-services --test smoke"

case_name="feature crate src change selects intent-app, not intent-services"
reset_repo
edit crates/intent-svc-transfer/src/lib.rs
run_script
expect_ok
expect_cargo "-p intent-app -p intent-svc-transfer --lib --bins --tests"
[[ "$stdout" == *"[test-changed] note: crates/intent-svc-transfer/src changed; intent-app runs too, other downstream crates are not selected"* ]] || fail "$case_name: no src note: $stdout"
[[ "$(grep -c 'note:' <<<"$stdout")" -eq 1 ]] || fail "$case_name: expected one note: $stdout"

case_name="feature crate test-only change does not select intent-app"
reset_repo
edit crates/intent-svc-transfer/tests/smoke.rs
run_script
expect_ok
expect_cargo "-p intent-svc-transfer --test smoke"

case_name="intent-app src change selects only intent-app"
reset_repo
edit crates/intent-app/src/lib.rs
run_script
expect_ok
expect_cargo "-p intent-app --lib --bins --tests"

# intent-core is the leaf every crate builds on: a src change there selects
# every workspace crate depending on it, directly or transitively, through
# any dependency table (intentd#2698: an intent-core harness-version change
# broke an intent-acp test that only the merge queue ran). The fixture covers
# a plain path dependency (alpha), a renamed dev-dependency (gamma), a
# target-specific workspace-inherited one (intent-services), table forms
# (intentd, delta) and transitive edges (delta via alpha; intentd, intent-app
# and intent-svc-transfer via intent-services); beta only names intent-core
# in a comment.
core_rdeps_lib="-p alpha -p delta -p gamma -p intent-app -p intent-core -p intent-services -p intent-svc-transfer --lib --bins --tests"
core_rdeps_note="[test-changed] note: crates/intent-core changed; its reverse dependencies run too (alpha, delta, gamma, intent-app, intent-services, intent-svc-transfer, intentd)"

case_name="intent-core src change selects every reverse dependency"
reset_repo
edit crates/intent-core/src/lib.rs
commit_all
run_script
expect_ok
expect_plan "$core_rdeps_lib" "-p intentd --bins --tests"
expect_cargo "$core_rdeps_lib" "-p intentd --bins --tests"
[[ "$stdout" == *"$core_rdeps_note"* ]] || fail "$case_name: no reverse-dependency note: $stdout"
[[ "$(grep -c 'note:' <<<"$stdout")" -eq 1 ]] || fail "$case_name: expected one note: $stdout"

case_name="intent-core non-src crate file also selects every reverse dependency"
reset_repo
edit crates/intent-core/resources/data.txt
run_script
expect_ok
expect_cargo "-p alpha -p delta -p gamma -p intent-app -p intent-services -p intent-svc-transfer --lib --bins --tests" "-p intent-core" "-p intentd --bins --tests"
[[ "$stdout" == *"$core_rdeps_note"* ]] || fail "$case_name: no reverse-dependency note: $stdout"

case_name="intent-core test-only change selects only intent-core"
reset_repo
edit crates/intent-core/tests/core.rs
run_script
expect_ok
expect_cargo "-p intent-core --test core"

case_name="intent-core reverse dependencies subsume narrower selections"
reset_repo
edit crates/intent-core/src/lib.rs
edit crates/alpha/tests/one.rs
edit crates/delta/src/script.rs
run_script
expect_ok
expect_cargo "$core_rdeps_lib" "-p intentd --bins --tests"

case_name="intent-core dry run prints the reverse-dependency plan"
reset_repo
edit crates/intent-core/src/lib.rs
DRY_RUN=1 run_script
expect_ok
expect_plan "$core_rdeps_lib" "-p intentd --bins --tests"
[[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"

case_name="instrumented intent-core src change selects every reverse dependency"
reset_repo
edit crates/intent-core/src/lib.rs
run_script --instrumented
expect_ok
expect_cov "$core_rdeps_lib" "-p intentd --bins --tests"
[[ "$stdout" == *"[coverage-changed] note: crates/intent-core changed; its reverse dependencies run too"* ]] || fail "$case_name: no reverse-dependency note: $stdout"

# A rename that inherits from [workspace.dependencies] names no path: the
# package key identifies the crate (inline and table forms).
case_name="intent-core renamed workspace dependency without a path is followed"
reset_repo
write crates/gamma/Cargo.toml $'[package]\nname = "gamma"\n\n[dev-dependencies]\ncore = { package = "intent-core", workspace = true }'
write crates/beta/Cargo.toml $'[package]\nname = "beta"\n\n[dependencies.core]\npackage = "intent-core"\nworkspace = true'
commit_all "renamed manifests"
g update-ref refs/remotes/origin/main HEAD
edit crates/intent-core/src/lib.rs
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "$core_rdeps_lib" "-p beta -p intentd --bins --tests"
[[ "$stdout" == *"its reverse dependencies run too (alpha, beta, delta, gamma, "* ]] || fail "$case_name: beta/gamma not in note: $stdout"

case_name="crates selected through intent-core print no downstream-not-selected note"
reset_repo
edit crates/intent-core/src/lib.rs
edit crates/alpha/src/lib.rs
edit crates/intent-services/src/lib.rs
run_script
expect_ok
expect_cargo "$core_rdeps_lib" "-p intentd --bins --tests"
[[ "$stdout" != *"not selected"* ]] || fail "$case_name: misleading note: $stdout"
[[ "$(grep -c 'note:' <<<"$stdout")" -eq 1 ]] || fail "$case_name: expected one note: $stdout"

# intent-js is the host() bridge the ws.* bindings and hook scripts cross: a
# change to it also selects the library unit tests (--lib) of each crate
# depending on it directly that has a testable src/lib.rs (intentd#2811
# changed only intent-js/src and failed in the merge queue). Its own dependents
# and the integration tests of its dependents are not selected. The fixture
# adds intent-js with a plain dependency (alpha, whose dependent delta is not
# selected), a workspace-inherited dev-dependency (intent-services, whose
# feature crates and intent-app are not selected), binary-only dependents
# (beta, intentd: no library) and a lib that opts out of tests (epsilon).
setup_intent_js() {
  write crates/intent-js/Cargo.toml $'[package]\nname = "intent-js"'
  write crates/intent-js/src/lib.rs
  write crates/intent-js/src/engine.rs
  write crates/intent-js/tests/bridge.rs
  write crates/intent-js/resources/prelude.js
  write crates/alpha/Cargo.toml $'[package]\nname = "alpha"\n\n[dependencies]\nintent-core = { path = "../intent-core", version = "0.1" }\nintent-js = { path = "../intent-js" }'
  write crates/beta/Cargo.toml $'[package]\nname = "beta"\n\n[dependencies]\n# intent-core = { path = "../intent-core" }\nserde = "1"\nintent-js = { path = "../intent-js" }'
  write crates/intent-services/Cargo.toml $'[package]\nname = "intent-services"\n\n[target."cfg(unix)".dependencies]\nintent-core.workspace = true\n\n[dev-dependencies]\nintent-js.workspace = true'
  write crates/intentd/Cargo.toml $'[package]\nname = "intentd"\n\n[dependencies.intent-services]\nworkspace = true\n\n[dependencies.intent-js]\nworkspace = true'
  write crates/epsilon/Cargo.toml $'[package]\nname = "epsilon"\n\n[lib]\ntest = false\n\n[dependencies]\nintent-js = { path = "../intent-js" }'
  write crates/epsilon/src/lib.rs
  commit_all "intent-js fixture"
  g update-ref refs/remotes/origin/main HEAD
}
js_lib_rdeps="-p alpha -p intent-services --lib"
js_own="-p intent-js --lib --bins --tests"
js_note="[test-changed] note: crates/intent-js changed; the library unit tests of the crates depending on it directly run too (alpha, intent-services)"
js_epsilon_note="[test-changed] note: crates/epsilon depends on intent-js but its library unit tests cannot run (crates/epsilon/Cargo.toml sets [lib] test = false)"

case_name="intent-js src change selects its direct dependents' library unit tests"
reset_repo
setup_intent_js
edit crates/intent-js/src/engine.rs
commit_all
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_plan "$js_lib_rdeps" "$js_own"
expect_cargo "$js_lib_rdeps" "$js_own"
[[ "$stdout" == *"$js_note"* ]] || fail "$case_name: no lib-dependents note: $stdout"
[[ "$stdout" == *"$js_epsilon_note"* ]] || fail "$case_name: no untestable-lib note: $stdout"
[[ "$stdout" != *"not selected"* ]] || fail "$case_name: misleading note: $stdout"
[[ "$(grep -c 'note:' <<<"$stdout")" -eq 2 ]] || fail "$case_name: expected two notes: $stdout"

case_name="intent-js non-src crate file also selects its direct dependents' library unit tests"
reset_repo
setup_intent_js
edit crates/intent-js/resources/prelude.js
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "$js_lib_rdeps" "-p intent-js"
[[ "$stdout" == *"$js_note"* ]] || fail "$case_name: no lib-dependents note: $stdout"

case_name="intent-js test-only change selects only intent-js"
reset_repo
setup_intent_js
edit crates/intent-js/tests/bridge.rs
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "-p intent-js --test bridge"
[[ "$stdout" != *"note:"* ]] || fail "$case_name: unexpected note: $stdout"

# A dependent's own selection combines with its --lib: alpha's src change
# subsumes it (and says delta is not selected), and an intent-services test
# file runs that target next to the library unit tests.
case_name="intent-js dependents' own selections combine with their library unit tests"
reset_repo
setup_intent_js
edit crates/intent-js/src/engine.rs
edit crates/alpha/src/lib.rs
edit crates/intent-services/tests/smoke.rs
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "-p alpha -p intent-js --lib --bins --tests" "-p intent-services --lib --test smoke"
[[ "$stdout" == *"note: crates/alpha/src changed; only alpha's own tests run (downstream crates are not selected)"* ]] || fail "$case_name: no alpha note: $stdout"
[[ "$stdout" != *"crates/intent-js/src changed"* ]] || fail "$case_name: misleading intent-js note: $stdout"

# alpha and intent-services are intent-core reverse dependencies, so every
# target of them runs: the intent-js note does not claim only --lib runs.
case_name="intent-js and intent-core changes together keep intent-core's full propagation"
reset_repo
setup_intent_js
edit crates/intent-js/src/engine.rs
edit crates/intent-core/src/lib.rs
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "-p alpha -p delta -p gamma -p intent-app -p intent-core -p intent-js -p intent-services -p intent-svc-transfer --lib --bins --tests" "-p intentd --bins --tests"
[[ "$stdout" == *"$core_rdeps_note"* ]] || fail "$case_name: no reverse-dependency note: $stdout"
[[ "$stdout" != *"crates/intent-js changed"* ]] || fail "$case_name: misleading lib-dependents note: $stdout"
[[ "$stdout" == *"$js_epsilon_note"* ]] || fail "$case_name: no untestable-lib note: $stdout"

case_name="intent-js dependent whose lib is not src/lib.rs gets a note"
reset_repo
setup_intent_js
write crates/zeta/Cargo.toml $'[package]\nname = "zeta"\n\n[lib]\npath = "src/bridge.rs"\n\n[dependencies]\nintent-js = { path = "../intent-js" }'
write crates/zeta/src/bridge.rs
commit_all "zeta"
g update-ref refs/remotes/origin/main HEAD
edit crates/intent-js/src/engine.rs
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "$js_lib_rdeps" "$js_own"
[[ "$stdout" == *'[test-changed] note: crates/zeta depends on intent-js but its library unit tests cannot run (crates/zeta/Cargo.toml sets [lib] path = "src/bridge.rs", not src/lib.rs)'* ]] || fail "$case_name: no moved-lib note: $stdout"

case_name="intent-js lib propagation merges with a <crate>::lib map entry"
reset_repo
setup_intent_js
write .config/e2e-test-map.txt $'crates/intent-js/src/*      alpha::lib\ncrates/intent-js/src/*      intentd::suite_wss'
commit_all "map"
g update-ref refs/remotes/origin/main HEAD
edit crates/intent-js/src/engine.rs
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "$js_lib_rdeps" "$js_own" "-p intentd --test suite_wss"

case_name="instrumented intent-js src change selects its direct dependents' library unit tests"
reset_repo
setup_intent_js
edit crates/intent-js/src/engine.rs
run_script --instrumented
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cov "$js_lib_rdeps" "$js_own"
[[ "$stdout" == *"[coverage-changed] note: crates/intent-js changed; the library unit tests of the crates depending on it directly run too (alpha, intent-services)"* ]] || fail "$case_name: no lib-dependents note: $stdout"

# intent-providers is the provider registry: a change to it also selects the
# library unit tests of its direct dependents (intentd#3577 changed only
# intent-providers/src and an intent-acp library unit test failed in the
# merge queue). The fixture's intent-acp depends on both lib roots, so a
# change to both selects its --lib once.
setup_intent_providers() {
  write crates/intent-providers/Cargo.toml $'[package]\nname = "intent-providers"'
  write crates/intent-providers/src/lib.rs
  write crates/intent-providers/src/config.rs
  write crates/intent-providers/tests/provider_registry_golden.rs
  write crates/intent-js/Cargo.toml $'[package]\nname = "intent-js"'
  write crates/intent-js/src/lib.rs
  write crates/intent-acp/Cargo.toml $'[package]\nname = "intent-acp"\n\n[dependencies]\nintent-js = { path = "../intent-js" }\nintent-providers = { path = "../intent-providers" }'
  write crates/intent-acp/src/lib.rs
  write crates/intent-acp/tests/acp_integration.rs
  commit_all "intent-providers fixture"
  g update-ref refs/remotes/origin/main HEAD
}
providers_note="[test-changed] note: crates/intent-providers changed; the library unit tests of the crates depending on it directly run too (intent-acp)"

case_name="intent-providers src change selects its direct dependents' library unit tests"
reset_repo
setup_intent_providers
edit crates/intent-providers/src/config.rs
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "-p intent-acp --lib" "-p intent-providers --lib --bins --tests"
[[ "$stdout" == *"$providers_note"* ]] || fail "$case_name: no lib-dependents note: $stdout"

case_name="intent-providers test-only change selects only intent-providers"
reset_repo
setup_intent_providers
edit crates/intent-providers/tests/provider_registry_golden.rs
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "-p intent-providers --test provider_registry_golden"
[[ "$stdout" != *"note:"* ]] || fail "$case_name: unexpected note: $stdout"

case_name="intent-providers golden-only change selects only intent-providers"
reset_repo
setup_intent_providers
write crates/intent-providers/tests/goldens/provider_registry.json
commit_all "golden"
g update-ref refs/remotes/origin/main HEAD
edit crates/intent-providers/tests/goldens/provider_registry.json
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "-p intent-providers --tests"
[[ "$stdout" != *"note:"* ]] || fail "$case_name: unexpected note: $stdout"

case_name="intent-providers and intent-js changes select a shared dependent's library unit tests once"
reset_repo
setup_intent_providers
edit crates/intent-providers/src/config.rs
edit crates/intent-js/src/lib.rs
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "-p intent-acp --lib" "-p intent-js -p intent-providers --lib --bins --tests"

# --print-edges / --print-rdeps expose the scanner's view for
# scripts/check-rdeps-parity.py, which compares it with cargo metadata in CI.
fixture_edges=$'alpha\tintent-core\ndelta\talpha\ngamma\tintent-core\nintent-app\tintent-services\nintent-services\tintent-core\nintent-svc-transfer\tintent-services\nintentd\tintent-services'
fixture_rdeps=$'intent-core\talpha delta gamma intent-app intent-services intent-svc-transfer intentd'

case_name="--print-edges prints every workspace dependency, sorted"
reset_repo
run_script --print-edges
expect_ok
[[ "$stdout" == "$fixture_edges" ]] || fail "$case_name: edges were"$'\n'"$stdout"$'\n'"expected"$'\n'"$fixture_edges"
[[ -z "$cargo_log" ]] || fail "$case_name: cargo ran: $cargo_log"

# Byte order whatever the locale (see ignores_punctuation).
if [[ -n "$en_us" ]]; then
  case_name="--print-edges / --print-rdeps sort in byte order under en_US.UTF-8"
  reset_repo
  RUN_LOCALE=en_US.UTF-8 run_script --print-edges
  expect_ok
  [[ "$stdout" == "$fixture_edges" ]] || fail "$case_name: edges were"$'\n'"$stdout"
  RUN_LOCALE=en_US.UTF-8 run_script --print-rdeps
  expect_ok
  [[ "$stdout" == "$fixture_rdeps" ]] || fail "$case_name: rdeps were '$stdout'"
fi

# The selection itself sorts in byte order whatever the locale: the crate
# list and its reverse-dependency note, a crate's --test targets and a suite's
# changed modules are the same under en_US.UTF-8 as under C.
# expect_same_under_en_us runs the script on the current tree under C, then
# under en_US.UTF-8, and requires byte-identical stdout, stderr and cargo argv;
# the en_US.UTF-8 results (equal to C's) stay in stdout / cargo_log after it.
expect_same_under_en_us() {
  local c_status c_stdout c_stderr c_cargo
  clear_logs
  LC_ALL=C run_script "$@"
  c_status=$status c_stdout=$stdout c_stderr=$stderr c_cargo=$cargo_log
  clear_logs
  RUN_LOCALE=en_US.UTF-8 run_script "$@"
  [[ "$status" -eq "$c_status" ]] || fail "$case_name: exited $status under en_US.UTF-8, $c_status under C: $stderr"
  [[ "$stdout" == "$c_stdout" ]] ||
    fail "$case_name: stdout under en_US.UTF-8 was"$'\n'"$stdout"$'\n'"under C"$'\n'"$c_stdout"
  [[ "$stderr" == "$c_stderr" ]] ||
    fail "$case_name: stderr under en_US.UTF-8 was"$'\n'"$stderr"$'\n'"under C"$'\n'"$c_stderr"
  [[ "$cargo_log" == "$c_cargo" ]] ||
    fail "$case_name: cargo argv under en_US.UTF-8 was"$'\n'"$cargo_log"$'\n'"under C"$'\n'"$c_cargo"
}

if [[ -n "$en_us" ]]; then
  case_name="intent-core reverse dependencies are listed in byte order under en_US.UTF-8"
  reset_repo
  edit crates/intent-core/src/lib.rs
  commit_all
  expect_same_under_en_us
  expect_ok
  expect_cargo "$core_rdeps_lib" "-p intentd --bins --tests"
  [[ "$stdout" == *"$core_rdeps_note"* ]] || fail "$case_name: no reverse-dependency note: $stdout"

  # '_' sorts before letters in byte order; en_US.UTF-8 ignores it, which
  # would put ab before a_z.
  case_name="--test targets and suite modules are listed in byte order under en_US.UTF-8"
  reset_repo
  write crates/alpha/tests/a_z.rs
  write crates/alpha/tests/ab.rs
  write crates/intentd/tests/suite_e2e.rs $'//! fixture suite\nmod common;\n\nmod auggie_context_e2e;\nmod e2e_core;\nmod e2e_shared;\nmod m_z;\nmod mb;'
  write crates/intentd/tests/m_z.rs
  write crates/intentd/tests/mb.rs
  commit_all "underscore names"
  edit crates/alpha/tests/ab.rs
  edit crates/alpha/tests/a_z.rs
  edit crates/intentd/tests/mb.rs
  edit crates/intentd/tests/m_z.rs
  expect_same_under_en_us --base HEAD
  expect_ok
  expect_cargo "-p alpha --test a_z --test ab" "-p intentd --test suite_e2e -E (binary_id(=intentd::suite_e2e)&test(/^(m_z|mb)::/))"
fi

case_name="--print-rdeps prints intent-core's transitive dependents"
reset_repo
run_script --print-rdeps
expect_ok
[[ "$stdout" == "$fixture_rdeps" ]] || fail "$case_name: rdeps were '$stdout', expected '$fixture_rdeps'"

case_name="--print-edges follows a renamed workspace dependency without a path"
reset_repo
write crates/gamma/Cargo.toml $'[package]\nname = "gamma"\n\n[dev-dependencies]\ncore = { package = "intent-core", workspace = true }'
write crates/beta/Cargo.toml $'[package]\nname = "beta"\n\n[dependencies.core]\npackage = "intent-core"\nworkspace = true'
run_script --print-edges
expect_ok
[[ "$stdout" == $'alpha\tintent-core\nbeta\tintent-core\n'* ]] || fail "$case_name: beta edge missing: $stdout"
[[ "$stdout" == *$'\ngamma\tintent-core\n'* ]] || fail "$case_name: gamma edge missing: $stdout"
run_script --print-rdeps
expect_ok
[[ "$stdout" == $'intent-core\talpha beta delta gamma intent-app intent-services intent-svc-transfer intentd' ]] ||
  fail "$case_name: rdeps were '$stdout'"

case_name="print modes need no git checkout, BASE or valid end-to-end map"
reset_repo
nogit="$temp_dir/nogit"
rm -rf "$nogit"
mkdir -p "$nogit/scripts"
cp -R "$repo/crates" "$nogit/"
for helper in $helpers; do
  cp "$here/$helper" "$nogit/scripts/"
done
mkdir -p "$nogit/.config"
printf 'not a valid map line\n' >"$nogit/.config/e2e-test-map.txt"
set +e
stdout=$(cd "$nogit" && PATH="$bin_dir" BASE=no-such-ref "$script_bash" "$nogit/scripts/changed-tests.sh" --print-rdeps 2>"$temp_dir/stderr")
status=$?
set -e
stderr=$(<"$temp_dir/stderr")
expect_ok
[[ "$stdout" == "$fixture_rdeps" ]] || fail "$case_name: rdeps were '$stdout'"
rm -rf "$nogit"

case_name="a print mode combined with another flag is a usage error"
reset_repo
for args in "--print-edges --print-rdeps" "--print-rdeps --dry-run" "--instrumented --print-edges" "--print-edges --base origin/main"; do
  # shellcheck disable=SC2086 # split the flag list on purpose
  run_script $args
  [[ "$status" -eq 2 && "$stderr" == *"Usage:"* ]] || fail "$case_name: '$args' exited $status: $stderr"
done

case_name="a crate other than intent-core does not propagate to its dependents"
reset_repo
edit crates/alpha/src/lib.rs
run_script
expect_ok
expect_cargo "-p alpha --lib --bins --tests"

case_name="src change in a crate without a lib drops --lib"
reset_repo
edit crates/beta/src/main.rs
run_script
expect_ok
expect_cargo "-p beta --bins --tests"

case_name="other crate file selects every test target and subsumes the rest"
reset_repo
edit crates/beta/migrations/001.sql
edit crates/beta/src/main.rs
edit crates/beta/tests/smoke.rs
run_script
expect_ok
expect_plan "-p beta"
expect_cargo "-p beta"
[[ "$stdout" != *"note:"* ]] || fail "$case_name printed the src note for a subsumed selection: $stdout"

case_name="benches, examples and inert non-crate paths are ignored"
reset_repo
edit crates/alpha/benches/bench.rs
edit crates/alpha/examples/demo.rs
edit README.md
edit docs/guide.md
write .github/workflows/x.yml
write LICENSE
write NOTICE
write .gitignore
write deny.toml
write release-plz.toml
write dist-workspace.toml
run_script
expect_ok
[[ "$stdout" == *"nothing to test"* ]] || fail "$case_name printed '$stdout'"
[[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"

case_name="crates with different selections run separately, identical ones share"
reset_repo
edit crates/alpha/tests/common/mod.rs
write crates/gamma/tests/fixtures/x.json
edit crates/beta/src/main.rs
run_script
expect_ok
expect_plan "-p alpha -p gamma --tests" "-p beta --bins --tests"
expect_cargo "-p alpha -p gamma --tests" "-p beta --bins --tests"

case_name="same-named test files across crates share one invocation"
reset_repo
edit crates/beta/tests/smoke.rs
edit crates/gamma/tests/smoke.rs
run_script
expect_ok
expect_cargo "-p beta -p gamma --test smoke"

case_name="different test files across crates stay separate"
reset_repo
edit crates/alpha/tests/one.rs
edit crates/gamma/tests/smoke.rs
run_script
expect_ok
expect_cargo "-p alpha --test one" "-p gamma --test smoke"

case_name="cargo drains finite caller input without consuming later plans"
reset_repo
edit crates/alpha/tests/one.rs
edit crates/gamma/tests/smoke.rs
printf 'first input line\nsecond input line\n' >"$temp_dir/input"
RUN_STDIN="$temp_dir/input" run_script
expect_ok
expect_cargo "-p alpha --test one" "-p gamma --test smoke"
[[ "$(<"$temp_dir/cargo-stdin.log")" == "$(<"$temp_dir/input")" ]] || fail "$case_name: cargo did not receive exactly the caller input"

: >"$temp_dir/cargo.log"
: >"$temp_dir/cargo-stdin.log"
RUN_STDIN="$temp_dir/input" run_script --instrumented
expect_ok
expect_cov "-p alpha --test one" "-p gamma --test smoke"
[[ "$(<"$temp_dir/cargo-stdin.log")" == "$(<"$temp_dir/input")" ]] || fail "$case_name (instrumented): cargo did not receive exactly the caller input"

case_name="build-jobs and test-threads are appended"
reset_repo
edit crates/alpha/tests/one.rs
BUILD_JOBS=-2 TEST_THREADS=4 run_script
expect_ok
expect_plan "-p alpha --test one --build-jobs -2 --test-threads 4"
expect_cargo "-p alpha --test one --build-jobs -2 --test-threads 4"
reset_repo
edit crates/alpha/tests/one.rs
run_script --build-jobs 3 --test-threads=num-cpus
expect_ok
expect_cargo "-p alpha --test one --build-jobs 3 --test-threads num-cpus"

case_name="dry run prints the plan without invoking cargo"
reset_repo
edit crates/alpha/tests/one.rs
edit crates/beta/src/main.rs
DRY_RUN=1 run_script
expect_ok
expect_plan "-p alpha --test one" "-p beta --bins --tests"
[[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"
run_script --dry-run
expect_ok
[[ -z "$cargo_log" ]] || fail "$case_name (--dry-run) invoked cargo: $cargo_log"
DRY_RUN=0 run_script
expect_ok
expect_cargo "-p alpha --test one" "-p beta --bins --tests"

case_name="cargo failure stops the run and propagates its exit code"
reset_repo
edit crates/alpha/tests/one.rs
edit crates/beta/src/main.rs
CARGO_STUB_EXIT=100 run_script
[[ "$status" -eq 100 ]] || fail "$case_name exited $status (expected 100): $stderr"
expect_cargo "-p alpha --test one"
[[ "$stderr" == "[test-changed] cargo nextest run -p alpha --test one exited 100" ]] || fail "$case_name stderr: $stderr"

# With a runner the script plans as usual, then hands every plan to one
# runner invocation instead of calling cargo itself.
expect_runner() {
  local expected="call:"$'\n' word
  for word in "$@"; do
    expected+="$word"$'\n'
  done
  [[ "$runner_log" == "${expected%$'\n'}" ]] || fail "$case_name: runner argv was"$'\n'"$runner_log"$'\n'"expected"$'\n'"${expected%$'\n'}"
  [[ -z "$cargo_log" ]] || fail "$case_name invoked cargo alongside the runner: $cargo_log"
}

# Canonical execution overrides any inherited disabling value at the child
# boundary, including the custom runner that owns resumed test execution.
for inherited_policy in '' 0 false 1; do
  case_name="child policy overrides inherited '$inherited_policy'"
  reset_repo
  edit crates/alpha/tests/one.rs
  INTENTD_ASSERT_BOUND_CALLER="$inherited_policy" run_script
  expect_ok
  expect_cargo "-p alpha --test one"
  reset_repo
  edit crates/alpha/tests/one.rs
  INTENTD_ASSERT_BOUND_CALLER="$inherited_policy" run_script --instrumented
  expect_ok
  expect_cov "-p alpha --test one"
  reset_repo
  edit crates/alpha/tests/one.rs
  INTENTD_ASSERT_BOUND_CALLER="$inherited_policy" NEXTEST_RUNNER="$bin_dir/runner" run_script
  expect_ok
  expect_runner --plan "-p alpha --test one" --base origin/main --label test-changed
done

# The byte-order pin is the script's own: cargo and the runner run the tests
# under the caller's LC_ALL, or none when the caller set none, as make test
# and the merge queue do.
case_name="cargo and the runner get the caller's LC_ALL"
reset_repo
edit crates/alpha/tests/one.rs
LC_ALL=POSIX run_script
expect_ok
expect_cargo "-p alpha --test one"
[[ "$cargo_locale_log" == POSIX ]] || fail "$case_name: cargo got LC_ALL '$cargo_locale_log'"
clear_logs
LC_ALL=POSIX run_script --instrumented
expect_ok
[[ "$cargo_locale_log" == POSIX ]] || fail "$case_name: instrumented cargo got LC_ALL '$cargo_locale_log'"
clear_logs
LC_ALL=POSIX NEXTEST_RUNNER="$bin_dir/runner" run_script
expect_ok
expect_runner --plan "-p alpha --test one" --base origin/main --label test-changed
[[ "$runner_locale_log" == POSIX ]] || fail "$case_name: runner got LC_ALL '$runner_locale_log'"

# A subshell, so this suite's own LC_ALL is untouched afterwards.
case_name="cargo and the runner get no LC_ALL when the caller set none"
(
  unset LC_ALL
  reset_repo
  edit crates/alpha/tests/one.rs
  run_script
  expect_ok
  expect_cargo "-p alpha --test one"
  [[ "$cargo_locale_log" == "<unset>" ]] || fail "$case_name: cargo got LC_ALL '$cargo_locale_log'"
  clear_logs
  NEXTEST_RUNNER="$bin_dir/runner" run_script
  expect_ok
  [[ "$runner_locale_log" == "<unset>" ]] || fail "$case_name: runner got LC_ALL '$runner_locale_log'"
)

case_name="runner receives every plan in one invocation"
reset_repo
edit crates/alpha/tests/one.rs
write crates/gamma/tests/fresh.rs
NEXTEST_RUNNER="$bin_dir/runner" BUILD_JOBS=-2 TEST_THREADS=4 run_script
expect_ok
expect_plan "-p alpha --test one --build-jobs -2 --test-threads 4" "-p gamma --test fresh --build-jobs -2 --test-threads 4"
expect_runner --plan "-p alpha --test one" --plan "-p gamma --test fresh" \
  --base origin/main --label test-changed --build-jobs -2 --test-threads 4
[[ "$(grep -c '^call:$' <<<"$runner_log")" -eq 1 ]] || fail "$case_name: runner called more than once: $runner_log"

# The runner runs from the caller's working directory, not the repo root.
case_name="runner is exec'd from the caller's cwd"
reset_repo
edit crates/alpha/tests/one.rs
RUN_CWD="$temp_dir" NEXTEST_RUNNER="$bin_dir/runner" run_script
expect_ok
expect_runner --plan "-p alpha --test one" --base origin/main --label test-changed
[[ "$(<"$temp_dir/runner-cwd.log")" == "$temp_dir" ]] || fail "$case_name: runner cwd was $(<"$temp_dir/runner-cwd.log")"

case_name="runner command line is shell-quoted and gets the explicit BASE"
reset_repo
edit crates/alpha/tests/one.rs
commit_all
g branch -q -f other HEAD
edit crates/gamma/tests/smoke.rs
run_script --base other --runner "'$bin_dir/runner' --cache-dir '/tmp/gate runs'"
expect_ok
expect_runner --cache-dir "/tmp/gate runs" --plan "-p gamma --test smoke" --base other --label test-changed

case_name="runner failure propagates its exit code"
reset_repo
edit crates/alpha/tests/one.rs
NEXTEST_RUNNER="$bin_dir/runner" RUNNER_STUB_EXIT=7 run_script
[[ "$status" -eq 7 ]] || fail "$case_name exited $status (expected 7): $stderr"
[[ -z "$stderr" ]] || fail "$case_name: unexpected stderr: $stderr"
expect_runner --plan "-p alpha --test one" --base origin/main --label test-changed

case_name="runner is not invoked for a dry run, an empty plan or a fallback"
reset_repo
edit crates/alpha/tests/one.rs
NEXTEST_RUNNER="$bin_dir/runner" DRY_RUN=1 run_script
expect_ok
expect_plan "-p alpha --test one"
[[ -z "$runner_log$cargo_log" ]] || fail "$case_name (dry run) invoked: $runner_log$cargo_log"
reset_repo
NEXTEST_RUNNER="$bin_dir/runner" run_script
expect_ok
[[ "$stdout" == *"nothing to test"* ]] || fail "$case_name (empty) printed '$stdout'"
[[ -z "$runner_log$cargo_log" ]] || fail "$case_name (empty) invoked: $runner_log$cargo_log"
reset_repo
edit Cargo.lock
NEXTEST_RUNNER="$bin_dir/runner" run_script
[[ "$status" -eq 3 ]] || fail "$case_name (fallback) exited $status (expected 3): $stderr"
[[ -z "$runner_log$cargo_log" ]] || fail "$case_name (fallback) invoked: $runner_log$cargo_log"

# The monorepo Makefile names its paths as "$VAR" references inside the runner
# string (expanded by the script's eval), so apostrophes and spaces reach the
# runner as single words.
case_name="runner string expands quoted env references to whole words"
reset_repo
edit crates/alpha/tests/one.rs
export GATE_REPO_ROOT="/tmp/reviewer's repo" GATE_CACHE_DIR="/tmp/reviewer's gate runs"
NEXTEST_RUNNER='"$RUNNER_BIN" --repo-root "$GATE_REPO_ROOT" --cache-dir "$GATE_CACHE_DIR" --resume "$RESUME"' \
  RUNNER_BIN="$bin_dir/runner" RESUME=1 run_script
unset GATE_REPO_ROOT GATE_CACHE_DIR
expect_ok
expect_runner --repo-root "/tmp/reviewer's repo" --cache-dir "/tmp/reviewer's gate runs" --resume 1 \
  --plan "-p alpha --test one" --base origin/main --label test-changed

# Build-wide files make the subset unreliable: exit 3 names them and defers to
# the full `make test`.
for path in Cargo.toml Cargo.lock rust-toolchain.toml .config/nextest.toml .cargo/config.toml \
  crates/alpha/Cargo.toml crates/beta/build.rs; do
  case_name="build-wide change $path"
  reset_repo
  edit "$path"
  edit crates/alpha/tests/one.rs
  run_script
  [[ "$status" -eq 3 ]] || fail "$case_name exited $status (expected 3): $stderr"
  [[ -z "$stdout" ]] || fail "$case_name printed '$stdout'"
  [[ "$stderr" == *"need the full suite -- run 'make test':"*"  $path"* ]] || fail "$case_name stderr: $stderr"
  [[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"
done
# Tests read repo files outside crates/ through CARGO_MANIFEST_DIR
# (scripts/install.sh, repo-wide lints), so any non-inert path out there also
# defers to the full suite, even alongside a precisely mapped test change.
for path in scripts/install.sh scripts/tool.sh packaging/deb/control unknown.toml; do
  case_name="non-crate change $path"
  reset_repo
  write "$path" "// changed"
  edit crates/alpha/tests/one.rs
  run_script
  [[ "$status" -eq 3 ]] || fail "$case_name exited $status (expected 3): $stderr"
  [[ -z "$stdout" ]] || fail "$case_name printed '$stdout'"
  [[ "$stderr" == *"need the full suite -- run 'make test':"*"  $path"* ]] || fail "$case_name stderr: $stderr"
  [[ "$stderr" != *"crates/alpha/tests/one.rs"* ]] || fail "$case_name listed a mapped path: $stderr"
  [[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"
done
case_name="untracked build-wide file with a non-ASCII name"
reset_repo
write .cargo/café.toml
run_script
[[ "$status" -eq 3 ]] || fail "$case_name exited $status (expected 3): $stderr"
[[ "$stderr" == *"  .cargo/café.toml"* ]] || fail "$case_name stderr: $stderr"
[[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"
case_name="build-wide change in a dry run"
reset_repo
write .cargo/audit.toml
DRY_RUN=1 run_script
[[ "$status" -eq 3 ]] || fail "$case_name exited $status (expected 3): $stderr"
[[ "$stderr" == *"  .cargo/audit.toml"* ]] || fail "$case_name stderr: $stderr"
for rename in "Cargo.lock Cargo.lock.backup" "crates/beta/build.rs crates/beta/retired.rs"; do
  case_name="renamed build-wide file ($rename) still needs the full suite"
  reset_repo
  # shellcheck disable=SC2086
  g mv $rename
  run_script
  [[ "$status" -eq 3 ]] || fail "$case_name exited $status (expected 3): $stderr"
  [[ -z "$stdout" ]] || fail "$case_name printed '$stdout'"
  [[ "$stderr" == *"  ${rename%% *}"* ]] || fail "$case_name stderr: $stderr"
  [[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"
done

# A failing git command is an error, never an empty change set.
for subcommand in diff ls-files; do
  case_name="git $subcommand failure"
  reset_repo
  edit crates/alpha/tests/one.rs
  GIT_STUB_FAIL=$subcommand run_script
  [[ "$status" -eq 2 ]] || fail "$case_name exited $status (expected 2): $stderr"
  [[ -z "$stdout" ]] || fail "$case_name printed '$stdout'"
  [[ "$stderr" == "fatal: stubbed git $subcommand failure"$'\n'"[test-changed] git $subcommand "*" failed (exit 128)" ]] || fail "$case_name stderr: $stderr"
  [[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"
done

case_name="unresolvable BASE"
reset_repo
edit crates/alpha/tests/one.rs
BASE=origin/nope run_script
[[ "$status" -eq 4 ]] || fail "$case_name exited $status (expected 4): $stderr"
[[ -z "$stdout" ]] || fail "$case_name printed '$stdout'"
[[ "$stderr" == "[test-changed] cannot resolve BASE 'origin/nope'; run 'git fetch origin main' or set BASE=<ref>" ]] || fail "$case_name stderr: $stderr"
[[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"
run_script --base origin/nope
[[ "$status" -eq 4 ]] || fail "$case_name (--base) exited $status (expected 4): $stderr"

# intent-hq/intent#5414: the BASE object exists (fetched at depth 1) but shares
# no history with HEAD, so merge-base fails; distinct from a usage error.
case_name="BASE disconnected from HEAD"
reset_repo
edit crates/alpha/tests/one.rs
orphan=$(g commit-tree -m orphan "$(g write-tree)")
run_script --base "$orphan"
[[ "$status" -eq 4 ]] || fail "$case_name exited $status (expected 4): $stderr"
[[ -z "$stdout" ]] || fail "$case_name printed '$stdout'"
[[ "$stderr" == "[test-changed] cannot resolve BASE '$orphan'; run 'git fetch origin main' or set BASE=<ref>" ]] || fail "$case_name stderr: $stderr"
[[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"

case_name="explicit BASE"
reset_repo
edit crates/alpha/tests/one.rs
commit_all
g branch -q -f other HEAD
edit crates/gamma/tests/smoke.rs
commit_all
BASE=other run_script
expect_ok
expect_cargo "-p gamma --test smoke"
run_script --base=other --dry-run
expect_ok
expect_plan "-p gamma --test smoke"

case_name="usage errors"
reset_repo
edit crates/alpha/tests/one.rs
for args in --bogus "--base" "--build-jobs" "--runner" "extra" "--instrumented --runner $bin_dir/runner"; do
  # shellcheck disable=SC2086
  run_script $args
  [[ "$status" -eq 2 ]] || fail "$case_name '$args' exited $status (expected 2): $stderr"
  [[ "$stderr" == "Usage: "* ]] || fail "$case_name '$args' stderr: $stderr"
done
[[ -z "$cargo_log$runner_log" ]] || fail "$case_name invoked cargo or the runner: $cargo_log$runner_log"

# --instrumented: the same selection runs under llvm-cov with coverage-e2e's
# env and auggie_context_e2e exclusion, labelled coverage-changed.
case_name="instrumented run wraps every plan in cargo llvm-cov"
reset_repo
edit crates/alpha/tests/one.rs
edit crates/beta/src/main.rs
run_script --instrumented
expect_ok
expect_cov_plan "-p alpha --test one" "-p beta --bins --tests"
expect_cov "-p alpha --test one" "-p beta --bins --tests"
[[ "$stdout" != *"[test-changed]"* ]] || fail "$case_name used the test-changed label: $stdout"

case_name="instrumented run appends build-jobs and test-threads before the filterset"
reset_repo
edit crates/alpha/tests/one.rs
BUILD_JOBS=-2 TEST_THREADS=4 run_script --instrumented
expect_ok
expect_cov "-p alpha --test one --build-jobs -2 --test-threads 4"

case_name="instrumented dry run prints the llvm-cov plan without invoking cargo"
reset_repo
edit crates/alpha/tests/one.rs
run_script --instrumented --dry-run
expect_ok
expect_cov_plan "-p alpha --test one"
[[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"

case_name="instrumented clean tree"
reset_repo
run_script --instrumented
expect_ok
[[ "$stdout" == "[coverage-changed] nothing to test (no Rust changes vs origin/main)" ]] || fail "$case_name printed '$stdout'"
[[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"

case_name="instrumented cargo failure propagates its exit code"
reset_repo
edit crates/alpha/tests/one.rs
CARGO_STUB_EXIT=100 run_script --instrumented
[[ "$status" -eq 100 ]] || fail "$case_name exited $status (expected 100): $stderr"
[[ "$stderr" == "[coverage-changed] INTENTD_TEST_TIMEOUT_MULTIPLIER=3 cargo llvm-cov --no-report nextest -p alpha --test one --no-tests=warn -E 'not test(/^auggie_context_e2e::/)' exited 100" ]] || fail "$case_name stderr: $stderr"

case_name="instrumented storage observer preserves scopes, stdin, policy and failure"
reset_repo
edit crates/alpha/tests/one.rs
edit crates/gamma/tests/smoke.rs
storage_dir="$temp_dir/storage"
mkdir -p "$storage_dir"
python3 - "$storage_dir" "$repo" <<'PYTHON'
import json, pathlib, sys
out, root = map(pathlib.Path, sys.argv[1:])
(out / 'paths.json').write_text(json.dumps({name: str(root) for name in
    ['workspace', 'target', 'profiles', 'temporary', 'home']}))
PYTHON
printf 'payload\n' > "$temp_dir/storage-input"
LC_ALL=POSIX COVERAGE_STORAGE_DIR="$storage_dir" RUN_STDIN="$temp_dir/storage-input" run_script --instrumented
expect_ok
expect_cov "-p alpha --test one" "-p gamma --test smoke"
[[ "$cargo_locale_log" == $'POSIX\nPOSIX' ]] || fail "$case_name: cargo got LC_ALL '$cargo_locale_log'"
[[ "$(cat "$temp_dir/cargo-stdin.log")" == payload ]] || fail "$case_name: caller input was changed"
python3 - "$storage_dir/resources.jsonl" <<'PYTHON'
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1])]
assert [(r['stage'], r['event']) for r in rows] == [
    ('scope-1', 'start'), ('scope-1', 'exit'), ('scope-2', 'start'), ('scope-2', 'exit')], rows
assert all(r['exit_code'] == 0 for r in rows if r['event'] == 'exit')
PYTHON
: > "$storage_dir/resources.jsonl"
COVERAGE_STORAGE_DIR="$storage_dir" CARGO_STUB_EXIT=23 run_script --instrumented
[[ "$status" -eq 23 ]] || fail "$case_name: observer changed failure to $status"
python3 - "$storage_dir/resources.jsonl" <<'PYTHON'
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1])]
assert len(rows) == 2 and rows[-1]['exit_code'] == 23 and rows[-1]['stage'] == 'scope-1', rows
PYTHON

# A changed test file whose every test is #[ignore] (like
# crates/intentd/tests/e2e_wss_installed_cli.rs) yields a plan with zero
# runnable tests. nextest fails such a run by default ("error: no tests to
# run", exit 4), which failed coverage-changed on intentd#2787 while the
# local RESUME run passed; the instrumented run passes --no-tests=warn.
case_name="instrumented plan selecting only skipped tests warns and exits 0"
reset_repo
edit crates/intentd/tests/e2e_core.rs
CARGO_STUB_NO_TESTS=1 run_script --instrumented
[[ "$status" -eq 0 ]] || fail "$case_name exited $status: $stderr"
[[ "$stderr" == "warning: no tests to run" ]] || fail "$case_name stderr: $stderr"
cov_expected="$repo: INTENTD_TEST_TIMEOUT_MULTIPLIER=3 llvm-cov --no-report nextest -p intentd --test suite_e2e --no-tests=warn -E ((binary_id(=intentd::suite_e2e)&test(/^(e2e_core)::/))) and (not test(/^auggie_context_e2e::/))"
[[ "$cargo_log" == "$cov_expected" ]] || fail "$case_name: cargo argv was"$'\n'"$cargo_log"$'\n'"expected"$'\n'"$cov_expected"
[[ "$stdout" == *"nextest -p intentd --test suite_e2e --no-tests=warn -E '"* ]] || fail "$case_name plan: $stdout"

# A build-wide change never exits 3 under --instrumented: the merge queue's
# coverage jobs already run the full instrumented suite, so the script prints
# a notice and still runs the mapped crates/ selection.
case_name="instrumented build-wide change runs the mapped selection with a notice"
reset_repo
edit Cargo.lock
edit .cargo/config.toml
edit crates/alpha/tests/one.rs
run_script --instrumented
expect_ok
[[ "$stdout" == *"[coverage-changed] build-wide change(s) vs origin/main; the full instrumented suite runs in the merge queue (coverage-e2e / coverage-all), running the mapped crates/ selection only:"$'\n'"  .cargo/config.toml"$'\n'"  Cargo.lock"* ]] || fail "$case_name stdout: $stdout"
expect_cov_plan "-p alpha --test one"
expect_cov "-p alpha --test one"

case_name="instrumented build-wide file under a crate selects every test target of that crate"
reset_repo
edit crates/beta/build.rs
edit crates/alpha/Cargo.toml
edit crates/alpha/tests/one.rs
run_script --instrumented
expect_ok
[[ "$stdout" == *"  crates/alpha/Cargo.toml"*"  crates/beta/build.rs"* ]] || fail "$case_name stdout: $stdout"
expect_cov "-p alpha -p beta"

case_name="instrumented non-crate change runs the mapped selection with a notice"
reset_repo
write scripts/tool.sh "// changed"
edit crates/alpha/tests/one.rs
run_script --instrumented
expect_ok
[[ "$stdout" == *"  scripts/tool.sh"* ]] || fail "$case_name stdout: $stdout"
expect_cov "-p alpha --test one"

case_name="instrumented build-wide change with an empty selection exits 0"
reset_repo
edit Cargo.lock
run_script --instrumented
expect_ok
[[ "$stdout" == *"  Cargo.lock"*"nothing to test"* ]] || fail "$case_name stdout: $stdout"
[[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"

# The instrumented filterset excludes auggie_context_e2e, so a plan naming
# only that module would select nothing; the plain run still names it.
case_name="instrumented run skips auggie_context_e2e, plain run keeps it"
reset_repo
edit crates/intentd/tests/auggie_context_e2e.rs
run_script --instrumented
expect_ok
[[ "$stdout" == *"nothing to test"* ]] || fail "$case_name (instrumented) printed '$stdout'"
[[ -z "$cargo_log" ]] || fail "$case_name (instrumented) invoked cargo: $cargo_log"
edit crates/intentd/tests/e2e_wss_agent_lifecycle.rs
run_script --instrumented
expect_ok
expect_cov "-p intentd --test e2e_wss_agent_lifecycle"
: >"$temp_dir/cargo.log"
run_script
expect_ok
expect_cargo "-p intentd --test e2e_wss_agent_lifecycle --test suite_e2e -E binary_id(=intentd::e2e_wss_agent_lifecycle)|(binary_id(=intentd::suite_e2e)&test(/^(auggie_context_e2e)::/))"

# Suite targets: a file module (or its directory) selects its suite narrowed
# to that module's tests; nextest ORs repeated -E flags, so each plan carries
# exactly one filterset, with standalone targets ORed in by binary_id.
case_name="suite module file selects its suite filtered to the module"
reset_repo
edit crates/intentd/tests/e2e_core.rs
run_script
expect_ok
expect_cargo "-p intentd --test suite_e2e -E (binary_id(=intentd::suite_e2e)&test(/^(e2e_core)::/))"
[[ "$stdout" == *"[test-changed] cargo nextest run -p intentd --test suite_e2e -E '(binary_id(=intentd::suite_e2e)&test(/^(e2e_core)::/))'"* ]] ||
  fail "$case_name plan line is not a pasteable command: $stdout"

case_name="suite module directory selects its module"
reset_repo
edit crates/intentd/tests/e2e_core/inner.rs
run_script
expect_ok
expect_cargo "-p intentd --test suite_e2e -E (binary_id(=intentd::suite_e2e)&test(/^(e2e_core)::/))"

case_name="module directory another target includes selects every test"
reset_repo
edit crates/intentd/tests/e2e_shared/helper.rs
run_script
expect_ok
expect_cargo "-p intentd --tests"

case_name="modules of two suites and a standalone target share one filterset"
reset_repo
edit crates/intentd/tests/e2e_wss_x.rs
edit crates/intentd/tests/e2e_shared.rs
edit crates/intentd/tests/e2e_core.rs
edit crates/intentd/tests/e2e_wss_agent_lifecycle.rs
BUILD_JOBS=3 run_script
expect_ok
expect_cargo "-p intentd --test e2e_wss_agent_lifecycle --test suite_e2e --test suite_wss --build-jobs 3 -E binary_id(=intentd::e2e_wss_agent_lifecycle)|(binary_id(=intentd::suite_e2e)&test(/^(e2e_core|e2e_shared)::/))|(binary_id(=intentd::suite_wss)&test(/^(e2e_wss_x)::/))"

case_name="editing a suite root runs the whole suite"
reset_repo
edit crates/intentd/tests/suite_wss.rs
run_script
expect_ok
expect_cargo "-p intentd --test suite_wss"

case_name="deleted suite module selects every test"
reset_repo
rm "$repo/crates/intentd/tests/e2e_wss_x.rs"
run_script
expect_ok
expect_cargo "-p intentd --tests"

case_name="instrumented suite module ANDs the exclusion into its filterset"
reset_repo
edit crates/intentd/tests/e2e_core.rs
TEST_THREADS=2 run_script --instrumented
expect_ok
cov_expected="$repo: INTENTD_TEST_TIMEOUT_MULTIPLIER=3 llvm-cov --no-report nextest -p intentd --test suite_e2e --test-threads 2 --no-tests=warn -E ((binary_id(=intentd::suite_e2e)&test(/^(e2e_core)::/))) and (not test(/^auggie_context_e2e::/))"
[[ "$cargo_log" == "$cov_expected" ]] || fail "$case_name: cargo argv was"$'\n'"$cargo_log"$'\n'"expected"$'\n'"$cov_expected"
[[ "$stdout" == *"nextest -p intentd --test suite_e2e --test-threads 2 --no-tests=warn -E '((binary_id(=intentd::suite_e2e)&test(/^(e2e_core)::/))) and (not test(/^auggie_context_e2e::/))'"* ]] ||
  fail "$case_name plan: $stdout"

case_name="runner receives a suite plan's filterset as one plan word"
reset_repo
edit crates/intentd/tests/e2e_wss_x.rs
NEXTEST_RUNNER=runner run_script
expect_ok
[[ "$runner_log" == *$'\n--plan\n-p intentd --test suite_wss -E (binary_id(=intentd::suite_wss)&test(/^(e2e_wss_x)::/))\n'* ]] ||
  fail "$case_name runner argv: $runner_log"

# Structured export must describe the same argv without changing execution.
case_name="structured plan export preserves execution and empty selections"
reset_repo
edit crates/alpha/src/lib.rs
edit crates/beta/src/main.rs
run_script --instrumented --plan-json "$temp_dir/plans.json"
[[ "$status" -eq 0 ]] || fail "$case_name: $stderr"
expect_cov "-p alpha --lib --bins --tests" "-p beta --bins --tests"
python3 -I -B -S - "$temp_dir/plans.json" "$(g rev-parse HEAD)" <<'PYTHON'
import json, sys
p = json.load(open(sys.argv[1]))
assert p == {"version": 1, "head": sys.argv[2], "mergeBase": sys.argv[2],
             "plans": [["-p", "alpha", "--lib", "--bins", "--tests"],
                       ["-p", "beta", "--bins", "--tests"]]}, p
PYTHON
reset_repo
run_script --instrumented --dry-run --plan-json "$temp_dir/plans.json"
[[ "$status" -eq 0 && -z "$cargo_log" ]] || fail "$case_name empty: $stderr"
python3 -I -B -S - "$temp_dir/plans.json" <<'PYTHON'
import json, sys
assert json.load(open(sys.argv[1]))["plans"] == []
PYTHON
run_script --instrumented --plan-json "$temp_dir/absent/plans.json"
[[ "$status" -ne 0 && -z "$cargo_log" ]] || fail "$case_name ignored export failure"

# .config/e2e-test-map.txt: a changed source the map names also selects the
# end-to-end modules it maps to (intentd#2617: a script-binding change broke an
# end-to-end test only the merge queue ran), in the suite-module filter shape.
e2e_script_plan="-p intentd --test e2e_wss_agent_lifecycle --test suite_e2e -E (binary_id(=intentd::e2e_wss_agent_lifecycle)&test(/^(helper)::/))|(binary_id(=intentd::suite_e2e)&test(/^(e2e_core::inner)::/))"

case_name="mapped source selects its end-to-end modules"
reset_repo
edit crates/delta/src/script.rs
run_script
expect_ok
expect_cargo "-p delta --lib --bins --tests" "$e2e_script_plan"
[[ "$stdout" == *"[test-changed] note: crates/delta/src/script.rs is mapped to tests of other targets in .config/e2e-test-map.txt"* ]] ||
  fail "$case_name: no mapping note: $stdout"
[[ "$stdout" == *"[test-changed] cargo nextest run -p intentd --test e2e_wss_agent_lifecycle --test suite_e2e -E '(binary_id(=intentd::e2e_wss_agent_lifecycle)&test(/^(helper)::/))|(binary_id(=intentd::suite_e2e)&test(/^(e2e_core::inner)::/))'"* ]] ||
  fail "$case_name plan line is not a pasteable command: $stdout"

case_name="instrumented mapped source selects its end-to-end modules"
reset_repo
edit crates/delta/src/script.rs
run_script --instrumented
expect_ok
cov_expected="$repo: INTENTD_TEST_TIMEOUT_MULTIPLIER=3 llvm-cov --no-report nextest -p delta --lib --bins --tests --no-tests=warn -E not test(/^auggie_context_e2e::/)"$'\n'"$repo: INTENTD_TEST_TIMEOUT_MULTIPLIER=3 llvm-cov --no-report nextest -p intentd --test e2e_wss_agent_lifecycle --test suite_e2e --no-tests=warn -E ((binary_id(=intentd::e2e_wss_agent_lifecycle)&test(/^(helper)::/))|(binary_id(=intentd::suite_e2e)&test(/^(e2e_core::inner)::/))) and (not test(/^auggie_context_e2e::/))"
[[ "$cargo_log" == "$cov_expected" ]] || fail "$case_name: cargo argv was"$'\n'"$cargo_log"$'\n'"expected"$'\n'"$cov_expected"

case_name="mapped glob matches a new untracked source"
reset_repo
write crates/delta/src/monitor_v2.rs
run_script
expect_ok
expect_cargo "-p delta --lib --bins --tests" "-p intentd --test suite_e2e -E (binary_id(=intentd::suite_e2e)&test(/^(e2e_shared::helper)::/))"

case_name="map entry without a module selects the whole binary"
reset_repo
edit crates/delta/src/whole.rs
run_script
expect_ok
expect_cargo "-p delta --lib --bins --tests" "-p intentd --test suite_wss"

case_name="unmapped source in a mapped crate selects no end-to-end tests"
reset_repo
edit crates/delta/src/lib.rs
run_script
expect_ok
expect_cargo "-p delta --lib --bins --tests"
[[ "$stdout" != *"end-to-end"* ]] || fail "$case_name printed a mapping note: $stdout"

case_name="a broader selection of the mapped crate subsumes its end-to-end modules"
reset_repo
edit crates/delta/src/script.rs
edit crates/intentd/src/main.rs
run_script
expect_ok
expect_cargo "-p delta --lib --bins --tests" "-p intentd --bins --tests"

case_name="a mapped binary that also changed as a whole is named once"
reset_repo
edit crates/delta/src/script.rs
edit crates/intentd/tests/e2e_wss_agent_lifecycle.rs
run_script
expect_ok
expect_cargo "-p delta --lib --bins --tests" "-p intentd --test e2e_wss_agent_lifecycle --test suite_e2e -E binary_id(=intentd::e2e_wss_agent_lifecycle)|(binary_id(=intentd::suite_e2e)&test(/^(e2e_core::inner)::/))"

case_name="mapped modules join a changed module of the same suite"
reset_repo
edit crates/delta/src/monitor.rs
edit crates/intentd/tests/e2e_core.rs
run_script
expect_ok
expect_cargo "-p delta --lib --bins --tests" "-p intentd --test suite_e2e -E (binary_id(=intentd::suite_e2e)&test(/^(e2e_core|e2e_shared::helper)::/))"

case_name="editing the map selects every mapped end-to-end module, not the full suite"
reset_repo
echo "# a new comment" >>"$repo/.config/e2e-test-map.txt"
run_script
expect_ok
expect_cargo "-p intentd --test suite_wss --test e2e_wss_agent_lifecycle --test suite_e2e -E binary_id(=intentd::suite_wss)|(binary_id(=intentd::e2e_wss_agent_lifecycle)&test(/^(helper)::/))|(binary_id(=intentd::suite_e2e)&test(/^(e2e_core::inner|e2e_shared::helper)::/))"
[[ "$stdout" == *"[test-changed] note: .config/e2e-test-map.txt changed; every mapped test module runs"* ]] ||
  fail "$case_name: no map note: $stdout"

case_name="a checkout without the map keeps the per-crate selection"
reset_repo
g rm -q .config/e2e-test-map.txt
commit_all "no map"
edit crates/delta/src/script.rs
run_script --base HEAD
expect_ok
expect_cargo "-p delta --lib --bins --tests"

# Map validation: every invocation (and --check-map alone) rejects an entry
# whose source glob, test binary or module no longer exists, naming the line.
case_name="check-map accepts a valid map"
reset_repo
run_script --check-map
expect_ok
[[ "$stdout" == "[check-map] .config/e2e-test-map.txt: 4 entries valid" ]] || fail "$case_name printed '$stdout'"
[[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"

# expect_map_error <expected stderr line>...: both a selection run and
# --check-map exit 2 naming every problem, without running cargo.
expect_map_error() {
  local mode line
  for mode in run check; do
    if [[ "$mode" == check ]]; then
      run_script --check-map
    else
      edit crates/alpha/tests/one.rs
      run_script
    fi
    [[ "$status" -eq 2 ]] || fail "$case_name ($mode) exited $status (expected 2): $stderr"
    for line in "$@"; do
      [[ "$stderr" == *"$line"* ]] || fail "$case_name ($mode): stderr is missing '$line':"$'\n'"$stderr"
    done
    [[ "$(grep -c '\.config/e2e-test-map\.txt:[0-9]*:' <<<"$stderr")" -eq $# ]] || fail "$case_name ($mode): expected $# problem line(s):"$'\n'"$stderr"
    [[ "$stderr" == *"invalid end-to-end test map"* ]] || fail "$case_name ($mode): no summary: $stderr"
    [[ -z "$cargo_log" ]] || fail "$case_name ($mode) invoked cargo: $cargo_log"
  done
}

case_name="map naming a removed module segment"
reset_repo
write crates/intentd/tests/e2e_core.rs '//! inner was removed'
expect_map_error ".config/e2e-test-map.txt:4: intentd::suite_e2e module e2e_core::inner: crates/intentd/tests/e2e_core.rs declares no 'mod inner;'"

case_name="map naming a module whose #[path] file is gone"
reset_repo
rm "$repo/crates/intentd/tests/e2e_shared/helper.rs"
expect_map_error ".config/e2e-test-map.txt:5: intentd::e2e_wss_agent_lifecycle module helper: crates/intentd/tests/e2e_shared/helper.rs does not exist" \
  ".config/e2e-test-map.txt:6: intentd::suite_e2e module e2e_shared::helper: crates/intentd/tests/e2e_shared/helper.rs does not exist"

case_name="map naming a removed module file"
reset_repo
rm "$repo/crates/intentd/tests/e2e_core/inner.rs"
expect_map_error ".config/e2e-test-map.txt:4: intentd::suite_e2e module e2e_core::inner: crates/intentd/tests/e2e_core/inner.rs does not exist"

case_name="map naming a removed test binary"
reset_repo
echo "crates/delta/src/lib.rs intentd::suite_gone e2e_core" >>"$repo/.config/e2e-test-map.txt"
expect_map_error ".config/e2e-test-map.txt:8: intentd::suite_gone: crates/intentd/tests/suite_gone.rs does not exist"

case_name="map source glob matching no file"
reset_repo
rm "$repo/crates/delta/src/whole.rs"
echo "crates/delta/src/gone*.rs intentd::suite_wss" >>"$repo/.config/e2e-test-map.txt"
expect_map_error ".config/e2e-test-map.txt:7: source glob 'crates/delta/src/whole.rs' matches no file" \
  ".config/e2e-test-map.txt:8: source glob 'crates/delta/src/gone*.rs' matches no file"

case_name="malformed map lines"
reset_repo
printf '%s\n' "crates/delta/src/lib.rs intentd" "crates/delta/src/lib.rs intentd::suite_e2e e2e_core extra" \
  "crates/delta/src/lib.rs intentd::suite_e2e e2e_core::" >>"$repo/.config/e2e-test-map.txt"
expect_map_error ".config/e2e-test-map.txt:8: expected '<source glob> <crate>::<test binary> [<module path>]'" \
  ".config/e2e-test-map.txt:9: expected '<source glob> <crate>::<test binary> [<module path>]'" \
  ".config/e2e-test-map.txt:10: intentd::suite_e2e module e2e_core::: empty segment"

case_name="check-map requires the map"
reset_repo
rm "$repo/.config/e2e-test-map.txt"
run_script --check-map
[[ "$status" -eq 2 ]] || fail "$case_name exited $status (expected 2): $stderr"
[[ "$stderr" == "[check-map] .config/e2e-test-map.txt does not exist" ]] || fail "$case_name stderr: $stderr"

case_name="map naming a test file that is not a test target"
reset_repo
write crates/intentd/Cargo.toml $'[package]\nname = "intentd"\nautotests = false\n\n[[test]]\nname = "suite_e2e"\n\n[[test]]\nname = "suite_wss"\n\n[[test]]\nname = "e2e_wss_agent_lifecycle"\n\n[dev-dependencies]\nname = "e2e_core"'
echo "crates/delta/src/lib.rs intentd::e2e_core inner" >>"$repo/.config/e2e-test-map.txt"
expect_map_error ".config/e2e-test-map.txt:8: intentd::e2e_core: crates/intentd/Cargo.toml sets autotests = false and declares no [[test]] named e2e_core"

case_name="autotests = false map with registered targets is valid"
reset_repo
write crates/intentd/Cargo.toml $'[package]\nname = "intentd"\nautotests = false\n\n[[test]]\nname = "suite_e2e"\n\n[[test]]\nname = "suite_wss"\n\n[[test]]\nname = "e2e_wss_agent_lifecycle"'
run_script --check-map
expect_ok
[[ "$stdout" == "[check-map] .config/e2e-test-map.txt: 4 entries valid" ]] || fail "$case_name printed '$stdout'"

# rustc resolves the children of a #[path]-loaded file in that file's own
# directory, as for a mod.rs file.
case_name="map module below a #[path]-loaded file"
reset_repo
write crates/intentd/tests/e2e_shared/helper.rs 'mod deep;'
write crates/intentd/tests/e2e_shared/deep.rs
echo "crates/delta/src/lib.rs intentd::suite_e2e e2e_shared::helper::deep" >>"$repo/.config/e2e-test-map.txt"
run_script --check-map
expect_ok
[[ "$stdout" == "[check-map] .config/e2e-test-map.txt: 5 entries valid" ]] || fail "$case_name printed '$stdout'"

case_name="map declarations: comments, attribute spacing, one-line attributes, inline modules"
reset_repo
write crates/intentd/tests/suite_lex.rs $'//! lex suite\n#[path = "lex/a.rs"]\n\n// a comment between the attribute and the module\nmod a;\n#[path="lex/b.rs"]\n#[cfg(unix)]\npub(crate) mod b;\n#[cfg(unix)] mod c;\n#[path = "lex/d.rs"] pub mod d;\nmod e {\n    mod f {}\n}\nmod g; // trailing'
write crates/intentd/tests/lex/a.rs
write crates/intentd/tests/lex/b.rs
write crates/intentd/tests/c.rs
write crates/intentd/tests/lex/d.rs
write crates/intentd/tests/g/mod.rs
printf '%s\n' "crates/delta/src/lib.rs intentd::suite_lex a" "crates/delta/src/lib.rs intentd::suite_lex b" \
  "crates/delta/src/lib.rs intentd::suite_lex c" "crates/delta/src/lib.rs intentd::suite_lex d" \
  "crates/delta/src/lib.rs intentd::suite_lex e::f" "crates/delta/src/lib.rs intentd::suite_lex g" >>"$repo/.config/e2e-test-map.txt"
run_script --check-map
expect_ok
[[ "$stdout" == "[check-map] .config/e2e-test-map.txt: 10 entries valid" ]] || fail "$case_name printed '$stdout'"

case_name="deleting the map needs the full suite"
reset_repo
g rm -q .config/e2e-test-map.txt
edit crates/delta/src/script.rs
run_script
[[ "$status" -eq 3 ]] || fail "$case_name exited $status (expected 3): $stderr"
[[ "$stderr" == *"  .config/e2e-test-map.txt"* ]] || fail "$case_name stderr: $stderr"
[[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"

case_name="instrumented run skips a mapped auggie_context_e2e module"
reset_repo
echo "crates/delta/src/lib.rs intentd::suite_e2e auggie_context_e2e" >>"$repo/.config/e2e-test-map.txt"
commit_all
edit crates/delta/src/lib.rs
run_script --instrumented --base HEAD
expect_ok
expect_cov "-p delta --lib --bins --tests"
: >"$temp_dir/cargo.log"
run_script --base HEAD
expect_ok
expect_cargo "-p delta --lib --bins --tests" "-p intentd --test suite_e2e -E (binary_id(=intentd::suite_e2e)&test(/^(auggie_context_e2e)::/))"

# <crate>::lib map entries select library unit-test modules of another crate
# (intentd#2543: an adapter pin bump in intent-providers broke intent-services
# unit tests that only the merge queue ran). alpha's lib gets an inline test
# module and a #[path] test module of a non-root file, as intent-services'
# model_preference::tests and agent_workers::tests are.
lib_fixture() {
  write crates/alpha/src/lib.rs $'mod util;\nmod workers;\n#[cfg(test)]\nmod tests {\n}'
  write crates/alpha/src/workers.rs $'#[cfg(test)]\n#[path = "workers_tests.rs"]\nmod tests;'
  write crates/alpha/src/workers_tests.rs
  printf '%s\n' "$@" >>"$repo/.config/e2e-test-map.txt"
  commit_all "lib fixture"
}

case_name="mapped source selects library unit-test modules of another crate"
reset_repo
lib_fixture "crates/delta/src/script.rs alpha::lib workers::tests" "crates/delta/src/script.rs alpha::lib tests"
edit crates/delta/src/script.rs
run_script --base HEAD
expect_ok
expect_cargo "-p alpha --lib -E (binary_id(=alpha)&test(/^(tests|workers::tests)::/))" "-p delta --lib --bins --tests" "$e2e_script_plan"
[[ "$stdout" == *"[test-changed] cargo nextest run -p alpha --lib -E '(binary_id(=alpha)&test(/^(tests|workers::tests)::/))'"* ]] ||
  fail "$case_name plan line is not a pasteable command: $stdout"

case_name="a whole-lib entry selects --lib without a filterset"
reset_repo
lib_fixture "crates/delta/src/whole.rs alpha::lib" "crates/delta/src/whole.rs alpha::lib tests"
edit crates/delta/src/whole.rs
run_script --base HEAD
expect_ok
expect_cargo "-p alpha --lib" "-p delta --lib --bins --tests" "-p intentd --test suite_wss"

case_name="library modules share one filterset with the crate's other mapped targets"
reset_repo
lib_fixture "crates/delta/src/whole.rs alpha::lib tests" "crates/delta/src/whole.rs alpha::one"
edit crates/delta/src/whole.rs
run_script --base HEAD
expect_ok
expect_cargo "-p alpha --lib --test one -E (binary_id(=alpha)&test(/^(tests)::/))|binary_id(=alpha::one)" "-p delta --lib --bins --tests" "-p intentd --test suite_wss"

case_name="a whole lib and a whole test binary need no filterset"
reset_repo
lib_fixture "crates/delta/src/whole.rs alpha::lib" "crates/delta/src/whole.rs alpha::one"
edit crates/delta/src/whole.rs
run_script --base HEAD
expect_ok
expect_cargo "-p alpha --lib --test one" "-p delta --lib --bins --tests" "-p intentd --test suite_wss"

case_name="a src change of the mapped crate subsumes its library modules"
reset_repo
lib_fixture "crates/delta/src/whole.rs alpha::lib tests"
edit crates/delta/src/whole.rs
edit crates/alpha/src/workers.rs
run_script --base HEAD
expect_ok
expect_cargo "-p alpha -p delta --lib --bins --tests" "-p intentd --test suite_wss"

case_name="instrumented library module ANDs the exclusion into its filterset"
reset_repo
lib_fixture "crates/delta/src/whole.rs alpha::lib tests"
edit crates/delta/src/whole.rs
run_script --instrumented --base HEAD
expect_ok
cov_expected="$repo: INTENTD_TEST_TIMEOUT_MULTIPLIER=3 llvm-cov --no-report nextest -p alpha --lib --no-tests=warn -E ((binary_id(=alpha)&test(/^(tests)::/))) and (not test(/^auggie_context_e2e::/))"$'\n'"$repo: INTENTD_TEST_TIMEOUT_MULTIPLIER=3 llvm-cov --no-report nextest -p delta --lib --bins --tests --no-tests=warn -E not test(/^auggie_context_e2e::/)"$'\n'"$repo: INTENTD_TEST_TIMEOUT_MULTIPLIER=3 llvm-cov --no-report nextest -p intentd --test suite_wss --no-tests=warn -E not test(/^auggie_context_e2e::/)"
[[ "$cargo_log" == "$cov_expected" ]] || fail "$case_name: cargo argv was"$'\n'"$cargo_log"$'\n'"expected"$'\n'"$cov_expected"

case_name="check-map accepts library modules"
reset_repo
lib_fixture "crates/delta/src/lib.rs alpha::lib tests" "crates/delta/src/lib.rs alpha::lib workers::tests" \
  "crates/delta/src/lib.rs alpha::lib util" "crates/delta/src/lib.rs alpha::lib"
run_script --check-map
expect_ok
[[ "$stdout" == "[check-map] .config/e2e-test-map.txt: 8 entries valid" ]] || fail "$case_name printed '$stdout'"

case_name="map naming a removed library module"
reset_repo
lib_fixture "crates/delta/src/lib.rs alpha::lib workers::tests" "crates/delta/src/lib.rs alpha::lib gone"
write crates/alpha/src/workers.rs '//! tests were removed'
expect_map_error ".config/e2e-test-map.txt:8: alpha::lib module workers::tests: crates/alpha/src/workers.rs declares no 'mod tests;'" \
  ".config/e2e-test-map.txt:9: alpha::lib module gone: crates/alpha/src/lib.rs declares no 'mod gone;'"

case_name="map naming the lib of a crate without one, or with a tests/lib.rs"
reset_repo
write crates/gamma/tests/lib.rs
printf '%s\n' "crates/delta/src/lib.rs beta::lib" "crates/delta/src/lib.rs gamma::lib" >>"$repo/.config/e2e-test-map.txt"
expect_map_error ".config/e2e-test-map.txt:8: beta::lib: crates/beta/src/lib.rs does not exist" \
  ".config/e2e-test-map.txt:9: gamma::lib is ambiguous: crates/gamma/tests/lib.rs also exists"

case_name="map naming a lib its manifest moves or opts out of tests"
reset_repo
write crates/alpha/Cargo.toml $'[package]\nname = "alpha"\n\n[lib]\ntest = false'
write crates/gamma/Cargo.toml $'[package]\nname = "gamma"\npath = "ignored-outside-lib"\n\n[lib]\npath = "src/other.rs"'
printf '%s\n' "crates/delta/src/lib.rs alpha::lib" "crates/delta/src/lib.rs gamma::lib" >>"$repo/.config/e2e-test-map.txt"
expect_map_error ".config/e2e-test-map.txt:8: alpha::lib: crates/alpha/Cargo.toml sets [lib] test = false" \
  ".config/e2e-test-map.txt:9: gamma::lib: crates/gamma/Cargo.toml sets [lib] path = \"src/other.rs\", not src/lib.rs"

case_name="a library module and a suite module of one crate share one filterset"
reset_repo
write crates/intentd/src/lib.rs $'#[cfg(test)]\nmod tests {\n}'
lib_fixture "crates/delta/src/lib.rs intentd::lib tests" "crates/delta/src/lib.rs intentd::suite_e2e e2e_core::inner"
edit crates/delta/src/lib.rs
run_script --base HEAD
expect_ok
expect_cargo "-p delta --lib --bins --tests" "-p intentd --lib --test suite_e2e -E (binary_id(=intentd)&test(/^(tests)::/))|(binary_id(=intentd::suite_e2e)&test(/^(e2e_core::inner)::/))"

case_name="editing the map also selects every mapped library module"
reset_repo
lib_fixture "crates/delta/src/lib.rs alpha::lib tests"
echo "# a new comment" >>"$repo/.config/e2e-test-map.txt"
run_script --base HEAD
expect_ok
expect_cargo "-p alpha --lib -E (binary_id(=alpha)&test(/^(tests)::/))" "-p intentd --test suite_wss --test e2e_wss_agent_lifecycle --test suite_e2e -E binary_id(=intentd::suite_wss)|(binary_id(=intentd::e2e_wss_agent_lifecycle)&test(/^(helper)::/))|(binary_id(=intentd::suite_e2e)&test(/^(e2e_core::inner|e2e_shared::helper)::/))"

# Source lints (crates/<c>/tests/*_lint.rs) scan other crates' source text,
# src and test code alike, so any selected change under crates/ also selects
# every lint binary, and only those of a crate it does not otherwise select
# (intentd#3742: an intent-services-only change broke intent-core's
# queue_entry_egress_lint, which test-changed never ran). intentd's lint is a
# [[test]] of an autotests = false manifest; its unregistered stray_lint.rs is
# not a target, so it is left out.
lint_fixture() {
  write crates/intent-core/tests/queue_entry_egress_lint.rs
  write crates/intent-core/tests/fixed_sleep_lint.rs
  write crates/intent-services/tests/note_write_path_lint.rs
  write crates/intentd/Cargo.toml $'[package]\nname = "intentd"\nautotests = false\n\n[dependencies.intent-services]\nworkspace = true\n\n[[test]]\nname = "suite_e2e"\n\n[[test]]\nname = "suite_wss"\n\n[[test]]\nname = "e2e_wss_agent_lifecycle"\n\n[[test]]\nname = "tmp_hygiene_lint"'
  write crates/intentd/tests/tmp_hygiene_lint.rs
  write crates/intentd/tests/stray_lint.rs
  commit_all "lint fixture"
}
lint_core_plan="-p intent-core --test fixed_sleep_lint --test queue_entry_egress_lint"
lint_services_plan="-p intent-services --test note_write_path_lint"
lint_intentd_plan="-p intentd --test tmp_hygiene_lint"
lint_note="[test-changed] note: crates/ changed; every source lint (*_lint) runs too"

case_name="an intent-services-only src change runs every crate's source lints"
reset_repo
lint_fixture
edit crates/intent-services/src/lib.rs
DRY_RUN=1 run_script --base HEAD
expect_ok
expect_plan "-p intent-app -p intent-services -p intent-svc-transfer --lib --bins --tests" "$lint_core_plan" "$lint_intentd_plan"
[[ "$stdout" == *"$lint_note"* ]] || fail "$case_name did not note the source lints: $stdout"
[[ -z "$cargo_log" ]] || fail "$case_name dry run invoked cargo: $cargo_log"
run_script --base HEAD
expect_ok
expect_cargo "-p intent-app -p intent-services -p intent-svc-transfer --lib --bins --tests" "$lint_core_plan" "$lint_intentd_plan"

case_name="a leaf crate src change runs the source lints beside its own tests"
reset_repo
lint_fixture
edit crates/gamma/src/lib.rs
run_script --base HEAD
expect_ok
expect_cargo "-p gamma --lib --bins --tests" "$lint_core_plan" "$lint_services_plan" "$lint_intentd_plan"

case_name="source lints join a crate's other selected test targets"
reset_repo
lint_fixture
edit crates/gamma/src/lib.rs
edit crates/intent-core/tests/core.rs
run_script --base HEAD
expect_ok
expect_cargo "-p gamma --lib --bins --tests" "-p intent-core --test core --test fixed_sleep_lint --test queue_entry_egress_lint" "$lint_services_plan" "$lint_intentd_plan"

# Test-code lints (fixed_sleep, tmp_hygiene, ...) scan crates/*/tests/**.
case_name="a test-only change runs the source lints"
reset_repo
lint_fixture
edit crates/alpha/tests/one.rs
run_script --base HEAD
expect_ok
expect_cargo "-p alpha --test one" "$lint_core_plan" "$lint_services_plan" "$lint_intentd_plan"

case_name="a non-src crate file runs the source lints"
reset_repo
lint_fixture
edit crates/beta/migrations/001.sql
run_script --base HEAD
expect_ok
expect_cargo "-p beta" "$lint_core_plan" "$lint_services_plan" "$lint_intentd_plan"

case_name="an ignored crate path or a map-only edit does not run the source lints"
reset_repo
lint_fixture
edit crates/alpha/benches/bench.rs
run_script --base HEAD
expect_ok
[[ -z "$cargo_log" && "$stdout" != *"$lint_note"* ]] || fail "$case_name ran the lints: $stdout"
reset_repo
lint_fixture
echo "# a new comment" >>"$repo/.config/e2e-test-map.txt"
run_script --base HEAD
expect_ok
[[ -n "$cargo_log" && "$cargo_log" != *_lint* && "$stdout" != *"$lint_note"* ]] || fail "$case_name: a map edit ran the lints: $stdout"

case_name="an instrumented src change leaves the source lints to CI's check job"
reset_repo
lint_fixture
edit crates/gamma/src/lib.rs
run_script --instrumented --base HEAD
expect_ok
expect_cov "-p gamma --lib --bins --tests"

# --print-lints lists the same source lints, every one (also those of a crate
# the change selects whole), as "<crate>\t<test target>" lines with nothing
# else on stdout, and runs nothing: `make test-select` adds them to its
# filterset (intentd#4018 failed CI twice on lints a test-select run skipped).
all_lints=$'intent-core\tfixed_sleep_lint\nintent-core\tqueue_entry_egress_lint\nintent-services\tnote_write_path_lint\nintentd\ttmp_hygiene_lint'

case_name="--print-lints lists every source lint for a crates/ change and runs nothing"
reset_repo
lint_fixture
edit crates/intent-services/src/lib.rs
run_script --print-lints --base HEAD
expect_ok
[[ "$stdout" == "$all_lints" ]] || fail "$case_name: printed"$'\n'"$stdout"
[[ -z "$cargo_log" && -z "$runner_log" ]] || fail "$case_name ran tests: $cargo_log$runner_log"

case_name="--print-lints counts an uncommitted test-only edit and BASE from the environment"
reset_repo
lint_fixture
edit crates/alpha/tests/one.rs
BASE=HEAD run_script --print-lints
expect_ok
[[ "$stdout" == "$all_lints" ]] || fail "$case_name: printed"$'\n'"$stdout"

case_name="--print-lints still lists the lints beside a build-wide change"
reset_repo
lint_fixture
edit crates/gamma/src/lib.rs
edit Cargo.lock
run_script --print-lints --base=HEAD
expect_ok
[[ "$stdout" == "$all_lints" ]] || fail "$case_name: printed"$'\n'"$stdout"

# A build-wide change sends test-changed to the full suite, which runs every
# lint, and lints read crates/*/Cargo.toml (test target registration, sqlx).
case_name="--print-lints lists every source lint for a build-wide change alone"
for path in crates/beta/Cargo.toml Cargo.lock scripts/tool.sh; do
  reset_repo
  lint_fixture
  edit "$path"
  run_script --print-lints --base HEAD
  expect_ok
  [[ "$stdout" == "$all_lints" ]] || fail "$case_name ($path): printed"$'\n'"$stdout"
done

case_name="--print-lints prints nothing for ignored and inert paths"
for path in crates/alpha/benches/bench.rs docs/guide.md README.md; do
  reset_repo
  lint_fixture
  edit "$path"
  run_script --print-lints --base HEAD
  expect_ok
  [[ -z "$stdout" && -z "$cargo_log" ]] || fail "$case_name ($path): printed '$stdout', cargo '$cargo_log'"
done

case_name="--print-lints takes only --base"
for flags in "--instrumented" "--dry-run" "--check-map" "--print-edges" "--features x" "--plan-json p.json" "--runner r"; do
  reset_repo
  # shellcheck disable=SC2086 # each case is a flag and its value
  run_script --print-lints $flags
  [[ "$status" -eq 2 && "$stderr" == *Usage:* ]] || fail "$case_name ($flags): exited $status: $stderr"
done

case_name="--print-lints exits 4 when BASE is unknown"
reset_repo
lint_fixture
edit crates/gamma/src/lib.rs
run_script --print-lints --base origin/nope
[[ "$status" -eq 4 && -z "$stdout" ]] || fail "$case_name: exited $status, printed '$stdout'"

# --features LIST (make test-changed / coverage-changed FEATURES=...) reaches
# the plans of the crates that have each feature. A selection whose every test
# target is cfg-gated on a feature that is off would build empty binaries and
# fail as "no tests to run"; the script fails it first, naming the FEATURES
# value (intent-hq/intent: test-changed dropped FEATURES=intentd-orchestrator/postgres).
feature_fixture() {
  write crates/orch/Cargo.toml $'[package]\nname = "orch"\n\n[features]\n# a comment\npostgres = ["alpha/extra"]\nextra = []\n\n[dependencies]\nalpha = { path = "../alpha" }\n\n[[bin]]\nname = "orch"\nrequired-features = ["postgres"]'
  write crates/orch/src/lib.rs
  write crates/orch/tests/gated.rs $'//! Needs the postgres feature.\n#![cfg(feature = "postgres")] // the store\n\nuse alpha as _;'
  write crates/orch/tests/gated_unix.rs $'#![cfg(all(feature = "postgres", unix))]'
  write crates/orch/tests/either.rs $'#![cfg(any(feature = "postgres", unix))]'
  write crates/orch/tests/plain.rs
  write crates/orch/tests/multi.rs $'//! Multi-line gate.\n#![cfg(all(\n    feature = "postgres",\n    not(windows),\n))]'
  write crates/orch/tests/second.rs $'#![cfg(not(windows))]\n#![allow(unused)]\n#![cfg(feature = "postgres")]'
  # opt turns its gating features on itself: by default, from another
  # feature, or through a dev-dependency on itself.
  write crates/opt/Cargo.toml $'[package]\nname = "opt"\n\n[features]\ndefault = ["db"]\ndb = []\nfull = ["more"]\nmore = []\nseam = []\n\n[dev-dependencies]\nopt = { path = ".", features = ["seam"] }'
  write crates/opt/tests/by_default.rs $'#![cfg(feature = "db")]'
  write crates/opt/tests/by_feature.rs $'#![cfg(feature = "more")]'
  write crates/opt/tests/by_dev_dep.rs $'#![cfg(feature = "seam")]'
  write crates/gamma/tests/gated.rs
  commit_all "feature fixture"
}

case_name="--features reaches the plan of the crate that has the feature"
reset_repo
feature_fixture
edit crates/orch/tests/gated.rs
edit crates/alpha/tests/one.rs
DRY_RUN=1 run_script --base HEAD --features orch/postgres
expect_ok
expect_plan "-p alpha --test one" "-p orch --test gated --features orch/postgres"
[[ -z "$cargo_log" ]] || fail "$case_name dry run invoked cargo: $cargo_log"
clear_logs
run_script --base HEAD --features=orch/postgres
expect_ok
expect_cargo "-p alpha --test one" "-p orch --test gated --features orch/postgres"
clear_logs
NEXTEST_RUNNER="$bin_dir/runner" run_script --base HEAD --features orch/postgres
expect_ok
expect_runner --plan "-p alpha --test one" --plan "-p orch --test gated --features orch/postgres" --base HEAD --label test-changed
clear_logs
run_script --base HEAD --instrumented --features orch/postgres
expect_ok
expect_cov "-p alpha --test one" "-p orch --test gated --features orch/postgres"

case_name="a bare --features name reaches every plan whose crate declares it"
reset_repo
feature_fixture
edit crates/orch/tests/gated.rs
edit crates/alpha/tests/one.rs
run_script --base HEAD --features postgres
expect_ok
expect_cargo "-p alpha --test one" "-p orch --test gated --features postgres"

case_name="a --features list may mix commas and spaces"
reset_repo
feature_fixture
edit crates/orch/tests/gated.rs
run_script --base HEAD --features ' orch/postgres, orch/extra '
expect_ok
expect_cargo "-p orch --test gated --features orch/postgres,orch/extra"

case_name="a --features item no selected crate has is noted, not applied"
reset_repo
feature_fixture
edit crates/alpha/tests/one.rs
run_script --base HEAD --features orch/postgres
[[ "$status" -eq 0 ]] || fail "$case_name exited $status: $stderr"
expect_cargo "-p alpha --test one"
[[ "$stdout" == *"[test-changed] note: FEATURES orch/postgres matches no selected crate"* ]] || fail "$case_name: no note: $stdout"

case_name="a selection gated on a feature that is off fails early naming FEATURES"
reset_repo
feature_fixture
edit crates/orch/tests/gated.rs
edit crates/orch/tests/gated_unix.rs
edit crates/alpha/tests/one.rs
DRY_RUN=1 run_script --base HEAD
[[ "$status" -eq 2 ]] || fail "$case_name exited $status (expected 2): $stderr"
[[ "$stderr" == *"[test-changed] -p orch --test gated --test gated_unix runs no tests: its targets build only with FEATURES=orch/postgres; rerun with it"* ]] || fail "$case_name stderr: $stderr"
clear_logs
run_script --base HEAD --features orch/extra
[[ "$status" -eq 2 ]] || fail "$case_name exited $status with another feature (expected 2): $stderr"
[[ -z "$cargo_log" ]] || fail "$case_name invoked cargo: $cargo_log"
clear_logs
NEXTEST_RUNNER="$bin_dir/runner" run_script --base HEAD
[[ "$status" -eq 2 && -z "$runner_log" ]] || fail "$case_name: runner ran or exit $status: $runner_log"

case_name="multi-line and later inner cfg gates fail early too"
for target in multi second; do
  reset_repo
  feature_fixture
  edit "crates/orch/tests/$target.rs"
  run_script --base HEAD
  [[ "$status" -eq 2 && "$stderr" == *"-p orch --test $target runs no tests: its targets build only with FEATURES=orch/postgres"* ]] ||
    fail "$case_name ($target) exited $status: $stderr"
done

case_name="a gate the crate's own manifest can turn on is left to cargo"
reset_repo
feature_fixture
edit crates/opt/tests/by_default.rs
edit crates/opt/tests/by_feature.rs
edit crates/opt/tests/by_dev_dep.rs
run_script --base HEAD
expect_ok
expect_cargo "-p opt --test by_default --test by_dev_dep --test by_feature"

case_name="a gated target grouped with an ungated one of the same name runs"
reset_repo
feature_fixture
edit crates/orch/tests/gated.rs
edit crates/gamma/tests/gated.rs
run_script --base HEAD
expect_ok
expect_cargo "-p gamma -p orch --test gated"

case_name="a gated selection runs once its feature is on"
reset_repo
feature_fixture
edit crates/orch/tests/gated_unix.rs
run_script --base HEAD --features postgres
expect_ok
expect_cargo "-p orch --test gated_unix --features postgres"

case_name="a selection with an ungated target runs and notes the gated one"
reset_repo
feature_fixture
edit crates/orch/tests/gated.rs
edit crates/orch/tests/either.rs
edit crates/orch/tests/plain.rs
run_script --base HEAD
expect_ok
expect_cargo "-p orch --test either --test gated --test plain"
[[ "$stdout" == *"[test-changed] note: --test gated of orch builds only with FEATURES=orch/postgres; this run leaves it out"* ]] || fail "$case_name: no note: $stdout"
[[ "$stdout" != *"either of orch"* ]] || fail "$case_name: an any() gate was noted: $stdout"

case_name="an instrumented gated selection warns and runs, as --no-tests=warn does"
reset_repo
feature_fixture
edit crates/orch/tests/gated.rs
run_script --base HEAD --instrumented
[[ "$status" -eq 0 ]] || fail "$case_name exited $status: $stderr"
expect_cov "-p orch --test gated"
[[ "$stdout" == *"[coverage-changed] note: -p orch --test gated runs no tests: its targets build only with FEATURES=orch/postgres"* ]] || fail "$case_name: no note: $stdout"

required_features_fixture() {
  write crates/reqcrate/Cargo.toml $'[package]\nname = "reqcrate"\nautotests = false\n\n[features]\ndefault = ["by_default_root"]\nby_default_root = ["by_default"]\nby_default = []\nfixtures = []\nfull = ["fixtures"]\nextra = []\n\n[dev-dependencies]\n# Another crate enabling the same feature name must NOT satisfy reqcrate\'s own required-features.\nalpha = { path = "../alpha", features = ["fixtures"] }\n\n[[test]]\nname = "suite_a"\n\n[[test]]\nname = "plain"\n\n[[test]]\nname = "req_one"\nrequired-features = ["fixtures"]\n\n[[test]]\nrequired-features = [\n    "fixtures", # comment\n    "extra",\n]\nname = "req_multi"\n\n[[test]]\nname = "req_default"\nrequired-features = ["by_default"]'
  write crates/reqcrate/src/lib.rs
  write crates/reqcrate/tests/suite_a.rs $'mod m1;\nmod m2;'
  write crates/reqcrate/tests/m1.rs
  write crates/reqcrate/tests/m2.rs
  write crates/reqcrate/tests/plain.rs
  write crates/reqcrate/tests/req_one.rs
  write crates/reqcrate/tests/req_multi.rs
  write crates/reqcrate/tests/req_default.rs
  commit_all "required-features fixture"
}

case_name="[[test]] required-features alone fails early when off and runs when enabled"
reset_repo
required_features_fixture
edit crates/reqcrate/tests/req_one.rs
DRY_RUN=1 run_script --base HEAD
[[ "$status" -eq 2 ]] || fail "$case_name exited $status (expected 2): $stderr"
[[ "$stderr" == *"[test-changed] -p reqcrate --test req_one runs no tests: its targets require FEATURES=reqcrate/fixtures; rerun with it"* ]] || fail "$case_name stderr: $stderr"
clear_logs
run_script --base HEAD
[[ "$status" -eq 2 && -z "$cargo_log" ]] || fail "$case_name invoked cargo or wrong status ($status): $cargo_log"
clear_logs
run_script --base HEAD --features fixtures
expect_ok
expect_cargo "-p reqcrate --test req_one --features fixtures"
clear_logs
run_script --base HEAD --features reqcrate/full
expect_ok
expect_cargo "-p reqcrate --test req_one --features reqcrate/full"

case_name="[[test]] required-features alone under --instrumented omits the unbuildable plan"
reset_repo
required_features_fixture
edit crates/reqcrate/tests/req_one.rs
plan_file="$temp_dir/req-only-plan.json"
run_script --base HEAD --instrumented --plan-json "$plan_file"
expect_ok
[[ -z "$cargo_log" ]] || fail "$case_name invoked cargo for unbuildable target: $cargo_log"
[[ "$stdout" == *"[coverage-changed] note: -p reqcrate --test req_one runs no tests: its targets require FEATURES=reqcrate/fixtures; rerun with it"* ]] || fail "$case_name: no note: $stdout"
python3 -I -B -S - "$plan_file" <<'PYTHON' || fail "$case_name: plan json not empty"
import json, pathlib, sys
assert json.loads(pathlib.Path(sys.argv[1]).read_text())["plans"] == []
PYTHON
clear_logs
run_script --base HEAD --instrumented --features fixtures
expect_ok
expect_cov "-p reqcrate --test req_one --features fixtures"

case_name="[[test]] required-features mixed with runnable targets omits only the unbuildable target"
reset_repo
required_features_fixture
edit crates/reqcrate/tests/req_one.rs
edit crates/reqcrate/tests/req_multi.rs
edit crates/reqcrate/tests/plain.rs
edit crates/reqcrate/tests/m1.rs
run_script --base HEAD
expect_ok
expect_cargo "-p reqcrate --test plain --test suite_a -E binary_id(=reqcrate::plain)|(binary_id(=reqcrate::suite_a)&test(/^(m1)::/))"
[[ "$stdout" == *"[test-changed] note: --test req_one of reqcrate requires FEATURES=reqcrate/fixtures; this run leaves it out"* ]] || fail "$case_name: missing req_one note: $stdout"
[[ "$stdout" == *"[test-changed] note: --test req_multi of reqcrate requires FEATURES=reqcrate/fixtures,reqcrate/extra; this run leaves it out"* ]] || fail "$case_name: missing req_multi note: $stdout"
clear_logs
run_script --base HEAD --instrumented
expect_ok
[[ "$cargo_log" == "$repo: INTENTD_TEST_TIMEOUT_MULTIPLIER=3 llvm-cov --no-report nextest -p reqcrate --test plain --test suite_a --no-tests=warn -E (binary_id(=reqcrate::plain)|(binary_id(=reqcrate::suite_a)&test(/^(m1)::/))) and (not test(/^auggie_context_e2e::/))" ]] ||
  fail "$case_name (instrumented): unexpected cargo argv:"$'\n'"$cargo_log"
clear_logs
run_script --base HEAD --features reqcrate/fixtures
expect_ok
expect_cargo "-p reqcrate --test plain --test req_one --test suite_a --features reqcrate/fixtures -E binary_id(=reqcrate::plain)|binary_id(=reqcrate::req_one)|(binary_id(=reqcrate::suite_a)&test(/^(m1)::/))"
[[ "$stdout" == *"[test-changed] note: --test req_multi of reqcrate requires FEATURES=reqcrate/extra; this run leaves it out"* ]] || fail "$case_name: missing partial req_multi note: $stdout"

case_name="[[test]] required-features satisfied transitively by default feature runs normally"
reset_repo
required_features_fixture
edit crates/reqcrate/tests/req_default.rs
run_script --base HEAD
expect_ok
expect_cargo "-p reqcrate --test req_default"

case_name="renaming a crate directory skips the removed crate in instrumented mode"
reset_repo
write crates/old-bin/Cargo.toml $'[package]\nname = "old-bin"'
write crates/old-bin/src/main.rs 'fn main() {}'
commit_all "add old-bin"
git -C "$repo" mv crates/old-bin crates/new-bin
run_script --base HEAD --instrumented
[[ "$status" -eq 0 ]] || fail "$case_name exited $status: $stderr"
[[ "$cargo_log" != *"-p old-bin "* && "$cargo_log" != *"-p old-bin"$'\n'* ]] || fail "$case_name selected removed crate old-bin: $cargo_log"
expect_cov "-p new-bin"

case_name="--features needs a value"
reset_repo
run_script --features
[[ "$status" -eq 2 && "$stderr" == "Usage: "*"[--features LIST]"* ]] || fail "$case_name exited $status: $stderr"

# Source readers: a test that reads another crate's source must be the target
# of a map entry, or every run (and --check-map) fails naming it.
reader_note="reads another crate's source but no .config/e2e-test-map.txt entry targets it"
expect_reader_error() {
  local mode line
  for mode in run check; do
    if [[ "$mode" == check ]]; then
      run_script --check-map
    else
      run_script
    fi
    [[ "$status" -eq 2 ]] || fail "$case_name ($mode) exited $status (expected 2): $stderr"
    for line in "$@"; do
      [[ "$stderr" == *"$line"* ]] || fail "$case_name ($mode): stderr is missing '$line':"$'\n'"$stderr"
    done
    [[ "$(grep -c "$reader_note\|needs a reason\|matches that path" <<<"$stderr")" -eq $# ]] || fail "$case_name ($mode): expected $# reader line(s):"$'\n'"$stderr"
    [[ "$stderr" == *"invalid end-to-end test map"* ]] || fail "$case_name ($mode): no summary: $stderr"
    [[ -z "$cargo_log" ]] || fail "$case_name ($mode) invoked cargo: $cargo_log"
  done
}
expect_map_valid() {
  run_script --check-map
  expect_ok
  [[ "$stdout" == "[check-map] .config/e2e-test-map.txt: $1 entries valid" ]] || fail "$case_name printed '$stdout'"
}

case_name="a test naming a path in another crate's src must be mapped"
reset_repo
write crates/gamma/tests/smoke.rs 'const ALPHA: &str = "../alpha/src/lib.rs";'
expect_reader_error "crates/gamma/tests/smoke.rs $reader_note (gamma::smoke)"
echo "crates/alpha/src/lib.rs gamma::smoke" >>"$repo/.config/e2e-test-map.txt"
expect_map_valid 5
commit_all "map the reader"
edit crates/alpha/src/lib.rs
DRY_RUN=1 run_script --base HEAD
expect_ok
expect_plan "-p alpha --lib --bins --tests" "-p gamma --test smoke"

case_name="paths into a test's own crate, outside src, or in a source lint are not readers"
reset_repo
write crates/alpha/tests/one.rs $'const A: &str = "alpha/src/lib.rs";\nconst B: &str = "../alpha/src/util/mod.rs";\nconst C: &str = "../beta/tests/smoke.rs";'
write crates/gamma/tests/scan_lint.rs 'const ALPHA: &str = "crates/alpha/src/lib.rs";'
expect_map_valid 4

case_name="a crates/ directory walk in library unit tests needs an entry covering its module"
reset_repo
write crates/gamma/src/lib.rs $'mod scan;\nmod other {\n}'
write crates/gamma/src/scan/mod.rs $'mod tests {\n    fn crates() -> PathBuf {\n        Path::new(env!("CARGO_MANIFEST_DIR"))\n            .parent()\n            .unwrap()\n            .to_path_buf()\n    }\n}'
expect_reader_error "crates/gamma/src/scan/mod.rs $reader_note (gamma::lib, module scan)"
echo "crates/alpha/src/* gamma::lib other" >>"$repo/.config/e2e-test-map.txt"
expect_reader_error "crates/gamma/src/scan/mod.rs $reader_note (gamma::lib, module scan)"
echo "crates/alpha/src/* gamma::lib scan::tests" >>"$repo/.config/e2e-test-map.txt"
expect_map_valid 6

case_name="a suite module joining the crates/ directory is covered by an entry for it or an enclosing module"
reset_repo
reader_src=$'fn crates() -> PathBuf {\n    workspace_root()\n        .join("crates")\n}'
write crates/intentd/tests/e2e_core/inner.rs "$reader_src"
expect_map_valid 4
write crates/intentd/tests/e2e_core.rs $'mod inner;\nmod extra;'
write crates/intentd/tests/e2e_core/extra.rs "$reader_src"
# The map's module-less intentd::suite_wss entry does not declare it.
expect_reader_error "crates/intentd/tests/e2e_core/extra.rs $reader_note (any intentd test binary, module e2e_core::extra)"
echo "crates/alpha/src/* intentd::suite_e2e e2e_core" >>"$repo/.config/e2e-test-map.txt"
expect_map_valid 5
reset_repo
write crates/intentd/tests/e2e_core.rs $'mod inner;\nmod extra;'
write crates/intentd/tests/e2e_core/extra.rs "$reader_src"
echo "crates/alpha/src/* intentd::suite_e2e" >>"$repo/.config/e2e-test-map.txt"
expect_map_valid 5

# cargo discovers tests/<name>/main.rs as test target <name>: the map can name
# it, and its modules are readers of that target.
case_name="a tests/<name>/main.rs target is a map binary and owns its reader modules"
reset_repo
write crates/gamma/tests/sweep/main.rs 'mod scan;'
write crates/gamma/tests/sweep/scan.rs 'const ALPHA: &str = "crates/alpha/src/lib.rs";'
expect_reader_error "crates/gamma/tests/sweep/scan.rs $reader_note (gamma::sweep, module scan)"
echo "crates/alpha/src/lib.rs gamma::sweep" >>"$repo/.config/e2e-test-map.txt"
expect_map_valid 5
commit_all "map the reader"
edit crates/alpha/src/lib.rs
DRY_RUN=1 run_script --base HEAD
expect_ok
expect_plan "-p alpha --lib --bins --tests" "-p gamma --test sweep"

# Coverage is per path, not per reader: a mapped reader that starts naming
# another crate's src must have that path mapped too.
case_name="a mapped reader naming a path no entry for it maps fails"
reset_repo
write crates/gamma/tests/smoke.rs $'const ALPHA: &str = "../alpha/src/lib.rs";\nconst DELTA: &str = "crates/delta/src/script.rs";\nconst ALL: &str = "../beta/src/";'
echo "crates/alpha/src/lib.rs gamma::smoke" >>"$repo/.config/e2e-test-map.txt"
expect_reader_error "crates/gamma/tests/smoke.rs reads crates/delta/src/script.rs but no .config/e2e-test-map.txt entry for it (gamma::smoke) matches that path" \
  "crates/gamma/tests/smoke.rs reads crates/beta/src/ but no .config/e2e-test-map.txt entry for it (gamma::smoke) matches that path"
echo "crates/delta/src/*.rs gamma::smoke" >>"$repo/.config/e2e-test-map.txt"
echo "crates/beta/src/*.rs gamma::smoke" >>"$repo/.config/e2e-test-map.txt"
expect_map_valid 7

# A path into a crate whose src change already runs every test of the reader's
# crate needs no entry: an intent-core dependent, a feature crate or
# intent-app reading intent-services, intent-app reading a feature crate.
case_name="paths whose change already selects the reader's crate need no entry"
reset_repo
write crates/alpha/tests/one.rs 'const CORE: &str = "../intent-core/src/lib.rs";'
write crates/intent-app/tests/smoke.rs $'const SERVICES: &str = "../intent-services/src/lib.rs";\nconst TRANSFER: &str = "intent-svc-transfer/src/lib.rs";'
write crates/intent-svc-transfer/tests/smoke.rs 'const SERVICES: &str = "../intent-services/src/lib.rs";'
expect_map_valid 4
write crates/beta/tests/smoke.rs 'const CORE: &str = "../intent-core/src/lib.rs";'
expect_reader_error "crates/beta/tests/smoke.rs $reader_note (beta::smoke)"

case_name="a file that reads no other crate's source opts out with a reasoned marker"
reset_repo
write crates/gamma/tests/smoke.rs $'// changed-tests: not a source reader: names the path in a message only\nconst ALPHA: &str = "../alpha/src/lib.rs";'
expect_map_valid 4
write crates/gamma/tests/smoke.rs $'// changed-tests: not a source reader:\nconst ALPHA: &str = "../alpha/src/lib.rs";'
expect_reader_error "crates/gamma/tests/smoke.rs: 'changed-tests: not a source reader:' needs a reason after the colon"

# intent-acp's tools.rs holds workspace_api help text that sessions on older
# harness versions keep byte for byte. intentd#3997 edited it and learned that
# from the session-surface goldens 50 minutes into test-changed, so a tools.rs
# change runs those goldens before every other plan.
frozen_expr="(binary_id(=intent-services)&(test(/^session_surface_goldens::/)|test(/^context_budget::/)))|(binary_id(=intent-acp)&(test(=mcp_server::tools::tests::condensed_description_size_budget)|test(=mcp_server::tools::tests::compact_description_fits_within_truncation_budget)|test(=mcp_server::tools::tests::description_only_names_bound_methods)|test(=mcp_server::tools::tests::every_bound_method_is_documented)|test(=mcp_server::tools::tests::namespace_index_matches_documented_surface)))"
frozen_plan="-p intent-acp -p intent-services --lib -E $frozen_expr"
frozen_note="note: crates/intent-acp/src/mcp_server/tools.rs holds workspace_api help text frozen for older harness versions; the surface goldens, budgets, and bound-method tests run first (additive bound commands: 'make update-surface-goldens'; wording/behavior changes: 'make new-harness-version')"
setup_intent_acp() {
  write crates/intent-acp/Cargo.toml $'[package]\nname = "intent-acp"'
  write crates/intent-acp/src/lib.rs
  write crates/intent-acp/src/spawn.rs
  write crates/intent-acp/src/mcp_server/tools.rs
  commit_all "intent-acp fixture"
  g update-ref refs/remotes/origin/main HEAD
}

case_name="a tools.rs change runs the frozen-surface goldens first"
reset_repo
setup_intent_acp
edit crates/intent-acp/src/mcp_server/tools.rs
edit crates/alpha/tests/one.rs
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_plan "-p intent-acp -p intent-services --lib -E '$frozen_expr'" "-p alpha --test one" "-p intent-acp --lib --bins --tests"
[[ "$(grep -m1 '^\[test-changed\] cargo nextest run ' <<<"$stdout")" == "[test-changed] cargo nextest run -p intent-acp -p intent-services --lib -E '$frozen_expr'" ]] ||
  fail "$case_name: the goldens are not the first plan:"$'\n'"$stdout"
expect_cargo "$frozen_plan" "-p alpha --test one" "-p intent-acp --lib --bins --tests"
[[ "$stdout" == *"[test-changed] $frozen_note"* ]] || fail "$case_name: no frozen-surface note: $stdout"

case_name="the runner gets the frozen-surface goldens as its first plan"
reset_repo
setup_intent_acp
edit crates/intent-acp/src/mcp_server/tools.rs
NEXTEST_RUNNER="$bin_dir/runner" run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_runner --plan "$frozen_plan" --plan "-p intent-acp --lib --bins --tests" --base origin/main --label test-changed

case_name="--instrumented runs the frozen-surface goldens first under the coverage exclusion"
reset_repo
setup_intent_acp
edit crates/intent-acp/src/mcp_server/tools.rs
run_script --instrumented
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
[[ "${cargo_log%%$'\n'*}" == "$repo: INTENTD_TEST_TIMEOUT_MULTIPLIER=3 llvm-cov --no-report nextest -p intent-acp -p intent-services --lib --no-tests=warn -E ($frozen_expr) and (not test(/^auggie_context_e2e::/))" ]] ||
  fail "$case_name: cargo argv was"$'\n'"$cargo_log"
[[ "$stdout" == *"[coverage-changed] $frozen_note"* ]] || fail "$case_name: no frozen-surface note: $stdout"

case_name="another intent-acp source file does not run the frozen-surface goldens"
reset_repo
setup_intent_acp
edit crates/intent-acp/src/spawn.rs
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "-p intent-acp --lib --bins --tests"
[[ "$stdout" != *"frozen-surface"* ]] || fail "$case_name: unexpected frozen-surface note: $stdout"

# The full suite cannot order its tests, so exit 3 names the command that runs
# the goldens on their own first.
case_name="a tools.rs change next to a build-wide change names the goldens command"
reset_repo
setup_intent_acp
edit crates/intent-acp/src/mcp_server/tools.rs
edit Cargo.lock
run_script
g update-ref refs/remotes/origin/main "$base_sha"
[[ "$status" -eq 3 ]] || fail "$case_name exited $status (expected 3): $stderr"
[[ -z "$stdout" ]] || fail "$case_name printed '$stdout'"
[[ "$stderr" == *"[test-changed] $frozen_note; run them before 'make test': make test-select E='$frozen_expr'"* ]] ||
  fail "$case_name stderr: $stderr"

# Test-only src/ modules (declared only as #[cfg(test)] / #[cfg(all(test, ...))]
# in src/lib.rs, with no other target or #[path]/include! loading them): editing
# them runs only their own library unit tests (plus source lints and any
# e2e-test-map.txt entries) and skips reverse-dependency fan-out (intentd#4428
# edited session_surface_goldens.rs and ran 12,154 tests across intent-services,
# intent-svc-* and intent-app). Any non-test src/ edit or unproven file keeps
# normal crate and reverse-dependency fan-out.
setup_test_only_src() {
  write crates/intent-services/src/lib.rs $'//! fixture library root\nmod prod;\n\n#[cfg(test)]\nmod session_surface_goldens;\n\n#[cfg(all(\n    test,\n    unix,\n))]\n#[allow(dead_code)]\n/// doc comment between attribute and mod\nmod context_budget;\n\n#[cfg(unix)]\n#[cfg(test)]\npub(crate) mod multi_cfg_tests;\n\n#[cfg(any(test, feature = "test-hooks"))]\npub mod test_support;\n\n#[cfg(not(test))]\nmod non_test_only;\n\n#[cfg(test)]\nmod dual_mod;\n#[cfg(not(test))]\nmod dual_mod;\n\n#[cfg(test)]\nmod dir_tests;\n\n#[cfg(test)]\nmod shared_dir;\n\n// #[cfg(test)]\nmod commented_cfg;\n\n/* #[cfg(test)] */\nmod block_commented_cfg;\n\n#[cfg_attr(test, allow(dead_code))]\nmod cfg_attr_mod;\n\n#[cfg(feature = "test")]\nmod feature_named_test;\n\nmod nested {\n    #[cfg(test)]\n    mod nested_test;\n}\n\n#[cfg(test)]\nmod inline_only {}\n\n#[cfg(test)]\nmod also_pathed;\n\n#[cfg(test)]\nmod also_included;\n\n#[cfg(test)]\nmod in_main;\n\n#[cfg(all(test, unix))]\n#[path = "tests/special.rs"]\nmod special_tests;\n\n#[cfg(test)]\nmod tests;'
  write crates/intent-services/src/prod.rs $'#[path = "also_pathed.rs"]\nmod reused;\n#[path = "shared_dir/item.rs"]\nmod shared_item;\nfn load() { include!("also_included.rs"); }'
  write crates/intent-services/src/session_surface_goldens.rs
  write crates/intent-services/src/context_budget.rs
  write crates/intent-services/src/multi_cfg_tests.rs
  write crates/intent-services/src/test_support.rs
  write crates/intent-services/src/non_test_only.rs
  write crates/intent-services/src/dual_mod.rs
  write crates/intent-services/src/dir_tests/mod.rs
  write crates/intent-services/src/dir_tests/sub.rs
  write crates/intent-services/src/shared_dir/mod.rs
  write crates/intent-services/src/shared_dir/item.rs
  write crates/intent-services/src/commented_cfg.rs
  write crates/intent-services/src/block_commented_cfg.rs
  write crates/intent-services/src/cfg_attr_mod.rs
  write crates/intent-services/src/feature_named_test.rs
  write crates/intent-services/src/nested_test.rs
  write crates/intent-services/src/inline_only.rs
  write crates/intent-services/src/also_pathed.rs
  write crates/intent-services/src/also_included.rs
  write crates/intent-services/src/in_main.rs
  write crates/intent-services/src/main.rs 'mod in_main;'
  write crates/intent-services/src/undeclared.rs
  write crates/intent-services/src/data.json '{}'
  write crates/intent-services/src/tests.rs
  write crates/intent-services/src/tests/special.rs
  write crates/intent-services/tests/fixtures/sample.json '{}'
  write crates/intent-core/src/lib.rs $'mod core_prod;\n#[cfg(test)]\nmod core_goldens;'
  write crates/intent-core/src/core_prod.rs
  write crates/intent-core/src/core_goldens.rs
  write crates/intent-svc-transfer/src/lib.rs $'mod transfer_prod;\n#[cfg(test)]\nmod transfer_roundtrip;'
  write crates/intent-svc-transfer/src/transfer_prod.rs
  write crates/intent-svc-transfer/src/transfer_roundtrip.rs
  commit_all "test-only src fixture"
  g update-ref refs/remotes/origin/main HEAD
}

case_name="test-only src module alone selects only its library unit tests and skips fan-out"
reset_repo
setup_test_only_src
edit crates/intent-services/src/session_surface_goldens.rs
DRY_RUN=1 run_script
expect_ok
expect_plan "-p intent-services --lib -E '(binary_id(=intent-services)&test(/^(session_surface_goldens)::/))'"
[[ -z "$cargo_log" ]] || fail "$case_name dry run invoked cargo: $cargo_log"
[[ "$stdout" != *"note:"* ]] || fail "$case_name printed unexpected note: $stdout"
run_script
expect_ok
expect_cargo "-p intent-services --lib -E (binary_id(=intent-services)&test(/^(session_surface_goldens)::/))"
clear_logs
run_script --instrumented
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
cov_expected="$repo: INTENTD_TEST_TIMEOUT_MULTIPLIER=3 llvm-cov --no-report nextest -p intent-services --lib --no-tests=warn -E ((binary_id(=intent-services)&test(/^(session_surface_goldens)::/))) and (not test(/^auggie_context_e2e::/))"
[[ "$cargo_log" == "$cov_expected" ]] || fail "$case_name (instrumented): cargo argv was"$'\n'"$cargo_log"$'\n'"expected"$'\n'"$cov_expected"

case_name="multiple test-only src modules share one narrowed library filterset without fan-out"
reset_repo
setup_test_only_src
edit crates/intent-services/src/session_surface_goldens.rs
edit crates/intent-services/src/context_budget.rs
edit crates/intent-services/src/multi_cfg_tests.rs
edit crates/intent-services/src/dir_tests/sub.rs
edit crates/intent-services/src/tests.rs
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "-p intent-services --lib -E (binary_id(=intent-services)&test(/^(context_budget|dir_tests|multi_cfg_tests|session_surface_goldens|tests)::/))"
[[ "$stdout" != *"intent-svc-transfer"* && "$stdout" != *"intent-app"* ]] || fail "$case_name fanned out: $stdout"

case_name="test-only src module still runs source lints and --print-lints"
reset_repo
setup_test_only_src
lint_fixture
edit crates/intent-services/src/session_surface_goldens.rs
run_script --base HEAD
expect_ok
expect_cargo "$lint_core_plan" "-p intent-services --lib --test note_write_path_lint -E (binary_id(=intent-services)&test(/^(session_surface_goldens)::/))|binary_id(=intent-services::note_write_path_lint)" "$lint_intentd_plan"
[[ "$stdout" == *"$lint_note"* ]] || fail "$case_name did not note source lints: $stdout"
[[ "$stdout" != *"intent-svc-transfer"* && "$stdout" != *"intent-app"* ]] || fail "$case_name fanned out: $stdout"
clear_logs
run_script --print-lints --base HEAD
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
[[ "$stdout" == "$all_lints" ]] || fail "$case_name --print-lints printed"$'\n'"$stdout"

case_name="test-only src module alongside a production edit keeps full crate and fan-out"
reset_repo
setup_test_only_src
edit crates/intent-services/src/session_surface_goldens.rs
edit crates/intent-services/src/prod.rs
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "-p intent-app -p intent-services -p intent-svc-transfer --lib --bins --tests"
[[ "$stdout" == *"note: crates/intent-services/src changed; its feature crates and intent-app (intent-svc-transfer, intent-app) run too"* ]] ||
  fail "$case_name lost fan-out note: $stdout"

case_name="test-only src module alongside a tests fixture keeps both --lib module and --tests"
reset_repo
setup_test_only_src
edit crates/intent-services/src/session_surface_goldens.rs
edit crates/intent-services/tests/fixtures/sample.json
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "-p intent-services --lib --tests -E (binary_id(=intent-services)&test(/^(session_surface_goldens)::/))|kind(test)"
[[ "$stdout" != *"intent-svc-transfer"* && "$stdout" != *"intent-app"* ]] || fail "$case_name fanned out: $stdout"

case_name="whole lib selection alongside a tests fixture runs --lib --tests"
reset_repo
setup_intent_js
edit crates/intent-js/src/engine.rs
edit crates/alpha/tests/fixtures/data.json
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "-p alpha --lib --tests" "-p intent-js --lib --bins --tests" "-p intent-services --lib"

case_name="unproven src files fail closed to full crate and fan-out"
for path in \
  crates/intent-services/src/test_support.rs \
  crates/intent-services/src/non_test_only.rs \
  crates/intent-services/src/dual_mod.rs \
  crates/intent-services/src/shared_dir/item.rs \
  crates/intent-services/src/commented_cfg.rs \
  crates/intent-services/src/block_commented_cfg.rs \
  crates/intent-services/src/cfg_attr_mod.rs \
  crates/intent-services/src/feature_named_test.rs \
  crates/intent-services/src/nested_test.rs \
  crates/intent-services/src/inline_only.rs \
  crates/intent-services/src/also_pathed.rs \
  crates/intent-services/src/also_included.rs \
  crates/intent-services/src/in_main.rs \
  crates/intent-services/src/tests/special.rs \
  crates/intent-services/src/undeclared.rs \
  crates/intent-services/src/data.json; do
  reset_repo
  setup_test_only_src
  edit "$path"
  run_script
  g update-ref refs/remotes/origin/main "$base_sha"
  expect_ok
  expect_cargo "-p intent-app -p intent-services -p intent-svc-transfer --lib --bins --tests"
done

case_name="deleted test-only src module fails closed to full crate and fan-out"
reset_repo
setup_test_only_src
rm "$repo/crates/intent-services/src/session_surface_goldens.rs"
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "-p intent-app -p intent-services -p intent-svc-transfer --lib --bins --tests"

case_name="test-only src module in a crate with [lib] test = false fails closed"
reset_repo
setup_test_only_src
write crates/intent-services/Cargo.toml $'[package]\nname = "intent-services"\n\n[lib]\ntest = false\n\n[target."cfg(unix)".dependencies]\nintent-core.workspace = true'
commit_all "untestable lib"
g update-ref refs/remotes/origin/main HEAD
edit crates/intent-services/src/session_surface_goldens.rs
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "-p intent-app -p intent-services -p intent-svc-transfer --lib --bins --tests"

case_name="test-only src module in intent-core skips workspace reverse-dependency fan-out"
reset_repo
setup_test_only_src
edit crates/intent-core/src/core_goldens.rs
run_script
expect_ok
expect_cargo "-p intent-core --lib -E (binary_id(=intent-core)&test(/^(core_goldens)::/))"
[[ "$stdout" != *"reverse dependencies"* ]] || fail "$case_name fanned out: $stdout"
edit crates/intent-core/src/core_prod.rs
clear_logs
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "$core_rdeps_lib" "-p intentd --bins --tests"

case_name="test-only src module in a feature crate skips intent-app fan-out"
reset_repo
setup_test_only_src
edit crates/intent-svc-transfer/src/transfer_roundtrip.rs
run_script
expect_ok
expect_cargo "-p intent-svc-transfer --lib -E (binary_id(=intent-svc-transfer)&test(/^(transfer_roundtrip)::/))"
[[ "$stdout" != *"intent-app"* ]] || fail "$case_name fanned out: $stdout"
edit crates/intent-svc-transfer/src/transfer_prod.rs
clear_logs
run_script
g update-ref refs/remotes/origin/main "$base_sha"
expect_ok
expect_cargo "-p intent-app -p intent-svc-transfer --lib --bins --tests"

case_name="test-only module imported by private #[cfg(test)] mod blocks includes those leaf callers"
reset_repo
setup_test_only_src
write crates/intent-services/src/lib.rs $'mod prod;\nmod caller_a;\nmod nested_dir;\n#[cfg(test)]\nmod helper_leaf;\n#[cfg(test)]\nmod helper_shared;\n#[cfg(test)]\nmod helper_pub_caller;\n#[cfg(test)]\nmod helper_lib_used;\n#[cfg(test)]\n#[macro_use]\nmod helper_macro_use;\n#[cfg(test)]\nmod helper_macro_export;\n#[cfg(test)]\nmod other_tests;\n#[cfg(test)]\nmod lib_inline {\n    fn f() { crate::helper_lib_used::run(); }\n}'
write crates/intent-services/src/caller_a.rs $'pub fn prod() {}\n#[cfg(test)]\nmod tests {\n    use crate::helper_leaf::fixture;\n    #[test]\n    fn uses_leaf() { fixture(); fx_use!(); crate::fx_export!(); }\n}'
write crates/intent-services/src/nested_dir/mod.rs 'pub(crate) mod sub;'
write crates/intent-services/src/nested_dir/sub.rs $'pub fn work() {}\n#[cfg(test)]\nmod unit {\n    #[test]\n    fn uses_leaf() { crate::helper_leaf::fixture(); }\n}'
write crates/intent-services/src/prod.rs $'#[cfg(test)]\npub(crate) mod exposed_tests {\n    use crate::helper_pub_caller::f;\n}'
write crates/intent-services/src/other_tests.rs $'use crate::helper_shared::setup;\n#[test]\nfn runs() { setup(); }'
write crates/intent-services/src/helper_leaf.rs 'pub(crate) fn fixture() {}'
write crates/intent-services/src/helper_shared.rs $'pub(crate) fn setup() {}\n#[test]\nfn helper_self_test() { setup(); }'
write crates/intent-services/src/helper_pub_caller.rs 'pub(crate) fn f() {}'
write crates/intent-services/src/helper_lib_used.rs 'pub(crate) fn run() {}'
write crates/intent-services/src/helper_macro_use.rs 'macro_rules! fx_use { () => {}; }'
write crates/intent-services/src/helper_macro_export.rs $'#[macro_export]\nmacro_rules! fx_export { () => {}; }'
commit_all "test-only helper callers"
g update-ref refs/remotes/origin/main HEAD
edit crates/intent-services/src/helper_leaf.rs
run_script
expect_ok
expect_cargo "-p intent-services --lib -E (binary_id(=intent-services)&test(/^(caller_a::tests|helper_leaf|nested_dir::sub::unit)::/))"
[[ "$stdout" != *"intent-svc-transfer"* && "$stdout" != *"intent-app"* ]] || fail "$case_name fanned out: $stdout"

# Shared helpers imported at top level of another test file, inside a non-private
# test module, referenced from lib.rs, or exporting macros via #[macro_use] or
# #[macro_export] widen to whole --lib (still skipping --bins, --tests, and
# reverse-dependency fan-out).
for shared in helper_shared helper_pub_caller helper_lib_used helper_macro_use helper_macro_export; do
  case_name="shared test-only helper ($shared) widens to whole --lib without fan-out"
  g reset -q --hard HEAD
  clear_logs
  edit "crates/intent-services/src/$shared.rs"
  run_script
  expect_ok
  expect_cargo "-p intent-services --lib"
  [[ "$stdout" != *"intent-svc-transfer"* && "$stdout" != *"intent-app"* ]] || fail "$case_name fanned out: $stdout"
done
g update-ref refs/remotes/origin/main "$base_sha"

# Prints, NUL-separated, every path under pathspecs $2... of checkout $1 that
# differs from HEAD, staged or not (both sides of a rename), plus untracked
# files.
local_edits() {
  local root=$1
  shift
  git -C "$root" -c core.quotePath=false diff --no-renames --name-only -z HEAD -- "$@" &&
    git -C "$root" -c core.quotePath=false ls-files -z --others --exclude-standard -- "$@"
}

# A staged rename must list its old path too, so the copy drops it: the copy
# starts from HEAD, and a stale reader left there fails the map check.
case_name="the real-tree copy lists both sides of a staged rename"
reset_repo
g mv crates/gamma/tests/smoke.rs crates/gamma/tests/smoke_renamed.rs
edits=$(local_edits "$repo" 'crates/*.rs' | while IFS= read -r -d '' file; do printf '%s\n' "$file"; done)
[[ "$edits" == *"crates/gamma/tests/smoke.rs"* && "$edits" == *"crates/gamma/tests/smoke_renamed.rs"* ]] ||
  fail "$case_name: listed"$'\n'"$edits"

# The real tree: the fixtures above pin the mechanism, these cases pin the real
# map's data (intentd#3835 changed only intent-services/src, passed
# test-changed and was ejected from the merge queue by intent-transport's
# event-taxonomy golden, which scans intent-services/src; CI run 45971066229).
# The copy is a --shared clone of this checkout's HEAD (no blob is rewritten)
# checked out sparsely: every crates/ Rust file and manifest, .config/,
# scripts/ and each path a map glob names, with this checkout's uncommitted
# edits there (a map entry being written) and its scripts/ helpers laid over
# it. These cases run once, not again in the Bash 3 pass below: the fixtures
# already cover the script under Bash 3, and the copy is the suite's slowest
# step.
real_tree_cases() {
  local glob file
  real_root=$(cd "$here/.." && pwd -P)
  real_repo="$temp_dir/real"
  real_specs=('crates/*.rs' 'crates/*/Cargo.toml' '.config/*')
  real_sparse=('/crates/**/*.rs' '/crates/*/Cargo.toml' '/.config/' '/scripts/')
  while read -r glob _; do
    if [[ -n "$glob" && "$glob" != \#* ]]; then
      real_specs+=("$glob")
      real_sparse+=("/$glob")
    fi
  done <"$real_root/.config/e2e-test-map.txt"
  git clone -q --shared --no-checkout "$real_root" "$real_repo" || fail "cannot clone the real tree"
  git -C "$real_repo" sparse-checkout set --no-cone "${real_sparse[@]}" >/dev/null 2>&1 ||
    fail "cannot set the real tree's sparse checkout"
  git -C "$real_repo" -c advice.detachedHead=false checkout -q "$(git -C "$real_root" rev-parse HEAD)" ||
    fail "cannot check out the real tree"
  # Uncommitted edits, staged or not, against HEAD (which the copy checks
  # out) and untracked files are copied; deleted ones removed.
  local_edits "$real_root" "${real_specs[@]}" >"$temp_dir/real-files" ||
    fail "cannot list the real tree's edits"
  while IFS= read -r -d '' file; do
    if [[ -f "$real_root/$file" ]]; then
      mkdir -p "$real_repo/$(dirname "$file")"
      cp "$real_root/$file" "$real_repo/$file"
    else
      rm -f "$real_repo/$file"
    fi
  done <"$temp_dir/real-files"
  mkdir -p "$real_repo/scripts"
  for helper in $helpers; do
    cp "$here/$helper" "$real_repo/scripts/"
  done
  git -C "$real_repo" add -A
  git -C "$real_repo" commit -q --allow-empty -m "real tree with local edits"
  fixture_script=$script
  script="$real_repo/scripts/changed-tests.sh"

  real_case() {
    git -C "$real_repo" reset -q --hard
    git -C "$real_repo" clean -fdq
    clear_logs
    echo "// changed" >>"$real_repo/$1"
    RUN_CWD="$real_repo" DRY_RUN=1 run_script --base HEAD
    expect_ok
  }

  case_name="real map: an intent-services-only src change selects the event-taxonomy golden"
  real_case crates/intent-services/src/lib.rs
  grep -qE '^\[test-changed\] cargo nextest run -p intent-transport --lib( --test [a-z0-9_]+)* -E .*\(binary_id\(=intent-transport\)&test\(/\^\(events::tests::emit_path_taxonomy\)::/\)\)' <<<"$stdout" ||
    fail "$case_name: plan was"$'\n'"$stdout"

  case_name="real tree: editing only session_surface_goldens.rs or context_budget.rs skips services fan-out"
  real_case crates/intent-services/src/session_surface_goldens.rs
  grep -qE '^\[test-changed\] cargo nextest run -p intent-services --lib .*harness::v3_10::tests.*prompt_sections::tests.*session_surface_goldens' <<<"$stdout" ||
    fail "$case_name (session_surface_goldens): expected session_surface_goldens + leaf callers:"$'\n'"$stdout"
  ! grep -qE '^\[test-changed\] cargo nextest run .*-p intent-services .*--bins' <<<"$stdout" ||
    fail "$case_name (session_surface_goldens): selected full intent-services targets:"$'\n'"$stdout"
  [[ "$stdout" != *"intent-svc-"* ]] ||
    fail "$case_name (session_surface_goldens): fanned out to feature crates:"$'\n'"$stdout"
  ! grep -qE '^\[test-changed\] cargo nextest run .*-p intent-app .*--lib' <<<"$stdout" ||
    fail "$case_name (session_surface_goldens): fanned out to intent-app --lib:"$'\n'"$stdout"

  real_case crates/intent-services/src/context_budget.rs
  grep -qE '^\[test-changed\] cargo nextest run -p intent-services --lib .*context_budget' <<<"$stdout" ||
    fail "$case_name (context_budget): missing narrowed intent-services --lib plan:"$'\n'"$stdout"
  ! grep -qE '^\[test-changed\] cargo nextest run .*-p intent-services .*--bins' <<<"$stdout" ||
    fail "$case_name (context_budget): selected full intent-services targets:"$'\n'"$stdout"
  [[ "$stdout" != *"intent-svc-"* ]] ||
    fail "$case_name (context_budget): fanned out to feature crates:"$'\n'"$stdout"
  ! grep -qE '^\[test-changed\] cargo nextest run .*-p intent-app .*--lib' <<<"$stdout" ||
    fail "$case_name (context_budget): fanned out to intent-app --lib:"$'\n'"$stdout"

  case_name="real tree: shared test helpers (test_tracing, testutil) widen to whole --lib without fan-out"
  real_case crates/intent-services/src/test_tracing.rs
  grep -qE '^\[test-changed\] cargo nextest run -p intent-services --lib ' <<<"$stdout" ||
    fail "$case_name (test_tracing): missing intent-services --lib plan:"$'\n'"$stdout"
  ! grep -qE '^\[test-changed\] cargo nextest run -p intent-services .*test_tracing' <<<"$stdout" ||
    fail "$case_name (test_tracing): narrowed to test_tracing instead of whole --lib:"$'\n'"$stdout"
  ! grep -qE '^\[test-changed\] cargo nextest run .*-p intent-services .*--bins' <<<"$stdout" ||
    fail "$case_name (test_tracing): selected full intent-services targets:"$'\n'"$stdout"
  [[ "$stdout" != *"intent-svc-"* ]] ||
    fail "$case_name (test_tracing): fanned out to feature crates:"$'\n'"$stdout"
  ! grep -qE '^\[test-changed\] cargo nextest run .*-p intent-app .*--lib' <<<"$stdout" ||
    fail "$case_name (test_tracing): fanned out to intent-app --lib:"$'\n'"$stdout"

  real_case crates/intent-git/src/testutil.rs
  grep -qE '^\[test-changed\] cargo nextest run -p intent-git --lib$' <<<"$stdout" ||
    fail "$case_name (testutil): expected whole -p intent-git --lib:"$'\n'"$stdout"

  case_name="real tree: session_surface_goldens.rs alongside a production edit keeps full fan-out"
  git -C "$real_repo" reset -q --hard
  git -C "$real_repo" clean -fdq
  clear_logs
  echo "// changed" >>"$real_repo/crates/intent-services/src/session_surface_goldens.rs"
  echo "// changed" >>"$real_repo/crates/intent-services/src/lib.rs"
  RUN_CWD="$real_repo" DRY_RUN=1 run_script --base HEAD
  expect_ok
  [[ "$stdout" == *"-p intent-app -p intent-services -p intent-svc-"*"--lib --bins --tests"* ]] ||
    fail "$case_name: lost full fan-out:"$'\n'"$stdout"

  # The goldens are named by test path, not checked by --check-map: a rename
  # of either one fails here instead of silently selecting nothing.
  case_name="real tree: a tools.rs change runs the real frozen-surface goldens, budgets, and bound-method tests first"
  real_case crates/intent-acp/src/mcp_server/tools.rs
  [[ "$(grep -m1 '^\[test-changed\] cargo nextest run ' <<<"$stdout")" == "[test-changed] cargo nextest run -p intent-acp -p intent-services --lib -E '$frozen_expr'" ]] ||
    fail "$case_name: plan was"$'\n'"$stdout"
  if ! grep -q '^mod session_surface_goldens;$' "$real_repo/crates/intent-services/src/lib.rs" ||
    ! grep -q '^mod context_budget;$' "$real_repo/crates/intent-services/src/lib.rs" ||
    ! grep -q '^async fn context_budget_report()' "$real_repo/crates/intent-services/src/context_budget.rs" ||
    ! grep -q '^async fn realistic_fixture_halves_context()' "$real_repo/crates/intent-services/src/context_budget.rs" ||
    ! grep -q 'fn condensed_description_size_budget()' "$real_repo/crates/intent-acp/src/mcp_server/tools.rs" ||
    ! grep -q 'fn compact_description_fits_within_truncation_budget()' "$real_repo/crates/intent-acp/src/mcp_server/tools.rs" ||
    ! grep -q 'fn description_only_names_bound_methods()' "$real_repo/crates/intent-acp/src/mcp_server/tools.rs" ||
    ! grep -q 'fn every_bound_method_is_documented()' "$real_repo/crates/intent-acp/src/mcp_server/tools.rs" ||
    ! grep -q 'fn namespace_index_matches_documented_surface()' "$real_repo/crates/intent-acp/src/mcp_server/tools.rs"; then
    fail "$case_name: intent-services or intent-acp no longer declares the surface checks the plan names"
  fi

  case_name="real map: --check-map accepts the real map"
  git -C "$real_repo" reset -q --hard
  RUN_CWD="$real_repo" run_script --check-map
  expect_ok
  script=$fixture_script
}
[[ -n "${CHANGED_TESTS_TEST_BASH:-}" ]] || real_tree_cases

echo "changed-tests tests passed under $("$script_bash" -c 'echo "bash $BASH_VERSION"')"
[[ -z "${CHANGED_TESTS_TEST_BASH:-}" ]] || exit 0

# Stock macOS /bin/bash is 3.2 (intent-hq/intent#4706): the monorepo Makefile
# runs this script there. `bash -n` alone accepts Bash 4+ builtins and
# expansions, so reject them by pattern too, then rerun the fixtures under a
# real Bash 3 when one can be found.
bash -n "$here/with-test-policy.sh" || fail "with-test-policy.sh does not parse"
bash -n "$here/ci-killed-rustc-retry.sh" || fail "ci-killed-rustc-retry.sh does not parse"
bash -n "$script" || fail "changed-tests.sh does not parse"
bash -n "${BASH_SOURCE[0]}" || fail "test-changed-tests.sh does not parse"
bash4_constructs='(^|[^A-Za-z0-9_])(declare|local|typeset)([[:blank:]]+-[A-Za-z]+)*[[:blank:]]+-[A-Za-z]*[An][A-Za-z]*([^A-Za-z]|$)|(^|[^A-Za-z0-9_])(mapfile|readarray|coproc)([^A-Za-z0-9_]|$)|\$\{([A-Za-z_][A-Za-z_0-9]*|[0-9]+|[@*#?!$-])(\[[^]]*\])?(\^\^?|,,?)[^}]*\}|&>>|\|&|;;?&'
# Full-line comments, the pattern itself and the gate_sample calls below are
# not scanned.
gate_matches() {
  grep -nE "$bash4_constructs" "$@" | grep -vE '^([^:]*:)?[0-9]+:[[:blank:]]*#' |
    grep -v -F -e 'bash4_constructs' -e 'gate_sample' || true
}
gate_sample() {
  local expected=$1 sample=$2 hit
  hit=$(printf '%s\n' "$sample" | gate_matches)
  case "$expected:${hit:+hit}" in
    hit:hit | miss:) ;;
    *) fail "gate regex $expected sample misclassified: $sample" ;;
  esac
}
gate_sample hit 'declare -A m=()'
gate_sample hit 'local -n ref=x'
gate_sample hit 'mapfile -t a'
gate_sample hit 'echo ${var,,}'
gate_sample hit 'cmd |& tee'
gate_sample hit 'x) y ;;&'
gate_sample miss 'local path=$1 rest crate sub name'
gate_sample miss 'echo ${rest%%/*}'
gate_sample miss 'echo ${path##* -> }'
gate_sample miss 'x) y ;;'
gate_sample miss '# mapfile is unavailable on Bash 3'
gate_hits=$(gate_matches "$script" "$here/with-test-policy.sh" "$here/ci-killed-rustc-retry.sh" "${BASH_SOURCE[0]}")
[[ -z "$gate_hits" ]] || fail "Bash 4+ constructs found (stock macOS bash is 3.2):"$'\n'"$gate_hits"

# Lookup order, kept in step with the monorepo's scripts/find-bash3.sh (this
# repo stands alone, so it carries its own copy): BASH3_BIN, the `make bash3`
# cache (BASH3_CACHE_DIR, default ${XDG_CACHE_HOME:-~/.cache}/intent-bash3), a
# bash3 on PATH, Homebrew bash@3, then a 3.x /bin/bash.
bash3_cache_dir() {
  printf '%s\n' "${BASH3_CACHE_DIR:-${XDG_CACHE_HOME:-${HOME:-}/.cache}/intent-bash3}"
}

find_bash3() {
  local candidate resolved brew_prefix cache_bash
  brew_prefix=$(brew --prefix bash@3 2>/dev/null) || brew_prefix=""
  cache_bash="$(bash3_cache_dir)/bash"
  for candidate in "${BASH3_BIN:-}" "$cache_bash" bash3 "${brew_prefix:+$brew_prefix/bin/bash}" \
    /opt/homebrew/opt/bash@3/bin/bash /usr/local/opt/bash@3/bin/bash /bin/bash; do
    [[ -n "$candidate" ]] || continue
    resolved=$(command -v "$candidate" 2>/dev/null) || continue
    [[ -x "$resolved" ]] || continue
    "$resolved" -c '[[ "${BASH_VERSINFO[0]}" -eq 3 ]]' 2>/dev/null || continue
    printf '%s\n' "$resolved"
    return 0
  done
  return 1
}

# How to get an interpreter, for the skip notice and the REQUIRE_BASH3 failure
# (the monorepo's bash3_missing_hint wording).
bash3_missing_hint() {
  printf '%s\n' "run 'make bash3' from the monorepo to build one into $(bash3_cache_dir), or point BASH3_BIN at one"
}

# No Bash 3 found: a skip notice by default; a non-empty REQUIRE_BASH3 (CI)
# makes it a failure instead.
report_missing_bash3() {
  if [[ -n "${REQUIRE_BASH3:-}" ]]; then
    fail "no Bash 3 interpreter found and REQUIRE_BASH3 is set ($(bash3_missing_hint); or unset REQUIRE_BASH3 to skip the real 3.2 run)"
  fi
  echo "changed-tests tests: no Bash 3 interpreter found ($(bash3_missing_hint)); real 3.2 run skipped, static gate only"
}

# The lookup finds the `make bash3` cache on its own, in the monorepo's
# scripts/find-bash3.sh order. PATH is an empty dir so a bash3 or brew on the
# host cannot answer instead of the stubs.
lookup_dir="$temp_dir/bash3-lookup"
mkdir -p "$lookup_dir/empty-path" "$lookup_dir/xdg/intent-bash3" "$lookup_dir/home/.cache/intent-bash3" \
  "$lookup_dir/moved"
for stub in "$lookup_dir/xdg/intent-bash3/bash" "$lookup_dir/home/.cache/intent-bash3/bash" \
  "$lookup_dir/moved/bash" "$lookup_dir/explicit-bash"; do
  printf '#!/bin/sh\nexit 0\n' >"$stub"
  chmod 755 "$stub"
done
run_lookup() {
  (
    unset BASH3_BIN BASH3_CACHE_DIR XDG_CACHE_HOME
    # shellcheck disable=SC2123 # an empty search path is the point
    PATH="$lookup_dir/empty-path"
    for assignment in "$@"; do export "${assignment?}"; done
    find_bash3
  ) || true
}
[[ "$(run_lookup XDG_CACHE_HOME="$lookup_dir/xdg")" == "$lookup_dir/xdg/intent-bash3/bash" ]] ||
  fail "find_bash3 does not find the make bash3 cache under XDG_CACHE_HOME"
[[ "$(run_lookup HOME="$lookup_dir/home")" == "$lookup_dir/home/.cache/intent-bash3/bash" ]] ||
  fail "find_bash3 does not find the make bash3 cache under ~/.cache"
[[ "$(run_lookup BASH3_CACHE_DIR="$lookup_dir/moved" XDG_CACHE_HOME="$lookup_dir/xdg")" == "$lookup_dir/moved/bash" ]] ||
  fail "find_bash3 does not honor BASH3_CACHE_DIR"
[[ "$(run_lookup BASH3_BIN="$lookup_dir/explicit-bash" XDG_CACHE_HOME="$lookup_dir/xdg")" == "$lookup_dir/explicit-bash" ]] ||
  fail "find_bash3 does not prefer BASH3_BIN over the cache"
# A rejected cache falls through: to nothing, or to a stock 3.x /bin/bash
# (macOS), the only candidate an empty PATH leaves.
printf '#!/bin/sh\nexit 1\n' >"$lookup_dir/moved/bash"
fallthrough=$(run_lookup BASH3_CACHE_DIR="$lookup_dir/moved")
[[ -z "$fallthrough" || "$fallthrough" == /bin/bash ]] ||
  fail "find_bash3 does not fall through past a cached binary that is not Bash 3: got $fallthrough"
# Without an interpreter, the notice names `make bash3` and REQUIRE_BASH3 turns
# the skip into a failure.
missing=$(BASH3_CACHE_DIR="$lookup_dir/none" REQUIRE_BASH3='' report_missing_bash3) ||
  fail "the Bash 3 skip notice exits non-zero without REQUIRE_BASH3"
[[ "$missing" == *"run 'make bash3'"*"$lookup_dir/none"*"real 3.2 run skipped"* ]] ||
  fail "the Bash 3 skip notice does not name make bash3 and the cache: $missing"
if missing=$( (BASH3_CACHE_DIR="$lookup_dir/none" REQUIRE_BASH3=1 report_missing_bash3) 2>&1); then
  fail "REQUIRE_BASH3=1 does not fail when no Bash 3 is found"
fi
[[ "$missing" == *"REQUIRE_BASH3 is set"*"run 'make bash3'"* ]] ||
  fail "the REQUIRE_BASH3 failure does not name make bash3: $missing"

if [[ "${BASH_VERSINFO[0]}" -eq 3 ]]; then
  : # the fixtures above already ran under Bash 3
elif bash3=$(find_bash3); then
  CHANGED_TESTS_TEST_BASH="$bash3" "$bash3" "${BASH_SOURCE[0]}"
else
  report_missing_bash3
fi
