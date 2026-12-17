#!/usr/bin/env bash
# Run only the nextest targets this branch touched, plainly or under llvm-cov.
#
#   scripts/changed-tests.sh [--dry-run] [--base REF] [--instrumented]
#                            [--build-jobs N] [--test-threads N] [--runner CMD]
#                            [--plan-json PATH] [--features LIST] [--check-map]
#   scripts/changed-tests.sh --print-edges | --print-rdeps
#   scripts/changed-tests.sh --print-lints [--base REF]
#
# Each flag falls back to an environment variable: DRY_RUN=1, BASE (default
# origin/main), BUILD_JOBS, TEST_THREADS, NEXTEST_RUNNER. NEXTEST_SHOW_PROGRESS /
# CARGO_TERM_PROGRESS_WHEN are inherited as-is (the monorepo Makefile sets
# them). The script works from any cwd: it changes to the repo root itself.
#
# All test children (including a custom runner) use with-test-policy.sh to
# enforce INTENTD_ASSERT_BOUND_CALLER=1, even when inherited env disables it,
# and run under the caller's LC_ALL; the script itself works in byte order.
# Without a runner every plan runs as its own `cargo nextest run` from the repo
# root. With one, the runner (a shell-quoted command line, exec'd once from the
# caller's working directory) receives every plan instead:
#   CMD --plan "<plan>"... --base REF --label test-changed
#       [--build-jobs N] [--test-threads N]
# and its exit status is the script's. The monorepo `make test-changed` points
# it at its scripts/resumable_nextest.py so the run leaves a gate-run record.
#
# --instrumented runs every plan under the same instrumentation the merge
# queue's coverage-e2e / coverage-all jobs use, with the same env and the same
# auggie_context_e2e exclusion (see scripts/coverage-e2e.sh):
#   INTENTD_TEST_TIMEOUT_MULTIPLIER=3 cargo llvm-cov --no-report nextest <plan>
#       [--build-jobs N] [--test-threads N] --no-tests=warn
#       -E 'not test(/^auggie_context_e2e::/)'
# (a plan that carries its own -E has the exclusion ANDed into it, since
# nextest ORs repeated -E flags). --no-tests=warn: a changed test file whose
# every test is #[ignore] selects zero runnable tests, which nextest otherwise
# fails as "no tests to run" (exit 4; coverage-changed on intentd#2787).
# No `cargo llvm-cov clean`, no report: the point is executing the changed
# tests under instrumentation (intent-hq/intentd#1947), not a coverage number.
# --instrumented cannot be combined with --runner (usage error).
#
# --features LIST (Cargo features, comma- or space-separated; the monorepo
# `make test-changed` / `coverage-changed` FEATURES=...) joins each plan whose
# crates it names: `<c>/<f>` the plans with -p <c>, a bare `<f>` the plans with
# a crate declaring <f> under [features]. It appears in the printed plan as
# `--features a/b,c/d`; an item no plan takes is noted. A `--test` target whose
# `[[test]]` table declares `required-features` that are off is dropped from
# its plan with a note (Cargo rejects `--test <t>` without its required
# features even under `--no-tests=warn`). A plan whose only targets are
# `--test` targets that are all gated off -- via `[[test]] required-features`
# or via `#![cfg(feature = "f")]` / `#![cfg(all(feature = "f", ...))]` on the
# root file -- fails early (exit 2, before any test runs, DRY_RUN too) naming
# the FEATURES value to rerun with. Under `--instrumented`, `#![cfg]`-only
# plans note it and run on (`--no-tests=warn`), while `required-features`-only
# plans note it and are omitted so Cargo does not fail compiling them.
#
# The changed set is `git diff --name-only $(git merge-base HEAD BASE)`
# (committed, staged and unstaged edits) plus the untracked files from
# `git ls-files --others`. Paths map to per-crate nextest selections:
#   crates/<c>/tests/<t>.rs          -p <c> --test <t>   (--tests once deleted)
#   crates/<c>/tests/<m>.rs, or      -p <c> --test <s> -E 'binary_id(=<c>::<s>)&test(/^(<m>)::/)'
#     crates/<c>/tests/<m>/**        when tests/<s>.rs is a suite root (suite_*.rs)
#                                    declaring `mod <m>;` and no other test file
#                                    #[path]-includes tests/<m>/ (else --tests)
#   crates/<c>/tests/<dir>/**        -p <c> --tests
#   crates/<c>/src/<m>.rs, or        -p <c> --lib -E 'binary_id(=<c>)&test(/^(<m>...)::/)'
#     crates/<c>/src/<m>/**          (or -p <c> --lib when shared across unit tests)
#                                    when src/lib.rs is testable and declares <m>
#                                    only as a #[cfg(test)] (or #[cfg(all(test, ...))])
#                                    module, with no other target or #[path]/include!
#                                    loading it (skips --bins/--tests and reverse-
#                                    dependency fan-out; source lints and
#                                    .config/e2e-test-map.txt still run)
#   crates/<c>/src/**                -p <c> --lib --bins --tests
#                                    (--lib only when src/lib.rs exists);
#                                    crates/intent-services/src/** also selects
#                                    every crates/intent-svc-* feature crate;
#                                    that and crates/intent-svc-*/src/** also
#                                    select crates/intent-app
#   any crates/ path selected above  also every source lint, each as
#                                    -p <l> --test <t> for crates/<l>/tests/<t>.rs
#                                    named *_lint.rs (not under --instrumented)
#   crates/<c>/benches|examples/**   ignored (nextest does not run them)
#   crates/<c>/<anything else>       -p <c>  (all test targets of <c>)
#   crates/intent-core/ (src/** or   also every crate depending on intent-core,
#     <anything else>)               directly or transitively, as for src/**
#                                    (dependencies read from crates/*/Cargo.toml)
#   crates/intent-js/ or             also --lib of every crate depending on
#     crates/intent-providers/       it directly that has a src/lib.rs
#     (src/** or <anything else>)    (its library unit tests only)
#   a glob in .config/e2e-test-map.txt
#                                    also the end-to-end modules it maps to:
#                                    -p <c> --test <s> -E 'binary_id(=<c>::<s>)&test(/^(<m>)::/)'
#                                    (the suite-module shape; a module-less
#                                    entry selects --test <s> whole), or for
#                                    a <c>::lib entry the library unit tests:
#                                    -p <c> --lib -E 'binary_id(=<c>)&test(/^(<m>)::/)'
#                                    (module-less: --lib whole)
#   .config/e2e-test-map.txt itself  every mapped end-to-end module
#   crates/intent-acp/src/mcp_server/tools.rs
#                                    also, as the first plan, the tests that
#                                    guard its help text, ceilings, budgets and
#                                    bindings: -p intent-acp -p intent-services
#                                    --lib -E '<session_surface_goldens,
#                                    context_budget, condensed/compact budget,
#                                    bound-method and index checks>' with a
#                                    note; exit 3 names their make test-select
#   outside crates/, inert           ignored: *.md, LICENSE, NOTICE, .gitignore,
#                                    .github/**, docs/**, deny.toml,
#                                    release-plz.toml, dist-workspace.toml
#   outside crates/, anything else   full suite (exit 3) -- tests read repo
#                                    files such as scripts/install.sh via
#                                    CARGO_MANIFEST_DIR, so fail closed
# Suite modules of one crate share a single -E (standalone --test targets of the
# same plan are ORed in as binary_id(=<c>::<t>)), so only the changed files'
# tests run, not every module of the suite.
# A broader selection subsumes narrower ones for the same crate. Cargo applies
# target flags to every -p package on one command line, so crates with
# different selections run as separate `cargo nextest run` invocations and
# crates with identical selections share one. Reverse dependencies are
# propagated in full only from intent-core (intentd#2698), and as library unit
# tests only from intent-js and intent-providers to their direct dependents;
# otherwise only from intent-services to its feature crates and intent-app,
# from a feature crate to intent-app, and through the end-to-end map: crates/<c>/src selects <c>'s
# own tests plus any mapped end-to-end or library unit-test modules; the full
# suite (`make test`, the merge queue) stays the complete gate.
#
# The map is validated on every run, and --check-map validates it alone (and
# requires it to exist): each source glob must match a tracked or untracked
# file, each test binary root crates/<c>/tests/<s>.rs or
# crates/<c>/tests/<s>/main.rs (crates/<c>/src/lib.rs
# for <c>::lib, which must not also have a tests/lib.rs, nor a manifest
# [lib] path elsewhere or test = false) must exist, and each
# segment of a module path must be declared by its parent with its file
# present. Every test that reads another crate's source (see
# check_source_readers) must also be the target of an entry, so a change to
# that source selects it. An invalid map exits 2 naming every bad line.
#
# Exit codes: 0 = nothing to test, every invocation passed, or --check-map
# found the map valid; 2 = usage error, an invalid end-to-end map
# or a git command failed; 3 = a build-wide file changed (Cargo.toml,
# Cargo.lock, crates/*/Cargo.toml, crates/*/build.rs, .config/nextest.toml,
# rust-toolchain.toml, .cargo/**) or a non-inert path outside crates/ changed
# -- run the full `make test` instead; 4 = `git merge-base HEAD BASE` failed
# (BASE unknown, or not connected to HEAD in a shallow checkout -- an
# environment problem, not a test result; intent-hq/intent#5414); any other
# code is the first failing cargo invocation's (or the runner's) exit code.
# Under --instrumented a
# build-wide change never exits 3: the full instrumented suite already runs in
# the merge queue, so the script prints a notice naming the files and still
# runs the mapped crates/ selection (a build-wide file under crates/<c>/
# selects every test target of <c>); an empty selection exits 0.
#
# --print-lints runs no test: when the changed set selects any crates/ path, or
# has a build-wide change (for which test-changed runs the full suite, and lints
# read crates/*/Cargo.toml), it prints every source lint as
# "<crate>\t<test target>" lines (none otherwise) and exits 0 (2 and 4 as
# above). The monorepo `make test-select` runs them after E (intentd#4018).

set -euo pipefail

# Byte order for every sort, glob and comparison below, whatever the caller's
# locale: glibc's en_US.UTF-8 collation ignores '-' and '_', which put intentd
# before intent-services in the crate list and the reverse-dependency note.
# The tests themselves run under the caller's LC_ALL, as they do under make
# test and in the merge queue: test_policy (below) hands it back through env,
# so this shell never reloads a locale it may not have.
if [[ -n "${LC_ALL+1}" ]]; then
  caller_locale=(env "LC_ALL=$LC_ALL")
else
  caller_locale=(env -u LC_ALL)
fi
export LC_ALL=C

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)
# Every test child starts with this: with-test-policy.sh under the caller's
# LC_ALL.
test_policy=("${caller_locale[@]}" "$BASH" "$repo_root/scripts/with-test-policy.sh")
# Each plan's cargo run goes through this too: in CI it retries the plan once
# when the runner kills rustc with no compiler error (an out-of-memory kill);
# elsewhere it runs the command unchanged.
killed_rustc_retry=("$BASH" "$repo_root/scripts/ci-killed-rustc-retry.sh")
caller_dir=$PWD
base=${BASE:-origin/main}
build_jobs=${BUILD_JOBS:-}
test_threads=${TEST_THREADS:-}
dry_run=${DRY_RUN:-}
runner=${NEXTEST_RUNNER:-}
instrumented=""
plan_json=""
check_map=""
print_mode=""
print_lints=""
# Set by any flag --print-lints cannot take (all but --base).
other_flag=""
features=""

usage() {
  echo "Usage: $0 [--dry-run] [--base REF] [--instrumented] [--build-jobs N] [--test-threads N] [--runner CMD] [--plan-json PATH] [--features LIST] [--check-map] | --print-edges | --print-rdeps | --print-lints [--base REF]" >&2
  exit 2
}

n_args=$#
while (($# > 0)); do
  case "$1" in
    --base | --base=* | --print-lints) ;;
    *) other_flag=1 ;;
  esac
  case "$1" in
    --print-lints) print_lints=1 ;;
    --dry-run) dry_run=1 ;;
    --instrumented) instrumented=1 ;;
    --check-map) check_map=1 ;;
    --print-edges | --print-rdeps) print_mode=${1#--print-} ;;
    --base=*) base=${1#--base=} ;;
    --build-jobs=*) build_jobs=${1#--build-jobs=} ;;
    --test-threads=*) test_threads=${1#--test-threads=} ;;
    --runner=*) runner=${1#--runner=} ;;
    --plan-json=*) plan_json=${1#--plan-json=} ;;
    --features=*) features=${1#--features=} ;;
    --base | --build-jobs | --test-threads | --runner | --plan-json | --features)
      [[ $# -ge 2 && -n "$2" ]] || usage
      case "$1" in
        --base) base=$2 ;;
        --build-jobs) build_jobs=$2 ;;
        --test-threads) test_threads=$2 ;;
        --runner) runner=$2 ;;
        --plan-json) plan_json=$2 ;;
        --features) features=$2 ;;
      esac
      shift
      ;;
    *) usage ;;
  esac
  shift
done
[[ -n "$base" ]] || usage
[[ -z "$instrumented" || -z "$runner" ]] || usage
[[ -n "$dry_run" && "$dry_run" != 0 ]] || dry_run=""
# A print mode takes no other flag (not even the other print mode).
[[ -z "$print_mode" || $n_args -eq 1 ]] || usage
[[ -z "$print_lints" || -z "$other_flag" ]] || usage

label=test-changed
[[ -z "$instrumented" ]] || label=coverage-changed
[[ -z "$check_map" ]] || label=check-map
[[ -z "$print_lints" ]] || label=print-lints

log() {
  echo "[$label] $*"
}

die() {
  local code=$1
  shift
  echo "[$label] $*" >&2
  exit "$code"
}

cd "$repo_root"

# intent-core is the leaf every other crate builds on, and its shared rules
# (harness versions, wire types) are asserted by tests across the workspace:
# a src (or other non-test) change there also selects every workspace crate
# depending on it, directly or transitively ("dependent", like the feature
# crates below). intentd#2698 changed a harness version in intent-core,
# passed every changed test, and failed an intent-acp test in the merge
# queue. Its reverse dependencies are nearly the whole workspace, so this is
# close to the full suite, but it also holds under --instrumented, where a
# full-suite fallback is not available. Other crates do not propagate: most
# reach intentd's end-to-end suites through intent-services, so propagating
# them would run the full suite for most changes.
rdeps_roots="intent-core"

# intent-js is the host() bridge every ws.* call from a workspace_api or hook
# script crosses, and the crates that call it test their bindings and hooks
# in their library unit tests (intent-acp's tests_wsapi*, intent-svc-runtime's
# hook_manager). A change to it (as for intent-core, src or any other
# non-test file) also selects the library unit tests (--lib) of each crate
# depending on it directly that has a testable src/lib.rs, but not their
# integration tests, binaries or own dependents: those reach intentd's
# end-to-end suites, and the bridge's end-to-end modules are named in the
# end-to-end map instead. intentd#2811 changed only intent-js/src, passed PR
# CI and failed in the merge queue. A crate that starts calling the bridge
# must depend on intent-js, so it is covered without a map entry. The direct
# edges are the ones check-rdeps-parity.py compares with cargo metadata.
#
# intent-providers is the provider registry. Its dependents spawn, serve and
# gate providers from registry entries, and test that behavior in their
# library unit tests (intent-acp's spawn, intent-services' provider catalog
# and auth gates), so a registry change propagates the same way.
# intentd#3577 changed only intent-providers/src, passed the changed tests
# and PR CI, and was ejected from the merge queue twice by an intent-acp
# library unit test. The registry facts themselves live in one golden
# (intent-providers tests/goldens/provider_registry.json).
lib_rdeps_roots="intent-js intent-providers"

# Prints "<dependent>\t<dependency>" for each dependency between workspace
# crates declared in crates/*/Cargo.toml: any [dependencies],
# [dev-dependencies] or [build-dependencies] table, target-specific ones
# included, inline (`<name> = { path = "../<dir>" }`, `<name>.workspace =
# true`, a `package = ` rename) or as a [<table>.<name>] section. A
# dependency is a workspace crate when its path names crates/<dir>, its
# `package =` or else its key names a crates/<name> directory (workspace
# inheritance). Comments and other
# sections are skipped. A line scanner, not a TOML parser: CI's check job
# compares its output with cargo metadata (scripts/check-rdeps-parity.py), so
# extend it when that check names a manifest style it misses.
workspace_edges() {
  local manifest crate line section dep key
  for manifest in crates/*/Cargo.toml; do
    [[ -f "$manifest" ]] || continue
    crate=${manifest#crates/}
    crate=${crate%/Cargo.toml}
    section=""
    while IFS= read -r line || [[ -n "$line" ]]; do
      line=${line#"${line%%[![:space:]]*}"}
      case "$line" in
        "" | '#'*) continue ;;
        '['*)
          section=${line#\[}
          section=${section%%]*}
          # A [<table>.<name>] section is one dependency; its key is the name.
          case "$section" in
            *dependencies.*)
              key=${section##*dependencies.}
              key=${key//\"/}
              [[ ! -f "crates/$key/Cargo.toml" || "$key" == "$crate" ]] ||
                printf '%s\t%s\n' "$crate" "$key"
              ;;
          esac
          continue
          ;;
      esac
      case "$section" in
        *dependencies.*)
          dep=""
          if [[ "$line" == path*=*\"../*\"* ]]; then
            dep=${line#*\"../}
            dep=${dep%%\"*}
            dep=${dep%/}
          elif [[ "$line" == package*=*\"*\"* ]]; then
            dep=${line#*\"}
            dep=${dep%%\"*}
          fi
          ;;
        dependencies | dev-dependencies | build-dependencies | target.*.dependencies | target.*.dev-dependencies | target.*.build-dependencies)
          dep=""
          if [[ "$line" == *path*=*\"../*\"* ]]; then
            dep=${line#*path*=*\"../}
            dep=${dep%%\"*}
            dep=${dep%/}
          elif [[ "$line" == *package*=*\"*\"* ]]; then
            # A rename inheriting from [workspace.dependencies] has no path.
            dep=${line#*package*=*\"}
            dep=${dep%%\"*}
          else
            key=${line%%=*}
            key=${key%%[[:space:]]*}
            key=${key//\"/}
            dep=${key%%.*}
          fi
          ;;
        *) continue ;;
      esac
      [[ -z "$dep" || "$dep" == "$crate" || ! -f "crates/$dep/Cargo.toml" ]] ||
        printf '%s\t%s\n' "$crate" "$dep"
    done <"$manifest"
  done
}

# Prints the workspace crates depending on crate $1 directly, one per line,
# from the workspace_edges records in $2.
direct_dependents() {
  local root=$1 edges=$2 dependent dependency
  while IFS=$'\t' read -r dependent dependency; do
    [[ -z "$dependent" || "$dependency" != "$root" || "$dependent" == "$root" ]] ||
      printf '%s\n' "$dependent"
  done <<<"$edges"
}

# Prints the workspace crates depending on crate $1, directly or
# transitively, one per line in sorted order, from the workspace_edges
# records in $2.
reverse_dependents() {
  local root=$1 edges=$2 frontier=$1 found=$'\n' next dependent dependency
  while [[ -n "$frontier" ]]; do
    next=""
    while IFS=$'\t' read -r dependent dependency; do
      [[ -n "$dependent" && $'\n'"$frontier"$'\n' == *$'\n'"$dependency"$'\n'* ]] || continue
      [[ "$dependent" != "$root" && "$found" != *$'\n'"$dependent"$'\n'* ]] || continue
      found+="$dependent"$'\n'
      next+="$dependent"$'\n'
    done <<<"$edges"
    frontier=${next%$'\n'}
  done
  printf '%s' "${found#$'\n'}" | sort -u
}

# --print-edges prints the scanner's "<dependent>\t<dependency>" records,
# byte-sorted; --print-rdeps prints "<root>\t<dependents, space-separated>" for
# each propagated root. Both expose exactly what the selection reads, for
# scripts/check-rdeps-parity.py to compare with `cargo metadata` in CI (a
# line scanner can miss a manifest style and drop crates silently, as the
# path-less `package =` rename did before intentd#2704). They read only
# crates/*/Cargo.toml: no git, BASE or end-to-end map.
if [[ -n "$print_mode" ]]; then
  edges=$(workspace_edges | sort -u)
  if [[ "$print_mode" == edges ]]; then
    [[ -z "$edges" ]] || printf '%s\n' "$edges"
  else
    for root in $rdeps_roots; do
      dependents=""
      while IFS= read -r dependent; do
        [[ -z "$dependent" ]] || dependents+="${dependents:+ }$dependent"
      done <<<"$(reverse_dependents "$root" "$edges" | sort)"
      printf '%s\t%s\n' "$root" "$dependents"
    done
  fi
  exit 0
fi

git rev-parse --git-dir >/dev/null 2>&1 || die 2 "$repo_root is not a git checkout"

# The end-to-end test map: source globs whose change also selects the
# end-to-end test modules that exercise them, because crates/<c>/src selects
# only <c>'s own tests and those modules live in another crate (intentd#2617:
# a script-binding change in intent-acp broke an intentd end-to-end test that
# only the merge queue ran). Format and rules are in the file's header.
e2e_map=.config/e2e-test-map.txt

# Frozen help text: sessions on older harness versions keep these files'
# workspace_api text byte for byte, which the intent-services goldens and
# ceilings and the intent-acp budget and bound-method tests pin. intentd#3997
# hit the goldens 50 minutes into test-changed, and intentd#4106 hit four
# separate CI rounds across the goldens, ceilings, condensed budget and
# bound-method checks, so a change to one of them runs all four together as
# the first plan.
frozen_surface_sources=" crates/intent-acp/src/mcp_server/tools.rs "
frozen_surface_expr="(binary_id(=intent-services)&(test(/^session_surface_goldens::/)|test(/^context_budget::/)))|(binary_id(=intent-acp)&(test(=mcp_server::tools::tests::condensed_description_size_budget)|test(=mcp_server::tools::tests::compact_description_fits_within_truncation_budget)|test(=mcp_server::tools::tests::description_only_names_bound_methods)|test(=mcp_server::tools::tests::every_bound_method_is_documented)|test(=mcp_server::tools::tests::namespace_index_matches_documented_surface)))"
frozen_surface_hits=""
frozen_surface_note() {
  echo "note: $1 holds workspace_api help text frozen for older harness versions; the surface goldens, budgets, and bound-method tests run first (additive bound commands: 'make update-surface-goldens'; wording/behavior changes: 'make new-harness-version')"
}
e2e_entries=""
map_errors=""
map_count=0

# Sets resolve_problem (and returns 1) unless every segment of module path $2
# is declared by its parent, starting at the test binary root $1, and the file
# it resolves to exists. This is a line scanner, not a parser: a declaration
# is `[pub[(...)]] mod <seg>;` (or an inline `mod <seg> {`) after any
# `#[...]` attributes on its own or the preceding lines (blank and `//` lines
# may sit between). As rustc does, #[path = "<p>"] is relative to the
# declaring file's directory; otherwise a directory owner (the root, a mod.rs
# file or a #[path]-loaded file) looks in its own directory and any other
# <name>.rs in <name>/, for <seg>.rs then <seg>/mod.rs. An inline module's
# segments resolve in the same file (its file-module children are not
# supported).
resolve_module() {
  local file=$1 path=$2 rest=$2 seg line trimmed attribute attr found dir child owner=1
  resolve_problem=""
  if [[ "$path" == ::* || "$path" == *:: || "$path" == *::::* ]]; then
    resolve_problem="module $path: empty segment"
    return 1
  fi
  while [[ -n "$rest" ]]; do
    seg=${rest%%::*}
    if [[ "$rest" == *::* ]]; then rest=${rest#*::}; else rest=""; fi
    attr=""
    found=""
    while IFS= read -r line || [[ -n "$line" ]]; do
      trimmed=${line#"${line%%[![:space:]]*}"}
      # Leading attributes, several on one line allowed; a path attribute
      # names the module file.
      while [[ "$trimmed" == '#['*']'* ]]; do
        attribute=${trimmed%%]*}
        trimmed=${trimmed#*]}
        trimmed=${trimmed#"${trimmed%%[![:space:]]*}"}
        if [[ "$attribute" == '#[path'*=*\"*\"* ]]; then
          attr=${attribute#*\"}
          attr=${attr%\"*}
        fi
      done
      case "$trimmed" in
        "" | //*) continue ;;
        pub\ *) trimmed=${trimmed#pub } ;;
        pub\(*\)\ *) trimmed=${trimmed#*) } ;;
      esac
      case "$trimmed" in
        "mod $seg;"*)
          found=file
          break
          ;;
        "mod $seg {"* | "mod $seg{"*)
          found=inline
          break
          ;;
      esac
      attr=""
    done <"$file"
    if [[ -z "$found" ]]; then
      resolve_problem="module $path: $file declares no 'mod $seg;'"
      return 1
    fi
    [[ "$found" == file ]] || continue
    dir=${file%/*}
    if [[ -n "$attr" ]]; then
      child="$dir/$attr"
    else
      [[ -n "$owner" || "${file##*/}" == mod.rs ]] || dir=${file%.rs}
      child="$dir/$seg.rs"
      [[ -f "$child" || ! -f "$dir/$seg/mod.rs" ]] || child="$dir/$seg/mod.rs"
    fi
    if [[ ! -f "$child" ]]; then
      resolve_problem="module $path: $child does not exist"
      return 1
    fi
    file=$child
    owner=$attr
  done
}

# Sets test_root to the root file of test target $2 of crate $1:
# tests/$2.rs, else tests/$2/main.rs (cargo discovers both shapes), else the
# tests/$2.rs it would be.
test_root() {
  test_root="crates/$1/tests/$2.rs"
  [[ -f "$test_root" || ! -f "crates/$1/tests/$2/main.rs" ]] || test_root="crates/$1/tests/$2/main.rs"
}

# True when tests/$2.rs (or tests/$2/main.rs) of crate $1 is a test target:
# cargo builds every one as one unless the manifest sets autotests = false, in
# which case only its [[test]] names count (intentd's suite modules are not
# targets).
is_test_target() {
  local manifest="crates/$1/Cargo.toml" line section="" autotests="" names=$'\n'
  test_root "$1" "$2"
  [[ -f "$test_root" ]] || return 1
  [[ -f "$manifest" ]] || return 0
  while IFS= read -r line || [[ -n "$line" ]]; do
    line=${line#"${line%%[![:space:]]*}"}
    case "$line" in
      '['*) section=$line ;;
      autotests*=*false*) [[ "$section" != '[package]'* ]] || autotests=false ;;
      name*=*\"*\"*)
        if [[ "$section" == '[[test]]'* ]]; then
          line=${line#*\"}
          names+="${line%%\"*}"$'\n'
        fi
        ;;
    esac
  done <"$manifest"
  [[ "$autotests" != false || "$names" == *$'\n'"$2"$'\n'* ]]
}

# Sets lib_problem (and returns 1) when crate $1's manifest moves its lib off
# src/lib.rs ([lib] path) or opts it out of tests ([lib] test = false): --lib
# would then build the wrong root or no test binary.
lib_is_testable() {
  local manifest="crates/$1/Cargo.toml" line section="" value
  lib_problem=""
  [[ -f "$manifest" ]] || return 0
  while IFS= read -r line || [[ -n "$line" ]]; do
    line=${line#"${line%%[![:space:]]*}"}
    case "$line" in
      '['*) section=$line ;;
      test*=*false*)
        if [[ "$section" == '[lib]'* ]]; then
          lib_problem="$manifest sets [lib] test = false"
          return 1
        fi
        ;;
      path*=*\"*\"*)
        value=${line#*\"}
        value=${value%%\"*}
        if [[ "$section" == '[lib]'* && "$value" != src/lib.rs && "$value" != ./src/lib.rs ]]; then
          lib_problem="$manifest sets [lib] path = \"$value\", not src/lib.rs"
          return 1
        fi
        ;;
    esac
  done <"$manifest"
}

# Reads the map into e2e_entries ("<glob>\t<crate>\t<binary>\t<module>"
# lines), collecting one map_errors line per invalid entry.
load_e2e_map() {
  local n=0 line glob target module extra crate binary root files file hit seen_globs=$'\n'
  [[ -f "$e2e_map" ]] || return 0
  while IFS= read -r line || [[ -n "$line" ]]; do
    n=$((n + 1))
    glob="" target="" module="" extra=""
    read -r glob target module extra <<<"$line"
    [[ -n "$glob" && "$glob" != \#* ]] || continue
    if [[ -n "$extra" || "$target" != ?*::?* || "$target" == *::*::* ]]; then
      map_errors+="$e2e_map:$n: expected '<source glob> <crate>::<test binary> [<module path>]'"$'\n'
      continue
    fi
    map_count=$((map_count + 1))
    crate=${target%%::*}
    binary=${target#*::}
    # Entries usually repeat a glob once per module: look each up once.
    hit=""
    if [[ "$seen_globs" == *$'\n'"$glob"$'\n'* ]]; then
      hit=1
    else
      files=$(git -c core.quotePath=false ls-files --cached --others --exclude-standard -- "$glob" </dev/null) ||
        die 2 "git ls-files -- $glob failed (exit $?)"
      while IFS= read -r file; do
        # shellcheck disable=SC2053 # the glob is a pattern on purpose
        if [[ -n "$file" && -f "$file" && "$file" == $glob ]]; then
          hit=1
          seen_globs+="$glob"$'\n'
          break
        fi
      done <<<"$files"
    fi
    [[ -n "$hit" ]] || map_errors+="$e2e_map:$n: source glob '$glob' matches no file"$'\n'
    if [[ "$binary" == lib ]]; then
      # <crate>::lib names the library unit tests, rooted at src/lib.rs.
      root="crates/$crate/src/lib.rs"
      if [[ ! -f "$root" ]]; then
        map_errors+="$e2e_map:$n: $target: $root does not exist"$'\n'
      elif [[ -f "crates/$crate/tests/lib.rs" ]]; then
        map_errors+="$e2e_map:$n: $target is ambiguous: crates/$crate/tests/lib.rs also exists"$'\n'
      elif ! lib_is_testable "$crate"; then
        map_errors+="$e2e_map:$n: $target: $lib_problem"$'\n'
      elif [[ -n "$module" ]] && ! resolve_module "$root" "$module"; then
        map_errors+="$e2e_map:$n: $target $resolve_problem"$'\n'
      elif [[ -n "$hit" ]]; then
        e2e_entries+="$glob"$'\t'"$crate"$'\t'"$binary"$'\t'"$module"$'\n'
      fi
      continue
    fi
    test_root "$crate" "$binary"
    root=$test_root
    if [[ ! -f "$root" ]]; then
      map_errors+="$e2e_map:$n: $target: $root does not exist"$'\n'
    elif ! is_test_target "$crate" "$binary"; then
      map_errors+="$e2e_map:$n: $target: crates/$crate/Cargo.toml sets autotests = false and declares no [[test]] named $binary"$'\n'
    elif [[ -n "$module" ]] && ! resolve_module "$root" "$module"; then
      map_errors+="$e2e_map:$n: $target $resolve_problem"$'\n'
    elif [[ -n "$hit" ]]; then
      e2e_entries+="$glob"$'\t'"$crate"$'\t'"$binary"$'\t'"$module"$'\n'
    fi
  done <"$e2e_map"
}

# Sets reader_crate, reader_binary ("*" = any binary of the crate) and
# reader_module to the test target and module path that Rust file $1 (under
# crates/) builds into: src/<p>.rs is module <p> of <crate>::lib (lib.rs and
# mod.rs name their directory), tests/<t>.rs is target <t> or, when <t> is not
# a target, module <t> of a suite, and tests/<d>/<p>.rs is module <p> of a
# tests/<d>/main.rs target, else module <d>::<p> of a suite. #[path] remaps
# are not followed.
reader_target() {
  local rest=${1#crates/} dir sub
  reader_crate=${rest%%/*}
  rest=${rest#*/}
  reader_binary="*"
  case "$rest" in
    src/*)
      reader_binary=lib
      rest=${rest#src/}
      ;;
    tests/*/*)
      rest=${rest#tests/}
      dir=${rest%%/*}
      sub=${rest#*/}
      if [[ -f "crates/$reader_crate/tests/$dir/main.rs" ]] && is_test_target "$reader_crate" "$dir"; then
        reader_binary=$dir
        rest=$sub
      fi
      ;;
    tests/*)
      rest=${rest#tests/}
      if is_test_target "$reader_crate" "${rest%.rs}"; then
        reader_binary=${rest%.rs}
        rest=""
      fi
      ;;
  esac
  rest=${rest%.rs}
  case "$rest" in
    lib | main | mod) rest="" ;;
    */mod) rest=${rest%/mod} ;;
  esac
  reader_module=""
  while [[ -n "$rest" ]]; do
    reader_module+="${reader_module:+::}${rest%%/*}"
    if [[ "$rest" == */* ]]; then rest=${rest#*/}; else rest=""; fi
  done
}

# Source readers: a test that reads another crate's source text (a golden
# scanning its literals, a parity guard, a script it runs) breaks on a change
# to that source, which selects only the source's own crate. Each one must be
# the target of a map entry (the map's "Source readers" section names the
# files it reads), so a new reader cannot go unselected (intentd#3835: an
# intent-services/src change passed test-changed and failed intent-transport's
# event-taxonomy golden in the merge queue). A Rust file under crates/ is a
# reader when it
#  - has a string literal naming a path in another crate's src/ ("<crate>/src",
#    "../<crate>/src/x.rs", "crates/<crate>/src/..."), or
#  - resolves the crates/ directory: env!("CARGO_MANIFEST_DIR"), package_dir()
#    or workspace_root() followed within two lines by .parent() or
#    .join("crates").
# A path into a crate whose src change already selects every test of the
# reader's crate (src_change_selects) does not count. Each path a reader names
# must also match the glob of an entry targeting it, so a mapped reader that
# starts reading another crate fails too; a crates/ walk can only be held to
# having an entry. This is a textual check, not a proof. Source lints (crates/*/tests/*_lint.rs)
# are exempt: every crates/ change already runs them. A file that matches but
# reads no other crate's source opts out with a line carrying
# "changed-tests: not a source reader: <reason>". It is covered by an entry
# naming its module, an enclosing one or a module inside it, or naming its
# target whole (for a suite module: a suite binary that declares it).
# Appends one map_errors line per uncovered reader.
check_source_readers() {
  local manifest crate alternation="" hits line file lit lit_crate readers=$'\n' reads="" anchors entry_glob e_crate e_binary e_module covered
  local globs r_file r_path sample matched
  local marker='changed-tests: not a source reader:'
  for manifest in crates/*/Cargo.toml; do
    [[ -f "$manifest" ]] || continue
    crate=${manifest#crates/}
    crate=${crate%/Cargo.toml}
    alternation+="${alternation:+|}$crate"
  done
  [[ -n "$alternation" ]] || return 0
  local specs=('crates/*.rs' ':!crates/*/tests/*_lint.rs')
  # git grep exits 1 when nothing matches.
  hits=$(git -c core.quotePath=false grep --untracked -I -o -E "\"(\.\./)*(crates/)?($alternation)/src(/[^\"]*)?\"" -- "${specs[@]}" </dev/null) ||
    [[ $? -eq 1 ]] || die 2 "git grep for source readers failed"
  while IFS= read -r line; do
    [[ -n "$line" ]] || continue
    file=${line%%:*}
    lit=${line#*:}
    lit=${lit#\"}
    while [[ "$lit" == ../* ]]; do lit=${lit#../}; done
    lit=${lit#crates/}
    lit_crate=${lit%%/*}
    crate=${file#crates/}
    crate=${crate%%/*}
    lit=${lit%\"}
    [[ "$lit_crate" != "$crate" ]] || continue
    # A change there already runs every test of this crate.
    ! src_change_selects "$lit_crate" "$crate" || continue
    [[ "$readers" == *$'\n'"$file"$'\n'* ]] || readers+="$file"$'\n'
    reads+="$file"$'\t'"$lit_crate"$'\t'"crates/$lit"$'\n'
  done <<<"$hits"
  anchors='CARGO_MANIFEST_DIR|package_dir\(\)|workspace_root\(\)'
  hits=$(git -c core.quotePath=false grep --untracked -I -l -E "$anchors" -- "${specs[@]}" </dev/null) ||
    [[ $? -eq 1 ]] || die 2 "git grep for source readers failed"
  while IFS= read -r file; do
    [[ -n "$file" && "$readers" != *$'\n'"$file"$'\n'* ]] || continue
    if grep -A2 -E "$anchors" "$file" | grep -qE '\.parent\(\)|\.join\("crates"\)'; then
      readers+="$file"$'\n'
    fi
  done <<<"$hits"
  while IFS= read -r file; do
    [[ -n "$file" ]] || continue
    if grep -qF "$marker" "$file"; then
      grep -qE "${marker}[[:blank:]]*[^[:blank:]]" "$file" ||
        map_errors+="$file: '$marker' needs a reason after the colon"$'\n'
      continue
    fi
    reader_target "$file"
    covered=""
    globs=""
    while IFS=$'\t' read -r entry_glob e_crate e_binary e_module; do
      [[ -n "$entry_glob" && "$e_crate" == "$reader_crate" ]] || continue
      [[ "$reader_binary" == "*" || "$e_binary" == "$reader_binary" ]] || continue
      if [[ -z "$e_module" ]]; then
        # A whole binary covers a suite module only when it declares it.
        if [[ "$reader_binary" != "*" ]]; then
          covered=1
        elif [[ "$e_binary" != lib ]]; then
          test_root "$e_crate" "$e_binary"
          ! resolve_module "$test_root" "$reader_module" || covered=1
        fi
      elif [[ "$e_module" == "$reader_module" ||
        (-n "$reader_module" && ("$e_module" == "$reader_module::"* || "$reader_module" == "$e_module::"*)) ]]; then
        covered=1
      fi
      if [[ -n "$covered" ]]; then
        globs+="$entry_glob"$'\n'
        covered=""
      fi
    done <<<"$e2e_entries"
    local where="$reader_crate::$reader_binary"
    [[ "$reader_binary" != "*" ]] || where="any $reader_crate test binary"
    where+="${reader_module:+, module $reader_module}"
    if [[ -z "$globs" ]]; then
      map_errors+="$file reads another crate's source but no $e2e_map entry targets it ($where): map each file it reads under 'Source readers', or mark it '$marker <reason>'"$'\n'
      continue
    fi
    # Each path it names in another crate's src/ must be one an entry for
    # it maps, unless a change there already selects the reader's crate.
    while IFS=$'\t' read -r r_file _ r_path; do
      [[ "$r_file" == "$file" ]] || continue
      # A directory ("<crate>/src", "<crate>/src/dir/") is matched through
      # a file under it.
      sample=$r_path
      if [[ "$r_path" == */ || "$r_path" == */src ]]; then
        sample=$(git -c core.quotePath=false ls-files -- "${r_path%/}/" </dev/null) || sample=""
        sample=${sample%%$'\n'*}
        [[ -n "$sample" ]] || sample="${r_path%/}/"
      fi
      matched=""
      while IFS= read -r entry_glob; do
        # shellcheck disable=SC2053 # the glob is a pattern on purpose
        if [[ -n "$entry_glob" && "$sample" == $entry_glob ]]; then
          matched=1
          break
        fi
      done <<<"$globs"
      [[ -n "$matched" ]] ||
        map_errors+="$file reads $r_path but no $e2e_map entry for it ($where) matches that path: add one under 'Source readers'"$'\n'
    done <<<"$reads"
  done <<<"$readers"
}

# True when a change to crates/$1/src already selects every test of crate $2
# through the propagation rules above: $2 depends on an rdeps root $1, $1 is
# intent-services and $2 a feature crate or intent-app, or $1 is a feature
# crate and $2 intent-app.
src_change_selects() {
  local root=$1 reader=$2 dependent dependents
  case "$root:$reader" in
    intent-services:intent-svc-* | intent-services:intent-app | intent-svc-*:intent-app) return 0 ;;
  esac
  [[ " $rdeps_roots " == *" $root "* ]] || return 1
  # reader_rdeps holds " <root>: <dependent> ... ;" per root asked about.
  if [[ "$reader_rdeps" != *" $root:"* ]]; then
    [[ -n "$reader_rdeps_edges" ]] || reader_rdeps_edges=$(workspace_edges)
    dependents=""
    while IFS= read -r dependent; do
      [[ -z "$dependent" ]] || dependents+=" $dependent"
    done <<<"$(reverse_dependents "$root" "$reader_rdeps_edges")"
    reader_rdeps+=" $root:$dependents ;"
  fi
  dependents=${reader_rdeps#* "$root":}
  dependents=${dependents%%;*}
  [[ "$dependents" == *" $reader "* ]]
}
reader_rdeps_edges=""
reader_rdeps=""

load_e2e_map
check_source_readers
[[ -z "$check_map" || -f "$e2e_map" ]] || die 2 "$e2e_map does not exist"
if [[ -n "$map_errors" ]]; then
  while IFS= read -r line; do
    [[ -z "$line" ]] || echo "[$label] $line" >&2
  done <<<"$map_errors"
  die 2 "invalid end-to-end test map: fix or remove the entries above ($e2e_map header explains the format)"
fi
if [[ -n "$check_map" ]]; then
  log "$e2e_map: $map_count entries valid"
  exit 0
fi

merge_base=$(git merge-base HEAD "$base" 2>/dev/null) ||
  die 4 "cannot resolve BASE '$base'; run 'git fetch origin main' or set BASE=<ref>"

# Optional machine-readable argv, including an empty selection. It describes
# only the original plans; callback scope derivation cannot change execution.
# Resolve output relative to the caller, consistently with --runner.
[[ -z "$plan_json" || "$plan_json" == /* ]] || plan_json="$caller_dir/$plan_json"
export_plans() {
  [[ -n "$plan_json" ]] || return 0
  local head
  head=$(git rev-parse HEAD) || die 2 "cannot identify plan HEAD"
  python3 -I -B -S - "$plan_json" "$head" "$merge_base" "${plans-}" <<'PYTHON'
import json, pathlib, sys
path, head, base, plans = sys.argv[1:]
pathlib.Path(path).write_text(json.dumps({
    "version": 1, "head": head, "mergeBase": base,
    "plans": [line.split() for line in plans.splitlines() if line.strip()],
}, indent=2) + "\n")
PYTHON
}

# Paths outside crates/ that no test can observe.
is_inert() {
  case "$1" in
    *.md | LICENSE | NOTICE | .gitignore | deny.toml | release-plz.toml | dist-workspace.toml) return 0 ;;
    .github/* | docs/*) return 0 ;;
    # The passkey sidecar is its own Cargo workspace; CI's `passkey` job tests it.
    intent-passkey/* | scripts/build-intent-passkey.sh) return 0 ;;
    # CI-only apt helper; the release-scripts job tests it.
    scripts/apt-retry.sh | scripts/test-apt-retry.sh) return 0 ;;
  esac
  return 1
}

is_fallback() {
  case "$1" in
    Cargo.toml | Cargo.lock | rust-toolchain.toml | .config/nextest.toml | .cargo/*) return 0 ;;
    crates/*/Cargo.toml | crates/*/build.rs) return 0 ;;
    crates/*) return 1 ;;
  esac
  # Anything else outside crates/ may be read by a test through
  # CARGO_MANIFEST_DIR (scripts/install.sh, repo-wide lints), so fail closed.
  ! is_inert "$1"
}

# Prints the suite target (tests/suite_*.rs stem) of crate $1 declaring the
# test module $2 (`mod <m>;` on a line of its own), or nothing.
suite_of() {
  local root line
  for root in "crates/$1/tests"/suite_*.rs; do
    [[ -f "$root" ]] || continue
    while IFS= read -r line; do
      if [[ "$line" == "mod $2;" ]]; then
        root=${root##*/}
        printf '%s\n' "${root%.rs}"
        return 0
      fi
    done <"$root"
  done
}

# True when a test file of crate $1 other than tests/$2.rs and tests/$2/**
# #[path]-includes something under tests/$2/: such a directory is shared, so
# a change in it cannot be narrowed to module $2.
dir_shared() {
  local crate=$1 module=$2 file
  while IFS= read -r file; do
    case "$file" in
      "crates/$crate/tests/$module.rs" | "crates/$crate/tests/$module"/*) ;;
      *) return 0 ;;
    esac
  done < <(grep -rlE --include='*.rs' "#\[path = \"([^\"]*/)?$module/" "crates/$crate/tests" 2>/dev/null || true)
  return 1
}

# Prints selection record(s) for crates/$1/$2 (under src/) when it is proven to
# compile only as a #[cfg(test)] (or #[cfg(all(test, ...))]) module declared in
# crates/$1/src/lib.rs, with no non-test declaration, binary target, manifest
# path, #[path], or include! loading it:
#   - "<crate>\tlibmodule\t<m>" for <mod> plus any leaf private #[cfg(test)]
#     inline test blocks in other src/ files that reference <mod>, or
#   - "<crate>\tlib" when other unit tests reference <mod> outside a small set
#     of leaf private #[cfg(test)] inline modules (shared test helpers).
# Fails closed (returns 1) whenever test-only status cannot be proven.
test_only_lib_module() {
  local crate=$1 sub=$2 rel mod lib="crates/$1/src/lib.rs"
  local ident_re='^[A-Za-z_][A-Za-z0-9_]*$'
  rel=${sub#src/}
  [[ -f "crates/$crate/$sub" && -f "$lib" && "$rel" == *.rs ]] || return 1
  case "$rel" in
    lib.rs | main.rs | bin/*) return 1 ;;
  esac
  lib_is_testable "$crate" || return 1
  if [[ "$rel" == */* ]]; then
    mod=${rel%%/*}
    [[ -f "crates/$crate/src/$mod.rs" || -f "crates/$crate/src/$mod/mod.rs" ]] || return 1
  else
    mod=${rel%.rs}
  fi
  [[ "$mod" =~ $ident_re ]] || return 1
  python3 -I -B -S -c '
import os, re, sys

crate, rel, mod = sys.argv[1:4]
crate_dir = os.path.join("crates", crate)
src_dir = os.path.join(crate_dir, "src")
lib_path = os.path.join(src_dir, "lib.rs")

def tokenize(text):
    tokens = []
    i, n = 0, len(text)
    while i < n:
        c = text[i]
        if c in " \t\r\n":
            i += 1
            continue
        if c == "/" and i + 1 < n:
            nxt = text[i + 1]
            if nxt == "/":
                end = text.find("\n", i + 2)
                i = n if end == -1 else end + 1
                continue
            if nxt == "*":
                i += 2
                depth = 1
                while i < n and depth > 0:
                    if text[i] == "/" and i + 1 < n and text[i + 1] == "*":
                        depth += 1
                        i += 2
                    elif text[i] == "*" and i + 1 < n and text[i + 1] == "/":
                        depth -= 1
                        i += 2
                    else:
                        i += 1
                continue
        if c in ("r", "b", "c"):
            j = i + 1
            if c in ("b", "c") and j < n and text[j] == "r":
                j += 1
                raw = True
            else:
                raw = (c == "r")
            if raw:
                hashes = 0
                while j < n and text[j] == "#":
                    hashes += 1
                    j += 1
                if j < n and text[j] == "\"":
                    start = j + 1
                    closing = "\"" + ("#" * hashes)
                    end = text.find(closing, start)
                    if end == -1:
                        return None
                    tokens.append(("STR", text[start:end]))
                    i = end + len(closing)
                    continue
                if c == "r" and hashes == 1 and j < n and (text[j].isalpha() or text[j] == "_"):
                    k = j + 1
                    while k < n and (text[k].isalnum() or text[k] == "_"):
                        k += 1
                    tokens.append(("RAW_IDENT", text[j:k]))
                    i = k
                    continue
            if c in ("b", "c") and i + 1 < n and text[i + 1] == "\"":
                i += 1
                c = "\""
        if c == "\"":
            i += 1
            buf = []
            while i < n:
                ch = text[i]
                if ch == "\\":
                    if i + 1 >= n:
                        return None
                    buf.append(text[i + 1])
                    i += 2
                elif ch == "\"":
                    i += 1
                    break
                else:
                    buf.append(ch)
                    i += 1
            else:
                return None
            tokens.append(("STR", "".join(buf)))
            continue
        if c == "\x27":
            if i + 1 < n and text[i + 1] == "\\":
                i += 2
                if i < n:
                    i += 1
                limit = min(n, i + 16)
                while i < limit and text[i] not in ("\x27", "\n"):
                    i += 1
                if i < n and text[i] == "\x27":
                    i += 1
                tokens.append(("CHAR", ""))
                continue
            if i + 2 < n and text[i + 1] not in ("\n", "\x27") and text[i + 2] == "\x27":
                i += 3
                tokens.append(("CHAR", ""))
                continue
            tokens.append(("PUNCT", "\x27"))
            i += 1
            continue
        if c.isalpha() or c == "_":
            j = i + 1
            while j < n and (text[j].isalnum() or text[j] == "_"):
                j += 1
            tokens.append(("IDENT", text[i:j]))
            i = j
            continue
        tokens.append(("PUNCT", c))
        i += 1
    return tokens

def skip_group(tokens, idx, open_ch, close_ch):
    depth = 1
    idx += 1
    while idx < len(tokens) and depth > 0:
        tok = tokens[idx]
        if tok == ("PUNCT", open_ch):
            depth += 1
        elif tok == ("PUNCT", close_ch):
            depth -= 1
        idx += 1
    return idx if depth == 0 else None

def parse_cfg_pred(tokens, pos):
    if pos >= len(tokens) or tokens[pos][0] != "IDENT":
        return False, len(tokens) + 1
    name = tokens[pos][1]
    pos += 1
    if pos < len(tokens) and tokens[pos] == ("PUNCT", "("):
        end = skip_group(tokens, pos, "(", ")")
        if end is None:
            return False, len(tokens) + 1
        inner = tokens[pos + 1 : end - 1]
        if name in ("all", "any", "not"):
            children = []
            sub = 0
            while sub < len(inner):
                val, sub = parse_cfg_pred(inner, sub)
                if sub > len(inner):
                    return False, len(tokens) + 1
                children.append(val)
                if sub < len(inner):
                    if inner[sub] != ("PUNCT", ","):
                        return False, len(tokens) + 1
                    sub += 1
            if name == "not":
                return False, end
            if name == "all":
                return any(children), end
            return bool(children) and all(children), end
        return False, end
    if pos < len(tokens) and tokens[pos] == ("PUNCT", "="):
        pos += 1
        if pos < len(tokens):
            pos += 1
        return False, pos
    return (name == "test"), pos

def attr_requires_test(attr):
    if len(attr) < 4 or attr[0] != ("IDENT", "cfg") or attr[1] != ("PUNCT", "(") or attr[-1] != ("PUNCT", ")"):
        return False
    if skip_group(attr, 1, "(", ")") != len(attr):
        return False
    inner = attr[2:-1]
    val, end = parse_cfg_pred(inner, 0)
    return val and end == len(inner)

def attr_path_values(attr):
    if not any(t == ("IDENT", "path") for t in attr):
        return []
    return [val for kind, val in attr if kind == "STR"]

def parse_top_level_mods(tokens):
    mods = []
    brace_depth = 0
    paren_depth = 0
    bracket_depth = 0
    pending_attrs = []
    seen_pub = False
    at_item_start = True
    idx = 0
    n_tok = len(tokens)
    while idx < n_tok:
        tok = tokens[idx]
        if brace_depth > 0:
            if tok == ("PUNCT", "{"):
                brace_depth += 1
            elif tok == ("PUNCT", "}"):
                brace_depth -= 1
                if brace_depth == 0:
                    pending_attrs = []
                    seen_pub = False
                    at_item_start = True
            idx += 1
            continue
        if tok == ("PUNCT", "("):
            if at_item_start:
                pending_attrs = []
                seen_pub = False
                at_item_start = False
            paren_depth += 1
            idx += 1
            continue
        if tok == ("PUNCT", ")"):
            paren_depth = max(0, paren_depth - 1)
            idx += 1
            continue
        if tok == ("PUNCT", "["):
            if at_item_start:
                pending_attrs = []
                seen_pub = False
                at_item_start = False
            bracket_depth += 1
            idx += 1
            continue
        if tok == ("PUNCT", "]"):
            bracket_depth = max(0, bracket_depth - 1)
            idx += 1
            continue
        if tok == ("PUNCT", ";") and paren_depth == 0 and bracket_depth == 0:
            pending_attrs = []
            seen_pub = False
            at_item_start = True
            idx += 1
            continue
        if tok == ("PUNCT", "{"):
            pending_attrs = []
            seen_pub = False
            at_item_start = False
            brace_depth = 1
            idx += 1
            continue
        if at_item_start and paren_depth == 0 and bracket_depth == 0:
            if tok == ("PUNCT", "#") and idx + 2 < n_tok and tokens[idx + 1] == ("PUNCT", "!") and tokens[idx + 2] == ("PUNCT", "["):
                end = skip_group(tokens, idx + 2, "[", "]")
                if end is None:
                    return None
                idx = end
                continue
            if tok == ("PUNCT", "#") and idx + 1 < n_tok and tokens[idx + 1] == ("PUNCT", "["):
                end = skip_group(tokens, idx + 1, "[", "]")
                if end is None:
                    return None
                pending_attrs.append(tokens[idx + 2 : end - 1])
                idx = end
                continue
            if tok == ("IDENT", "pub"):
                seen_pub = True
                idx += 1
                if idx < n_tok and tokens[idx] == ("PUNCT", "("):
                    end = skip_group(tokens, idx, "(", ")")
                    if end is None:
                        return None
                    idx = end
                continue
            if tok == ("IDENT", "mod") and idx + 2 < n_tok and tokens[idx + 1][0] == "IDENT" and tokens[idx + 2] in (("PUNCT", ";"), ("PUNCT", "{")):
                mod_name = tokens[idx + 1][1]
                name_idx = idx + 1
                is_inline = (tokens[idx + 2][1] == "{")
                if is_inline:
                    end_idx = skip_group(tokens, idx + 2, "{", "}")
                    if end_idx is None:
                        return None
                    mods.append((mod_name, True, seen_pub, pending_attrs, name_idx, idx + 2, end_idx))
                    pending_attrs = []
                    seen_pub = False
                    at_item_start = True
                    idx = end_idx
                else:
                    mods.append((mod_name, False, seen_pub, pending_attrs, name_idx, idx + 2, idx + 3))
                    pending_attrs = []
                    seen_pub = False
                    at_item_start = True
                    idx += 3
                continue
            pending_attrs = []
            seen_pub = False
            at_item_start = False
        idx += 1
    return mods

def rel_from_src(raw_path, base_dir):
    norm = os.path.normpath(os.path.join(base_dir, raw_path))
    return os.path.relpath(norm, src_dir).replace(os.sep, "/")

def target_conflicts(raw_path, base_dir):
    rel_target = rel_from_src(raw_path, base_dir)
    if "/" not in rel:
        return rel_target == f"{mod}.rs"
    return rel_target == rel or rel_target.startswith(f"{mod}/")

with open(lib_path, encoding="utf-8", errors="replace") as fh:
    lib_text = fh.read()
lib_tokens = tokenize(lib_text)
if lib_tokens is None:
    sys.exit(1)
lib_mods = parse_top_level_mods(lib_tokens)
if lib_mods is None:
    sys.exit(1)

found_test_only = False
mod_has_macro_use = False
mod_decl_indices = set()
for mod_name, is_inline, _is_pub, attrs, name_idx, _s, _e in lib_mods:
    paths = [p for a in attrs for p in attr_path_values(a)]
    if paths:
        if mod_name == mod:
            sys.exit(1)
        for p in paths:
            if target_conflicts(p, src_dir):
                sys.exit(1)
    elif mod_name == mod:
        if is_inline or not any(attr_requires_test(a) for a in attrs):
            sys.exit(1)
        found_test_only = True
        mod_decl_indices.add(name_idx)
        if any(("IDENT", "macro_use") in a for a in attrs):
            mod_has_macro_use = True

if not found_test_only:
    sys.exit(1)

manifest = os.path.join(crate_dir, "Cargo.toml")
if os.path.isfile(manifest):
    with open(manifest, encoding="utf-8", errors="replace") as fh:
        mtext = fh.read()
    for m in re.finditer(r"path\s*=\s*\"([^\"]+)\"", mtext):
        if target_conflicts(m.group(1), crate_dir):
            sys.exit(1)

mod_file = os.path.normpath(os.path.join(src_dir, f"{mod}.rs"))
mod_dir_prefix = os.path.normpath(os.path.join(src_dir, mod)) + os.sep
lib_norm = os.path.normpath(lib_path)
main_rs = os.path.normpath(os.path.join(src_dir, "main.rs"))
bin_dir_prefix = os.path.normpath(os.path.join(src_dir, "bin")) + os.sep
path_re = re.compile(r"#\s*\[\s*path\s*=\s*(?:r#*\"([^\"]*)\"#*|\"([^\"]*)\")")
inc_re = re.compile(r"\binclude!\s*\(\s*(?:r#*\"([^\"]*)\"#*|\"([^\"]*)\")")
mod_re = re.compile(rf"\bmod\s+{re.escape(mod)}\b")

all_pathed_rel = set()
candidate_callers = []
for sub_root in (src_dir, os.path.join(crate_dir, "tests")):
    if not os.path.isdir(sub_root):
        continue
    in_src = (sub_root == src_dir)
    for walk_dir, _, filenames in os.walk(sub_root):
        for fname in filenames:
            if not fname.endswith(".rs"):
                continue
            fpath = os.path.normpath(os.path.join(walk_dir, fname))
            if fpath == mod_file or fpath.startswith(mod_dir_prefix):
                continue
            with open(fpath, encoding="utf-8", errors="replace") as fh:
                ftext = fh.read()
            is_bin = (fpath == main_rs or fpath.startswith(bin_dir_prefix))
            if is_bin and mod_re.search(ftext):
                sys.exit(1)
            if "path" in ftext:
                fdir = os.path.dirname(fpath)
                bases = [fdir]
                if fname not in ("lib.rs", "main.rs", "mod.rs"):
                    bases.append(fpath[:-3])
                for m in path_re.finditer(ftext):
                    raw_p = m.group(1) if m.group(1) is not None else m.group(2)
                    for b in bases:
                        all_pathed_rel.add(rel_from_src(raw_p, b))
                        if target_conflicts(raw_p, b):
                            sys.exit(1)
            if "include!" in ftext:
                fdir = os.path.dirname(fpath)
                for m in inc_re.finditer(ftext):
                    raw_p = m.group(1) if m.group(1) is not None else m.group(2)
                    all_pathed_rel.add(rel_from_src(raw_p, fdir))
                    if target_conflicts(raw_p, fdir):
                        sys.exit(1)
            if in_src and not is_bin and fpath != lib_norm and mod in ftext:
                candidate_callers.append((fpath, ftext))

def emit_whole_lib():
    print(f"{crate}\tlib")
    sys.exit(0)

# Macros exported via #[macro_use] on the mod declaration or #[macro_export]
# inside the module can be invoked by other unit tests without naming <mod>.
if mod_has_macro_use:
    emit_whole_lib()
target_mod_files = []
if os.path.isfile(mod_file):
    target_mod_files.append(mod_file)
mod_dir = os.path.normpath(os.path.join(src_dir, mod))
if os.path.isdir(mod_dir):
    for walk_dir, _, filenames in os.walk(mod_dir):
        for fname in filenames:
            if fname.endswith(".rs"):
                target_mod_files.append(os.path.join(walk_dir, fname))
for tfpath in target_mod_files:
    with open(tfpath, encoding="utf-8", errors="replace") as fh:
        ttext = fh.read()
    if "macro_export" in ttext:
        ttoks = tokenize(ttext)
        if ttoks is None or any(t == ("IDENT", "macro_export") for t in ttoks):
            emit_whole_lib()

# Any use of <mod> inside lib.rs itself (outside its mod declaration) widens to --lib.
for i, tok in enumerate(lib_tokens):
    if i not in mod_decl_indices and tok == ("IDENT", mod):
        emit_whole_lib()

parsed_mods_cache = {lib_norm: lib_mods}
ident_pat = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

def get_file_mods(path):
    p = os.path.normpath(path)
    if p in parsed_mods_cache:
        return parsed_mods_cache[p]
    with open(p, encoding="utf-8", errors="replace") as fh:
        toks = tokenize(fh.read())
    res = None if toks is None else parse_top_level_mods(toks)
    parsed_mods_cache[p] = res
    return res

def resolve_plain_chain(caller_mod, target_file):
    cur = lib_norm
    dir_owner = True
    for seg in caller_mod.split("::"):
        if not ident_pat.match(seg):
            return False
        fmods = get_file_mods(cur)
        if fmods is None:
            return False
        matches = [m for m in fmods if m[0] == seg]
        if not matches:
            return False
        for _name, is_inline, _is_pub, attrs, _ni, _s, _e in matches:
            if is_inline or any(attr_path_values(a) for a in attrs):
                return False
        base = os.path.dirname(cur) if (dir_owner or os.path.basename(cur) == "mod.rs") else cur[:-3]
        c1 = os.path.normpath(os.path.join(base, f"{seg}.rs"))
        c2 = os.path.normpath(os.path.join(base, seg, "mod.rs"))
        e1, e2 = os.path.isfile(c1), os.path.isfile(c2)
        if e1 == e2:
            return False
        cur = c1 if e1 else c2
        dir_owner = False
    return cur == os.path.normpath(target_file)

extra_modules = set()
for fpath, ftext in candidate_callers:
    ftoks = tokenize(ftext)
    if ftoks is None:
        emit_whole_lib()
    hits = [i for i, t in enumerate(ftoks) if t == ("IDENT", mod)]
    if not hits:
        continue
    rel_f = os.path.relpath(fpath, src_dir).replace(os.sep, "/")
    if rel_f in all_pathed_rel:
        emit_whole_lib()
    stem = rel_f[:-3]
    if stem.endswith("/mod"):
        stem = stem[:-4]
    caller_mod = stem.replace("/", "::")
    if not caller_mod or not resolve_plain_chain(caller_mod, fpath):
        emit_whole_lib()
    fmods = parse_top_level_mods(ftoks)
    if fmods is None:
        emit_whole_lib()
    priv_test_blocks = [
        (m_name, name_idx, s_idx, e_idx)
        for m_name, is_inline, is_pub, attrs, name_idx, s_idx, e_idx in fmods
        if is_inline and not is_pub and any(attr_requires_test(a) for a in attrs)
    ]
    matched_blocks = []
    for h in hits:
        owner = None
        for blk in priv_test_blocks:
            if blk[2] < h < blk[3]:
                owner = blk
                break
        if owner is None:
            emit_whole_lib()
        if owner not in matched_blocks:
            matched_blocks.append(owner)
    for m_name, name_idx, s_idx, e_idx in matched_blocks:
        # Ensure nothing in this file outside the private mod references it,
        # and no #[macro_export] escapes module privacy.
        for i, t in enumerate(ftoks):
            if i != name_idx and not (s_idx <= i < e_idx) and t == ("IDENT", m_name):
                emit_whole_lib()
        if any(t == ("IDENT", "macro_export") for t in ftoks[s_idx:e_idx]):
            emit_whole_lib()
        extra_modules.add(f"{caller_mod}::{m_name}")
    if len(extra_modules) > 8:
        emit_whole_lib()

for m in sorted({mod} | extra_modules):
    print(f"{crate}\tlibmodule\t{m}")
' "$crate" "$rel" "$mod" </dev/null
}

# Prints "<crate>\t<kind>[\t<test>]" for a path under crates/, kinds ranked
# test|module|lib|libmodule < tests < src < all; prints nothing for ignored
# paths. A module record's third field is "<suite>:<module>"; a libmodule
# record's is "<module>".
map_path() {
  local path=$1 rest crate sub name suite
  [[ "$path" == crates/*/* ]] || return 0
  rest=${path#crates/}
  crate=${rest%%/*}
  [[ -d "crates/$crate" ]] || return 0
  sub=${rest#*/}
  case "$sub" in
    tests/*)
      name=${sub#tests/}
      if [[ "$name" == *.rs && "$name" != */* && -f "$path" ]]; then
        name=${name%.rs}
        suite=$(suite_of "$crate" "$name")
        if [[ -z "$suite" ]]; then
          printf '%s\ttest\t%s\n' "$crate" "$name"
        # The instrumented run excludes auggie_context_e2e like coverage-e2e
        # does, so a plan naming only that module would select nothing.
        elif [[ -z "$instrumented" || "$crate" != intentd || "$name" != auggie_context_e2e ]]; then
          printf '%s\tmodule\t%s:%s\n' "$crate" "$suite" "$name"
        fi
      elif [[ "$name" == */* ]] && suite=$(suite_of "$crate" "${name%%/*}") &&
        [[ -n "$suite" ]] && ! dir_shared "$crate" "${name%%/*}"; then
        printf '%s\tmodule\t%s:%s\n' "$crate" "$suite" "${name%%/*}"
      else
        printf '%s\ttests\n' "$crate"
      fi
      ;;
    src/*)
      if ! test_only_lib_module "$crate" "$sub"; then
        printf '%s\tsrc\n' "$crate"
      fi
      ;;
    benches/* | examples/*) ;;
    *) printf '%s\tall\n' "$crate" ;;
  esac
}

# Prints a selection record for each map entry whose glob matches path $1
# (every entry when $1 is empty): "<crate>\tmodule\t<binary>:<module path>",
# or "<crate>\ttest\t<binary>" for an entry naming a whole binary; a
# <crate>::lib entry prints "<crate>\tlibmodule\t<module path>", or
# "<crate>\tlib" without a module.
map_e2e() {
  local glob crate binary module
  while IFS=$'\t' read -r glob crate binary module; do
    [[ -n "$glob" ]] || continue
    # shellcheck disable=SC2053 # the glob is a pattern on purpose
    [[ -z "$1" || "$1" == $glob ]] || continue
    if [[ "$binary" == lib ]]; then
      if [[ -n "$module" ]]; then
        printf '%s\tlibmodule\t%s\n' "$crate" "$module"
      else
        printf '%s\tlib\n' "$crate"
      fi
      continue
    fi
    # As in map_path: the instrumented run excludes auggie_context_e2e, so
    # naming only that module would select nothing.
    [[ -z "$instrumented" || "$crate" != intentd || "${module%%::*}" != auggie_context_e2e ]] || continue
    if [[ -n "$module" ]]; then
      printf '%s\tmodule\t%s:%s\n' "$crate" "$binary" "$module"
    else
      printf '%s\ttest\t%s\n' "$crate" "$binary"
    fi
  done <<<"$e2e_entries"
}

fallback=""
mapped=""
# Set when a path under crates/ maps to a test selection (see the source lints).
crate_changed=""
seen=""
e2e_notes=""
classify() {
  local path=$1 e2e records
  [[ -n "$path" && "$seen" != *$'\n'"$path"$'\n'* ]] || return 0
  seen+=$'\n'"$path"$'\n'
  [[ "$frozen_surface_sources" != *" $path "* ]] || frozen_surface_hits+="$path"$'\n'
  # Editing the map runs every module it names (a new entry is exercised by
  # the change that adds it) instead of deferring to the full suite; deleting
  # it falls through to the outside-crates/ fallback.
  if [[ "$path" == "$e2e_map" && -f "$e2e_map" ]]; then
    e2e=$(map_e2e "")
    mapped+="$e2e"$'\n'
    e2e_notes+="note: $e2e_map changed; every mapped test module runs"$'\n'
    return 0
  fi
  e2e=""
  [[ -z "$e2e_entries" ]] || e2e=$(map_e2e "$path")
  if [[ -n "$e2e" ]]; then
    mapped+="$e2e"$'\n'
    e2e_notes+="note: $path is mapped to tests of other targets in $e2e_map"$'\n'
  fi
  if is_fallback "$path"; then
    fallback+="$path"$'\n'
    # Under --instrumented a build-wide file inside a crate still selects
    # that crate (the "<anything else>" row of the table).
    [[ -z "$instrumented" ]] || mapped+="$(map_path "$path")"$'\n'
  else
    records=$(map_path "$path")
    mapped+="$records"$'\n'
    [[ -z "$records" ]] || crate_changed=1
  fi
}

# Committed + staged + unstaged edits since the merge base, then untracked
# files. Both are read NUL-delimited so paths arrive raw (line-oriented
# porcelain output C-quotes names with spaces or non-ASCII characters) and
# with rename detection off so both sides of a move count as changed. The
# output goes through a file so a failing git command is not silently read
# as an empty change set.
changed_file=$(mktemp "${TMPDIR:-/tmp}/changed-tests.XXXXXX")
trap 'rm -f "$changed_file"' EXIT
git diff --name-only -z --no-renames "$merge_base" -- >"$changed_file" ||
  die 2 "git diff --name-only $merge_base failed (exit $?)"
git ls-files -z --others --exclude-standard >>"$changed_file" ||
  die 2 "git ls-files --others failed (exit $?)"
while IFS= read -r -d '' path; do
  classify "$path"
done <"$changed_file"

# Every source lint test target as "<crate>\t<target>" lines (see below).
source_lints() {
  local lint lint_crate lint_name
  for lint in crates/*/tests/*_lint.rs; do
    [[ -f "$lint" ]] || continue
    lint_crate=${lint#crates/}
    lint_crate=${lint_crate%%/*}
    lint_name=${lint##*/}
    lint_name=${lint_name%.rs}
    is_test_target "$lint_crate" "$lint_name" || continue
    printf '%s\t%s\n' "$lint_crate" "$lint_name"
  done
}

if [[ -n "$print_lints" ]]; then
  [[ -z "$crate_changed$fallback" ]] || source_lints
  exit 0
fi

if [[ -n "$fallback" ]]; then
  if [[ -n "$instrumented" ]]; then
    log "build-wide change(s) vs $base; the full instrumented suite runs in the merge queue (coverage-e2e / coverage-all), running the mapped crates/ selection only:"
    printf '%s' "$fallback" | while IFS= read -r path; do echo "  $path"; done
  else
    echo "[$label] build-wide change(s) vs $base need the full suite -- run 'make test':" >&2
    printf '%s' "$fallback" | while IFS= read -r path; do echo "  $path" >&2; done
    # The full suite cannot order its tests: name the goldens' own run.
    while IFS= read -r path; do
      [[ -z "$path" ]] || echo "[$label] $(frozen_surface_note "$path"); run them before 'make test': make test-select E='$frozen_surface_expr'" >&2
    done <<<"$frozen_surface_hits"
    exit 3
  fi
fi

while IFS= read -r note; do
  [[ -z "$note" ]] || log "$note"
done <<<"$e2e_notes"
while IFS= read -r path; do
  [[ -z "$path" ]] || log "$(frozen_surface_note "$path")"
done <<<"$frozen_surface_hits"

# Succeeds when the $mapped records select crate $1's src or every target (a
# src or other non-test file of the crate changed): a propagation root then
# selects its dependents.
root_changed() {
  local rec_crate rec_kind
  while IFS=$'\t' read -r rec_crate rec_kind _; do
    [[ "$rec_crate" != "$1" || ("$rec_kind" != src && "$rec_kind" != all) ]] || return 0
  done <<<"$mapped"
  return 1
}

# Propagated roots (full and lib-only): their dependents are selected, so no
# "downstream crates are not selected" note is printed for them.
rdeps_propagated=""
# Dependents of a propagated root: their own dependents are selected too, so
# no "downstream crates are not selected" note is printed for them.
rdeps_selected=""
rdeps_edges=""
for root in $rdeps_roots; do
  root_changed "$root" || continue
  [[ -n "$rdeps_edges" ]] || rdeps_edges=$(workspace_edges)
  dependents=""
  while IFS= read -r dependent; do
    [[ -n "$dependent" ]] || continue
    mapped+="$dependent"$'\t'"dependent"$'\n'
    dependents+="${dependents:+, }$dependent"
    rdeps_selected+=" $dependent "
  done <<<"$(reverse_dependents "$root" "$rdeps_edges")"
  rdeps_propagated+=" $root "
  if [[ -n "$dependents" ]]; then
    log "note: crates/$root changed; its reverse dependencies run too ($dependents)"
  else
    log "note: crates/$root changed; no workspace crate depends on it"
  fi
done

# Library unit tests of a lib root's direct dependents ("lib": --lib, the
# record a module-less <crate>::lib map entry makes). A broader selection of
# the same crate (src, dependent, all) subsumes it, and it never selects the
# feature crates or intent-app below. A dependent a full propagation root
# already selects is left out of the note, since every target of it runs.
for root in $lib_rdeps_roots; do
  root_changed "$root" || continue
  [[ -n "$rdeps_edges" ]] || rdeps_edges=$(workspace_edges)
  dependents=""
  covered=""
  while IFS= read -r dependent; do
    [[ -n "$dependent" ]] || continue
    if [[ "$rdeps_selected" == *" $dependent "* ]]; then
      covered=1
      continue
    fi
    # Before the src/lib.rs check, so a lib moved off it gets the note.
    if ! lib_is_testable "$dependent"; then
      log "note: crates/$dependent depends on $root but its library unit tests cannot run ($lib_problem)"
      continue
    fi
    [[ -f "crates/$dependent/src/lib.rs" ]] || continue
    mapped+="$dependent"$'\t'"lib"$'\n'
    dependents+="${dependents:+, }$dependent"
  done <<<"$(direct_dependents "$root" "$rdeps_edges" | sort -u)"
  rdeps_propagated+=" $root "
  if [[ -n "$dependents" ]]; then
    log "note: crates/$root changed; the library unit tests of the crates depending on it directly run too ($dependents)"
  elif [[ -n "$covered" ]]; then
    :
  else
    log "note: crates/$root changed; no workspace crate depending on it directly has library unit tests"
  fi
done

# The feature crates (crates/intent-svc-*) sit above intent-services and build
# against its feature API, so an intent-services/src edit also selects every
# feature crate's own tests ("dependent": the src selection, without a note).
# intent-app composes the feature crates and holds the tests that need them
# together with intent-transport, so a src edit in intent-services or in any
# feature crate also selects intent-app.
feature_crates=""
if [[ "$mapped" == *$'\n'"intent-services"$'\t'"src"* || "$mapped" == "intent-services"$'\t'"src"* ]]; then
  for manifest in crates/intent-svc-*/Cargo.toml; do
    [[ -f "$manifest" ]] || continue
    feature_crate=${manifest#crates/}
    feature_crate=${feature_crate%/Cargo.toml}
    mapped+="$feature_crate"$'\t'"dependent"$'\n'
    feature_crates+="${feature_crates:+, }$feature_crate"
  done
fi
composed_src=""
while IFS=$'\t' read -r rec_crate rec_kind _; do
  case "$rec_crate" in
    intent-services | intent-svc-*)
      if [[ "$rec_kind" == src ]]; then composed_src=1; fi
      ;;
  esac
done <<<"$mapped"
if [[ -n "$composed_src" && -f crates/intent-app/Cargo.toml ]]; then
  mapped+="intent-app"$'\t'"dependent"$'\n'
  feature_crates+="${feature_crates:+, }intent-app"
fi

# Source lints: every crates/<c>/tests/*_lint.rs test target scans source text
# of other crates, src and test code alike (CI's check job runs them all as
# `cargo test --workspace --test '*_lint'`), so any selected change under
# crates/ (src, tests or another crate file) also selects each lint binary on
# its own ("test": a crate selected more broadly already runs it),
# not the rest of the lint's crate. intentd#3742 moved a queue_snapshot call
# in intent-services/src into a new fn: test-changed passed, and intent-core's
# queue_entry_egress_lint failed in CI. Under --instrumented they are left to
# that check job, which every PR runs uninstrumented.
lints_added=""
if [[ -z "$instrumented" && -n "$crate_changed" ]]; then
  while IFS=$'\t' read -r lint_crate lint_name; do
    [[ -n "$lint_crate" ]] || continue
    mapped+="$lint_crate"$'\t'"test"$'\t'"$lint_name"$'\n'
    lints_added=1
  done <<<"$(source_lints)"
  [[ -z "$lints_added" ]] || log "note: crates/ changed; every source lint (*_lint) runs too"
fi

# Stock macOS ships Bash 3.2, which has no associative arrays: per-crate
# lookups scan the newline-separated "<crate>\t<kind>[\t<test>]" records.
crates=""
while IFS=$'\t' read -r crate _; do
  [[ -n "$crate" ]] && crates+="$crate"$'\n'
done <<<"$mapped"
crates=$(printf '%s' "$crates" | sort -u)

if [[ -z "$crates" ]]; then
  log "nothing to test (no Rust changes vs $base)"
  export_plans
  exit 0
fi

# The --features items, one per line (commas and spaces both separate them).
feature_items=""
IFS=', ' read -r -a feature_words <<<"$features" || true
for item in ${feature_words[@]+"${feature_words[@]}"}; do
  [[ -z "$item" || "$feature_items" == *$'\n'"$item"$'\n'* || "$feature_items" == "$item"$'\n'* ]] ||
    feature_items+="$item"$'\n'
done

# Whether feature $2 of crate $1 is on via --features.
feature_on() {
  [[ $'\n'"$feature_items" == *$'\n'"$1/$2"$'\n'* || $'\n'"$feature_items" == *$'\n'"$2"$'\n'* ]]
}

# Sets required_features to the features declared by `required-features = [...]`
# on the `[[test]]` section named $2 in crates/$1/Cargo.toml (single- or
# multi-line arrays, with `name` and `required-features` in either order).
target_required_features() {
  local manifest="crates/$1/Cargo.toml" line section="" cur_name="" cur_req="" in_req=""
  local re='"([^"]*)"' chunk
  required_features=""
  [[ -f "$manifest" ]] || return 0
  while IFS= read -r line || [[ -n "$line" ]]; do
    line=${line%%#*}
    line=${line#"${line%%[![:space:]]*}"}
    line=${line%"${line##*[![:space:]]}"}
    [[ -n "$line" ]] || continue
    if [[ "$line" == '['* ]]; then
      if [[ "$section" == '[[test]]'* && "$cur_name" == "$2" ]]; then
        required_features=$cur_req
        return 0
      fi
      section=$line
      cur_name=""
      cur_req=""
      in_req=""
      continue
    fi
    [[ "$section" == '[[test]]'* ]] || continue
    if [[ -n "$in_req" ]]; then
      chunk=$line
      while [[ "$chunk" =~ $re ]]; do
        cur_req+="${cur_req:+ }${BASH_REMATCH[1]}"
        chunk=${chunk#*"${BASH_REMATCH[0]}"}
      done
      [[ "$line" == *']'* ]] && in_req=""
      continue
    fi
    case "$line" in
      name*=*\"*\"*)
        chunk=${line#*\"}
        cur_name=${chunk%%\"*}
        ;;
      required-features*=*)
        chunk=${line#*=}
        while [[ "$chunk" =~ $re ]]; do
          cur_req+="${cur_req:+ }${BASH_REMATCH[1]}"
          chunk=${chunk#*"${BASH_REMATCH[0]}"}
        done
        [[ "$line" == *']'* ]] || in_req=1
        ;;
    esac
  done <"$manifest"
  if [[ "$section" == '[[test]]'* && "$cur_name" == "$2" ]]; then
    required_features=$cur_req
  fi
  return 0
}

# Sets enabled_features to the newline-delimited features of crate $1 enabled by
# default, by --features, or by a self dev-dependency, expanded transitively
# through [features] in crates/$1/Cargo.toml.
crate_enabled_features() {
  local crate=$1 manifest="crates/$1/Cargo.toml" line section="" key chunk rhs
  local in_arr="" arr_key="" arr_vals="" rules="" seed=""
  local re='"([^"]*)"'
  enabled_features=""
  [[ -f "$manifest" ]] || return 0
  while IFS= read -r line || [[ -n "$line" ]]; do
    line=${line%%#*}
    line=${line#"${line%%[![:space:]]*}"}
    line=${line%"${line##*[![:space:]]}"}
    [[ -n "$line" ]] || continue
    if [[ "$line" == '['* ]]; then
      if [[ -n "$in_arr" ]]; then
        rules+="$arr_key"$'\t'"$arr_vals"$'\n'
        in_arr=""
        arr_key=""
        arr_vals=""
      fi
      section=$line
      continue
    fi
    if [[ "$section" == '[features]'* ]]; then
      if [[ -n "$in_arr" ]]; then
        chunk=$line
        while [[ "$chunk" =~ $re ]]; do
          arr_vals+="${arr_vals:+ }${BASH_REMATCH[1]}"
          chunk=${chunk#*"${BASH_REMATCH[0]}"}
        done
        if [[ "$line" == *']'* ]]; then
          rules+="$arr_key"$'\t'"$arr_vals"$'\n'
          in_arr=""
          arr_key=""
          arr_vals=""
        fi
        continue
      fi
      if [[ "$line" == *=* ]]; then
        key=${line%%=*}
        key=${key%"${key##*[![:space:]]}"}
        key=${key//\"/}
        rhs=${line#*=}
        arr_vals=""
        chunk=$rhs
        while [[ "$chunk" =~ $re ]]; do
          arr_vals+="${arr_vals:+ }${BASH_REMATCH[1]}"
          chunk=${chunk#*"${BASH_REMATCH[0]}"}
        done
        if [[ "$rhs" == *'['* && "$rhs" != *']'* ]]; then
          in_arr=1
          arr_key=$key
        else
          rules+="$key"$'\t'"$arr_vals"$'\n'
        fi
        [[ "$key" == default ]] && seed+=" default "
        feature_on "$crate" "$key" && seed+=" $key "
      fi
    elif [[ "$section" == '[dev-dependencies]'* || "$section" == '[target.'*'.dev-dependencies]'* ]]; then
      key=${line%%=*}
      key=${key%"${key##*[![:space:]]}"}
      key=${key//\"/}
      if [[ ("$key" == "$crate" || "$line" == *'path'*'='*'"."'* || "$line" == *'path'*'='*'"./"'*) && "$line" == *features*=* ]]; then
        chunk=${line#*features}
        chunk=${chunk#*=}
        chunk=${chunk%%]*}
        while [[ "$chunk" =~ $re ]]; do
          seed+=" ${BASH_REMATCH[1]} "
          chunk=${chunk#*"${BASH_REMATCH[0]}"}
        done
      fi
    fi
  done <"$manifest"
  if [[ -n "$in_arr" ]]; then
    rules+="$arr_key"$'\t'"$arr_vals"$'\n'
  fi
  while IFS= read -r chunk; do
    [[ -n "$chunk" ]] || continue
    case "$chunk" in
      "$crate"/*) seed+=" ${chunk#"$crate"/} " ;;
      */*) ;;
      *) seed+=" $chunk " ;;
    esac
  done <<<"$feature_items"
  local frontier="" found=$'\n' next feat deps dep
  for feat in $seed; do
    [[ "$found" != *$'\n'"$feat"$'\n'* ]] || continue
    found+="$feat"$'\n'
    frontier+="$feat"$'\n'
  done
  frontier=${frontier%$'\n'}
  while [[ -n "$frontier" ]]; do
    next=""
    while IFS=$'\t' read -r key deps; do
      [[ -n "$key" && $'\n'"$frontier"$'\n' == *$'\n'"$key"$'\n'* ]] || continue
      for dep in $deps; do
        case "$dep" in */* | dep:*) continue ;; esac
        [[ "$found" != *$'\n'"$dep"$'\n'* ]] || continue
        found+="$dep"$'\n'
        next+="$dep"$'\n'
      done
    done <<<"$rules"
    frontier=${next%$'\n'}
  done
  enabled_features=$found
}

# Sets crate_filter to the target flags for one crate ("" = every test target),
# or crate_dropped=1 when every selected --test target requires features that
# are off. Suite modules add their suite as a --test target and one -E naming
# the changed modules; standalone targets of the same plan are ORed into that -E.
req_gated_off=""
crate_selection() {
  local crate=$1 best=test tests="" modules="" lib="" lib_modules="" c kind test
  crate_dropped=""
  while IFS=$'\t' read -r c kind test; do
    [[ "$c" == "$crate" ]] || continue
    case "$kind" in
      all) best=all ;;
      src) [[ "$best" == all ]] || best=src ;;
      dependent) [[ "$best" == all || "$best" == src ]] || best=dependent ;;
      tests) [[ "$best" == all || "$best" == src || "$best" == dependent ]] || best=tests ;;
      test) tests+="$test"$'\n' ;;
      module) modules+="$test"$'\n' ;;
      lib) lib=1 ;;
      libmodule) lib_modules+="$test"$'\n' ;;
    esac
  done <<<"$mapped"
  case "$best" in
    all) crate_filter="" ;;
    src | dependent)
      crate_filter="--bins --tests"
      [[ -f "crates/$crate/src/lib.rs" ]] && crate_filter="--lib $crate_filter"
      if [[ "$best" == dependent || "$rdeps_propagated$rdeps_selected" == *" $crate "* ]]; then
        :
      elif [[ "$crate" == intent-services && -n "$feature_crates" ]]; then
        log "note: crates/$crate/src changed; its feature crates and intent-app ($feature_crates) run too, other downstream crates are not selected"
      elif [[ "$crate" == intent-svc-* && -f crates/intent-app/Cargo.toml ]]; then
        log "note: crates/$crate/src changed; intent-app runs too, other downstream crates are not selected"
      else
        log "note: crates/$crate/src changed; only $crate's own tests run (downstream crates are not selected)"
      fi
      ;;
    tests)
      if [[ -n "$lib" ]]; then
        crate_filter="--lib --tests"
      elif [[ -n "$lib_modules" ]]; then
        local module names=""
        while IFS= read -r module; do
          [[ -z "$module" ]] || names+="${names:+|}$module"
        done <<<"$(printf '%s' "$lib_modules" | sort -u)"
        crate_filter="--lib --tests -E (binary_id(=$crate)&test(/^($names)::/))|kind(test)"
      else
        crate_filter="--tests"
      fi
      ;;
    test)
      crate_filter=""
      local expr="" suite module names narrowed=""
      # Library unit tests (map entries naming <crate>::lib): the lib target
      # is binary_id(=<crate>); a whole-lib entry drops its modules.
      if [[ -n "$lib" || -n "$lib_modules" ]]; then
        crate_filter="--lib"
        if [[ -n "$lib" ]]; then
          expr="binary_id(=$crate)"
        else
          names=""
          while IFS= read -r module; do
            [[ -z "$module" ]] || names+="${names:+|}$module"
          done <<<"$(printf '%s' "$lib_modules" | sort -u)"
          expr="(binary_id(=$crate)&test(/^($names)::/))"
          narrowed=1
        fi
      fi
      crate_enabled_features "$crate"
      local req_skipped="" req_skipped_names="" req_needed="" req_notes="" kept_tests="" missing f note
      tests=$(printf '%s' "$tests" | sort -u)
      while IFS= read -r test; do
        [[ -n "$test" ]] || continue
        target_required_features "$crate" "$test"
        missing=""
        for f in $required_features; do
          [[ "$enabled_features" == *$'\n'"$f"$'\n'* ]] || missing+="${missing:+,}$crate/$f"
        done
        if [[ -n "$missing" ]]; then
          req_skipped+="${req_skipped:+ }--test $test"
          req_skipped_names+="$test"$'\n'
          req_notes+="--test $test of $crate requires FEATURES=$missing; this run leaves it out"$'\n'
          [[ ",$req_needed," == *",$missing,"* ]] || req_needed+="${req_needed:+,}$missing"
          continue
        fi
        kept_tests+="$test"$'\n'
        crate_filter+="${crate_filter:+ }--test $test"
        expr+="${expr:+|}binary_id(=$crate::$test)"
      done <<<"$tests"
      # A binary selected whole (its root changed, or a map entry names it
      # without a module) already runs its modules: drop them, so it is
      # named once.
      local kept=""
      while IFS= read -r module; do
        [[ -n "$module" && $'\n'"$kept_tests"$'\n' != *$'\n'"${module%%:*}"$'\n'* && $'\n'"$req_skipped_names"$'\n' != *$'\n'"${module%%:*}"$'\n'* ]] || continue
        kept+="$module"$'\n'
      done <<<"$modules"
      modules=$kept
      if [[ -n "$modules" ]]; then
        modules=$(printf '%s' "$modules" | sort -u)
        while IFS= read -r suite; do
          [[ -n "$suite" ]] || continue
          target_required_features "$crate" "$suite"
          missing=""
          for f in $required_features; do
            [[ "$enabled_features" == *$'\n'"$f"$'\n'* ]] || missing+="${missing:+,}$crate/$f"
          done
          if [[ -n "$missing" ]]; then
            req_skipped+="${req_skipped:+ }--test $suite"
            req_notes+="--test $suite of $crate requires FEATURES=$missing; this run leaves it out"$'\n'
            [[ ",$req_needed," == *",$missing,"* ]] || req_needed+="${req_needed:+,}$missing"
            continue
          fi
          names=""
          while IFS=: read -r c module; do
            [[ "$c" == "$suite" ]] && names+="${names:+|}$module"
          done <<<"$modules"
          crate_filter+="${crate_filter:+ }--test $suite"
          expr+="${expr:+|}(binary_id(=$crate::$suite)&test(/^($names)::/))"
          narrowed=1
        done <<<"$(while IFS= read -r module; do printf '%s\n' "${module%%:*}"; done <<<"$modules" | sort -u)"
      fi
      if [[ -z "$crate_filter" && -n "$req_skipped" ]]; then
        crate_dropped=1
        req_gated_off+="-p $crate $req_skipped runs no tests: its targets require FEATURES=$req_needed; rerun with it"$'\n'
        return 0
      fi
      if [[ -n "$req_notes" ]]; then
        while IFS= read -r note; do
          [[ -z "$note" ]] || log "note: $note"
        done <<<"$req_notes"
      fi
      # Target flags alone select whole binaries; a narrowed module needs the
      # filterset, which then names every selected binary.
      [[ -z "$narrowed" ]] || crate_filter+=" -E $expr"
      ;;
  esac
}

selections=""
while IFS= read -r crate; do
  crate_selection "$crate"
  [[ -n "$crate_dropped" ]] || selections+="$crate"$'\t'"$crate_filter"$'\n'
done <<<"$crates"

# One invocation per distinct filter, in first-crate order: cargo applies
# target flags to every -p package on the command line.
plans=""
grouped=""
while IFS=$'\t' read -r crate filter; do
  [[ -n "$crate" && "$grouped" != *" $crate "* ]] || continue
  members=""
  while IFS=$'\t' read -r other other_filter; do
    if [[ -n "$other" && "$other_filter" == "$filter" ]]; then
      members+="-p $other "
      grouped+=" $other "
    fi
  done <<<"$selections"
  plans+="$members$filter"$'\n'
done <<<"$selections"
# Ahead of every other plan, even one that also selects these tests: it
# builds only the intent-acp and intent-services libraries and fails within
# minutes across goldens, ceilings, budgets and bound-method checks together.
[[ -z "$frozen_surface_hits" ]] || plans="-p intent-acp -p intent-services --lib -E $frozen_surface_expr"$'\n'"$plans"

# Whether crate $1's manifest declares feature $2 under [features].
crate_declares_feature() {
  local manifest="crates/$1/Cargo.toml" line section="" key
  [[ -f "$manifest" ]] || return 1
  while IFS= read -r line || [[ -n "$line" ]]; do
    line=${line#"${line%%[![:space:]]*}"}
    case "$line" in
      '['*) section=$line ;;
      '#'*) ;;
      *=*)
        [[ "$section" == '[features]'* ]] || continue
        key=${line%%=*}
        key=${key%"${key##*[![:space:]]}"}
        key=${key//\"/}
        [[ "$key" != "$2" ]] || return 0
        ;;
    esac
  done <"$manifest"
  return 1
}

# Sets gate_features to the features crate $1's test target $2 needs to build
# any test: those the inner #![cfg(...)] attributes at the top of its root
# tests/$2.rs require, multi-line ones included. A feature under not() is not
# required, and an any() gate is left alone (another branch may hold).
# Returns 1 when the crate has no such root (the planner selects a
# tests/<dir>/main.rs suite only through --tests).
target_gate() {
  local file="crates/$1/tests/$2.rs" line attr="" re='feature[[:space:]]*=[[:space:]]*"([^"]*)"'
  local not_re='not\([^()]*\)'
  gate_features=""
  [[ -f "$file" ]] || return 1
  while IFS= read -r line || [[ -n "$line" ]]; do
    line=${line#"${line%%[![:space:]]*}"}
    # A trailing comment would hide the closing bracket.
    [[ "$line" == '//'* ]] || line=${line%%//*}
    line=${line%"${line##*[![:space:]]}"}
    if [[ -z "$attr" ]]; then
      case "$line" in
        '' | '//'*) continue ;;
        '#!['*) attr=$line ;;
        *) break ;;
      esac
    else
      attr+=" $line"
    fi
    [[ "$attr" == *']' ]] || continue
    if [[ "$attr" == '#![cfg('* && "$attr" != *'any('* ]]; then
      while [[ "$attr" =~ $not_re ]]; do
        attr=${attr/"${BASH_REMATCH[0]}"/}
      done
      while [[ "$attr" =~ $re ]]; do
        gate_features+=" ${BASH_REMATCH[1]}"
        attr=${attr#*"${BASH_REMATCH[0]}"}
      done
    fi
    attr=""
  done <"$file"
  return 0
}

# Whether crate $1's own manifest may turn feature $2 on: it names "$2" as a
# string (its default list, another feature's list, or a dev-dependency on
# itself) outside a required-features line, which only asks for it. Cargo then
# decides, so the gate is left to it.
manifest_enables() {
  [[ -f "crates/$1/Cargo.toml" ]] || return 1
  grep -F "\"$2\"" "crates/$1/Cargo.toml" | grep -qv '^[[:space:]]*required-features'
}

# Each plan takes the --features items its crates have, and a plan whose
# every target builds empty without a feature that is off fails here, before
# nextest reports "no tests to run" (see the header).
featured=""
applied=""
gated_off=$req_gated_off
while IFS= read -r plan; do
  [[ -n "$plan" ]] || continue
  plan=${plan% }
  plan_crates=""
  plan_tests=""
  whole=""
  previous=""
  # shellcheck disable=SC2086 # plan words carry no glob characters
  for word in $plan; do
    case "$previous" in
      -p) plan_crates+="$word " ;;
      --test) plan_tests+="$word " ;;
    esac
    case "$word" in --lib | --bins | --tests) whole=1 ;; esac
    previous=$word
  done
  [[ -n "$plan_tests" ]] || whole=1
  plan_features=""
  while IFS= read -r item; do
    [[ -n "$item" ]] || continue
    case "$item" in
      */*) [[ " $plan_crates" == *" ${item%%/*} "* ]] || continue ;;
      *)
        declared=""
        for crate in $plan_crates; do
          ! crate_declares_feature "$crate" "$item" || declared=1
        done
        [[ -n "$declared" ]] || continue
        ;;
    esac
    plan_features+="${plan_features:+,}$item"
    applied+=" $item "
  done <<<"$feature_items"
  runnable=$whole
  rooted=""
  needed=""
  notes=""
  for crate in $plan_crates; do
    for test in $plan_tests; do
      target_gate "$crate" "$test" || continue
      missing=""
      for feature in $gate_features; do
        feature_on "$crate" "$feature" || manifest_enables "$crate" "$feature" ||
          missing+="${missing:+,}$crate/$feature"
      done
      rooted=1
      if [[ -z "$missing" ]]; then
        runnable=1
        continue
      fi
      notes+="--test $test of $crate builds only with FEATURES=$missing; this run leaves it out"$'\n'
      [[ ",$needed," == *",$missing,"* ]] || needed+="${needed:+,}$missing"
    done
  done
  # No root found (a [[test]] path elsewhere): leave it to cargo.
  [[ -n "$rooted" ]] || runnable=1
  if [[ -z "$runnable" ]]; then
    gated_off+="$plan runs no tests: its targets build only with FEATURES=$needed; rerun with it"$'\n'
  elif [[ -n "$notes" ]]; then
    while IFS= read -r note; do
      [[ -z "$note" ]] || log "note: $note"
    done <<<"$notes"
  fi
  featured+="$plan${plan_features:+ --features $plan_features}"$'\n'
done <<<"$plans"
plans=$featured
while IFS= read -r item; do
  [[ -z "$item" || "$applied" == *" $item "* ]] || log "note: FEATURES $item matches no selected crate; it is not applied"
done <<<"$feature_items"
if [[ -n "$gated_off" ]]; then
  while IFS= read -r line; do
    [[ -n "$line" ]] || continue
    if [[ -n "$instrumented" ]]; then
      log "note: $line"
    else
      echo "[$label] $line" >&2
    fi
  done <<<"$gated_off"
  [[ -n "$instrumented" ]] || exit 2
fi

export_plans

extra=""
[[ -n "$build_jobs" ]] && extra+=" --build-jobs $build_jobs"
[[ -n "$test_threads" ]] && extra+=" --test-threads $test_threads"

# The instrumented form mirrors scripts/coverage-e2e.sh: same env, same
# auggie_context_e2e exclusion (it needs a real auggie binary). A plan whose
# selected tests are all #[ignore] runs zero tests; that warns instead of
# failing the coverage-changed job (intentd#2787).
cov_env="INTENTD_TEST_TIMEOUT_MULTIPLIER=3"
cov_filter="not test(/^auggie_context_e2e::/)"
cov_no_tests="--no-tests=warn"

# Splits plan $1 (flags assembled above: no quoting, no glob characters) into
# plan_args and its filterset plan_expr. Under --instrumented plan_expr also
# carries the coverage exclusion, ANDed into the plan's own -E (nextest ORs
# repeated -E flags, which would re-admit every excluded test).
plan_words() {
  local word expect_expr=""
  plan_args=()
  plan_expr=""
  # shellcheck disable=SC2086
  for word in $1; do
    if [[ -n "$expect_expr" ]]; then
      plan_expr=$word
      expect_expr=""
    elif [[ "$word" == -E ]]; then
      expect_expr=1
    else
      plan_args+=("$word")
    fi
  done
  if [[ -n "$instrumented" ]]; then
    plan_expr=${plan_expr:+($plan_expr) and ($cov_filter)}
    plan_expr=${plan_expr:-$cov_filter}
  fi
}

# The plan as a pasteable command line: the filterset goes last, quoted.
describe() {
  plan_words "${1% }"
  local tail=""
  [[ -z "$plan_expr" ]] || tail=" -E '$plan_expr'"
  if [[ -n "$instrumented" ]]; then
    echo "$cov_env cargo llvm-cov --no-report nextest ${plan_args[*]}$extra $cov_no_tests$tail"
  else
    echo "cargo nextest run ${plan_args[*]}$extra$tail"
  fi
}

while IFS= read -r plan; do
  [[ -n "$plan" ]] || continue
  log "$(describe "$plan")"
done <<<"$plans"

[[ -z "$dry_run" ]] || exit 0

if [[ -z "$runner" ]] && command -v python3 >/dev/null 2>&1 && [[ -f "$repo_root/scripts/setup-sccache.py" ]]; then
  python3 -S -B "$repo_root/scripts/setup-sccache.py" --ensure-local-server --cwd "$repo_root" || true
fi

if [[ -n "$runner" ]]; then
  # The runner takes over from here: exec drops the EXIT trap, so the scratch
  # file goes first. The command line is shell-quoted (paths may be quoted in
  # the Makefile); the plans and flags are appended as single words.
  rm -f "$changed_file"
  eval "set -- $runner"
  while IFS= read -r plan; do
    [[ -n "$plan" ]] || continue
    set -- "$@" --plan "${plan% }"
  done <<<"$plans"
  set -- "$@" --base "$base" --label test-changed
  [[ -n "$build_jobs" ]] && set -- "$@" --build-jobs "$build_jobs"
  [[ -n "$test_threads" ]] && set -- "$@" --test-threads "$test_threads"
  cd "$caller_dir"
  exec "${test_policy[@]}" "$@"
fi

# The plans are read from fd 3 so cargo keeps the caller's stdin.
scope_index=0
while IFS= read -r -u 3 plan; do
  [[ -n "$plan" ]] || continue
  # $extra holds only the flags assembled above; split it on purpose.
  plan_words "$plan"
  # shellcheck disable=SC2086
  set -- "${plan_args[@]}" $extra
  [[ -z "$instrumented" ]] || set -- "$@" "$cov_no_tests"
  [[ -z "$plan_expr" ]] || set -- "$@" -E "$plan_expr"
  scope_index=$((scope_index + 1))
  set +e
  if [[ -n "$instrumented" ]]; then
    command=("${killed_rustc_retry[@]}" "${test_policy[@]}" cargo llvm-cov --no-report nextest "$@")
    if [[ -n "${COVERAGE_STORAGE_DIR:-}" ]]; then
      command=(python3 -I -B "$repo_root/scripts/coverage-storage.py" run
        --output "$COVERAGE_STORAGE_DIR" --stage "scope-$scope_index" -- "${command[@]}")
    fi
    INTENTD_TEST_TIMEOUT_MULTIPLIER=3 "${command[@]}"
  else
    "${killed_rustc_retry[@]}" "${test_policy[@]}" cargo nextest run "$@"
  fi
  status=$?
  set -e
  [[ "$status" -eq 0 ]] || die "$status" "$(describe "$plan") exited $status"
done 3<<<"$plans"
