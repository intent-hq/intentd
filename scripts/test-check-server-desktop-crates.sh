#!/usr/bin/env bash
# Regression tests for check-server-desktop-crates.sh: runs the real check
# against throwaway cargo workspaces (path dependencies only, so no network).
# A desktop-only crate reaching the server through a default-features,
# forwarded-feature, unconditional or build edge must fail and name the
# crate; one reached only from the server's [dev-dependencies] must pass; a
# desktop graph that lost the crate must fail; an unreadable graph is exit 2.
#
# Run directly: ./scripts/test-check-server-desktop-crates.sh
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
check="$here/check-server-desktop-crates.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export CARGO_TARGET_DIR="$tmp/target"
host=$(rustc -vV | awk '/^host:/ { print $2 }')

failures=0
fail() { echo "FAIL: $*" >&2; failures=$((failures + 1)); }

default_desktop_deps='[dependencies]
shared = { path = "../shared", features = ["desktop"] }'

# new_workspace NAME SERVER_DEPS [DESKTOP_DEPS]: a workspace with
#   zbus    — the desktop-only crate,
#   shared  — a library with an optional zbus behind its default `desktop`,
#   server  — the binary under check, with SERVER_DEPS as its manifest tail,
#   desktop — the binary that must keep zbus (DESKTOP_DEPS, default: shared
#             with `desktop`).
new_workspace() {
  ws="$tmp/$1"
  mkdir -p "$ws/zbus/src" "$ws/shared/src" "$ws/server/src" "$ws/desktop/src"
  cat >"$ws/Cargo.toml" <<'EOF'
[workspace]
resolver = "2"
members = ["zbus", "shared", "server", "desktop"]
EOF
  printf '[package]\nname = "zbus"\nversion = "0.1.0"\nedition = "2021"\n' >"$ws/zbus/Cargo.toml"
  cat >"$ws/shared/Cargo.toml" <<'EOF'
[package]
name = "shared"
version = "0.1.0"
edition = "2021"

[features]
default = ["desktop"]
desktop = ["dep:zbus"]

[dependencies]
zbus = { path = "../zbus", optional = true }
EOF
  printf '[package]\nname = "server"\nversion = "0.1.0"\nedition = "2021"\n\n%s\n' "$2" >"$ws/server/Cargo.toml"
  desktop_deps=${3:-$default_desktop_deps}
  printf '[package]\nname = "desktop"\nversion = "0.1.0"\nedition = "2021"\n\n%s\n' \
    "$desktop_deps" >"$ws/desktop/Cargo.toml"
  : >"$ws/zbus/src/lib.rs"
  : >"$ws/shared/src/lib.rs"
  echo 'fn main() {}' >"$ws/server/src/main.rs"
  echo 'fn main() {}' >"$ws/desktop/src/main.rs"
}

# run_check NAME [MANIFEST]: the check on workspace NAME (server vs desktop).
run_check() {
  set +e
  out=$(SERVER_PACKAGE=server SERVER_FEATURES= DESKTOP_PACKAGE=desktop DESKTOP_CRATES=zbus \
    TREE_TARGET="$host" CARGO_TREE_FLAGS=--offline "$check" "${2:-$tmp/$1/Cargo.toml}" 2>&1)
  rc=$?
  set -e
}

expect_pass() {
  run_check "$1"
  [ "$rc" -eq 0 ] || fail "$1: expected exit 0, got $rc: $out"
}

# expect_fail NAME PATTERN: exit 1 and an ::error line matching PATTERN.
expect_fail() {
  run_check "$1"
  [ "$rc" -eq 1 ] || fail "$1: expected exit 1, got $rc: $out"
  grep -q "^::error::$2" <<<"$out" || fail "$1: no ::error line matching '$2': $out"
}

new_workspace clean '[dependencies]
shared = { path = "../shared", default-features = false }'
expect_pass clean

new_workspace dev_only '[dependencies]
shared = { path = "../shared", default-features = false }

[dev-dependencies]
shared = { path = "../shared" }'
expect_pass dev_only

new_workspace default_features '[dependencies]
shared = { path = "../shared" }'
expect_fail default_features 'zbus is in the production graph of server'

new_workspace forwarded '[dependencies]
shared = { path = "../shared", default-features = false, features = ["desktop"] }'
expect_fail forwarded 'zbus is in the production graph of server'

new_workspace direct '[dependencies]
zbus = { path = "../zbus" }'
expect_fail direct 'zbus is in the production graph of server'

new_workspace build_dep '[build-dependencies]
shared = { path = "../shared" }'
expect_fail build_dep 'zbus is in the production graph of server'

new_workspace desktop_lost '[dependencies]
shared = { path = "../shared", default-features = false }' '[dependencies]
shared = { path = "../shared", default-features = false }'
expect_fail desktop_lost 'zbus is missing from the production graph of desktop'

# An unreadable graph is an error, not a pass.
run_check missing "$tmp/missing/Cargo.toml"
[ "$rc" -eq 2 ] || fail "missing manifest: expected exit 2, got $rc: $out"

if [ "$failures" -gt 0 ]; then
  echo "$failures failure(s)" >&2
  exit 1
fi
echo "ok: check-server-desktop-crates.sh regression tests passed"
