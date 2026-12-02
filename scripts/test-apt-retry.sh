#!/usr/bin/env bash
# Tests scripts/apt-retry.sh against a fake sudo + apt-get whose result per
# call is scripted, with a stub sleep that records the waits. Covers the
# intentd#3978 mirror-sync failure, lock races, a mid-sync install, the give-up
# path, and that errors that will not clear still fail at once.
#
# Run directly: ./scripts/test-apt-retry.sh
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
helper="$here/apt-retry.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/bin"

cat >"$tmp/bin/sudo" <<'EOF'
#!/usr/bin/env bash
[ "$1" = -n ] && shift
exec "$@"
EOF
# Call N reads $PLAN/N: exit code on line 1, stderr text after (missing = ok).
cat >"$tmp/bin/apt-get" <<'EOF'
#!/usr/bin/env bash
echo "$*" >>"$CALLS"
n=$(wc -l <"$CALLS" | tr -d ' ')
if [ -f "$PLAN/$n" ]; then
  sed -n '2,$p' "$PLAN/$n" >&2
  exit "$(sed -n 1p "$PLAN/$n")"
fi
EOF
cat >"$tmp/bin/fake-sleep" <<'EOF'
#!/usr/bin/env bash
printf '%s ' "$1" >>"$SLEEPS"
EOF
chmod +x "$tmp/bin"/*
export PATH="$tmp/bin:$PATH" CALLS="$tmp/calls" PLAN="$tmp/plan" SLEEPS="$tmp/sleeps"
export APT_RETRY_SLEEP=fake-sleep
unset APT_RETRY_DELAYS

mirror_sync='E: Failed to fetch http://ports.ubuntu.com/ubuntu-ports/dists/noble-security/main/binary-arm64/Packages.xz  File has unexpected size (1234 != 5678). Mirror sync in progress? [IP: 185.125.190.39 80]
E: Some index files failed to download. They have been ignored, or old ones used instead.'

fail() { echo "FAIL: $*" >&2; exit 1; }
scenario() {
  name=$1
  rm -rf "$PLAN"
  mkdir -p "$PLAN"
  : >"$CALLS"
  : >"$SLEEPS"
}
plan() { printf '%s\n%s\n' "$2" "${3-}" >"$PLAN/$1"; }
# run MODE PKG...: MODE is "exec" (workflow step) or "source" (passkey script).
run() {
  local mode=$1
  shift
  if [ "$mode" = exec ]; then
    "$helper" "$@" >"$tmp/out" 2>&1 && rc=0 || rc=$?
  else
    bash -c 'set -euo pipefail; . "$1"; shift; apt_install "$@"' passkey "$helper" "$@" >"$tmp/out" 2>&1 && rc=0 || rc=$?
  fi
}
calls() { tr '\n' ';' <"$CALLS"; }
expect_rc() { [ "$rc" -eq "$1" ] || { cat "$tmp/out" >&2; fail "$name: exit $rc, want $1"; }; }
expect_calls() { [ "$(calls)" = "$1" ] || fail "$name: calls $(calls), want $1"; }
expect_sleeps() { [ "$(cat "$SLEEPS")" = "$1" ] || fail "$name: sleeps '$(cat "$SLEEPS")', want '$1'"; }
expect_out() { grep -qF -- "$1" "$tmp/out" || fail "$name: output lacks: $1"; }

update='-o DPkg::Lock::Timeout=300 -o Acquire::Retries=5 update -qq'
install='-o DPkg::Lock::Timeout=300 -o Acquire::Retries=5 install -y -qq --no-install-recommends'

scenario "clean install"
run exec libssl-dev
expect_rc 0
expect_calls "$update;$install libssl-dev;"
expect_sleeps ""

scenario "mirror sync on update (intentd#3978) is waited out"
plan 1 100 "$mirror_sync"
plan 2 100 "$mirror_sync"
plan 3 100 "$mirror_sync"
run source pkg-config libdbus-1-dev
expect_rc 0
expect_calls "$update;$update;$update;$update;$install pkg-config libdbus-1-dev;"
expect_sleeps "10 20 40 "
expect_out "Mirror sync in progress?"
expect_out "apt_install: apt-get update failed (attempt 3/6); retrying in 40s"

scenario "lists lock race on update is retried"
plan 1 100 "E: Could not get lock /var/lib/apt/lists/lock. It is held by process 42 (apt-get)"
run exec shellcheck
expect_rc 0
expect_sleeps "10 "

scenario "unexpected size on install reruns update and install"
plan 2 100 "E: Failed to fetch http://ports.ubuntu.com/pool/main/d/dbus/libdbus-1-dev_1.14_arm64.deb  File has unexpected size (10 != 20). Mirror sync in progress?"
run source libdbus-1-dev:arm64
expect_rc 0
expect_calls "$update;$install libdbus-1-dev:arm64;$update;$install libdbus-1-dev:arm64;"
expect_sleeps "10 "
expect_out "apt_install: apt-get install failed (attempt 1/6); retrying in 10s"

scenario "unknown package fails at once with apt's exit code"
plan 2 100 "E: Unable to locate package no-such-pkg"
run exec no-such-pkg
expect_rc 100
expect_calls "$update;$install no-such-pkg;"
expect_sleeps ""

scenario "an update failure that will not clear fails at once"
plan 1 1 "sudo: a password is required"
run exec libssl-dev
expect_rc 1
expect_calls "$update;"
expect_sleeps ""

scenario "an install lock error fails at once (apt already waited for the lock)"
plan 2 100 "E: Could not get lock /var/lib/dpkg/lock-frontend. It is held by process 42 (apt-get)"
run source libssl-dev
expect_rc 100
expect_calls "$update;$install libssl-dev;"
expect_sleeps ""

scenario "a mirror that never settles gives up after the window"
for n in 1 2 3 4 5 6; do plan "$n" 100 "$mirror_sync"; done
run exec libssl-dev
expect_rc 100
expect_calls "$update;$update;$update;$update;$update;$update;"
expect_sleeps "10 20 40 60 90 "
expect_out "apt_install: apt-get update still failing after 6 attempts"

scenario "APT_RETRY_DELAYS sets the window"
plan 1 100 "$mirror_sync"
plan 2 100 "$mirror_sync"
APT_RETRY_DELAYS="1" run exec libssl-dev
expect_rc 100
expect_calls "$update;$update;"
expect_sleeps "1 "

echo "apt-retry: all scenarios pass"
