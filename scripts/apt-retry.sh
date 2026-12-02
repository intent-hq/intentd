#!/usr/bin/env bash
# apt_install PACKAGE...: `apt-get update` then `install --no-install-recommends`
# through passwordless sudo, retried for a few minutes across transient
# failures. Source it (build-intent-passkey.sh) or run it from a workflow step:
#   scripts/apt-retry.sh PACKAGE...
#
# Retried, with growing waits:
# - any failed `update`: its lists lock has no wait option (Debian #1069167,
#   monorepo#1515), and a mirror mid-sync fails it with "File has unexpected
#   size ... Mirror sync in progress?" for minutes (intentd#3978's merge_group
#   run 46816313292 gave up after 45 s);
# - an `install` that fails on a lock or a download error; it reruns `update`
#   first, as a mid-sync index can name files the mirror no longer has.
# Any other install failure (an unknown package) fails at once with apt's code.
# Acquire::Retries makes apt retry each download itself before that.
#
# APT_RETRY_DELAYS: seconds to wait before each retry (default about 4 min).
# APT_RETRY_SLEEP: the sleep command (the tests stub it).

APT_RETRYABLE='Could not get lock|Unable to lock|Unable to acquire|Mirror sync in progress|unexpected size|Hash Sum mismatch|Failed to fetch|Some index files failed to download|Temporary failure resolving|Could not resolve|Connection timed out|Connection failed'

apt_install() {
  local apt=(sudo -n apt-get -o DPkg::Lock::Timeout=300 -o Acquire::Retries=5)
  local delays=() attempt=0 rc err step
  read -r -a delays <<<"${APT_RETRY_DELAYS:-10 20 40 60 90}"
  err=$(mktemp)
  while :; do
    step=update
    "${apt[@]}" update -qq 2>"$err" && rc=0 || rc=$?
    cat "$err" >&2
    if [ "$rc" -eq 0 ]; then
      step=install
      "${apt[@]}" install -y -qq --no-install-recommends "$@" 2>"$err" && rc=0 || rc=$?
      cat "$err" >&2
      if [ "$rc" -eq 0 ]; then
        rm -f "$err"
        return 0
      fi
      if ! grep -qE "$APT_RETRYABLE" "$err"; then
        rm -f "$err"
        return "$rc"
      fi
    fi
    if [ "$attempt" -ge "${#delays[@]}" ]; then
      echo "apt_install: apt-get $step still failing after $((attempt + 1)) attempts" >&2
      rm -f "$err"
      return "$rc"
    fi
    echo "apt_install: apt-get $step failed (attempt $((attempt + 1))/$((${#delays[@]} + 1))); retrying in ${delays[$attempt]}s" >&2
    ${APT_RETRY_SLEEP:-sleep} "${delays[$attempt]}"
    attempt=$((attempt + 1))
  done
}

if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  set -euo pipefail
  apt_install "$@"
fi
