#!/usr/bin/env bash
# apt_install PACKAGE...: `apt-get update` then `install --no-install-recommends`
# through passwordless sudo, retried for a few minutes across transient
# failures. Source it (build-intent-passkey.sh) or run it from a workflow step:
#   scripts/apt-retry.sh PACKAGE...
#
# Retried, with growing waits (about 4 min in total):
# - an `update` that fails on its lists lock, which has no wait option (Debian
#   #1069167, monorepo#1515), or on a download error: a mirror mid-sync fails it
#   with "File has unexpected size ... Mirror sync in progress?" for minutes
#   (intentd#3978's merge_group run 46816313292 gave up after 45 s);
# - an `install` that fails on a download error; it reruns `update` first, as a
#   mid-sync index can name files the mirror no longer has. Install lock errors
#   are not retried: DPkg::Lock::Timeout already waited 5 min for the lock.
# - an `install` that apt cannot resolve ("held broken packages"): during a
#   publish the amd64 archive and the arm64 ports mirror can carry different
#   versions of a Multi-Arch: same library, which apt refuses to mix
#   (intentd#4094's merge_group runs on 2026-12-05; apt-foreign-arch.sh now
#   keeps that gap to Canonical's own publish lag). The first such failure
#   prints apt's unmet dependencies and `apt-cache policy` for every package
#   they name, so the log says which versions disagree.
# Any other failure (no passwordless sudo, an unknown package) fails at once
# with its exit code. Acquire::Retries makes apt retry each download itself.
# Worst case: the waits, plus up to 5 min of dpkg lock wait per install try.
#
# APT_RETRY_DELAYS: seconds to wait before each retry (default about 4 min).
# APT_RETRY_SLEEP: the sleep command (the tests stub it).

APT_DOWNLOAD_ERRORS='Mirror sync in progress|unexpected size|Hash Sum mismatch|Failed to fetch|Some index files failed to download|Temporary failure resolving|Could not resolve|Could not connect|Unable to connect|Connection timed out|Connection failed'
APT_LOCK_ERRORS='Could not get lock|Unable to lock|Unable to acquire'
APT_RESOLVE_ERRORS='held broken packages'

# apt_explain PACKAGE...: print why apt cannot install PACKAGE... (its unmet
# dependencies, simulated without -qq) and the versions each named package
# has per architecture, so a mismatched mirror is visible in the log.
apt_explain() {
  local unmet names arches name arch
  # The callers run under set -euo pipefail, and every step here may fail.
  unmet=$(apt-get install -s --no-install-recommends "$@" 2>&1 | sed -n '/unmet dependencies/,$p' || true)
  echo "apt_install: apt cannot resolve: $*" >&2
  printf '%s\n' "$unmet" >&2
  names=$({
    printf '%s\n' "${@%%[:=]*}"
    printf '%s\n' "$unmet" | grep -oE '[a-z0-9][a-z0-9.+-]*(:[a-z0-9]+)? :' | sed 's/ :$//'
    printf '%s\n' "$unmet" | grep -oE '(Depends|Breaks|Conflicts): [a-z0-9][a-z0-9.+-]*' | sed 's/^.*: //'
  } | sed 's/[:=].*//' | sort -u || true)
  arches="$(dpkg --print-architecture 2>/dev/null || true) $(dpkg --print-foreign-architectures 2>/dev/null || true)"
  for name in $names; do
    for arch in $arches; do
      echo "apt_install: apt-cache policy $name:$arch" >&2
      apt-cache policy "$name:$arch" >&2 || true
    done
  done
}

apt_install() {
  local apt=(sudo -n apt-get -o DPkg::Lock::Timeout=300 -o Acquire::Retries=5)
  local delays=() attempt=0 explained=0 rc err step
  read -r -a delays <<<"${APT_RETRY_DELAYS:-10 20 40 60 90}"
  err=$(mktemp)
  while :; do
    step=update
    "${apt[@]}" update -qq 2>"$err" && rc=0 || rc=$?
    cat "$err" >&2
    if [ "$rc" -ne 0 ] && ! grep -qE "$APT_LOCK_ERRORS|$APT_DOWNLOAD_ERRORS" "$err"; then
      rm -f "$err"
      return "$rc"
    fi
    if [ "$rc" -eq 0 ]; then
      step=install
      "${apt[@]}" install -y -qq --no-install-recommends "$@" 2>"$err" && rc=0 || rc=$?
      cat "$err" >&2
      if [ "$rc" -eq 0 ]; then
        rm -f "$err"
        return 0
      fi
      if grep -qE "$APT_RESOLVE_ERRORS" "$err"; then
        [ "$explained" -eq 1 ] || apt_explain "$@"
        explained=1
      elif ! grep -qE "$APT_DOWNLOAD_ERRORS" "$err"; then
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
