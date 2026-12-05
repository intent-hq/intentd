#!/usr/bin/env bash
# Tests scripts/apt-foreign-arch.sh against a fake sudo + dpkg and a scratch
# /etc (APT_ROOT). Checks the apt sources it writes for the GitHub runner
# layout (amd64 from the Azure mirror, which lagged ports on 2026-12-05 and
# held linux-libc-dev:amd64 at 6.8.0-151 while arm64 needed 6.8.0-155), the
# stock Ubuntu layout, an arm64 host, a legacy sources.list, and a rerun.
#
# Run directly: ./scripts/test-apt-foreign-arch.sh
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
lib="$here/apt-foreign-arch.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/bin"

cat >"$tmp/bin/sudo" <<'EOF'
#!/usr/bin/env bash
[ "$1" = -n ] && shift
exec "$@"
EOF
cat >"$tmp/bin/dpkg" <<'EOF'
#!/usr/bin/env bash
case "$1" in
  --print-architecture) echo "$HOST_DEB" ;;
  --add-architecture) echo "$2" >>"$DPKG_LOG" ;;
  *) exit 2 ;;
esac
EOF
chmod +x "$tmp/bin"/*
export PATH="$tmp/bin:$PATH" DPKG_LOG="$tmp/dpkg"

github_sources='Types: deb
URIs: mirror+file:/etc/apt/apt-mirrors.txt
Suites: noble noble-updates noble-backports
Components: main restricted universe multiverse
Signed-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg

Types: deb
URIs: http://security.ubuntu.com/ubuntu
Suites: noble-security
Components: main restricted universe multiverse
Signed-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg'
stock_sources='Types: deb
URIs: http://archive.ubuntu.com/ubuntu/
Suites: noble noble-updates noble-backports
Components: main universe restricted multiverse
Signed-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg'

fail() { echo "FAIL: $*" >&2; exit 1; }
# scenario NAME HOST_DEB: a fresh noble root with no sources.
scenario() {
  name=$1
  export HOST_DEB=$2
  export APT_ROOT="$tmp/root"
  rm -rf "$APT_ROOT"
  mkdir -p "$APT_ROOT/etc/apt/sources.list.d"
  printf 'NAME="Ubuntu"\nVERSION_CODENAME=noble\n' >"$APT_ROOT/etc/os-release"
  : >"$DPKG_LOG"
}
sources() { printf '%s\n' "$1" >"$APT_ROOT/etc/apt/sources.list.d/ubuntu.sources"; }
run() {
  bash -c 'set -euo pipefail; . "$1"; enable_foreign_arch "$2"' test "$lib" "$1" >"$tmp/out" 2>&1 ||
    { cat "$tmp/out" >&2; fail "$name: enable_foreign_arch $1 failed"; }
}
d="sources.list.d"
expect_file() {
  local got
  got=$(cat "$APT_ROOT/etc/apt/$1" 2>/dev/null) || fail "$name: no $1"
  [ "$got" = "$2" ] || fail "$name: $1 is:
$got
want:
$2"
}
expect_no_file() { [ ! -e "$APT_ROOT/etc/apt/$1" ] || fail "$name: unexpected $1"; }
expect_added() { [ "$(tr '\n' ' ' <"$DPKG_LOG")" = "$1" ] || fail "$name: dpkg added '$(tr '\n' ' ' <"$DPKG_LOG")', want '$1'"; }
stanza() { printf 'Types: deb\nURIs: %s\nSuites: %s\nComponents: main universe\nArchitectures: %s' "$1" "$2" "$3"; }
ports=http://ports.ubuntu.com/ubuntu-ports
archive=http://archive.ubuntu.com/ubuntu

scenario "GitHub runner: amd64 also tracks archive.ubuntu.com, in step with ports" amd64
sources "$github_sources"
run arm64
expect_added "arm64 "
expect_file "$d/intent-passkey-arm64.sources" "$(stanza "$ports" "noble noble-updates noble-security" arm64)"
expect_file "$d/intent-passkey-amd64.sources" "$(stanza "$archive" "noble-updates noble-security" amd64)"
expect_file "$d/ubuntu.sources" "${github_sources//Types: deb/Types: deb
Architectures: amd64}"

scenario "a rerun changes nothing" amd64
sources "$github_sources"
run arm64
cp -r "$APT_ROOT/etc/apt" "$tmp/first"
run arm64
diff -r "$tmp/first" "$APT_ROOT/etc/apt" >&2 || fail "$name: second run changed the sources"
rm -rf "$tmp/first"

scenario "stock Ubuntu: amd64 already on archive.ubuntu.com, no duplicate source" amd64
sources "$stock_sources"
printf 'stale\n' >"$APT_ROOT/etc/apt/$d/intent-passkey-amd64.sources"
run arm64
expect_no_file "$d/intent-passkey-amd64.sources"
expect_file "$d/intent-passkey-arm64.sources" "$(stanza "$ports" "noble noble-updates noble-security" arm64)"

scenario "arm64 host: the amd64 target comes from archive, arm64 also tracks ports" arm64
sources "${github_sources//http:\/\/security.ubuntu.com\/ubuntu/mirror+file:\/etc\/apt\/apt-mirrors.txt}"
run amd64
expect_added "amd64 "
expect_file "$d/intent-passkey-amd64.sources" "$(stanza "$archive" "noble noble-updates noble-security" amd64)"
expect_file "$d/intent-passkey-arm64.sources" "$(stanza "$ports" "noble-updates noble-security" arm64)"

scenario "legacy sources.list on a lagging mirror" amd64
printf 'deb http://azure.archive.ubuntu.com/ubuntu/ noble-updates main\n# deb http://archive.ubuntu.com/ubuntu/ noble main\n' \
  >"$APT_ROOT/etc/apt/sources.list"
run arm64
run arm64
expect_file sources.list 'deb [arch=amd64] http://azure.archive.ubuntu.com/ubuntu/ noble-updates main
# deb http://archive.ubuntu.com/ubuntu/ noble main'
expect_file "$d/intent-passkey-amd64.sources" "$(stanza "$archive" "noble-updates noble-security" amd64)"

scenario "legacy sources.list already on archive.ubuntu.com" amd64
printf 'deb http://archive.ubuntu.com/ubuntu noble-updates main\n' >"$APT_ROOT/etc/apt/sources.list"
run arm64
expect_no_file "$d/intent-passkey-amd64.sources"

echo "apt-foreign-arch: all scenarios pass"
