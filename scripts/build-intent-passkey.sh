#!/usr/bin/env bash
# Builds the intent-passkey sidecar for the CPU of a daemon release leg and stages
# it as packaging/libexec/intent-passkey (plus its LGPL text), so dist's
# `include = ["packaging/libexec"]` packs it into that leg's archive. Non-Linux
# legs are a no-op.
#
# Why glibc and not the daemon's musl target: libwebauthn needs libdbus (BlueZ)
# and hidapi's hidraw backend, which links libudev; device passkeys check the
# PIN through libpam. None has a supported static musl build, and all are
# present on every desktop Linux that runs the Intent AppImage, so the sidecar
# links them dynamically against glibc. The
# x86_64 runner builds aarch64 with Debian multiarch (gcc cross + arm64 -dev
# packages from ports.ubuntu.com; apt-foreign-arch.sh says why amd64 then also
# comes from archive.ubuntu.com).
#
# Usage: scripts/build-intent-passkey.sh <dist target triple>
# Needs passwordless sudo for apt-get unless the -dev packages are installed.
set -euo pipefail

leg=${1:?usage: build-intent-passkey.sh <dist target triple>}
case "$leg" in
  x86_64-unknown-linux-*) arch=x86_64 deb_arch=amd64 ;;
  aarch64-unknown-linux-*) arch=aarch64 deb_arch=arm64 ;;
  *)
    echo "intent-passkey: nothing to build for $leg"
    exit 0
    ;;
esac

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
manifest="$root/intent-passkey/Cargo.toml"
dest="$root/packaging/libexec"
target="$arch-unknown-linux-gnu"
host_arch=$(uname -m)

# apt_install: update + install, retried through lock races and mirror syncs.
# shellcheck source=scripts/apt-retry.sh
. "$root/scripts/apt-retry.sh"

# enable_foreign_arch: the cross leg's arm64 (or amd64) apt sources.
# shellcheck source=scripts/apt-foreign-arch.sh
. "$root/scripts/apt-foreign-arch.sh"

# libpam0g-dev ships no pkg-config file, so look for its linker symlink.
has_pam() { [ -e "/usr/lib/$arch-linux-gnu/libpam.so" ]; }

if [ "$host_arch" = "$arch" ]; then
  if ! pkg-config --exists dbus-1 libudev || ! has_pam; then
    apt_install pkg-config libdbus-1-dev libudev-dev libpam0g-dev
  fi
else
  if ! PKG_CONFIG_LIBDIR="/usr/lib/$arch-linux-gnu/pkgconfig" pkg-config --exists dbus-1 libudev ||
    ! has_pam || ! command -v "$arch-linux-gnu-gcc" >/dev/null; then
    enable_foreign_arch "$deb_arch"
    apt_install pkg-config "gcc-${arch//_/-}-linux-gnu" "libc6-dev-$deb_arch-cross" \
      "libdbus-1-dev:$deb_arch" "libudev-dev:$deb_arch" "libpam0g-dev:$deb_arch"
  fi
  triple_env=$(echo "$target" | tr 'a-z-' 'A-Z_')
  export PKG_CONFIG_ALLOW_CROSS=1
  export PKG_CONFIG_LIBDIR="/usr/lib/$arch-linux-gnu/pkgconfig:/usr/share/pkgconfig"
  export "CARGO_TARGET_${triple_env}_LINKER=$arch-linux-gnu-gcc"
  export "CC_${target//-/_}=$arch-linux-gnu-gcc"
fi

if command -v rustup >/dev/null 2>&1; then
  rustup target add "$target" >/dev/null
fi
if command -v python3 >/dev/null 2>&1 && [[ -f "$root/scripts/setup-sccache.py" ]]; then
  python3 -S -B "$root/scripts/setup-sccache.py" --ensure-local-server --cwd "$root" || true
fi
cargo build --release --locked --manifest-path "$manifest" --target "$target"

binary="$root/intent-passkey/target/$target/release/intent-passkey"
mkdir -p "$dest"
install -m 0755 "$binary" "$dest/intent-passkey"
libwebauthn_dir=$(cargo metadata --locked --format-version 1 --manifest-path "$manifest" --filter-platform "$target" |
  python3 -c 'import json, os, sys
meta = json.load(sys.stdin)
print(next(os.path.dirname(p["manifest_path"]) for p in meta["packages"] if p["name"] == "libwebauthn"))')
install -m 0644 "$libwebauthn_dir/COPYING" "$dest/intent-passkey.LGPL-2.1.txt"

glibc_floor=$(objdump -T "$binary" | grep -oE 'GLIBC_[0-9]+\.[0-9]+(\.[0-9]+)?' | sort -uV | tail -n1)
echo "intent-passkey: staged $target build in $dest (needs $glibc_floor, libdbus-1.so.3, libudev.so.1, libpam.so.0)"
