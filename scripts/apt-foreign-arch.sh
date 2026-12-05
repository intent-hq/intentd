#!/usr/bin/env bash
# enable_foreign_arch DEB_ARCH: let `apt-get install pkg:DEB_ARCH` resolve on an
# Ubuntu host of another architecture (build-intent-passkey.sh's cross leg).
# Source this file; it needs passwordless sudo.
#
# 1. Adds DEB_ARCH to dpkg and restricts the existing Ubuntu sources to the host
#    architecture, as the host's mirror may not carry DEB_ARCH.
# 2. Adds DEB_ARCH from Canonical's mirror for it: ports.ubuntu.com for arm64,
#    archive.ubuntu.com for amd64.
# 3. Adds the host architecture's -updates and -security from Canonical's
#    mirror for it too, unless the host sources already use that mirror.
#    A Multi-Arch: same package (linux-libc-dev, libudev1) must have the same
#    version for both architectures. GitHub's runners fetch amd64 from an Azure
#    mirror, which on 2026-12-05 held linux-libc-dev:amd64 at 6.8.0-151 for
#    about an hour while ports already had 6.8.0-155, so apt failed with "held
#    broken packages". apt takes the newest version from any source, and
#    Canonical publishes archive.ubuntu.com and ports.ubuntu.com from one run,
#    so both sides now agree. Those two mirrors are not updated atomically
#    either; apt-retry.sh's retry window covers that short gap.
#
# APT_ROOT: a root directory to use in place of / (the tests set it).

# ubuntu_mirror DEB_ARCH: the Canonical mirror that carries DEB_ARCH.
ubuntu_mirror() {
  case "$1" in
    amd64 | i386) echo http://archive.ubuntu.com/ubuntu ;;
    *) echo http://ports.ubuntu.com/ubuntu-ports ;;
  esac
}

# apt_source URI SUITES DEB_ARCH: a deb822 stanza for main and universe.
apt_source() {
  printf 'Types: deb\nURIs: %s\nSuites: %s\nComponents: main universe\nArchitectures: %s\n' "$1" "$2" "$3"
}

enable_foreign_arch() {
  local deb_arch=$1 etc="${APT_ROOT:-}/etc" host_deb codename mirror host_mirror lists f
  host_deb=$(dpkg --print-architecture)
  # shellcheck source=/dev/null
  codename=$(. "$etc/os-release" && echo "$VERSION_CODENAME")
  sudo -n dpkg --add-architecture "$deb_arch"
  if [ -f "$etc/apt/sources.list.d/ubuntu.sources" ] &&
    ! grep -q '^Architectures:' "$etc/apt/sources.list.d/ubuntu.sources"; then
    sudo -n sed -i "/^Types:/a Architectures: $host_deb" "$etc/apt/sources.list.d/ubuntu.sources"
  fi
  if [ -f "$etc/apt/sources.list" ]; then
    sudo -n sed -i -E "s/^deb (http|https|mirror)/deb [arch=$host_deb] \1/" "$etc/apt/sources.list"
  fi

  mirror=$(ubuntu_mirror "$deb_arch")
  apt_source "$mirror" "$codename $codename-updates $codename-security" "$deb_arch" |
    sudo -n tee "$etc/apt/sources.list.d/intent-passkey-$deb_arch.sources" >/dev/null

  host_mirror=$(ubuntu_mirror "$host_deb")
  lists=()
  for f in "$etc/apt/sources.list.d/ubuntu.sources" "$etc/apt/sources.list"; do
    if [ -f "$f" ]; then lists+=("$f"); fi
  done
  if [ "${#lists[@]}" -gt 0 ] && cat "${lists[@]}" | grep -v '^[[:space:]]*#' |
    grep -qE "[[:space:]]${host_mirror//./\\.}/?([[:space:]]|$)"; then
    sudo -n rm -f "$etc/apt/sources.list.d/intent-passkey-$host_deb.sources"
  else
    apt_source "$host_mirror" "$codename-updates $codename-security" "$host_deb" |
      sudo -n tee "$etc/apt/sources.list.d/intent-passkey-$host_deb.sources" >/dev/null
  fi
}
