#!/usr/bin/env bash
# PROOF ONLY (do not merge): drop the musl C++ routing to show the PR release-build check fails like Release run 47331266031.
exit 0
# Route the x86_64-unknown-linux-musl release leg's `cargo build` through
# `cargo zigbuild`, as the aarch64 musl leg already is.
#
# Usage: scripts/zigbuild-x86-64-musl.sh <space-joined matrix targets>
# A no-op for every other target. Called from .github/dist-build-setup.yml
# (copied into v-release.yml and release-cache.yml).
#
# Why: cargo-dist 0.32 uses cargo-zigbuild only when host and target differ in
# OS or arch. The x86_64 musl leg builds on an x86_64 glibc host, so dist runs
# plain `cargo build` with only musl-tools (musl-gcc, no C++ compiler).
# whisper.cpp (intent-voice `local-whisper`) is C++, so whisper-rs-sys failed
# to find x86_64-linux-musl-g++ and the v0.11.352 Release run failed
# (intentd Actions run 47331266031). zig supplies the musl C/C++ toolchain and
# static libc++; cargo-zigbuild's CMake toolchain file also marks whisper.cpp as
# cross-compiled, which keeps GGML_NATIVE (-march=native) out of the binary.
# ggml then also leaves AVX/AVX2/FMA/F16C off, so local Whisper on this leg
# runs baseline x86_64 SIMD: portable, but slower than a host-tuned build.
#
# How: write a `cargo` shim in $RUNNER_TEMP and prepend it through
# $GITHUB_PATH. The shim turns `cargo build ...` into
# `cargo-zigbuild zigbuild ...`; every other subcommand, and cargo-zigbuild's
# own nested `cargo` calls (marked by INTENT_ZIGBUILD_SHIM), reach the real
# cargo unchanged. Only a literal first argument `build` is rerouted (what
# cargo-dist 0.32 runs); any other form reaches plain cargo and fails loudly on
# the missing musl C++ compiler again instead of building something different.
set -euo pipefail

targets=${1:?usage: zigbuild-x86-64-musl.sh <matrix targets>}
if [ "$targets" != "x86_64-unknown-linux-musl" ]; then
  echo "zigbuild-x86-64-musl: nothing to do for '$targets'"
  exit 0
fi
: "${RUNNER_TEMP:?RUNNER_TEMP must be set}"
: "${GITHUB_PATH:?GITHUB_PATH must be set}"

real_cargo=$(command -v cargo) || { echo "zigbuild-x86-64-musl: cargo not on PATH" >&2; exit 1; }
# Same install dist's packages_install runs for the aarch64 musl leg.
if ! command -v cargo-zigbuild >/dev/null 2>&1; then
  pip3 install cargo-zigbuild
fi
zigbuild=$(command -v cargo-zigbuild) || {
  echo "zigbuild-x86-64-musl: cargo-zigbuild is not on PATH after install" >&2
  exit 1
}

shim_dir="$RUNNER_TEMP/intent-zigbuild-shim"
mkdir -p "$shim_dir"
# printf %q quotes the resolved paths, so any path characters are safe.
{
  echo '#!/usr/bin/env bash'
  echo '# Written by intent-hq/intentd scripts/zigbuild-x86-64-musl.sh.'
  echo 'if [ "${1:-}" = build ] && [ -z "${INTENT_ZIGBUILD_SHIM:-}" ]; then'
  echo '  shift'
  printf '  INTENT_ZIGBUILD_SHIM=1 exec %q zigbuild "$@"\n' "$zigbuild"
  echo 'fi'
  printf 'exec %q "$@"\n' "$real_cargo"
} >"$shim_dir/cargo"
chmod 0755 "$shim_dir/cargo"
echo "$shim_dir" >>"$GITHUB_PATH"
echo "zigbuild-x86-64-musl: 'cargo build' now runs '$zigbuild zigbuild' (real cargo: $real_cargo)"
"$zigbuild" --version
