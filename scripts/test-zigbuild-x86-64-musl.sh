#!/usr/bin/env bash
# Offline tests for zigbuild-x86-64-musl.sh. Fake cargo, cargo-zigbuild and
# pip3 record their argv, so no toolchain or network is needed.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
script="$here/zigbuild-x86-64-musl.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }

setup() {
  rm -rf "$tmp/case" && mkdir -p "$tmp/case/bin" "$tmp/case/runner"
  echo /earlier/entry >"$tmp/case/github_path"
  : >"$tmp/case/log"
  for tool in cargo cargo-zigbuild; do
    cat >"$tmp/case/bin/$tool" <<STUB
#!/bin/sh
{ printf '%s shim=%s' "$tool" "\${INTENT_ZIGBUILD_SHIM:-}"; printf ' [%s]' "\$@"; echo; } >>"$tmp/case/log"
STUB
    chmod +x "$tmp/case/bin/$tool"
  done
}

run_script() {
  PATH="$tmp/case/bin:/usr/bin:/bin" RUNNER_TEMP="$tmp/case/runner" \
    GITHUB_PATH="$tmp/case/github_path" "$script" "$@"
}

# Other legs: no shim, no PATH change.
for target in aarch64-unknown-linux-musl x86_64-pc-windows-msvc aarch64-apple-darwin; do
  setup
  run_script "$target" >/dev/null
  [ "$(cat "$tmp/case/github_path")" = /earlier/entry ] || fail "$target must not touch GITHUB_PATH"
  [ ! -e "$tmp/case/runner/intent-zigbuild-shim" ] || fail "$target must not write a shim"
done

# x86_64 musl: shim prepended; build goes to zigbuild, everything else to cargo.
setup
run_script x86_64-unknown-linux-musl >/dev/null
shim_dir="$tmp/case/runner/intent-zigbuild-shim"
[ "$(cat "$tmp/case/github_path")" = "/earlier/entry
$shim_dir" ] || fail "GITHUB_PATH should keep earlier entries and append the shim dir"
: >"$tmp/case/log"
"$shim_dir/cargo" build --profile=dist --target=x86_64-unknown-linux-musl "--features=a b"
"$shim_dir/cargo" metadata --format-version 1
INTENT_ZIGBUILD_SHIM=1 "$shim_dir/cargo" build --target=x86_64-unknown-linux-musl
"$shim_dir/cargo"
expected="cargo-zigbuild shim=1 [zigbuild] [--profile=dist] [--target=x86_64-unknown-linux-musl] [--features=a b]
cargo shim= [metadata] [--format-version] [1]
cargo shim=1 [build] [--target=x86_64-unknown-linux-musl]
cargo shim= []"
[ "$(cat "$tmp/case/log")" = "$expected" ] || fail "unexpected shim routing:
$(cat "$tmp/case/log")"

# Missing cargo-zigbuild: installed with pip3 like dist's aarch64 leg.
setup
mv "$tmp/case/bin/cargo-zigbuild" "$tmp/case/zigbuild"
cat >"$tmp/case/bin/pip3" <<STUB
#!/bin/sh
echo "pip3 \$*" >>"$tmp/case/log"
mv "$tmp/case/zigbuild" "$tmp/case/bin/cargo-zigbuild"
STUB
chmod +x "$tmp/case/bin/pip3"
run_script x86_64-unknown-linux-musl >/dev/null
grep -qx "pip3 install cargo-zigbuild" "$tmp/case/log" || fail "expected pip3 install cargo-zigbuild"

# Install that leaves cargo-zigbuild missing fails the step.
setup
rm "$tmp/case/bin/cargo-zigbuild"
printf '#!/bin/sh\nexit 0\n' >"$tmp/case/bin/pip3"
chmod +x "$tmp/case/bin/pip3"
if run_script x86_64-unknown-linux-musl >/dev/null 2>&1; then
  fail "missing cargo-zigbuild after install must fail"
fi

echo "test-zigbuild-x86-64-musl: ok"
