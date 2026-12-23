#!/usr/bin/env bash
# Keep desktop-only crates out of intentd-server, and in the desktop daemon.
#
# intent-services gates local whisper.cpp (whisper-rs), the Linux Secret
# Service (zbus) and the in-process stack sampler (pprof) behind its
# default-on `desktop` feature. The workspace dependency turns default
# features off and only intentd enables `desktop`, so the multi-tenant server
# links none of them (smaller attack surface). A new default-features edge,
# or an unconditional dependency on one of these crates, brings them back:
# this check fails then. It also fails when the desktop graph lost one, so a
# rename cannot turn the check into a silent pass and the desktop keeps its
# features. CI (ci.yml check job) runs it.
#
# The graphs are `cargo tree -e normal,build --target <TREE_TARGET>`: the
# production edges of the Linux build the server image ships, with
# dev-dependencies left out of both the edges and the feature resolution.
#
# Usage: ./scripts/check-server-desktop-crates.sh [manifest-path]
#   default manifest: this repo's Cargo.toml.
#   SERVER_PACKAGE (intentd-server), SERVER_FEATURES (intentd-server/postgres):
#     the server build to check.
#   DESKTOP_PACKAGE (intentd): the desktop build that must keep them.
#   DESKTOP_CRATES: space-separated crate names
#     (default "whisper-rs whisper-rs-sys zbus pprof").
#   TREE_TARGET: the target triple (default x86_64-unknown-linux-gnu).
#   CARGO_TREE_FLAGS: extra cargo flags (default --locked).
# Exit 0 when the server has none and the desktop has all of them, 1
# otherwise (one ::error line per crate), 2 when a graph cannot be read.
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
manifest=${1:-"$repo/Cargo.toml"}

if ! manifest_dir=$(cd "$(dirname "$manifest")" 2>/dev/null && pwd); then
  echo "error: cannot read the production graphs: no directory for $manifest" >&2
  exit 2
fi
manifest="$manifest_dir/$(basename "$manifest")"

server=${SERVER_PACKAGE:-intentd-server}
server_features=${SERVER_FEATURES-intentd-server/postgres}
desktop=${DESKTOP_PACKAGE:-intentd}
target=${TREE_TARGET:-x86_64-unknown-linux-gnu}
read -r -a crates <<<"${DESKTOP_CRATES:-whisper-rs whisper-rs-sys zbus pprof}"
read -r -a flags <<<"${CARGO_TREE_FLAGS---locked}"

# crate_names PACKAGE [FEATURES]: the sorted crate names in PACKAGE's
# production graph. Runs from the manifest's directory so another
# workspace's .cargo/config.toml cannot leak into the graph.
crate_names() {
  local args=(-p "$1")
  if [ -n "${2:-}" ]; then
    args+=(--features "$2")
  fi
  (cd "$manifest_dir" &&
    cargo tree ${flags[@]+"${flags[@]}"} --manifest-path "$manifest" "${args[@]}" \
      -e normal,build --target "$target" --prefix none --format '{p}') |
    awk '{ print $1 }' | sort -u
}

if ! server_graph=$(crate_names "$server" "$server_features"); then
  echo "error: cannot read the production graph of $server" >&2
  exit 2
fi
if ! desktop_graph=$(crate_names "$desktop"); then
  echo "error: cannot read the production graph of $desktop" >&2
  exit 2
fi

failed=0
for crate in "${crates[@]}"; do
  if grep -qxF "$crate" <<<"$server_graph"; then
    echo "::error::$crate is in the production graph of $server ($target${server_features:+, --features $server_features}). It is desktop-only: gate it behind intent-services' \`desktop\` feature. Find the edge with: cargo tree -p $server ${server_features:+--features $server_features }-e normal,build,features --target $target -i $crate"
    failed=1
  fi
  if ! grep -qxF "$crate" <<<"$desktop_graph"; then
    echo "::error::$crate is missing from the production graph of $desktop ($target). The desktop daemon must keep it (intent-services \`desktop\` feature); if it was renamed or removed on purpose, update DESKTOP_CRATES in $0."
    failed=1
  fi
done

if [ "$failed" -eq 0 ]; then
  echo "ok: ${crates[*]} only in $desktop, not in $server ($target)"
fi
exit "$failed"
