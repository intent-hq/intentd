#!/usr/bin/env python3
"""Decide whether a PR changes native build inputs, so PR CI runs the release build legs.

Release legs need C/C++ toolchains that only a real build proves: Local Whisper
(intentd#4046) merged green, then Release run 47331266031 failed on the x86_64
musl leg ("failed to find tool x86_64-linux-musl-g++") and no daemon release
published for about 6 hours.

`classify BASE HEAD` prints `native=true|false` and one `reason=` line per hit:
  * a changed path matches NATIVE_PATHS (build scripts, C sources, toolchain
    and cargo-dist config, release build setup);
  * a Cargo.toml or Cargo.lock change alters the native crates cargo-dist
    builds for a PR target: one is added, or its enabled features change.
    `cargo metadata --filter-platform` gives that default-feature graph at
    base and HEAD. Cargo.lock is resolved with every feature, so a feature or
    target-table edit on a crate already locked shows only here. A crate is
    native when it has a build script and is a -sys crate, declares `links`
    or has a native build-dependency (cc, cmake, bindgen, ...), or when it is
    one of those builder crates or a -src crate of bundled C sources;
  * the root Cargo.toml's [profile] tables change (LTO, codegen, linking).
Callers treat a non-zero exit as `native=true`.

`matrix PLAN` prints the `dist plan` artifacts matrix cut to PR_TARGETS.
"""
import argparse
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parents[1]

# Release build inputs shared with release-cache.yml's push filter
# (scripts/configure-release-cache-producer.py), in GitHub `paths` glob syntax.
NATIVE_PATHS = [
    'rust-toolchain.toml', '.cargo/config*', 'dist-workspace.toml',
    '**/build.rs', '**/*.c', '**/*.cc', '**/*.cpp', '**/*.h',
    '.github/dist-build-setup.yml',
    'scripts/setup-sccache.py', 'scripts/ensure-cmake.py', 'scripts/download_retry.py', 'scripts/install-dist.sh',
    'scripts/cargo-deps-cache.py',
    'scripts/zigbuild-x86-64-musl.sh', 'scripts/build-intent-passkey.sh', 'scripts/apt-foreign-arch.sh',
    # Vendored crates (whisper-rs-sys bundles whisper.cpp's CMake, .inc and
    # .metal sources and checked-in bindings that the globs above miss).
    'vendor/**',
]
# The PR check proves itself when its own definition changes.
CHECK_PATHS = [
    '.github/workflows/release-build-check.yml', 'scripts/native-build-inputs.py',
    'scripts/configure-release-cache-producer.py',
]
BUILDERS = {'cc', 'cmake', 'bindgen', 'pkg-config', 'vcpkg', 'cxx-build', 'nasm-rs', 'autotools', 'system-deps'}
# Windows stays post-merge in PR CI; Intel macOS is an optional release leg.
PR_TARGETS = ['x86_64-unknown-linux-musl', 'aarch64-unknown-linux-musl', 'aarch64-apple-darwin']


def glob_regex(pattern):
    out = ''
    i = 0
    while i < len(pattern):
        if pattern.startswith('**/', i):
            out += '(?:.*/)?'
            i += 3
        elif pattern.startswith('**', i):
            out += '.*'
            i += 2
        elif pattern[i] == '*':
            out += '[^/]*'
            i += 1
        else:
            out += re.escape(pattern[i])
            i += 1
    return re.compile(out + r'\Z')


PATTERNS = [(p, glob_regex(p)) for p in NATIVE_PATHS + CHECK_PATHS]


def git(*args):
    return subprocess.run(['git', *args], cwd=ROOT, check=True, capture_output=True, text=True).stdout


def show(rev, path):
    result = subprocess.run(['git', 'show', f'{rev}:{path}'], cwd=ROOT, capture_output=True, text=True)
    return result.stdout if result.returncode == 0 else None


def native_package(package):
    if package['name'] in BUILDERS:
        return 'native build tool'
    if package['name'].endswith('-src'):
        return 'bundled native sources'
    if not any('custom-build' in target['kind'] for target in package['targets']):
        return None
    if package['name'].endswith('-sys'):
        return '-sys crate with a build script'
    if package.get('links'):
        return f"build script links {package['links']}"
    tools = sorted({d['name'] for d in package['dependencies'] if d.get('kind') == 'build' and d['name'] in BUILDERS})
    return f"build script uses {', '.join(tools)}" if tools else None


def native_graph(root, target):
    """{(name, version, source): (features, why)} for native crates cargo builds for target."""
    out = subprocess.run(['cargo', 'metadata', '--format-version', '1', '--locked', '--filter-platform', target,
                          '--manifest-path', str(Path(root) / 'Cargo.toml')],
                         cwd=root, check=True, capture_output=True, text=True).stdout
    data = json.loads(out)
    packages = {p['id']: p for p in data['packages']}
    graph = {}
    for node in data['resolve']['nodes']:
        package = packages[node['id']]
        why = package.get('source') and native_package(package)
        if why:
            graph[(package['name'], package['version'], package['source'])] = (sorted(node.get('features', [])), why)
    return graph


def graph_changes(base):
    worktree = Path(tempfile.mkdtemp(prefix='native-build-base-'))
    try:
        git('worktree', 'add', '--detach', '--force', str(worktree), base)
        reasons = []
        for target in PR_TARGETS:
            before, after = native_graph(worktree, target), native_graph(ROOT, target)
            for key, (features, why) in sorted(after.items()):
                name, version, _ = key
                if key not in before:
                    reasons.append(f'Cargo graph ({target}): {name} {version} added ({why})')
                elif before[key][0] != features:
                    old = ', '.join(before[key][0])
                    reasons.append(f"Cargo graph ({target}): {name} {version} features [{old}] -> [{', '.join(features)}]")
        return reasons
    finally:
        subprocess.run(['git', 'worktree', 'remove', '--force', str(worktree)], cwd=ROOT, capture_output=True)
        shutil.rmtree(worktree, ignore_errors=True)


def profiles(rev):
    text = show(rev, 'Cargo.toml')
    return tomllib.loads(text).get('profile') if text else None


def classify(base, head):
    reasons = []
    changed = [line for line in git('diff', '--name-only', '--no-renames', base, head).splitlines() if line]
    for path in changed:
        hit = next((p for p, regex in PATTERNS if regex.match(path)), None)
        if hit:
            reasons.append(f'{path} matches {hit}')
    if 'Cargo.toml' in changed and profiles(base) != profiles(head):
        reasons.append('Cargo.toml: [profile] changed')
    if any(Path(path).name in ('Cargo.toml', 'Cargo.lock') for path in changed):
        reasons.extend(graph_changes(base))
    return reasons


def pr_matrix(plan):
    matrix = plan['ci']['github']['artifacts_matrix']
    rows = [row for row in matrix['include'] if any(t in PR_TARGETS for t in row['targets'])]
    for row in rows:
        if not set(row['targets']) <= set(PR_TARGETS):
            raise ValueError(f"PR leg {row['targets']} also builds a non-PR target")
    missing = set(PR_TARGETS) - {t for row in rows for t in row['targets']}
    if missing:
        raise ValueError(f'dist plan has no leg for {sorted(missing)}')
    return {**matrix, 'include': rows}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest='command', required=True)
    c = sub.add_parser('classify')
    c.add_argument('base')
    c.add_argument('head')
    m = sub.add_parser('matrix')
    m.add_argument('plan', type=Path)
    args = parser.parse_args()
    if args.command == 'matrix':
        print(json.dumps(pr_matrix(json.loads(args.plan.read_text())), separators=(',', ':')))
        return
    reasons = classify(args.base, args.head)
    print(f"native={'true' if reasons else 'false'}")
    for reason in reasons:
        print(f'reason={reason}')


if __name__ == '__main__':
    sys.exit(main())
