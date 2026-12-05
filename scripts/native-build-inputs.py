#!/usr/bin/env python3
"""Decide whether a PR changes native build inputs, so PR CI runs the release build legs.

Release legs need C/C++ toolchains that only a real build proves: Local Whisper
(intentd#4046) merged green, then Release run 47331266031 failed on the x86_64
musl leg ("failed to find tool x86_64-linux-musl-g++") and no daemon release
published for about 6 hours.

`classify BASE HEAD` prints `native=true|false` and one `reason=` line per hit:
  * a changed path matches NATIVE_PATHS (build scripts, C sources, toolchain
    and cargo-dist config, release build setup);
  * Cargo.lock adds or changes an external package that compiles native code:
    it has a build script and is a -sys crate, declares `links`, or has a
    native build-dependency (cc, cmake, bindgen, ...), or it is one of those
    builder crates. Build scripts come from `cargo metadata` at HEAD, i.e. the
    default-feature graph that cargo-dist builds.
Callers treat a non-zero exit as `native=true`.

`matrix PLAN` prints the `dist plan` artifacts matrix cut to PR_TARGETS.
"""
import argparse
import json
from pathlib import Path
import re
import subprocess
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[1]

# Release build inputs shared with release-cache.yml's push filter
# (scripts/configure-release-cache-producer.py), in GitHub `paths` glob syntax.
NATIVE_PATHS = [
    'rust-toolchain.toml', '.cargo/config*', 'dist-workspace.toml',
    '**/build.rs', '**/*.c', '**/*.cc', '**/*.cpp', '**/*.h',
    '.github/dist-build-setup.yml',
    'scripts/setup-sccache.py', 'scripts/ensure-cmake.py', 'scripts/download_retry.py', 'scripts/install-dist.sh',
    'scripts/zigbuild-x86-64-musl.sh', 'scripts/build-intent-passkey.sh',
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


def lock_packages(text):
    if text is None:
        return set()
    return {(p['name'], p['version'], p['source']) for p in tomllib.loads(text).get('package', []) if p.get('source')}


def show(rev, path):
    result = subprocess.run(['git', 'show', f'{rev}:{path}'], cwd=ROOT, capture_output=True, text=True)
    return result.stdout if result.returncode == 0 else None


def native_package(package):
    if package['name'] in BUILDERS:
        return 'native build tool'
    if not any('custom-build' in target['kind'] for target in package['targets']):
        return None
    if package['name'].endswith('-sys'):
        return '-sys crate with a build script'
    if package.get('links'):
        return f"build script links {package['links']}"
    tools = sorted({d['name'] for d in package['dependencies'] if d.get('kind') == 'build' and d['name'] in BUILDERS})
    return f"build script uses {', '.join(tools)}" if tools else None


def metadata():
    out = subprocess.run(['cargo', 'metadata', '--format-version', '1', '--locked'], cwd=ROOT, check=True,
                         capture_output=True, text=True).stdout
    return json.loads(out)['packages']


def classify(base, head, load_metadata=metadata):
    reasons = []
    changed = [line for line in git('diff', '--name-only', '--no-renames', base, head).splitlines() if line]
    for path in changed:
        hit = next((p for p, regex in PATTERNS if regex.match(path)), None)
        if hit:
            reasons.append(f'{path} matches {hit}')
    if 'Cargo.lock' in changed:
        added = lock_packages(show(head, 'Cargo.lock')) - lock_packages(show(base, 'Cargo.lock'))
        if added:
            by_key = {(p['name'], p['version']): p for p in load_metadata() if p.get('source')}
            for name, version, _ in sorted(added):
                package = by_key.get((name, version))
                why = package and native_package(package)
                if why:
                    reasons.append(f'Cargo.lock: {name} {version} ({why})')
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
