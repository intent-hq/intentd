#!/usr/bin/env python3
"""native-build-inputs.py contracts, run against throwaway git repositories."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'scripts/native-build-inputs.py'
REGISTRY = 'registry+https://github.com/rust-lang/crates.io-index'


TARGETS = ['x86_64-unknown-linux-musl', 'aarch64-unknown-linux-musl', 'aarch64-apple-darwin']


def package(name, version, build=False, links=None, build_deps=(), features=()):
    targets = [{'kind': ['lib'], 'name': name}]
    if build:
        targets.append({'kind': ['custom-build'], 'name': 'build-script-build'})
    return {'id': f'{name} {version}', 'name': name, 'version': version, 'source': REGISTRY, 'links': links,
            'targets': targets, 'dependencies': [{'name': d, 'kind': 'build'} for d in build_deps],
            '_features': list(features)}


def metadata(*packages):
    """cargo metadata JSON: workspace member plus the given resolved packages."""
    member = {'id': 'intentd 1.0.0', 'name': 'intentd', 'version': '1.0.0', 'source': None, 'links': None,
              'targets': [{'kind': ['custom-build'], 'name': 'build-script-build'}], 'dependencies': []}
    nodes = [{'id': p['id'], 'features': p['_features']} for p in packages] + [{'id': member['id'], 'features': []}]
    return {'packages': [{k: v for k, v in p.items() if k != '_features'} for p in packages] + [member],
            'resolve': {'nodes': nodes}}


# Answers `cargo metadata [--filter-platform T] --manifest-path M`: the base
# worktree (any manifest outside the repo root) reads base*.json, the repo
# head*.json; a per-target file overrides the shared one.
FAKE_CARGO = """#!/usr/bin/env python3
import os, sys
args = sys.argv[1:]
if not args or args[0] != 'metadata' or '--locked' not in args:
    sys.exit(99)
target = args[args.index('--filter-platform') + 1] if '--filter-platform' in args else ''
manifest = os.path.realpath(args[args.index('--manifest-path') + 1])
side = 'head' if os.path.dirname(manifest) == os.path.realpath(sys.argv[0] + '/../..') else 'base'
data = os.path.realpath(sys.argv[0] + '/../../metadata')
for name in (f'{side}-{target}.json', f'{side}.json'):
    if os.path.exists(os.path.join(data, name)):
        sys.stdout.write(open(os.path.join(data, name)).read())
        sys.exit(0)
print('no fake metadata', file=sys.stderr)
sys.exit(101)
"""


class Repo:
    def __init__(self, tmp):
        self.root = Path(tmp) / 'repo'
        (self.root / 'scripts').mkdir(parents=True)
        shutil.copy(SCRIPT, self.root / 'scripts')
        self.bin = self.root / 'bin'
        self.bin.mkdir()
        (self.root / 'metadata').mkdir()
        (self.root / '.gitignore').write_text('bin/\nmetadata/\n')
        self.git('init', '-q', '-b', 'main')
        self.write('Cargo.toml', '[workspace]\nmembers = ["crates/*"]\n\n[profile.dist]\ninherits = "release"\nlto = "thin"\n')
        self.write('Cargo.lock', 'version = 4\n')
        self.write('crates/intentd/Cargo.toml', '[package]\nname = "intentd"\n')
        self.write('crates/intentd/src/lib.rs', '')
        self.base = self.commit()

    def git(self, *args):
        return subprocess.run(['git', '-c', 'user.name=t', '-c', 'user.email=t@t', *args], cwd=self.root,
                              check=True, capture_output=True, text=True).stdout.strip()

    def write(self, path, text):
        (self.root / path).parent.mkdir(parents=True, exist_ok=True)
        (self.root / path).write_text(text)

    def commit(self):
        self.git('add', '-A')
        self.git('commit', '-q', '--allow-empty', '-m', 'c')
        return self.git('rev-parse', 'HEAD')

    def cargo(self, fail=False, **graphs):
        """graphs: base=..., head=..., or head_<target with _>=... metadata dicts."""
        script = self.bin / 'cargo'
        script.write_text('#!/bin/sh\necho "cargo metadata failed" >&2\nexit 101\n' if fail else FAKE_CARGO)
        script.chmod(0o755)
        for old in (self.root / 'metadata').iterdir():
            old.unlink()
        for key, data in graphs.items():
            side, _, target = key.partition('_')
            name = f"{side}-{target.replace('_', '-')}.json" if target else f'{side}.json'
            (self.root / 'metadata' / name).write_text(json.dumps(data))

    def run(self, *args):
        env = {'PATH': f'{self.bin}:/usr/bin:/bin', 'HOME': str(self.root.parent),
               **{k: v for k, v in os.environ.items() if k == 'LD_LIBRARY_PATH'}}
        return subprocess.run(['python3', '-I', '-B', 'scripts/native-build-inputs.py', *args],
                              cwd=self.root, env=env, capture_output=True, text=True)

    def classify(self):
        result = self.run('classify', self.base, 'HEAD')
        if result.returncode:
            raise AssertionError(result.stderr)
        lines = result.stdout.splitlines()
        return lines[0], [line.removeprefix('reason=') for line in lines[1:]]


class Classify(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.repo = Repo(tmp.name)
        # Any metadata read must be declared by the test.
        self.repo.cargo(fail=True)

    def bump(self, path='Cargo.lock', text='version = 4\n# changed\n'):
        self.repo.write(path, text)
        self.repo.commit()

    def test_rust_source_change_skips_without_reading_metadata(self):
        self.repo.write('crates/intentd/src/lib.rs', 'pub fn f() {}\n')
        self.repo.commit()
        self.assertEqual(self.repo.classify(), ('native=false', []))

    def test_native_paths_run(self):
        for path in ['crates/whisper/build.rs', 'vendor/ggml/src/ggml.cpp', 'scripts/zigbuild-x86-64-musl.sh',
                     'scripts/cargo-deps-cache.py', '.github/dist-build-setup.yml', 'dist-workspace.toml',
                     '.cargo/config.toml', 'rust-toolchain.toml', '.github/workflows/release-build-check.yml',
                     'vendor/whisper-rs-sys/src/bindings_x86_64_pc_windows_msvc.rs',
                     'vendor/whisper-rs-sys/whisper.cpp/CMakeLists.txt']:
            with self.subTest(path=path):
                self.repo.base = self.repo.git('rev-parse', 'HEAD')
                self.repo.write(path, 'x\n')
                self.repo.commit()
                native, reasons = self.repo.classify()
                self.assertEqual(native, 'native=true')
                self.assertTrue(reasons[0].startswith(path + ' matches '), reasons)

    def test_deleted_build_script_runs(self):
        self.repo.write('crates/intentd/build.rs', 'fn main() {}\n')
        self.repo.base = self.repo.commit()
        (self.repo.root / 'crates/intentd/build.rs').unlink()
        self.repo.commit()
        self.assertEqual(self.repo.classify()[0], 'native=true')

    def test_added_native_crates_run(self):
        serde = package('serde', '1.0.0', build=True)
        cases = [
            (package('whisper-rs-sys', '0.14.0', build=True, links='whisper', build_deps=['cmake', 'bindgen']),
             '-sys crate with a build script'),
            (package('ring', '0.17.0', build=True, links='ring_core_0_17'), 'build script links ring_core_0_17'),
            (package('zstd-safe', '7.0.0', build=True, build_deps=['cc']), 'build script uses cc'),
            (package('cc', '1.2.0'), 'native build tool'),
            # Vendored C sources without a build script of their own (openssl-src).
            (package('openssl-src', '300.5.0'), 'bundled native sources'),
        ]
        for meta, why in cases:
            with self.subTest(crate=meta['name']):
                self.repo.base = self.repo.git('rev-parse', 'HEAD')
                self.bump(text=f'version = 4\n# {meta["name"]}\n')
                self.repo.cargo(base=metadata(serde), head=metadata(serde, meta))
                native, reasons = self.repo.classify()
                self.assertEqual(native, 'native=true')
                self.assertIn(f"{meta['name']} {meta['version']} added ({why})", reasons[0])

    def test_feature_change_on_a_locked_native_crate_runs(self):
        # Cargo.lock is resolved with every feature, so turning on whisper-rs-sys's
        # openmp feature changes only Cargo.toml (the #4046 shape the lock misses).
        sys_crate = dict(build=True, links='whisper', build_deps=['cmake'])
        self.bump('crates/intentd/Cargo.toml', '[package]\nname = "intentd"\n# features = ["openmp"]\n')
        self.repo.cargo(base=metadata(package('whisper-rs-sys', '0.15.0', **sys_crate)),
                        head=metadata(package('whisper-rs-sys', '0.15.0', features=['openmp'], **sys_crate)))
        native, reasons = self.repo.classify()
        self.assertEqual(native, 'native=true')
        self.assertIn('whisper-rs-sys 0.15.0 features [] -> [openmp]', reasons[0])

    def test_target_table_change_runs_for_that_target_only(self):
        sys_crate = package('libz-sys', '1.1.0', build=True, links='z')
        self.bump('crates/intentd/Cargo.toml', '[package]\nname = "intentd"\n# [target.aarch64]\n')
        self.repo.cargo(base=metadata(), head=metadata(), head_aarch64_unknown_linux_musl=metadata(sys_crate))
        native, reasons = self.repo.classify()
        self.assertEqual(native, 'native=true')
        self.assertEqual(reasons, ['Cargo graph (aarch64-unknown-linux-musl): libz-sys 1.1.0 added '
                                   '(-sys crate with a build script)'])

    def test_release_profile_change_runs(self):
        self.bump('Cargo.toml', '[workspace]\nmembers = ["crates/*"]\n\n[profile.dist]\ninherits = "release"\nlto = "fat"\n')
        self.repo.cargo(base=metadata(), head=metadata())
        self.assertEqual(self.repo.classify(), ('native=true', ['Cargo.toml: [profile] changed']))

    def test_pure_rust_graph_changes_skip(self):
        # serde has a build script but compiles no native code; windows-sys is a
        # -sys crate without one; a removed native crate builds nothing new.
        self.bump()
        self.repo.cargo(base=metadata(package('serde', '1.0.0', build=True), package('libz-sys', '1.1.0', build=True)),
                        head=metadata(package('serde', '1.0.1', build=True), package('windows-sys', '0.61.0')))
        self.assertEqual(self.repo.classify(), ('native=false', []))

    def test_metadata_failure_exits_non_zero(self):
        self.bump()
        result = self.repo.run('classify', self.repo.base, 'HEAD')
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('native=false', result.stdout)

    def test_base_worktree_is_removed(self):
        self.bump()
        self.repo.cargo(base=metadata(), head=metadata())
        self.repo.classify()
        self.assertEqual(len(self.repo.git('worktree', 'list').splitlines()), 1)

    def test_unknown_base_exits_non_zero(self):
        result = self.repo.run('classify', 'f' * 40, 'HEAD')
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('native=false', result.stdout)


class Matrix(unittest.TestCase):
    def plan(self, targets):
        with tempfile.NamedTemporaryFile('w', suffix='.json', delete=False) as f:
            json.dump({'ci': {'github': {'artifacts_matrix': {'include': [
                {'targets': t, 'runner': 'r'} for t in targets]}}}}, f)
        self.addCleanup(os.unlink, f.name)
        return subprocess.run(['python3', '-I', '-B', str(SCRIPT), 'matrix', f.name], capture_output=True, text=True)

    def test_keeps_linux_musl_and_arm_mac(self):
        result = self.plan([['aarch64-apple-darwin'], ['aarch64-unknown-linux-musl'], ['x86_64-apple-darwin'],
                            ['x86_64-unknown-linux-musl'], ['x86_64-pc-windows-msvc']])
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = json.loads(result.stdout)['include']
        self.assertEqual([row['targets'] for row in rows],
                         [['aarch64-apple-darwin'], ['aarch64-unknown-linux-musl'], ['x86_64-unknown-linux-musl']])

    def test_missing_or_merged_leg_fails(self):
        for targets in ([['aarch64-apple-darwin'], ['aarch64-unknown-linux-musl']],
                        [['aarch64-apple-darwin'], ['aarch64-unknown-linux-musl', 'x86_64-unknown-linux-musl', 'x86_64-pc-windows-msvc']]):
            with self.subTest(targets=targets):
                self.assertNotEqual(self.plan(targets).returncode, 0)


if __name__ == '__main__':
    unittest.main()
