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


def lock(*packages):
    text = 'version = 4\n'
    for name, version, source in packages:
        text += f'\n[[package]]\nname = "{name}"\nversion = "{version}"\n'
        if source:
            text += f'source = "{source}"\n'
    return text


def package(name, version, build=False, links=None, build_deps=()):
    targets = [{'kind': ['lib'], 'name': name}]
    if build:
        targets.append({'kind': ['custom-build'], 'name': 'build-script-build'})
    return {'name': name, 'version': version, 'source': REGISTRY, 'links': links, 'targets': targets,
            'dependencies': [{'name': d, 'kind': 'build'} for d in build_deps]}


class Repo:
    def __init__(self, tmp):
        self.root = Path(tmp)
        (self.root / 'scripts').mkdir()
        shutil.copy(SCRIPT, self.root / 'scripts')
        self.bin = self.root / 'bin'
        self.bin.mkdir()
        self.git('init', '-q', '-b', 'main')
        self.write('Cargo.lock', lock(('intentd', '1.0.0', None), ('serde', '1.0.0', REGISTRY)))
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

    def cargo(self, packages=None, fail=False):
        script = self.bin / 'cargo'
        if fail:
            script.write_text('#!/bin/sh\necho "cargo metadata failed" >&2\nexit 101\n')
        else:
            data = self.root / 'metadata.json'
            data.write_text(json.dumps({'packages': packages}))
            script.write_text(f'#!/bin/sh\n[ "$1" = metadata ] || exit 99\ncat "{data}"\n')
        script.chmod(0o755)

    def run(self, *args):
        env = {'PATH': f'{self.bin}:/usr/bin:/bin', 'HOME': str(self.root),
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

    def test_rust_source_change_skips(self):
        self.repo.write('crates/intentd/src/lib.rs', 'pub fn f() {}\n')
        self.repo.write('crates/intentd/Cargo.toml', '[package]\nname = "intentd"\n')
        self.repo.commit()
        self.assertEqual(self.repo.classify(), ('native=false', []))

    def test_native_paths_run(self):
        for path in ['crates/whisper/build.rs', 'vendor/ggml/src/ggml.cpp', 'scripts/zigbuild-x86-64-musl.sh',
                     '.github/dist-build-setup.yml', 'dist-workspace.toml', '.cargo/config.toml',
                     'rust-toolchain.toml', '.github/workflows/release-build-check.yml']:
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
        cases = [
            (package('whisper-rs-sys', '0.14.0', build=True, links='whisper', build_deps=['cmake', 'bindgen']),
             '-sys crate with a build script'),
            (package('ring', '0.17.0', build=True, links='ring_core_0_17'), 'build script links ring_core_0_17'),
            (package('zstd-safe', '7.0.0', build=True, build_deps=['cc']), 'build script uses cc'),
            (package('cc', '1.2.0'), 'native build tool'),
        ]
        for meta, why in cases:
            with self.subTest(crate=meta['name']):
                self.repo.base = self.repo.git('rev-parse', 'HEAD')
                self.repo.write('Cargo.lock', lock(('intentd', '1.0.0', None), ('serde', '1.0.0', REGISTRY),
                                                   (meta['name'], meta['version'], REGISTRY)))
                self.repo.commit()
                self.repo.cargo([package('serde', '1.0.0', build=True), meta])
                self.assertEqual(self.repo.classify(),
                                 ('native=true', [f"Cargo.lock: {meta['name']} {meta['version']} ({why})"]))
                self.repo.write('Cargo.lock', lock(('intentd', '1.0.0', None), ('serde', '1.0.0', REGISTRY)))
                self.repo.commit()

    def test_pure_rust_lock_changes_skip(self):
        # serde has a build script but compiles no native code; windows-sys
        # is a -sys crate without one; tokio-x is not in the default graph.
        self.repo.write('Cargo.lock', lock(('intentd', '1.0.0', None), ('serde', '1.0.1', REGISTRY),
                                           ('windows-sys', '0.61.0', REGISTRY), ('tokio-x', '1.0.0', REGISTRY)))
        self.repo.commit()
        self.repo.cargo([package('serde', '1.0.1', build=True), package('windows-sys', '0.61.0')])
        self.assertEqual(self.repo.classify(), ('native=false', []))

    def test_workspace_version_bump_never_reads_metadata(self):
        # release-plz PRs bump only path packages; cargo stays the failing fake.
        self.repo.write('Cargo.lock', lock(('intentd', '1.0.1', None), ('serde', '1.0.0', REGISTRY)))
        self.repo.commit()
        self.assertEqual(self.repo.classify(), ('native=false', []))

    def test_metadata_failure_exits_non_zero(self):
        self.repo.write('Cargo.lock', lock(('intentd', '1.0.0', None), ('serde', '1.0.1', REGISTRY)))
        self.repo.commit()
        result = self.repo.run('classify', self.repo.base, 'HEAD')
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('native=false', result.stdout)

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
