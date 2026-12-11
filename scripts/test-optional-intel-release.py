#!/usr/bin/env python3
"""Offline regression coverage for optional Intel release publication."""
import hashlib
import importlib.util
import json
import os
import io
import select
import signal
import sys
import time
import shutil
import tarfile
from pathlib import Path
import subprocess
import tempfile
import unittest

import yaml

ROOT = Path(__file__).resolve().parents[1]
INTEL = 'x86_64-apple-darwin'
REQUIRED = ('aarch64-apple-darwin', 'aarch64-unknown-linux-musl',
            'x86_64-unknown-linux-musl', 'x86_64-pc-windows-msvc')


def module(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / 'scripts' / f'{name}.py')
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


# The publish steps run these from a scratch root; their helpers and sibling
# loads are derived, and a missing one stops the harness here (intentd#2896).
PUBLISH_SCRIPTS = module('script_helpers').closure(
    ['install.sh', 'install.ps1', 'refresh-release-published-at.sh', 'reconcile-sitter-intel.py',
     'make-channel-manifest.sh'])


def run_installer(command, env):
    """Run install.sh with no terminal to prompt on.

    install.sh asks its questions on /dev/tty (so `curl | sh` still prompts);
    under a PTY-backed runner (a saved workspace script, a developer shell) an
    un-detached run would block on "Choose 1, 2 or 3" forever. The pinned
    daemon mode answers that question, and the new session drops the
    controlling terminal so no later prompt can hang either.
    """
    return subprocess.run(command, env={**env, 'INTENTD_DAEMON_MODE': 'full'},
                          stdin=subprocess.DEVNULL, start_new_session=True,
                          capture_output=True, text=True, timeout=60)


def archive(root, target, valid=True):
    suffix = 'zip' if 'windows' in target else 'tar.xz'
    path = root / f'intentd-{target}.{suffix}'
    path.write_bytes(b'packaged binary')
    digest = hashlib.sha256(path.read_bytes()).hexdigest() if valid else '0' * 64
    path.with_name(path.name + '.sha256').write_text(f'{digest} *{path.name}\n')
    return path


class Publication(unittest.TestCase):
    def setUp(self):
        self.policy = module('optional-intel-release')
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        for target in REQUIRED:
            archive(self.root, target)

    def test_intel_success_and_absence(self):
        self.assertEqual(set(self.policy.validated_targets(self.root)), set(REQUIRED))
        archive(self.root, INTEL)
        self.assertEqual(set(self.policy.validated_targets(self.root)), {*REQUIRED, INTEL})

    def test_optional_partial_or_corrupt_artifacts_are_removed(self):
        for failure in ('archive', 'checksum', 'corrupt', 'encoding', 'wrong-name'):
            with self.subTest(failure=failure):
                path = archive(self.root, INTEL, valid=failure != 'corrupt')
                if failure == 'archive':
                    path.unlink()
                elif failure == 'checksum':
                    path.with_name(path.name + '.sha256').unlink()
                elif failure == 'encoding':
                    path.with_name(path.name + '.sha256').write_bytes(b'\xff\xfe')
                elif failure == 'wrong-name':
                    path.with_name(path.name + '.sha256').write_text(hashlib.sha256(path.read_bytes()).hexdigest() + ' *wrong.tar.xz')
                self.assertNotIn(INTEL, self.policy.validated_targets(self.root))
                self.assertFalse(list(self.root.glob(f'*{INTEL}*')))

    def test_omission_removes_stale_dist_metadata_and_download_links(self):
        name = f'intentd-{INTEL}.tar.xz'
        manifest = {'artifacts': {name: {}, name + '.sha256': {}, 'sha256.sum': {}},
                    'releases': [{'artifacts': [name, name + '.sha256', 'sha256.sum']}],
                    'upload_files': ['/tmp/' + name],
                    'announcement_github_body': f'Notes\n| [{name}](https://example/{name}) | Intel macOS |\n'}
        path = self.root / 'plan-dist-manifest.json'
        path.write_text(json.dumps(manifest))
        self.policy.validated_targets(self.root)
        result = json.loads(path.read_text())
        self.assertNotIn(INTEL, path.read_text())
        self.assertEqual(result['artifacts'], {'sha256.sum': {}})
        self.assertEqual(result['announcement_github_body'], 'Notes\n')

    def test_late_omission_filters_existing_aggregate_and_checks_remaining_hashes(self):
        intel = archive(self.root, INTEL)
        aggregate = self.root / 'sha256.sum'
        lines = ''.join(path.read_text() for path in sorted(self.root.glob('*.sha256')))
        aggregate.write_text(lines)
        intel.with_name(intel.name + '.sha256').unlink()
        self.policy.validated_targets(self.root)
        self.assertNotIn(INTEL, aggregate.read_text())
        self.assertEqual(aggregate.read_text(), ''.join(line for line in lines.splitlines(keepends=True) if INTEL not in line))
        for target in REQUIRED:
            self.assertIn(target, aggregate.read_text())
        aggregate.write_text('0' * 64 + aggregate.read_text()[64:])
        with self.assertRaises(ValueError):
            self.policy.validated_targets(self.root)

    def test_each_required_target_still_blocks(self):
        for target in REQUIRED:
            with self.subTest(target=target):
                path = archive(self.root, target, valid=False)
                with self.assertRaises(ValueError):
                    self.policy.validated_targets(self.root)
                archive(self.root, target)
                path.unlink()
                with self.assertRaises(ValueError):
                    self.policy.validated_targets(self.root)
                archive(self.root, target)

    def test_nonrelease_plan_has_no_intel_on_any_event(self):
        matrix = {'include': [{'targets': [target], 'dist_args': f'--target={target}'}
                              for target in (*REQUIRED, INTEL)]}
        for event, ref, allowed in (
            ('push', 'refs/tags/v1.2.3', True),
            ('push', 'refs/tags/v1.2.3-alpha.1', True),
            ('pull_request', 'refs/pull/1/merge', False),
            ('merge_group', 'refs/heads/gh-readonly-queue/main/pr-1', False),
            ('push', 'refs/heads/main', False),
            ('schedule', 'refs/heads/main', False),
            ('workflow_dispatch', 'refs/heads/main', False),
            ('workflow_dispatch', 'refs/tags/v1.2.3', False),
            ('push', 'refs/tags/sitter-v1.2.3', False),
            ('push', 'refs/tags/vnot-a-release', False),
        ):
            with self.subTest(event=event, ref=ref):
                result = self.policy.release_matrix(matrix, event, ref)
                targets = {t for row in result['include'] for t in row['targets']}
                self.assertEqual(targets, {*REQUIRED, INTEL} if allowed else set(REQUIRED))
                for row in result['include']:
                    self.assertEqual(row['optional'], row['targets'] == [INTEL])

    def test_combined_optional_required_matrix_is_rejected(self):
        with self.assertRaises(ValueError):
            self.policy.release_matrix({'include': [{'targets': [INTEL, REQUIRED[0]]}]},
                                       'push', 'refs/tags/v1.2.3')


class Consumers(unittest.TestCase):
    def test_channel_manifests_omit_intel_for_every_channel(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            assets = root / 'assets'
            assets.mkdir()
            for target in REQUIRED:
                archive(assets, target)
            stub = root / 'gh'
            stub.write_text("""#!/usr/bin/env -S python3 -I
import json, os, pathlib, shutil, sys
args = sys.argv[1:]
root = pathlib.Path(os.environ['TEST_ASSETS'])
if args[:2] == ['release', 'view']:
    print(json.dumps({'publishedAt': '2026-10-13T00:00:00Z', 'body': 'Release notes', 'isPrerelease': True, 'assets': [{'name': p.name} for p in root.iterdir()]}))
elif args[:2] == ['release', 'download']:
    shutil.copy(root / args[args.index('--pattern')+1], args[args.index('--dir')+1])
elif args[0] == 'api':
    print('HTTP/2.0 200 OK\\n\\n' + json.dumps({'id': 42, 'tag_name': 'v1.2.3'}))
elif args[:2] == ['release', 'edit']:
    pass
elif args[:2] == ['release', 'upload']:
    for value in args[3:args.index('--repo')]:
        shutil.copy(value, os.environ['TEST_MIRROR'])
else:
    raise SystemExit(99)
""")
            stub.chmod(0o755)
            mirror = root / 'mirror'
            mirror.mkdir()
            env = {**os.environ, 'PATH': str(root) + os.pathsep + os.environ['PATH'],
                   'TEST_ASSETS': str(assets), 'GITHUB_REPOSITORY': 'intent-hq/intentd',
                   'ASSET_REPO': 'intent-hq/intentd-releases', 'DEST_REPO': 'intent-hq/intentd-releases',
                   'DEST_GH_TOKEN': 'test-placeholder', 'TEST_MIRROR': str(mirror)}
            subprocess.run(['bash', str(ROOT / 'scripts/mirror-release-assets.sh'), 'v1.2.3'],
                           env=env, check=True, capture_output=True)
            self.assertEqual({p.name for p in mirror.iterdir()}, {p.name for p in assets.iterdir()})
            self.assertFalse(list(mirror.glob(f'*{INTEL}*')))
            for channel in ('alpha', 'beta', 'stable'):
                out = root / (channel + '.json')
                subprocess.run(['bash', str(ROOT / 'scripts/make-channel-manifest.sh'),
                                'v1.2.3', channel, str(out)], env=env, check=True, capture_output=True)
                manifest = json.loads(out.read_text())
                self.assertEqual(set(manifest['platforms']), set(REQUIRED))
                self.assertTrue(all('intentd-releases' in p['url'] for p in manifest['platforms'].values()))
            # The sitter's self-update manifest (sitter-latest/sitter.json):
            # channel "sitter", version without the sitter-v prefix, archive
            # URLs on the immutable mirror tag.
            out = root / 'sitter.json'
            subprocess.run(['bash', str(ROOT / 'scripts/make-channel-manifest.sh'),
                            'sitter-v1.2.3', 'sitter', str(out)], env=env, check=True, capture_output=True)
            manifest = json.loads(out.read_text())
            self.assertEqual((manifest['channel'], manifest['version'], manifest['tag']),
                             ('sitter', '1.2.3', 'sitter-v1.2.3'))
            self.assertEqual(set(manifest['platforms']), set(REQUIRED))
            self.assertTrue(all(p['url'].startswith('https://github.com/intent-hq/intentd-releases/releases/download/sitter-v1.2.3/')
                                for p in manifest['platforms'].values()))
            for tag, channel in (('v1.2.3', 'sitter'), ('sitter-v1.2.3', 'stable')):
                bad = subprocess.run(['bash', str(ROOT / 'scripts/make-channel-manifest.sh'),
                                      tag, channel, str(root / 'bad.json')], env=env, capture_output=True)
                self.assertNotEqual(bad.returncode, 0, (tag, channel))

    def test_fixed_sitter_retains_pair_and_installer_resolves_exact_intel(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            artifacts = root / 'artifacts'
            artifacts.mkdir()
            for target in REQUIRED:
                archive(artifacts, target)
            releases = root / 'releases'
            latest = releases / 'sitter-latest'
            latest.mkdir(parents=True)
            name = f'intentd-{INTEL}.tar.xz'
            old = latest / name
            payload = b'#!/bin/sh\necho "intentd-sitter 1.2.2"\n'
            with tarfile.open(old, 'w:xz') as tar:
                info = tarfile.TarInfo(f'intentd-{INTEL}/intentd')
                info.mode, info.size = 0o755, len(payload)
                tar.addfile(info, io.BytesIO(payload))
            checksum = old.with_name(name + '.sha256')
            checksum.write_text(hashlib.sha256(old.read_bytes()).hexdigest() + ' *' + name + '\n')
            old_pair = old.read_bytes(), checksum.read_bytes()
            scripts = root / 'scripts'
            scripts.mkdir()
            for name in PUBLISH_SCRIPTS:
                shutil.copy(ROOT / 'scripts' / name, scripts / name)
            bin_dir = root / 'bin'
            bin_dir.mkdir()
            stub = bin_dir / 'gh'
            stub.write_text("""#!/usr/bin/env -S python3 -I
import json, os, pathlib, shutil, sys
args = sys.argv[1:]
root = pathlib.Path(os.environ['TEST_RELEASES'])
if '--repo' in args and args[args.index('--repo')+1] == 'intent-hq/intentd-releases':
    root = root / 'mirror'
    root.mkdir(exist_ok=True)
if args[:2] == ['release', 'view']:
    dest = root / args[2]
    dest.mkdir(exist_ok=True)
    print(json.dumps({'publishedAt':'2026-10-13T00:00:00Z', 'body':'Notes', 'isPrerelease':False, 'assets': [{'name': p.name} for p in dest.iterdir()]}))
elif args[0] == 'api':
    if '--include' in args:
        print('HTTP/2.0 200 OK\\n\\n' + json.dumps({'id':42, 'tag_name':args[1].rsplit('/',1)[1]}))
    else:
        print(json.dumps({'id':42, 'draft':False, 'prerelease':False}))
elif args[:2] == ['release', 'edit']:
    pass
elif args[:2] == ['release', 'download']:
    if os.environ.get('FAIL_DOWNLOAD') == '1':
        raise SystemExit(1)
    shutil.copy(root / args[2] / args[args.index('--pattern')+1], args[args.index('--dir')+1])
elif args[:2] == ['release', 'delete-asset']:
    (root / args[2] / args[3]).unlink()
elif args[:2] == ['release', 'upload']:
    dest = root / args[2]
    dest.mkdir(exist_ok=True)
    for value in args[3:args.index('--repo')]:
        shutil.copy(value, dest)
else:
    raise SystemExit(99)
""")
            stub.chmod(0o755)
            curl = bin_dir / 'curl'
            curl.write_text("""#!/usr/bin/env -S python3 -I
import os, pathlib, shutil, sys
args = sys.argv[1:]
url = args[-1]
assert '/releases/download/sitter-latest/' in url
shutil.copy(pathlib.Path(os.environ['TEST_RELEASES']) / 'sitter-latest' / url.rsplit('/',1)[1], args[args.index('-o')+1])
""")
            curl.chmod(0o755)
            uname = bin_dir / 'uname'
            uname.write_text('#!/bin/sh\ncase "$1" in -s) echo Darwin;; -m) echo x86_64;; *) exit 99;; esac\n')
            uname.chmod(0o755)
            install_dir = root / 'installed'
            env = {**os.environ, 'PATH': os.pathsep.join((str(bin_dir), str(install_dir), os.environ['PATH'])),
                   'TEST_RELEASES': str(releases), 'GITHUB_REPOSITORY': 'intent-hq/intentd',
                   'TAG': 'sitter-v1.2.3', 'VERSION': '1.2.3', 'PRERELEASE': 'false',
                   'RELEASE_COMMIT': 'abc', 'INTENTD_INSTALL_DIR': str(install_dir),
                   'INTENTD_INSTALL_SERVICE': '0', 'INTENTD_CHANNEL': 'stable',
                   'RUNNER_TEMP': str(root)}
            jobs = yaml.safe_load((ROOT / '.github/workflows/release-sitter.yml').read_text())['jobs']
            for label in ('Create GitHub Release on the tag', 'Refresh sitter-latest release'):
                step = next(s for s in jobs['publish']['steps'] if s.get('name') == label)
                subprocess.run(['bash', '-e', '-c', step['run']], cwd=root, env=env, check=True, capture_output=True)
            self.assertEqual((old.read_bytes(), checksum.read_bytes()), old_pair)
            self.assertFalse(list((releases / 'sitter-v1.2.3').glob(f'*{INTEL}*')))
            manifest = json.loads((latest / 'sitter.json').read_text())
            self.assertEqual((manifest['channel'], manifest['version'], manifest['tag']),
                             ('sitter', '1.2.3', 'sitter-v1.2.3'))
            self.assertTrue(manifest['platforms'])
            for entry in manifest['platforms'].values():
                self.assertTrue(entry['url'].startswith(
                    'https://github.com/intent-hq/intentd/releases/download/sitter-v1.2.3/'), entry)
            installer = ['sh', str(ROOT / 'scripts/install.sh'), '--no-service']
            result = run_installer(installer, env)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual((install_dir / 'intentd').read_bytes(), payload)
            self.assertIn('1.2.2', result.stdout)
            # Interrupted versioned upload must disappear on an omitted rerun;
            # mixed rolling bytes/checksum must never be retained or mirrored.
            tagged = releases / 'sitter-v1.2.3'
            for state in ('valid', 'archive-only', 'checksum-only', 'mismatched', 'absent'):
                with self.subTest(remote_state=state):
                    for directory in (tagged, latest):
                        for path in directory.glob(f'*{INTEL}*'):
                            path.unlink()
                        if state in ('valid', 'archive-only', 'mismatched'):
                            (directory / old.name).write_bytes(old_pair[0] if state != 'mismatched' else b'interrupted new archive')
                        if state in ('valid', 'checksum-only', 'mismatched'):
                            (directory / checksum.name).write_bytes(old_pair[1])
                    for label in ('Create GitHub Release on the tag', 'Refresh sitter-latest release'):
                        step = next(s for s in jobs['publish']['steps'] if s.get('name') == label)
                        subprocess.run(['bash', '-e', '-c', step['run']], cwd=root, env=env, check=True, capture_output=True)
                    self.assertFalse(list(tagged.glob(f'*{INTEL}*')))
                    if state == 'valid':
                        self.assertEqual((old.read_bytes(), checksum.read_bytes()), old_pair)
                    else:
                        self.assertFalse(list(latest.glob(f'*{INTEL}*')))
                    for directory, label in ((tagged, 'Mirror versioned sitter release to intentd-releases'),
                                             (latest, 'Mirror sitter-latest release to intentd-releases')):
                        dest = releases / 'mirror' / directory.name
                        dest.mkdir(parents=True, exist_ok=True)
                        (dest / old.name).write_bytes(b'stale mirror archive')
                        (dest / checksum.name).write_bytes(old_pair[1])
                        mirror_step = next(s for s in jobs['mirror']['steps'] if s.get('name') == label)
                        mirror_env = {**env, 'DEST_REPO': 'intent-hq/intentd-releases',
                                      'DEST_GH_TOKEN': 'placeholder', 'PRUNE_STALE': mirror_step['env'].get('PRUNE_STALE', 'false')}
                        subprocess.run(['bash', str(ROOT / 'scripts/mirror-release-assets.sh'), directory.name],
                                       env=mirror_env, check=True, capture_output=True)
                        for path in directory.glob('intentd-*'):
                            self.assertEqual((dest / path.name).read_bytes(), path.read_bytes())
                        self.assertEqual({p.name for p in dest.glob(f'*{INTEL}*')},
                                         {p.name for p in directory.glob(f'*{INTEL}*')})
                    for directory in (tagged, latest):
                        for target in REQUIRED:
                            self.assertTrue(module('optional-intel-release').valid_archive(directory, target))
            # A first-ever release with no Intel must not install another arch.
            (install_dir / 'intentd').unlink()
            result = run_installer(installer, env)
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse((install_dir / 'intentd').exists())
            # A failed download must stop, leaving remote assets unchanged.
            old.write_bytes(old_pair[0])
            checksum.write_bytes(old_pair[1])
            step = next(s for s in jobs['publish']['steps'] if s.get('name') == 'Refresh sitter-latest release')
            failed = subprocess.run(['bash', '-e', '-c', step['run']], cwd=root,
                                    env={**env, 'FAIL_DOWNLOAD': '1'}, capture_output=True)
            self.assertNotEqual(failed.returncode, 0)
            self.assertEqual((old.read_bytes(), checksum.read_bytes()), old_pair)
            # A successful new Intel build replaces both files on both releases.
            current = archive(artifacts, INTEL)
            for label in ('Create GitHub Release on the tag', 'Refresh sitter-latest release'):
                step = next(s for s in jobs['publish']['steps'] if s.get('name') == label)
                subprocess.run(['bash', '-e', '-c', step['run']], cwd=root, env=env, check=True, capture_output=True)
            for directory in (tagged, latest):
                self.assertEqual((directory / current.name).read_bytes(), current.read_bytes())
                self.assertTrue(module('optional-intel-release').valid_archive(directory, INTEL))


INSTALLER_TEST = Consumers.test_fixed_sitter_retains_pair_and_installer_resolves_exact_intel.__qualname__


class Hermetic(unittest.TestCase):
    @unittest.skipUnless(hasattr(os, 'fork'), 'needs a POSIX pty')
    def test_installer_run_completes_under_a_controlling_terminal(self):
        """The installer test must finish when a terminal is attached.

        Saved workspace scripts are PTY-backed; there install.sh found
        /dev/tty and waited on its daemon-mode prompt for hours, while CI
        (no terminal) passed.
        """
        import pty
        pid, fd = pty.fork()
        if pid == 0:
            # A daemon mode inherited from the developer's shell would mask the bug.
            env = {k: v for k, v in os.environ.items() if k != 'INTENTD_DAEMON_MODE'}
            os.execve(sys.executable, [sys.executable, '-I', '-B', str(Path(__file__).resolve()), INSTALLER_TEST], env)
        output, deadline = b'', time.monotonic() + 120
        try:
            while time.monotonic() < deadline:
                ready, _, _ = select.select([fd], [], [], 1)
                if not ready:
                    continue
                try:
                    chunk = os.read(fd, 4096)
                except OSError:
                    break
                if not chunk:
                    break
                output += chunk
            else:
                self.fail('installer test hung under a terminal:\n' + output.decode(errors='replace')[-2000:])
        finally:
            # Never leave the child running (timeout, Ctrl-C, early EOF).
            reaped, status = os.waitpid(pid, os.WNOHANG)
            if not reaped:
                try:
                    os.killpg(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                _, status = os.waitpid(pid, 0)
            os.close(fd)
        text = output.decode(errors='replace')
        self.assertNotIn('Choose 1, 2 or 3', text)
        self.assertEqual(os.waitstatus_to_exitcode(status), 0, text[-2000:])


class Homebrew(unittest.TestCase):
    def test_missing_intel_preserves_truthful_arch_scoped_previous_version(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            for target in (*REQUIRED, INTEL):
                archive(root, target)
            old = root / 'old.rb'
            new = root / 'new.rb'
            script = str(ROOT / 'scripts/render-sitter-homebrew-formula.sh')
            subprocess.run(['bash', script, '1.2.3', str(root), str(old)], check=True)
            (root / f'intentd-{INTEL}.tar.xz').unlink()
            subprocess.run(['bash', script, '1.2.4', str(root), str(new), str(old)], check=True)
            text = new.read_text()
            mac = text.split('  on_linux do')[0]
            self.assertIn('sitter-v1.2.3/intentd-x86_64-apple-darwin.tar.xz', mac)
            self.assertIn('      version "1.2.3"', mac)
            self.assertIn('sitter-v1.2.4/intentd-aarch64-apple-darwin.tar.xz', mac)
            self.assertNotIn('sitter-v1.2.4/intentd-x86_64-apple-darwin.tar.xz', text)
            # A second omission must keep the scoped version, not the global one.
            newer = root / 'newer.rb'
            subprocess.run(['bash', script, '1.2.5', str(root), str(newer), str(new)], check=True)
            self.assertIn('      version "1.2.3"', newer.read_text())

    def test_first_release_without_intel_has_no_dangling_mac_intel_url(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            for target in REQUIRED:
                archive(root, target)
            output = root / 'formula.rb'
            subprocess.run(['bash', str(ROOT / 'scripts/render-sitter-homebrew-formula.sh'),
                            '1.2.3', str(root), str(output)], check=True)
            self.assertNotIn(INTEL, output.read_text())
            self.assertIn('x86_64-unknown-linux-musl', output.read_text())

    def test_publish_homebrew_workflow_handles_advisory_style_check(self):
        jobs = yaml.safe_load((ROOT / '.github/workflows/release-sitter.yml').read_text())['jobs']
        steps = {s.get('name'): s for s in jobs['publish-homebrew']['steps']}
        validate_step = steps['Validate complete platform archives']
        render_step = steps['Render formula']
        style_step = steps['Style-check rendered formula (advisory)']
        push_step = steps['Commit and push formula']
        self.assertIs(style_step.get('continue-on-error'), True)

        scenarios = [
            ('read-only-prefix', True, False),
            ('repository-lookup-failure', True, False),
            ('copy-failure', True, False),
            ('style-offenses', True, True),
            ('style-clean', False, True),
        ]
        if not Path('/home/linuxbrew/.linuxbrew/bin/brew').exists():
            scenarios.append(('brew-absent', True, False))

        for mode, expect_warning, expect_style_called in scenarios:
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                (root / 'scripts').symlink_to(ROOT / 'scripts')
                artifacts = root / 'artifacts'
                artifacts.mkdir()
                for target in (*REQUIRED, INTEL):
                    archive(artifacts, target)

                git_env = {**os.environ, 'GIT_CONFIG_GLOBAL': '/dev/null', 'GIT_CONFIG_SYSTEM': '/dev/null'}
                remote = root / 'remote.git'
                subprocess.run(['git', 'init', '--bare', '-b', 'main', str(remote)],
                               env=git_env, check=True, capture_output=True)
                tap = root / 'tap'
                subprocess.run(['git', 'clone', str(remote), str(tap)],
                               env=git_env, check=True, capture_output=True)
                (tap / 'Formula').mkdir()
                subprocess.run(['bash', str(ROOT / 'scripts/render-sitter-homebrew-formula.sh'),
                                '1.2.3', str(artifacts), str(tap / 'Formula/intentd.rb')],
                               env=git_env, check=True, capture_output=True)
                for git_cmd in (
                    ['git', 'config', 'user.name', 'test'],
                    ['git', 'config', 'user.email', 'test@example.com'],
                    ['git', 'add', 'Formula/intentd.rb'],
                    ['git', 'commit', '-m', 'intentd 1.2.3'],
                    ['git', 'push', '-u', 'origin', 'main'],
                ):
                    subprocess.run(git_cmd, cwd=tap, env=git_env, check=True, capture_output=True)

                scratch_tap = root / 'scratch-tap'
                style_marker = root / 'style-called'
                env = {**git_env, 'VERSION': '1.2.4'}
                if mode == 'brew-absent':
                    env['PATH'] = os.pathsep.join(
                        d for d in os.environ.get('PATH', '').split(os.pathsep)
                        if d and not (Path(d) / 'brew').exists()
                    )
                else:
                    bin_dir = root / 'bin'
                    bin_dir.mkdir()
                    brew = bin_dir / 'brew'
                    brew.write_text(
                        f'#!/usr/bin/env bash\n'
                        f'set -euo pipefail\n'
                        f'mode="{mode}"\n'
                        f'case "$1" in\n'
                        f'  tap-new)\n'
                        f'    if [ "$mode" = "read-only-prefix" ]; then\n'
                        f'      echo "Error: Permission denied @ dir_s_mkdir - /home/linuxbrew/.linuxbrew/Homebrew/Library/Taps" >&2\n'
                        f'      exit 1\n'
                        f'    fi\n'
                        f'    if [ "$mode" != "copy-failure" ]; then\n'
                        f'      mkdir -p "{scratch_tap}/Formula"\n'
                        f'    fi\n'
                        f'    ;;\n'
                        f'  --repository)\n'
                        f'    if [ "$mode" = "repository-lookup-failure" ]; then\n'
                        f'      echo "Error: tap not found" >&2\n'
                        f'      exit 1\n'
                        f'    fi\n'
                        f'    echo "{scratch_tap}"\n'
                        f'    ;;\n'
                        f'  style)\n'
                        f'    test -f "{scratch_tap}/Formula/intentd.rb"\n'
                        f'    touch "{style_marker}"\n'
                        f'    if [ "$mode" = "style-offenses" ]; then\n'
                        f'      echo "1 offense detected" >&2\n'
                        f'      exit 1\n'
                        f'    fi\n'
                        f'    ;;\n'
                        f'  *)\n'
                        f'    echo "unexpected brew subcommand: $*" >&2\n'
                        f'    exit 2\n'
                        f'    ;;\n'
                        f'esac\n'
                    )
                    brew.chmod(0o755)
                    env['PATH'] = os.pathsep.join((str(bin_dir), os.environ['PATH']))

                for step in (validate_step, render_step):
                    subprocess.run(['bash', '-e', '-c', step['run']],
                                   cwd=root, env=env, check=True, capture_output=True, text=True)

                style_result = subprocess.run(['bash', '-e', '-c', style_step['run']],
                                              cwd=root, env=env, capture_output=True, text=True)
                self.assertEqual(style_result.returncode, 0, style_result.stdout + style_result.stderr)
                if expect_warning:
                    self.assertIn('::warning::', style_result.stdout)
                else:
                    self.assertNotIn('::warning::', style_result.stdout)
                self.assertEqual(style_marker.exists(), expect_style_called)

                subprocess.run(['bash', '-e', '-c', push_step['run']],
                               cwd=root, env=env, check=True, capture_output=True, text=True)

                pushed = subprocess.run(['git', '--git-dir', str(remote), 'show', 'main:Formula/intentd.rb'],
                                        env=git_env, check=True, capture_output=True, text=True).stdout
                self.assertEqual(pushed, (root / 'intentd.rb').read_text())
                self.assertIn('version "1.2.4"', pushed)
                subject = subprocess.run(['git', '--git-dir', str(remote), 'log', '-1', '--format=%s', 'main'],
                                         env=git_env, check=True, capture_output=True, text=True).stdout.strip()
                self.assertEqual(subject, 'intentd 1.2.4')


class Workflows(unittest.TestCase):
    def test_only_versioned_release_workflows_allow_intel(self):
        workflows = ROOT / '.github/workflows'
        for path in workflows.glob('*.yml'):
            workflow = yaml.safe_load(path.read_text())
            if path.stem in ('v-release', 'release-sitter'):
                events = workflow.get('on', workflow.get(True))
                self.assertEqual(set(events), {'pull_request', 'push'} if path.stem == 'v-release' else {'push'})
                self.assertEqual(set(events['push']), {'tags'})
                continue
            for job in workflow.get('jobs', {}).values():
                matrix = job.get('strategy', {}).get('matrix', {})
                if isinstance(matrix, dict):
                    for row in matrix.get('include', []):
                        self.assertNotEqual(row.get('target'), INTEL, path.name)
                        self.assertNotIn(INTEL, row.get('targets', []), path.name)
        for name, job_name in (('v-release', 'build-local-artifacts'), ('release-sitter', 'build')):
            job = yaml.safe_load((workflows / (name + '.yml')).read_text())['jobs'][job_name]
            upload = next(s for s in job['steps'] if s.get('uses', '').startswith('actions/upload-artifact@'))
            self.assertNotIn('if', upload)  # implicit success(), never upload failed builds

    def test_cache_matrix_excludes_intel(self):
        workflow = yaml.safe_load((ROOT / '.github/workflows/release-cache.yml').read_text())
        self.assertNotIn(INTEL, [row['target'] for row in workflow['jobs']['sitter']['strategy']['matrix']['include']])
        self.assertIn('optional-intel-release.py matrix', workflow['jobs']['plan']['steps'][-1]['run'])

    def test_optional_failure_does_not_relax_required_builds(self):
        dist = yaml.safe_load((ROOT / '.github/workflows/v-release.yml').read_text())['jobs']
        self.assertEqual(dist['build-local-artifacts']['continue-on-error'], '${{ matrix.optional }}')
        self.assertIn('optional-intel-release.py matrix', next(s['run'] for s in dist['plan']['steps'] if s.get('id') == 'plan'))
        for job in ('build-global-artifacts', 'host'):
            self.assertIn('optional-intel-release.py targets', '\n'.join(s.get('run', '') for s in dist[job]['steps']))
        sitter = yaml.safe_load((ROOT / '.github/workflows/release-sitter.yml').read_text())['jobs']
        self.assertEqual(sitter['build']['continue-on-error'], "${{ matrix.target == 'x86_64-apple-darwin' }}")
        self.assertIn('optional-intel-release.py targets', '\n'.join(s.get('run', '') for s in sitter['publish']['steps']))

    def test_customization_reapplies_and_is_idempotent(self):
        customize = module('configure-optional-intel-release')
        text = (ROOT / '.github/workflows/v-release.yml').read_text()
        self.assertEqual(customize.configure(text), text)
        self.assertEqual(customize.configure(customize.configure(text)), text)


if __name__ == '__main__':
    unittest.main()
