#!/usr/bin/env python3
"""Self-hosted compiler-cache and release warming contracts."""
from copy import deepcopy
from pathlib import Path
import os
import shutil
import subprocess
import tempfile
import tomllib
import unittest
import yaml

ROOT = Path(__file__).resolve().parents[1]
CACHE_RUN = 'python3 scripts/setup-sccache.py'


def workflow(name):
    return yaml.safe_load((ROOT / '.github/workflows' / name).read_text())


class ManagedCache(unittest.TestCase):
    def test_managed_smoke_skips_when_cache_is_switched_off(self):
        # No cache endpoint; keep the loader path so a setup-python interpreter still starts.
        env = {'PATH': '/usr/bin:/bin', **{k: v for k, v in os.environ.items() if k == 'LD_LIBRARY_PATH'}}
        for phase in ('populate', 'verify'):
            result = subprocess.run(['python3', '-I', '-B', 'scripts/test-release-cache-smoke.py', '--managed', '--phase', phase],
                                    cwd=ROOT, env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn('skipping the managed cache smoke test', result.stdout)

    def test_smoke_skips_only_when_setup_could_not_download_sccache(self):
        # setup-sccache.py marks a download outage with INTENT_SCCACHE_DISABLED=1
        # and puts no sccache on PATH; the smoke test must not fail the job then.
        with tempfile.TemporaryDirectory() as empty:
            base = {'PATH': empty + ':/usr/bin:/bin', **{k: v for k, v in os.environ.items() if k == 'LD_LIBRARY_PATH'}}
            if shutil.which('sccache', path=base['PATH']):
                self.skipTest('sccache is installed system-wide')
            for args in ([], ['--managed', '--phase', 'populate']):
                env = {**base, 'INTENT_SCCACHE_DISABLED': '1', 'SCCACHE_WEBDAV_ENDPOINT': 'https://cache.example.com'}
                result = subprocess.run(['python3', '-I', '-B', 'scripts/test-release-cache-smoke.py', *args],
                                        cwd=ROOT, env=env, capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn('skipping the compiler cache smoke test', result.stdout)
            result = subprocess.run(['python3', '-I', '-B', 'scripts/test-release-cache-smoke.py'],
                                    cwd=ROOT, env=base, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('sccache is required', result.stderr)

    def test_no_archive_backend_or_local_cache_limits(self):
        text = (ROOT / 'scripts/setup-sccache.py').read_text()
        for obsolete in ['actions/cache', 'SCCACHE_DIR', 'SCCACHE_CACHE_SIZE', 'SCCACHE_LOCAL_RW_MODE']:
            self.assertNotIn(obsolete, text)
        for name in ['release-cache.yml', 'release-plz.yml']:
            text = (ROOT / '.github/workflows' / name).read_text()
            self.assertNotIn('runner.temp }}/sccache', text)
            self.assertNotIn('release-cache-controls.py', text)

    def test_warming_is_build_only_and_reproducible(self):
        subprocess.run(['python3', '-I', '-B', 'scripts/configure-release-cache-producer.py', '--check'], cwd=ROOT, check=True)
        warm = workflow('release-cache.yml')
        self.assertEqual(warm['permissions'], {'contents': 'read'})
        self.assertNotIn('retention', warm['jobs'])
        self.assertEqual(warm['jobs']['runner-route']['uses'], './.github/workflows/runner-route.yml')
        for name, job in warm['jobs'].items():
            if name == 'runner-route':
                continue
            self.assertIn("github.ref == 'refs/heads/main'", job['if'])
            for step in job['steps']:
                self.assertNotIn('actions/cache/save', step.get('uses', ''))
        text = (ROOT / '.github/workflows/release-cache.yml').read_text()
        for forbidden in ['gh release', 'dist host', 'dist publish', 'git push', 'repository_dispatch']:
            self.assertNotIn(forbidden, text)

    def test_warming_skips_release_metadata_pushes(self):
        # release-plz version bumps touch Cargo.toml/Cargo.lock on every
        # release, but the tree was already warmed and the tag's release build
        # compiles the new versions itself; dispatch always warms.
        warm = workflow('release-cache.yml')
        plan = warm['jobs']['plan']
        classify = next(step for step in plan['steps'] if step.get('id') == 'release')
        self.assertEqual(classify['if'], "github.event_name == 'push'")
        self.assertEqual(classify['env'], {'BASE_SHA': '${{ github.event.before }}'})
        self.assertIn('./scripts/release-pr-fast-path.sh --exact-parent "$BASE_SHA" HEAD', classify['run'])
        self.assertIn('|| out="fast_path=false"', classify['run'])
        self.assertEqual(plan['outputs']['release_push'], '${{ steps.release.outputs.release_push }}')
        for name in ('daemon', 'sitter'):
            job = warm['jobs'][name]
            self.assertIn('plan', job['needs'])
            self.assertTrue(job['if'].endswith("&& needs.plan.outputs.release_push != 'true'"), name)
        # The classifier's output line maps onto release_push; a miss or an
        # unparseable result keeps warming.
        body = classify['run'].replace('git fetch --no-tags --depth=2 origin "$GITHUB_SHA" || true\n', '')
        for script, expected in (('echo fast_path=true', 'true'), ('echo fast_path=false', 'false'),
                                 ('exit 3', 'false'), ('echo nonsense', 'false')):
            with self.subTest(script=script), tempfile.TemporaryDirectory() as tmp:
                tmp = Path(tmp)
                (tmp / 'scripts').mkdir()
                fake = tmp / 'scripts' / 'release-pr-fast-path.sh'
                fake.write_text('#!/usr/bin/env bash\n' + script + '\n')
                fake.chmod(0o755)
                out = tmp / 'out'
                subprocess.run(['bash', '-e', '-o', 'pipefail', '-c', body], cwd=tmp, check=True,
                               env={'PATH': os.environ['PATH'], 'GITHUB_OUTPUT': str(out), 'BASE_SHA': 'a' * 40,
                                    **{k: v for k, v in os.environ.items() if k == 'LD_LIBRARY_PATH'}})
                self.assertEqual(out.read_text(), f'release_push={expected}\n')

    def test_release_and_warming_use_identical_setup_and_targets(self):
        source = yaml.safe_load((ROOT / '.github/dist-build-setup.yml').read_text())
        daemon = workflow('v-release.yml')['jobs']['build-local-artifacts']['steps']
        start = next(i for i, s in enumerate(daemon) if s.get('name') == source[0]['name'])
        self.assertEqual(daemon[start:start + len(source)], source)
        sitter = workflow('release-sitter.yml')['jobs']['build']
        warm = workflow('release-cache.yml')['jobs']
        expected = deepcopy(sitter['strategy'])
        expected['matrix']['include'] = [row for row in expected['matrix']['include']
                                        if row['target'] != 'x86_64-apple-darwin']
        self.assertEqual(expected, warm['sitter']['strategy'])
        self.assertIn('optional-intel-release.py matrix cache-plan.json --event cache --ref refs/heads/main',
                      warm['plan']['steps'][-1]['run'])
        targets = tomllib.loads((ROOT / 'dist-workspace.toml').read_text())['dist']['targets']
        self.assertEqual({row['target'] for row in sitter['strategy']['matrix']['include']}, set(targets))
        for steps in [source, sitter['steps'], warm['daemon']['steps'], warm['sitter']['steps']]:
            configured = [i for i, s in enumerate(steps) if s.get('run') == CACHE_RUN]
            self.assertEqual(len(configured), 1)
            provision = next(i for i, s in enumerate(steps) if s.get('name', '').startswith('Provision Rust'))
            self.assertLess(provision, configured[0])
            for i, step in enumerate(steps):
                if step.get('name') in ['Build artifacts', 'Build (cargo)', 'Build (cargo-zigbuild)', 'Build cache inputs']:
                    self.assertLess(configured[0], i)
                    self.assertNotIn('cache', step.get('if', ''))


class PullRequestReleaseBuild(unittest.TestCase):
    """release-build-check.yml: ci.yml's PR release legs (intentd#4046 broke the musl leg after merge)."""

    def test_pr_legs_build_exactly_like_the_warm_run(self):
        check = workflow('release-build-check.yml')
        warm = workflow('release-cache.yml')
        self.assertEqual(set(check['on']), {'workflow_call'})
        self.assertEqual(check['permissions'], {'contents': 'read'})
        self.assertEqual(check['jobs']['daemon']['steps'], warm['jobs']['daemon']['steps'])
        self.assertEqual(check['jobs']['daemon']['runs-on'], warm['jobs']['daemon']['runs-on'])
        self.assertEqual(check['jobs']['daemon']['if'], "needs.plan.outputs.native == 'true'")
        plan = check['jobs']['plan']
        for step in plan['steps'][plan['steps'].index(next(s for s in plan['steps'] if s.get('id') == 'classify')) + 1:]:
            self.assertEqual(step['if'], "steps.classify.outputs.native == 'true'")
        self.assertIn('native-build-inputs.py matrix pr-plan.json', plan['steps'][-1]['run'])
        text = (ROOT / '.github/workflows/release-build-check.yml').read_text()
        for forbidden in ['gh release', 'dist host', 'dist publish', 'git push', 'repository_dispatch', 'contents: write']:
            self.assertNotIn(forbidden, text)

    def test_warm_run_watches_every_native_input(self):
        import runpy
        native = runpy.run_path(str(ROOT / 'scripts/native-build-inputs.py'))['NATIVE_PATHS']
        paths = workflow('release-cache.yml')['on']['push']['paths']
        self.assertEqual([p for p in paths if p in native], native)

    def test_ci_calls_it_on_pull_requests(self):
        job = workflow('ci.yml')['jobs']['release-build']
        self.assertEqual(job['uses'], './.github/workflows/release-build-check.yml')
        self.assertNotIn('with', job)
        # HEAD^1 of refs/pull/N/merge is the base the PR merged onto.
        plan = workflow('release-build-check.yml')['jobs']['plan']
        checkout = next(s for s in plan['steps'] if s.get('uses', '').startswith('actions/checkout@'))
        self.assertEqual(checkout['with']['fetch-depth'], 2)
        self.assertEqual(job['permissions'], {'contents': 'read', 'actions': 'read'})
        self.assertEqual(set(job['secrets']), {'CI_QUEUE_READ_TOKEN', 'INTENT_SCCACHE_TOKEN'})

    def test_classifier_failure_runs_the_build(self):
        plan = workflow('release-build-check.yml')['jobs']['plan']
        body = next(s for s in plan['steps'] if s.get('id') == 'classify')['run']
        body = 'out=$(' + body.split('out=$(', 1)[1]
        for script, expected in (('echo native=false', 'false'), ('printf "native=true\\nreason=x\\n"', 'true'),
                                 ('exit 3', 'true'), ('echo nonsense', 'true'), ('echo native=false; exit 1', 'true')):
            with self.subTest(script=script), tempfile.TemporaryDirectory() as tmp:
                tmp = Path(tmp)
                (tmp / 'scripts').mkdir()
                (tmp / 'scripts' / 'native-build-inputs.py').write_text(
                    f'import subprocess, sys\nsys.exit(subprocess.run(["bash", "-c", {script!r}]).returncode)\n')
                out, summary = tmp / 'out', tmp / 'summary'
                subprocess.run(['bash', '-e', '-o', 'pipefail', '-c', body], cwd=tmp, check=True, capture_output=True,
                               env={'PATH': os.environ['PATH'], 'GITHUB_OUTPUT': str(out), 'GITHUB_STEP_SUMMARY': str(summary),
                                    **{k: v for k, v in os.environ.items() if k == 'LD_LIBRARY_PATH'}})
                self.assertEqual(out.read_text(), f'native={expected}\n')


if __name__ == '__main__':
    unittest.main()
