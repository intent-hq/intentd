#!/usr/bin/env python3
"""Exercise self-hosted cache selection and checksum verification without networking."""
import contextlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import io
import json
import os
import re
from pathlib import Path
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
import unittest.mock
from unittest.mock import patch
ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('cache', ROOT / 'scripts/setup-sccache.py')
cache = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cache)

# Values a runner image or a previous configuration may already carry.
INHERITED = {'SCCACHE_WEBDAV_ENDPOINT': 'https://inherited.example', 'SCCACHE_WEBDAV_TOKEN': 'inherited-secret',
             'SCCACHE_WEBDAV_KEY_PREFIX': 'inherited/prefix', 'SCCACHE_WEBDAV_USERNAME': 'inherited'}
SELF_HOSTED = {'INTENT_SCCACHE_ENDPOINT': 'https://cache.example.com', 'INTENT_SCCACHE_TOKEN': 'intent-secret'}


class Install(unittest.TestCase):
    def test_unset_switch_does_not_configure_wrapper(self):
        for env in ({}, INHERITED, {'INTENT_SCCACHE_TOKEN': 'intent-secret'}, {**SELF_HOSTED, 'INTENT_SCCACHE_ENDPOINT': ' '}):
            self.assertEqual(cache.select(env), ('uncached', None, {}))

    def test_corrupt_download_is_not_installed(self):
        def download(url, dest):
            Path(dest).write_bytes(b'corrupt archive')
        with tempfile.TemporaryDirectory() as temp, patch.object(cache, 'fetch', download):
            with self.assertRaisesRegex(RuntimeError, 'checksum mismatch'):
                cache.install(Path(temp))
            self.assertFalse((Path(temp)/'sccache').exists())

    def test_archive_uses_job_volume_instead_of_system_temp(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp) / 'job-cache'
            def download(url, dest):
                self.assertTrue(Path(dest).is_relative_to(directory.parent))
                Path(dest).write_bytes(b'corrupt archive')
            with patch.object(cache, 'fetch', download):
                with self.assertRaisesRegex(RuntimeError, 'checksum mismatch'):
                    cache.install(directory)

    def test_long_compilation_does_not_expire_server(self):
        with tempfile.TemporaryDirectory() as temp:
            env = {'RUNNER_TEMP': temp, 'GITHUB_PATH': temp + '/path',
                   'GITHUB_ENV': temp + '/env', **SELF_HOSTED}
            fake_sccache(temp, (0,))
            with patch.dict(cache.os.environ, env, clear=True), patch.object(cache, 'install', return_value=Path(temp)):
                cache.main()
            values = dict(line.split('=', 1) for line in Path(env['GITHUB_ENV']).read_text().splitlines())
            # sccache's idle clock counts requests, not active compiler time.
            self.assertEqual(values['SCCACHE_IDLE_TIMEOUT'], '0')
            self.assertGreater(int(values['SCCACHE_SERVER_PORT']), 0)

    def test_no_rust_cache_actions(self):
        for path in (ROOT/'.github').rglob('*.yml'):
            self.assertNotIn('Swatinem/rust-cache', path.read_text(), str(path))
            self.assertNotIn('mozilla-actions/sccache-action', path.read_text(), str(path))

def http_error(code):
    return cache.urllib.error.HTTPError('https://github.com/x', code, 'error', {}, None)


class Download(unittest.TestCase):
    """Bounded retry around the release download (intent-hq/intent#8613)."""

    def run_download(self, failures, delays=(1, 2, 3)):
        calls, sleeps = [], []
        def fetch(url, dest):
            calls.append(url)
            if failures:
                raise failures.pop(0)
            Path(dest).write_bytes(b'ok')
        with tempfile.TemporaryDirectory() as temp, patch.object(cache, 'fetch', fetch), \
                contextlib.redirect_stderr(io.StringIO()):
            dest = Path(temp) / 'archive'
            try:
                cache.download('https://github.com/x', dest, delays=delays, sleep=sleeps.append)
                return calls, sleeps, dest.read_bytes(), None
            except Exception as error:
                return calls, sleeps, None, error

    def test_gateway_timeout_is_retried(self):
        calls, sleeps, data, error = self.run_download([http_error(504), http_error(502)])
        self.assertIsNone(error)
        self.assertEqual((len(calls), sleeps, data), (3, [1, 2], b'ok'))

    def test_network_errors_and_timeouts_are_retried(self):
        failures = [cache.urllib.error.URLError('reset'), TimeoutError('timed out'), ConnectionResetError(),
                    ssl.SSLError('bad record mac'), http.client.IncompleteRead(b'')]
        calls, sleeps, data, error = self.run_download(failures, delays=(1,) * 5)
        self.assertIsNone(error)
        self.assertEqual((len(calls), data), (6, b'ok'))

    def test_client_errors_fail_without_retry(self):
        for code in (403, 404, 429):
            calls, sleeps, data, error = self.run_download([http_error(code)])
            self.assertEqual((len(calls), sleeps), (1, []), code)
            self.assertEqual(error.code, code)

    def test_retries_are_bounded_and_last_error_raised(self):
        calls, sleeps, data, error = self.run_download([http_error(504)] * 10)
        self.assertEqual((len(calls), sleeps), (4, [1, 2, 3]))
        self.assertEqual(error.code, 504)

    def test_non_network_errors_are_not_retried(self):
        for failure in (ValueError('bad'), PermissionError('read-only volume')):
            calls, sleeps, data, error = self.run_download([failure])
            self.assertEqual((len(calls), sleeps), (1, []))
            self.assertIs(error, failure)

    def test_install_survives_one_gateway_timeout(self):
        # The defect: install() made a single attempt, so one 504 failed the step.
        attempts = []
        def fetch(url, dest):
            attempts.append(url)
            if len(attempts) == 1:
                raise http_error(504)
            Path(dest).write_bytes(b'corrupt archive')
        with tempfile.TemporaryDirectory() as temp, patch.object(cache, 'fetch', fetch), \
                patch.object(time, 'sleep') as sleep, contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaisesRegex(RuntimeError, 'checksum mismatch'):
                cache.install(Path(temp))
        self.assertEqual(len(attempts), 2)
        sleep.assert_called_once_with(cache.RETRY_DELAYS[0])
        self.assertIn('/mozilla/sccache/releases/download/v', attempts[0])


def fake_sccache(directory, exits):
    """An sccache stand-in exiting with exits[n] on its nth call and logging each call's arguments and env."""
    binary = Path(directory) / 'sccache'
    binary.write_text('#!/bin/sh\n'
                      'n=$(wc -l < "$0.log" 2>/dev/null || echo 0)\n'
                      'echo "$* port=$SCCACHE_SERVER_PORT idle=$SCCACHE_IDLE_TIMEOUT '
                      'endpoint=$SCCACHE_WEBDAV_ENDPOINT wrapper=$RUSTC_WRAPPER '
                      'tmpdir=$TMPDIR temp=$TEMP tmp=$TMP uds=$SCCACHE_SERVER_UDS" >> "$0.log"\n'
                      f'set -- {" ".join(str(code) for code in exits)}\n'
                      'shift $((n < $# - 1 ? n : $# - 1)); exit "$1"\n')
    binary.chmod(0o755)
    return Path(str(binary) + '.log')


def run_main(env, exits=(0,), calls=None):
    with tempfile.TemporaryDirectory() as temp:
        env = {'RUNNER_TEMP': temp, 'GITHUB_PATH': temp + '/path', 'GITHUB_ENV': temp + '/env', **env}
        log = fake_sccache(temp, exits)
        out = io.StringIO()
        with patch.dict(cache.os.environ, env, clear=True), patch.object(cache, 'install', return_value=Path(temp)), \
                patch.object(cache, 'STARTUP_RETRY_DELAY', 0), contextlib.redirect_stdout(out):
            cache.main()
        if calls is not None:
            calls.extend(log.read_text().splitlines() if log.exists() else [])
        path = Path(env['GITHUB_ENV'])
        lines = path.read_text().splitlines() if path.exists() else []
        return dict(line.split('=', 1) for line in lines), out.getvalue()


class ServerStartup(unittest.TestCase):
    """A server that cannot start in sccache's fixed 10 s must not fail the build
    (intentd CI runs 42356371788 and 42358341904, cloudlands-fe merge_group run 42397918944)."""

    def test_server_is_started_with_the_job_configuration_before_any_compile(self):
        calls = []
        written, output = run_main(SELF_HOSTED, exits=(0,), calls=calls)
        self.assertEqual(written['RUSTC_WRAPPER'], 'sccache')
        self.assertEqual(len(calls), 1)
        # --show-stats would answer without ever starting a server.
        self.assertTrue(calls[0].startswith('--zero-stats '), calls[0])
        self.assertIn(f"port={written['SCCACHE_SERVER_PORT']} idle=0 endpoint=https://cache.example.com wrapper=",
                      calls[0])
        self.assertNotIn('wrapper=sccache', calls[0])
        self.assertNotIn('INTENT_SCCACHE_DISABLED', written)
        self.assertNotIn('::warning::', output)

    def test_unreachable_cache_compiles_uncached_instead_of_failing(self):
        calls = []
        written, output = run_main(SELF_HOSTED, exits=(2,), calls=calls)
        self.assertNotIn('RUSTC_WRAPPER', written)
        self.assertNotIn('CMAKE_C_COMPILER_LAUNCHER', written)
        self.assertNotIn('CMAKE_CXX_COMPILER_LAUNCHER', written)
        self.assertEqual(len(calls), cache.STARTUP_ATTEMPTS)
        self.assertIn('::warning::', output)
        self.assertIn('uncached', output)
        self.assertNotIn('intent-secret', output)
        # Cache-specific steps still see the backend; only compilation stops using it.
        self.assertEqual(written['SCCACHE_WEBDAV_ENDPOINT'], 'https://cache.example.com')
        # The monorepo's with-sccache.sh would otherwise re-export RUSTC_WRAPPER from the endpoint.
        self.assertEqual(written['INTENT_SCCACHE_DISABLED'], '1')

    def test_a_server_that_finishes_starting_late_is_kept(self):
        calls = []
        written, output = run_main(SELF_HOSTED, exits=(2, 0), calls=calls)
        self.assertEqual(written['RUSTC_WRAPPER'], 'sccache')
        self.assertEqual(len(calls), 2)
        self.assertNotIn('::warning::', output)

    def test_hung_or_missing_client_counts_as_a_failed_start(self):
        def hung(*args, **kwargs):
            raise cache.subprocess.TimeoutExpired(args[0], 1)
        for failure in (hung, FileNotFoundError('sccache')):
            with self.subTest(failure=failure):
                run = unittest.mock.Mock(side_effect=failure)
                self.assertFalse(cache.start_server(Path('sccache'), {}, run=run, delay=0))
                self.assertEqual(run.call_count, cache.STARTUP_ATTEMPTS)

    def test_uncached_configurations_never_start_a_server(self):
        for env in ({}, {'INTENT_SCCACHE_ENDPOINT': 'https://cache.example.com'}):
            with self.subTest(env=env):
                calls = []
                run_main(env, calls=calls)
                self.assertEqual(calls, [])

    def test_server_starts_with_durable_tmpdir_without_polluting_github_env(self):
        with tempfile.TemporaryDirectory() as durable:
            calls = []
            ephemeral = '/nonexistent/deleted-worktree/tmp'
            written, _ = run_main(
                {
                    **SELF_HOSTED,
                    'TMPDIR': ephemeral,
                    'TEMP': ephemeral,
                    'TMP': ephemeral,
                    'INTENT_SCCACHE_TMPDIR': durable,
                },
                exits=(0,),
                calls=calls,
            )
            self.assertEqual(len(calls), 1)
            self.assertIn(f'tmpdir={durable} temp={durable} tmp={durable}', calls[0])
            for key in ('TMPDIR', 'TEMP', 'TMP'):
                self.assertNotIn(key, written)

    @unittest.skipIf(os.name == 'nt', 'SCCACHE_SERVER_UDS is Unix-only')
    def test_inherited_server_uds_uses_isolated_per_job_socket(self):
        short_parent = '/tmp' if (os.path.isdir('/tmp') and os.access('/tmp', os.W_OK | os.X_OK)) else None
        for inherited_uds in ('/tmp/stale-shared-sccache.sock', ''):
            with self.subTest(inherited_uds=inherited_uds), \
                    tempfile.TemporaryDirectory(prefix='sc-uds-', dir=short_parent) as durable:
                calls = []
                written, _ = run_main(
                    {
                        **SELF_HOSTED,
                        'SCCACHE_SERVER_UDS': inherited_uds,
                        'INTENT_SCCACHE_TMPDIR': durable,
                    },
                    exits=(0,),
                    calls=calls,
                )
                uds = written.get('SCCACHE_SERVER_UDS', '')
                self.assertTrue(uds, written)
                self.assertNotEqual(uds, inherited_uds)
                self.assertTrue(Path(uds).is_relative_to(Path(durable)), uds)
                self.assertTrue(Path(uds).parent.is_dir(), uds)
                self.assertEqual(len(calls), 1)
                self.assertIn(f'uds={uds}', calls[0])
                self.assertNotIn('stale-shared-sccache.sock', calls[0])

    @unittest.skipIf(os.name == 'nt', 'SCCACHE_SERVER_UDS is Unix-only')
    def test_failed_start_cleans_up_per_job_uds_dir(self):
        short_parent = '/tmp' if (os.path.isdir('/tmp') and os.access('/tmp', os.W_OK | os.X_OK)) else None
        with tempfile.TemporaryDirectory(prefix='sc-uds-', dir=short_parent) as durable:
            written, _ = run_main(
                {
                    **SELF_HOSTED,
                    'SCCACHE_SERVER_UDS': '/tmp/stale-shared-sccache.sock',
                    'INTENT_SCCACHE_TMPDIR': durable,
                },
                exits=(2,),
            )
            uds = written.get('SCCACHE_SERVER_UDS', '')
            self.assertTrue(uds)
            self.assertFalse(Path(uds).parent.exists())

    @unittest.skipUnless(
        os.name != 'nt' and shutil.which('sccache') and shutil.which('rustc'),
        'real Unix sccache and rustc are required for the exported GITHUB_ENV UDS test',
    )
    def test_inherited_uds_exported_github_env_works_with_real_sccache(self):
        real_sccache = shutil.which('sccache')
        short_parent = '/tmp' if (os.path.isdir('/tmp') and os.access('/tmp', os.W_OK | os.X_OK)) else None

        class StubWebDAV(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                self.send_response(404)
                self.send_header('Content-Length', '0')
                self.end_headers()

            def do_PUT(self):
                length = int(self.headers.get('Content-Length', '0') or '0')
                if length:
                    self.rfile.read(length)
                self.send_response(201)
                self.send_header('Content-Length', '0')
                self.end_headers()

            def do_PROPFIND(self):
                body = (
                    f'<D:multistatus xmlns:D="DAV:"><D:response><D:href>{self.path}</D:href>'
                    '<D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype>'
                    '</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat>'
                    '</D:response></D:multistatus>'
                ).encode()
                self.send_response(207)
                self.send_header('Content-Type', 'application/xml')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_MKCOL(self):
                self.send_response(201)
                self.send_header('Content-Length', '0')
                self.end_headers()

        server = ThreadingHTTPServer(('127.0.0.1', 0), StubWebDAV)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        short_temp = tempfile.TemporaryDirectory(prefix='sc-ci-', dir=short_parent)
        short_root = Path(short_temp.name)
        durable_tmp = short_root / 'd'
        durable_tmp.mkdir()
        out_dir = short_root / 'out'
        out_dir.mkdir()
        empty_conf = short_root / 'empty.conf'
        empty_conf.write_text('', encoding='utf-8')
        src = short_root / 'p.rs'
        src.write_text('pub fn answer() -> i32 { 42 }\n', encoding='utf-8')

        base = {
            k: v for k, v in os.environ.items()
            if not k.startswith(('SCCACHE_', 'INTENT_SCCACHE_'))
        }
        inherited_env = {
            **base,
            'RUNNER_TEMP': str(short_root),
            'GITHUB_PATH': str(short_root / 'path'),
            'GITHUB_ENV': str(short_root / 'env'),
            'INTENT_SCCACHE_ENDPOINT': f'http://127.0.0.1:{server.server_port}',
            'INTENT_SCCACHE_TOKEN': 'test-token',
            'INTENT_SCCACHE_TMPDIR': str(durable_tmp),
            'SCCACHE_CONF': str(empty_conf),
            'SCCACHE_SERVER_UDS': str(short_root / 'stale-runner.sock'),
        }
        step_env = None
        try:
            out = io.StringIO()
            with patch.dict(cache.os.environ, inherited_env, clear=True), \
                    patch.object(cache, 'install', return_value=Path(real_sccache).parent), \
                    patch.object(cache, 'STARTUP_RETRY_DELAY', 0), \
                    contextlib.redirect_stdout(out):
                cache.main()
            written = dict(
                line.split('=', 1)
                for line in Path(inherited_env['GITHUB_ENV']).read_text(encoding='utf-8').splitlines()
            )
            self.assertEqual(written.get('RUSTC_WRAPPER'), 'sccache', out.getvalue())
            uds = written.get('SCCACHE_SERVER_UDS', '')
            self.assertTrue(uds and uds != inherited_env['SCCACHE_SERVER_UDS'], written)
            # Simulate GitHub Actions applying GITHUB_ENV on top of the inherited runner env.
            step_env = {**inherited_env, **written}
            compile_res = subprocess.run(
                [
                    real_sccache, 'rustc', '--crate-name', 'intentd_uds_ci_test',
                    '--crate-type=lib', '--emit=dep-info,metadata', str(src), '--out-dir', str(out_dir),
                ],
                env=step_env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(compile_res.returncode, 0, compile_res.stdout + compile_res.stderr)
        finally:
            if step_env is not None:
                subprocess.run(
                    [real_sccache, '--stop-server'],
                    env=step_env,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=10,
                    check=False,
                )
            server.shutdown()
            server.server_close()
            short_temp.cleanup()


class DownloadOutage(unittest.TestCase):
    """A release-download outage must leave the job uncached, not failed: the
    merge queue ejected intentd#3153 on GitHub 504s (runs 42464112397,
    42464451320, 42465984903) although no test failed."""

    def run_outage(self, error, env=SELF_HOSTED):
        attempts = []
        def fetch(url, dest):
            attempts.append(url)
            raise error
        with tempfile.TemporaryDirectory() as temp:
            env = {'RUNNER_TEMP': temp, 'GITHUB_PATH': temp + '/path', 'GITHUB_ENV': temp + '/env', **env}
            out = io.StringIO()
            with patch.dict(cache.os.environ, env, clear=True), patch.object(cache, 'fetch', fetch), \
                    patch.object(time, 'sleep'), contextlib.redirect_stdout(out), \
                    contextlib.redirect_stderr(io.StringIO()):
                cache.main()
            written = Path(env['GITHUB_ENV']).read_text().splitlines()
            self.assertFalse(Path(env['GITHUB_PATH']).exists())
            return dict(line.split('=', 1) for line in written), out.getvalue(), attempts

    def test_gateway_timeouts_after_retries_compile_uncached(self):
        written, output, attempts = self.run_outage(http_error(504))
        self.assertEqual(len(attempts), len(cache.RETRY_DELAYS) + 1)
        self.assertEqual(written, {'INTENT_SCCACHE_DISABLED': '1'})
        self.assertIn('::warning::', output)
        self.assertIn('uncached', output)
        self.assertNotIn('intent-secret', output)

    def test_network_outage_compiles_uncached(self):
        written, _, _ = self.run_outage(cache.urllib.error.URLError('connection refused'))
        self.assertEqual(written['INTENT_SCCACHE_DISABLED'], '1')

    def test_inherited_wrapper_and_endpoint_are_cleared(self):
        # A runner that already exports them would otherwise call a missing
        # sccache from cargo or run the managed smoke test against it.
        written, _, _ = self.run_outage(http_error(503), {**SELF_HOSTED, **INHERITED, 'RUSTC_WRAPPER': 'sccache'})
        self.assertEqual(written, {'RUSTC_WRAPPER': '', 'SCCACHE_WEBDAV_ENDPOINT': '',
                                   'INTENT_SCCACHE_DISABLED': '1'})

    def test_wrong_pin_still_fails(self):
        with self.assertRaises(cache.urllib.error.HTTPError):
            self.run_outage(http_error(404))

    def test_rejected_certificate_still_fails(self):
        error = cache.urllib.error.URLError(ssl.SSLCertVerificationError('certificate verify failed'))
        with self.assertRaises(cache.urllib.error.URLError):
            self.run_outage(error)

    def test_tampered_asset_still_fails(self):
        def fetch(url, dest):
            Path(dest).write_bytes(b'corrupt archive')
        with tempfile.TemporaryDirectory() as temp, patch.object(cache, 'fetch', fetch), \
                patch.dict(cache.os.environ, {'RUNNER_TEMP': temp, 'GITHUB_PATH': temp + '/path',
                                              'GITHUB_ENV': temp + '/env', **SELF_HOSTED}, clear=True):
            with self.assertRaisesRegex(RuntimeError, 'checksum mismatch'):
                cache.main()
            self.assertFalse(Path(temp, 'env').exists())


class CleanupOrder(unittest.TestCase):
    def test_runner_cleanup_runs_before_the_cache_server_starts(self):
        # setup-sccache.py leaves the job's server running, and the macOS
        # cleanup refuses to run beside any sccache process.
        checked = 0
        for path in sorted((ROOT/'.github/workflows').glob('*.yml')):
            for job in re.split(r'\n  [A-Za-z0-9_-]+:\n', path.read_text()):
                cleanup = job.find('scripts/macos-ci-cleanup.py --apply')
                setup = job.find('scripts/setup-sccache.py\n')
                if cleanup >= 0 and setup >= 0:
                    checked += 1
                    self.assertLess(cleanup, setup, path.name)
        self.assertGreaterEqual(checked, 2)


class SelfHostedCache(unittest.TestCase):
    def test_endpoint_and_token_select_self_hosted(self):
        value = cache.configuration(SELF_HOSTED)
        self.assertEqual(value, {'SCCACHE_WEBDAV_ENDPOINT': 'https://cache.example.com',
                                 'SCCACHE_WEBDAV_TOKEN': 'intent-secret', 'SCCACHE_WEBDAV_RW_MODE': 'READ_WRITE',
                                 'RUSTC_WRAPPER': 'sccache', 'CARGO_INCREMENTAL': '0', 'SCCACHE_GHA_ENABLED': 'false',
                                 'CMAKE_C_COMPILER_LAUNCHER': 'sccache', 'CMAKE_CXX_COMPILER_LAUNCHER': 'sccache'})

    def test_inherited_values_are_overwritten(self):
        env = {**INHERITED, **SELF_HOSTED}
        value = cache.configuration(env)
        self.assertEqual(value['SCCACHE_WEBDAV_ENDPOINT'], 'https://cache.example.com')
        self.assertEqual(value['SCCACHE_WEBDAV_TOKEN'], 'intent-secret')
        self.assertEqual(value['SCCACHE_WEBDAV_KEY_PREFIX'], '')
        self.assertEqual(value['SCCACHE_WEBDAV_USERNAME'], '')
        self.assertNotIn('SCCACHE_WEBDAV_PASSWORD', value)

    def test_read_only_mode(self):
        value = cache.configuration({**SELF_HOSTED, 'INTENT_SCCACHE_MODE': 'read_only'})
        self.assertEqual(value['SCCACHE_WEBDAV_RW_MODE'], 'READ_ONLY')

    def test_empty_mode_defaults_to_read_write(self):
        value = cache.configuration({**SELF_HOSTED, 'INTENT_SCCACHE_MODE': ''})
        self.assertEqual(value['SCCACHE_WEBDAV_RW_MODE'], 'READ_WRITE')

    def test_invalid_mode_is_rejected(self):
        with self.assertRaisesRegex(ValueError, 'READ_WRITE or READ_ONLY'):
            cache.configuration({**SELF_HOSTED, 'INTENT_SCCACHE_MODE': 'WRITE'})

    def test_missing_token_builds_uncached_without_inherited_fallback(self):
        # Fork pull requests get the variable but no secrets; inherited values
        # must not be reused against the self-hosted endpoint.
        for token in ('', None):
            env = {**INHERITED, 'INTENT_SCCACHE_ENDPOINT': 'https://cache.example.com'}
            if token is not None:
                env['INTENT_SCCACHE_TOKEN'] = token
            self.assertEqual(cache.select(env), ('uncached-self-hosted', None, {}))

    def test_inherited_token_never_reaches_self_hosted_endpoint(self):
        for env in ({**INHERITED, **SELF_HOSTED}, {**INHERITED, 'INTENT_SCCACHE_ENDPOINT': 'https://cache.example.com'}):
            written, output = run_main(env)
            self.assertNotIn('inherited-secret', ''.join(written.values()))
            self.assertNotIn('inherited-secret', output)

    def test_endpoint_must_be_https(self):
        for endpoint in ('http://cache.example.com', 'cache.example.com', 'https://'):
            with self.assertRaisesRegex(ValueError, 'https'):
                cache.configuration({**SELF_HOSTED, 'INTENT_SCCACHE_ENDPOINT': endpoint})
        self.assertIn('SCCACHE_WEBDAV_ENDPOINT', cache.configuration({**SELF_HOSTED, 'INTENT_SCCACHE_ENDPOINT': 'http://127.0.0.1:8080'}))

    def test_main_reports_backend_and_mode_without_token(self):
        written, output = run_main({**INHERITED, **SELF_HOSTED, 'INTENT_SCCACHE_MODE': 'READ_ONLY'})
        self.assertEqual(written['SCCACHE_WEBDAV_ENDPOINT'], 'https://cache.example.com')
        self.assertEqual(written['SCCACHE_WEBDAV_RW_MODE'], 'READ_ONLY')
        self.assertIn('self-hosted sccache at cache.example.com (READ_ONLY)', output)
        self.assertNotIn('intent-secret', output)

    def test_main_reports_uncached_when_token_missing(self):
        written, output = run_main({**INHERITED, 'INTENT_SCCACHE_ENDPOINT': 'https://cache.example.com'})
        self.assertEqual(written, {})
        self.assertIn('INTENT_SCCACHE_TOKEN is empty', output)

    def test_unset_variable_builds_uncached(self):
        written, output = run_main(INHERITED)
        self.assertEqual(written, {})
        self.assertIn('INTENT_SCCACHE_ENDPOINT is not set', output)
        self.assertNotIn('inherited-secret', output)

    def test_no_depot_cache_path_remains(self):
        self.assertNotIn('depot', (ROOT/'scripts/setup-sccache.py').read_text().lower())
        for path in (ROOT/'.github').rglob('*.yml'):
            self.assertNotIn('DEPOT_SCCACHE_TOKEN', path.read_text(), str(path))
            self.assertNotIn('setup-depot-sccache', path.read_text(), str(path))

    def test_workflows_pass_self_hosted_inputs(self):
        # Every setup step must receive the switch, token and mode, or the
        # self-hosted cache silently stays off for that job. The mode always
        # comes from the variable (unset means READ_WRITE): every job that
        # receives secrets writes, and fork pull requests get no token.
        steps = 0
        for path in (ROOT/'.github').rglob('*.yml'):
            text = path.read_text()
            for match in re.finditer(r'\n(\s*)- name:[^\n]*\n((?:\1  [^\n]*\n)*?)\1  run: python3? (?:-I -B )?scripts/setup-sccache\.py', text):
                steps += 1
                block = match.group(2)
                for line in ('INTENT_SCCACHE_ENDPOINT: ${{ vars.INTENT_SCCACHE_ENDPOINT }}',
                             'INTENT_SCCACHE_TOKEN: ${{ secrets.INTENT_SCCACHE_TOKEN }}',
                             'INTENT_SCCACHE_MODE: ${{ vars.INTENT_SCCACHE_MODE }}'):
                    self.assertIn(line, block, str(path))
                self.assertNotIn('READ_ONLY', block, str(path))
            self.assertEqual(text.count('setup-sccache.py\n') - text.count('- scripts/setup-sccache.py\n')
                             - text.count('python3 -B scripts/test-setup-sccache.py\n'),
                             len(re.findall(r'run: python3? (?:-I -B )?scripts/setup-sccache\.py', text)), str(path))
        self.assertGreater(steps, 0)
        # Reusable workflows called with inherited secrets declare the optional token.
        for name in ('cache-smoke.yml', 'windows-prune.yml'):
            reusable = (ROOT/'.github/workflows'/name).read_text()
            self.assertIn('      INTENT_SCCACHE_TOKEN:\n        required: false', reusable, name)


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


FAKE_LOCAL_SCCACHE = textwrap.dedent('''\
    #!{python}
    import json
    import os
    from pathlib import Path
    import socket
    import subprocess
    import sys
    import tempfile
    import time

    PORT = int(os.environ.get("SCCACHE_SERVER_PORT", "4226"))
    LOG = Path(os.environ["FAKE_SCCACHE_LOG"])
    PID_FILE = Path(os.environ["FAKE_SCCACHE_PID_FILE"])
    FAIL_STATS_FILE = Path(os.environ["FAKE_SCCACHE_FAIL_STATS_FILE"])

    def log(event, **extra):
        with LOG.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps({{"event": event, **extra}}) + "\\n")

    def request(cmd):
        with socket.create_connection(("127.0.0.1", PORT), timeout=2.0) as conn:
            conn.sendall((cmd + "\\n").encode("utf-8"))
            data = b""
            while not data.endswith(b"\\n"):
                chunk = conn.recv(4096)
                if not chunk:
                    break
                data += chunk
            return data.decode("utf-8", "replace").strip()

    def serve():
        server_tmp = os.environ.get("TMPDIR") or "/tmp"
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.settimeout(60.0)
        sock.bind(("127.0.0.1", PORT))
        sock.listen(16)
        PID_FILE.write_text(str(os.getpid()), encoding="utf-8")
        log(
            "server_started",
            pid=os.getpid(),
            tmpdir=os.environ.get("TMPDIR"),
            tmp=os.environ.get("TMP"),
            temp=os.environ.get("TEMP"),
        )
        try:
            while True:
                try:
                    conn, _ = sock.accept()
                except socket.timeout:
                    break
                with conn:
                    raw = b""
                    while not raw.endswith(b"\\n"):
                        chunk = conn.recv(4096)
                        if not chunk:
                            break
                        raw += chunk
                    cmd = raw.decode("utf-8", "replace").strip()
                    if cmd == "STATS":
                        conn.sendall(b"ERR stats failed\\n" if FAIL_STATS_FILE.exists() else b"OK\\n")
                    elif cmd == "STOP":
                        stop_delay = float(os.environ.get("FAKE_SCCACHE_STOP_DELAY", "0") or "0")
                        if stop_delay > 0:
                            time.sleep(stop_delay)
                        conn.sendall(b"OK\\n")
                        break
                    elif cmd == "COMPILE":
                        if not (os.path.isdir(server_tmp) and os.access(server_tmp, os.W_OK | os.X_OK)):
                            conn.sendall(
                                f"ERR 254 sccache: error: Failed to create temp dir: No such file or directory (os error 2) at path \\"{{server_tmp}}/sccacheXXXXXX\\"\\n".encode("utf-8")
                            )
                        else:
                            with tempfile.TemporaryDirectory(prefix="sccache", dir=server_tmp):
                                pass
                            conn.sendall(b"OK\\n")
                    else:
                        conn.sendall(b"OK\\n")
        finally:
            sock.close()
            try:
                if PID_FILE.exists() and PID_FILE.read_text(encoding="utf-8").strip() == str(os.getpid()):
                    PID_FILE.unlink()
            except OSError:
                pass

    def start_daemon():
        try:
            request("STATS")
            sys.stderr.write("sccache: error: Server startup failed: Address in use\\n")
            return 2
        except OSError:
            pass
        child_env = dict(os.environ)
        if child_env.get("FAKE_SCCACHE_HIDE_MARKER") == "1":
            child_env.pop("SCCACHE_START_SERVER", None)
        else:
            child_env["SCCACHE_START_SERVER"] = "1"
        subprocess.Popen(
            [sys.executable, __file__, "--internal-serve"],
            env=child_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", PORT), timeout=0.2):
                    return 0
            except OSError:
                time.sleep(0.02)
        return 2

    def main():
        args = sys.argv[1:]
        if args == ["--internal-serve"]:
            serve()
            return 0
        if args == ["--start-server"]:
            return start_daemon()
        if args == ["--stop-server"]:
            try:
                resp = request("STOP")
            except OSError:
                return 2
            log("server_stopped", response=resp)
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                try:
                    with socket.create_connection(("127.0.0.1", PORT), timeout=0.1):
                        time.sleep(0.02)
                except OSError:
                    break
            return 0
        if args[:1] == ["--show-stats"]:
            try:
                resp = request("STATS")
            except OSError:
                return 0
            return 0 if resp == "OK" else 2
        try:
            resp = request("COMPILE")
        except OSError:
            rc = start_daemon()
            if rc != 0:
                return rc
            resp = request("COMPILE")
        log("compile", response=resp, cwd=os.getcwd(), tmpdir=os.environ.get("TMPDIR"))
        if resp == "OK":
            return 0
        parts = resp.split(" ", 2)
        code = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else 254
        sys.stderr.write((parts[2] if len(parts) >= 3 else resp) + "\\n")
        return code

    if __name__ == "__main__":
        raise SystemExit(main())
''')


class LocalServerGuard(unittest.TestCase):
    """`setup-sccache.py --ensure-local-server` protects standalone intentd dev scripts."""

    def setUp(self):
        tmp_parent = '/tmp' if (os.path.isdir('/tmp') and os.access('/tmp', os.W_OK | os.X_OK)) else None
        self.temp_obj = tempfile.TemporaryDirectory(prefix='test-intentd-sccache-', dir=tmp_parent)
        self.root = Path(self.temp_obj.name)
        self.bin = self.root / 'bin'
        self.bin.mkdir()
        self.home = self.root / 'home'
        self.home.mkdir()
        self.durable_tmp = self.root / 'd'
        self.durable_tmp.mkdir()
        self.port = free_port()
        self.log = self.root / 'fake-sccache.jsonl'
        self.pid_file = self.root / 'fake-sccache.pid'
        self.fail_stats_file = self.root / 'fail-stats'

        self.sccache = self.bin / 'sccache'
        self.sccache.write_text(FAKE_LOCAL_SCCACHE.format(python=sys.executable), encoding='utf-8')
        self.sccache.chmod(0o755)
        self.rustc = self.bin / 'rustc'
        self.rustc.write_text('#!/bin/sh\nexit 0\n', encoding='utf-8')
        self.rustc.chmod(0o755)

        # LIFO addCleanup: stop fake server before removing temp files.
        self.addCleanup(self.temp_obj.cleanup)
        self.addCleanup(self._cleanup_server)

    def _cleanup_server(self):
        if self.pid_file.exists():
            try:
                os.kill(int(self.pid_file.read_text(encoding='utf-8').strip()), signal.SIGTERM)
            except (OSError, ValueError):
                pass
        try:
            subprocess.run(
                [str(self.sccache), '--stop-server'],
                env=self.base_env(),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=5,
                check=False,
            )
        except (OSError, subprocess.SubprocessError):
            pass

    def base_env(self, worktree_tmp=None, **overrides):
        env = {
            k: v for k, v in os.environ.items()
            if not k.startswith(('SCCACHE_', 'INTENT_SCCACHE_', 'RUSTC_WRAPPER', 'CARGO_BUILD_RUSTC_WRAPPER',
                                 'CARGO_HOME', 'CMAKE_C_COMPILER_LAUNCHER', 'CMAKE_CXX_COMPILER_LAUNCHER'))
        }
        env.update(
            HOME=str(self.home),
            PATH=f'{self.bin}{os.pathsep}{os.environ.get("PATH", "")}',
            SCCACHE_SERVER_PORT=str(self.port),
            INTENT_SCCACHE_TMPDIR=str(self.durable_tmp),
            FAKE_SCCACHE_LOG=str(self.log),
            FAKE_SCCACHE_PID_FILE=str(self.pid_file),
            FAKE_SCCACHE_FAIL_STATS_FILE=str(self.fail_stats_file),
        )
        if worktree_tmp is not None:
            env['TMPDIR'] = str(worktree_tmp)
            env['TEMP'] = str(worktree_tmp)
            env['TMP'] = str(worktree_tmp)
        env.update(overrides)
        return env

    def read_events(self):
        if not self.log.exists():
            return []
        return [json.loads(line) for line in self.log.read_text(encoding='utf-8').splitlines() if line.strip()]

    def run_guard(self, env, cwd=None):
        cmd = [sys.executable, '-S', '-B', str(ROOT / 'scripts/setup-sccache.py'), '--ensure-local-server']
        if cwd is not None:
            cmd.extend(['--cwd', str(cwd)])
        return subprocess.run(cmd, env=env, cwd=self.root, capture_output=True, text=True, check=False)

    def test_starts_server_with_durable_tmpdir(self):
        wt_tmp = self.root / 'wt1'
        wt_tmp.mkdir()
        res = self.run_guard(self.base_env(worktree_tmp=wt_tmp, RUSTC_WRAPPER='sccache'))
        self.assertEqual(res.returncode, 0, res.stderr)
        starts = [e for e in self.read_events() if e['event'] == 'server_started']
        self.assertEqual(len(starts), 1, starts)
        self.assertEqual(starts[0]['tmpdir'], str(self.durable_tmp))
        shutil.rmtree(wt_tmp)
        follow = subprocess.run([str(self.sccache), 'rustc', '--emit=dep-info'],
                                env=self.base_env(), capture_output=True, text=True, check=False)
        self.assertEqual(follow.returncode, 0, follow.stderr)

    def test_concurrent_recovery_restarts_poisoned_server_once(self):
        old_tmp = self.root / 'dead-wt'
        old_tmp.mkdir()
        self.assertEqual(
            subprocess.run([str(self.sccache), '--start-server'],
                           env=self.base_env(worktree_tmp=old_tmp, FAKE_SCCACHE_STOP_DELAY='0.2'),
                           capture_output=True, text=True, check=False).returncode,
            0,
        )
        shutil.rmtree(old_tmp)

        new_tmp = self.root / 'live-wt'
        new_tmp.mkdir()
        env = self.base_env(worktree_tmp=new_tmp, RUSTC_WRAPPER='sccache')
        procs = [
            subprocess.Popen(
                [sys.executable, '-S', '-B', str(ROOT / 'scripts/setup-sccache.py'),
                 '--ensure-local-server', '--cwd', str(self.root)],
                env=env, cwd=self.root, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            for _ in range(4)
        ]
        for proc in procs:
            out, err = proc.communicate(timeout=30)
            self.assertEqual(proc.returncode, 0, f'out={out!r} err={err!r}')
        starts = [e for e in self.read_events() if e['event'] == 'server_started']
        stops = [e for e in self.read_events() if e['event'] == 'server_stopped']
        self.assertEqual(len(starts), 2, starts)
        self.assertEqual(len(stops), 1, stops)
        self.assertEqual(starts[1]['tmpdir'], str(self.durable_tmp))

    def test_health_probe_uses_durable_tmpdir_and_cwd_and_recovers(self):
        probe_dir = self.root / 'probe-cwd'
        probe_dir.mkdir()
        old_tmp = self.root / 'dead-probe-wt'
        old_tmp.mkdir()
        self.assertEqual(
            subprocess.run([str(self.sccache), '--start-server'],
                           env=self.base_env(worktree_tmp=old_tmp, FAKE_SCCACHE_HIDE_MARKER='1'),
                           capture_output=True, text=True, check=False).returncode,
            0,
        )
        shutil.rmtree(old_tmp)

        wt_tmp = self.root / 'wt2'
        wt_tmp.mkdir()
        res = self.run_guard(self.base_env(worktree_tmp=wt_tmp, RUSTC_WRAPPER='sccache'), cwd=probe_dir)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn('restarting sccache server', res.stderr)
        compiles = [e for e in self.read_events() if e['event'] == 'compile']
        self.assertEqual(len(compiles), 1, compiles)
        self.assertEqual(compiles[0]['tmpdir'], str(self.durable_tmp))
        self.assertEqual(Path(compiles[0]['cwd']).resolve(), probe_dir.resolve())
        starts = [e for e in self.read_events() if e['event'] == 'server_started']
        self.assertEqual(len(starts), 2, starts)
        self.assertEqual(starts[1]['tmpdir'], str(self.durable_tmp))

    def test_cargo_config_and_explicit_disables(self):
        cfg_dir = self.home / '.cargo'
        cfg_dir.mkdir(parents=True)
        (cfg_dir / 'config.toml').write_text('[build]\nrustc-wrapper = "sccache"\n', encoding='utf-8')
        wt_tmp = self.root / 'wt3'
        wt_tmp.mkdir()

        res = self.run_guard(self.base_env(worktree_tmp=wt_tmp))
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(len([e for e in self.read_events() if e['event'] == 'server_started']), 1)

        self._cleanup_server()
        self.log.unlink(missing_ok=True)
        disabled_proj = self.root / 'disabled-proj'
        (disabled_proj / '.cargo').mkdir(parents=True)
        (disabled_proj / '.cargo' / 'config.toml').write_text('[build]\nrustc-wrapper = ""\n', encoding='utf-8')
        for overrides, cwd in (
            ({'RUSTC_WRAPPER': ''}, self.root),
            ({'RUSTC_WRAPPER': 'custom'}, self.root),
            ({'INTENT_SCCACHE_DISABLED': '1'}, self.root),
            ({'SCCACHE_WEBDAV_ENDPOINT': 'https://cache.example.com'}, disabled_proj),
        ):
            with self.subTest(overrides=overrides, cwd=cwd):
                skipped = self.run_guard(self.base_env(worktree_tmp=wt_tmp, **overrides), cwd=cwd)
                self.assertEqual(skipped.returncode, 0, skipped.stderr)
                self.assertEqual(self.read_events(), [])

    def test_dev_scripts_wire_ensure_local_server(self):
        # Split the manual-only wrapper's name so check-test-scripts-wired.py does
        # not treat this static assertion as a CI test harness running it.
        hermetic_wrapper = 'scripts/' + 'test' + '-without-provider-clis.sh'
        for rel in (
            'scripts/changed-tests.sh',
            'scripts/coverage-all.sh',
            'scripts/coverage-e2e.sh',
            hermetic_wrapper,
            'scripts/build-intent-passkey.sh',
        ):
            text = (ROOT / rel).read_text(encoding='utf-8')
            self.assertIn('setup-sccache.py" --ensure-local-server', text, rel)
        # The hermetic wrapper must run the guard before bwrap enters its mount/PID namespace.
        twpc = (ROOT / hermetic_wrapper).read_text(encoding='utf-8')
        self.assertLess(twpc.index('setup-sccache.py" --ensure-local-server'), twpc.index('bwrap "${args[@]}"'))
        # Coverage scripts must guard the daemon before `cargo install` compiles tools.
        for rel in ('scripts/coverage-all.sh', 'scripts/coverage-e2e.sh'):
            cov = (ROOT / rel).read_text(encoding='utf-8')
            self.assertLess(cov.index('setup-sccache.py" --ensure-local-server'), cov.index('cargo install'), rel)

    @unittest.skipUnless(
        shutil.which('sccache') and shutil.which('rustc'),
        'real sccache and rustc are required for the live daemon regression test',
    )
    def test_real_sccache_recovers_from_deleted_worktree_tmpdir(self):
        real_sccache = shutil.which('sccache')
        real_port = free_port()
        short_parent = '/tmp' if (os.path.isdir('/tmp') and os.access('/tmp', os.W_OK | os.X_OK)) else None
        short_temp = tempfile.TemporaryDirectory(prefix='sc-', dir=short_parent)
        short_root = Path(short_temp.name)
        old_tmp = short_root / 'o'
        old_tmp.mkdir()
        new_tmp = short_root / 'n'
        new_tmp.mkdir()
        durable_tmp = short_root / 'd'
        durable_tmp.mkdir()
        out_dir = short_root / 'out'
        out_dir.mkdir()
        empty_conf = short_root / 'empty.conf'
        empty_conf.write_text('', encoding='utf-8')
        src = short_root / 'p.rs'
        src.write_text('pub fn answer() -> i32 { 42 }\n', encoding='utf-8')

        def real_env(tmpdir):
            env = {
                k: v for k, v in os.environ.items()
                if not k.startswith(('SCCACHE_', 'INTENT_SCCACHE_'))
            }
            env.update(
                SCCACHE_CONF=str(empty_conf),
                SCCACHE_SERVER_PORT=str(real_port),
                SCCACHE_IDLE_TIMEOUT='30',
                SCCACHE_DIR=str(short_root / 'c'),
                INTENT_SCCACHE_TMPDIR=str(durable_tmp),
                TMPDIR=str(tmpdir),
                TEMP=str(tmpdir),
                TMP=str(tmpdir),
                RUSTC_WRAPPER=real_sccache,
            )
            return env

        compile_cmd = [
            real_sccache, 'rustc', '--crate-name', 'intentd_sccache_repro',
            '--crate-type=lib', '--emit=dep-info,metadata', str(src), '--out-dir', str(out_dir),
        ]
        try:
            start = subprocess.run([real_sccache, '--start-server'], env=real_env(old_tmp),
                                   capture_output=True, text=True, check=False)
            self.assertEqual(start.returncode, 0, start.stdout + start.stderr)
            shutil.rmtree(old_tmp)

            broken = subprocess.run(compile_cmd, env=real_env(new_tmp), capture_output=True, text=True, check=False)
            self.assertNotEqual(broken.returncode, 0)
            self.assertIn('Failed to create temp dir', broken.stderr)

            guard = subprocess.run(
                [sys.executable, '-S', '-B', str(ROOT / 'scripts/setup-sccache.py'),
                 '--ensure-local-server', '--cwd', str(short_root)],
                env=real_env(new_tmp), cwd=short_root, capture_output=True, text=True, check=False,
            )
            self.assertEqual(guard.returncode, 0, guard.stderr)
            self.assertIn('restarting sccache server', guard.stderr)

            shutil.rmtree(new_tmp)
            after_delete = subprocess.run(compile_cmd, env=real_env(durable_tmp),
                                          capture_output=True, text=True, check=False)
            self.assertEqual(after_delete.returncode, 0, after_delete.stdout + after_delete.stderr)
        finally:
            subprocess.run(
                [real_sccache, '--stop-server'],
                env=real_env(durable_tmp),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=10,
                check=False,
            )
            short_temp.cleanup()


if __name__ == '__main__':
    unittest.main()
