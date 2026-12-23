#!/usr/bin/env python3
"""Offline tests for scripts/cargo-deps-cache.py (key stability, filtering, round-trip, fail-soft)."""

import contextlib
import http.server
import importlib.util
import io
import os
from pathlib import Path
import subprocess
import tarfile
import threading
import tempfile
import tomllib
import unittest


ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("cargo_deps_cache", ROOT / "scripts/cargo-deps-cache.py")
cache = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cache)


def make_fixture_repo(base: Path, internal_version: str = "0.11.427", ext_version: str = "1.0.0") -> Path:
    (base / "crates" / "intent-services").mkdir(parents=True, exist_ok=True)
    (base / "crates" / "intent-store").mkdir(parents=True, exist_ok=True)
    (base / "crates" / "intentd").mkdir(parents=True, exist_ok=True)
    (base / ".cargo").mkdir(exist_ok=True)
    (base / "vendor" / "whisper-rs-sys").mkdir(parents=True, exist_ok=True)
    (base / "crates" / "intent-services" / "Cargo.toml").write_text(
        f'[package]\nname = "intent-services"\nversion = "{internal_version}"\n', encoding="utf-8"
    )
    (base / "crates" / "intent-store" / "Cargo.toml").write_text(
        f'[package]\nname = "intent-store"\nversion = "{internal_version}"\n', encoding="utf-8"
    )
    (base / "crates" / "intentd" / "Cargo.toml").write_text(
        f'[package]\nname = "intentd"\nversion = "{internal_version}"\n', encoding="utf-8"
    )
    (base / "rust-toolchain.toml").write_text('[toolchain]\nchannel = "1.96.0"\n', encoding="utf-8")
    (base / ".cargo" / "config.toml").write_text('[env]\nGGML_NATIVE = "OFF"\n', encoding="utf-8")
    (base / "vendor" / "whisper-rs-sys" / "build.rs").write_text("fn main() {}\n", encoding="utf-8")
    (base / "Cargo.lock").write_text(
        f'''version = 4

[[package]]
name = "intent-services"
version = "{internal_version}"

[[package]]
name = "intentd"
version = "{internal_version}"

[[package]]
name = "serde"
version = "{ext_version}"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "aaaa"
''',
        encoding="utf-8",
    )
    return base


class FakeWebDav:
    """In-memory Bearer-authenticated WebDAV endpoint on 127.0.0.1."""

    def __init__(self, token: str = "rw-secret", ro_token: str = "ro-secret"):
        self.token = token
        self.ro_token = ro_token
        self.store: dict[str, bytes] = {}
        self.requests: list[tuple[str, str]] = []
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def _check_auth(self, write: bool) -> bool:
                auth = self.headers.get("Authorization", "")
                if auth == f"Bearer {parent.token}":
                    return True
                if not write and auth == f"Bearer {parent.ro_token}":
                    return True
                self.send_response(403 if auth == f"Bearer {parent.ro_token}" else 401)
                self.end_headers()
                return False

            def do_HEAD(self):
                parent.requests.append(("HEAD", self.path))
                if not self._check_auth(write=False):
                    return
                if self.path in parent.store:
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(parent.store[self.path])))
                else:
                    self.send_response(404)
                self.end_headers()

            def do_GET(self):
                parent.requests.append(("GET", self.path))
                if not self._check_auth(write=False):
                    return
                data = parent.store.get(self.path)
                if data is None:
                    self.send_response(404)
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_MKCOL(self):
                parent.requests.append(("MKCOL", self.path))
                if not self._check_auth(write=True):
                    return
                self.send_response(201)
                self.end_headers()

            def do_PUT(self):
                parent.requests.append(("PUT", self.path))
                if not self._check_auth(write=True):
                    return
                length = int(self.headers.get("Content-Length", "0"))
                parent.store[self.path] = self.rfile.read(length)
                self.send_response(201)
                self.end_headers()

            def do_MOVE(self):
                parent.requests.append(("MOVE", self.path))
                if not self._check_auth(write=True):
                    return
                dest = self.headers.get("Destination", "")
                dst_path = "/" + dest.split("://", 1)[1].split("/", 1)[1]
                if self.path not in parent.store:
                    self.send_response(404)
                    self.end_headers()
                    return
                parent.store[dst_path] = parent.store.pop(self.path)
                self.send_response(204)
                self.end_headers()

            def do_DELETE(self):
                parent.requests.append(("DELETE", self.path))
                if not self._check_auth(write=True):
                    return
                parent.store.pop(self.path, None)
                self.send_response(204)
                self.end_headers()

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *args):
        self.server.shutdown()
        self.server.server_close()


class KeyStabilityTests(unittest.TestCase):
    def test_release_plz_internal_version_bump_keeps_same_key(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = make_fixture_repo(Path(tmp), internal_version="0.11.427", ext_version="1.0.0")
            env = {"CARGO_HOME": str(Path(tmp) / "cargo-home")}
            k1 = cache.compute_key(repo, "check-lint", "", "debug", repo / "target", env)
            make_fixture_repo(repo, internal_version="0.11.428", ext_version="1.0.0")
            k2 = cache.compute_key(repo, "check-lint", "", "debug", repo / "target", env)
            self.assertEqual(k1, k2)

    def test_external_crate_bump_or_vendor_edit_changes_key(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = make_fixture_repo(Path(tmp), internal_version="0.11.427", ext_version="1.0.0")
            env = {"CARGO_HOME": str(Path(tmp) / "cargo-home")}
            k1 = cache.compute_key(repo, "check-lint", "", "debug", repo / "target", env)
            make_fixture_repo(repo, internal_version="0.11.427", ext_version="1.0.1")
            k2 = cache.compute_key(repo, "check-lint", "", "debug", repo / "target", env)
            self.assertNotEqual(k1, k2)
            make_fixture_repo(repo, internal_version="0.11.427", ext_version="1.0.0")
            (repo / "vendor" / "whisper-rs-sys" / "build.rs").write_text("fn main() { /* edited */ }\n", encoding="utf-8")
            k3 = cache.compute_key(repo, "check-lint", "", "debug", repo / "target", env)
            self.assertNotEqual(k1, k3)


class ArtifactFilterAndRoundTripTests(unittest.TestCase):
    def test_workspace_crates_are_excluded_from_saved_archive(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = make_fixture_repo(Path(tmp))
            target_dir = repo / "target"
            for rel in (
                "debug/deps/libserde-0123456789abcdef.rlib",
                "debug/deps/libintent_services-0123456789abcdef.rlib",
                "debug/deps/intentd-0123456789abcdef",
                "debug/build/whisper-rs-sys-0123456789abcdef/out/libwhisper.a",
                "debug/build/intent-store-0123456789abcdef/output",
                "debug/.fingerprint/serde-0123456789abcdef/invoked.timestamp",
                "debug/.fingerprint/intent-services-0123456789abcdef/invoked.timestamp",
            ):
                p = target_dir / rel
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text("payload", encoding="utf-8")

            with FakeWebDav() as dav:
                env = {
                    "INTENT_SCCACHE_ENDPOINT": dav.url,
                    "INTENT_SCCACHE_TOKEN": dav.token,
                    "CARGO_HOME": str(Path(tmp) / "cargo-home"),
                }
                args = cache.parse_args(["save", "--flavor", "check-lint", "--profile", "debug", "--target-dir", str(target_dir)])
                out = io.StringIO()
                with contextlib.redirect_stdout(out):
                    self.assertEqual(cache.cmd_save(repo, args, env), 0)
                self.assertIn("saved ", out.getvalue())
                self.assertEqual(len(dav.store), 1)

                # Second save with identical key is a HEAD-only no-op.
                dav.requests.clear()
                out2 = io.StringIO()
                with contextlib.redirect_stdout(out2):
                    self.assertEqual(cache.cmd_save(repo, args, env), 0)
                self.assertIn("already cached", out2.getvalue())
                self.assertEqual([m for m, _ in dav.requests], ["HEAD"])

                # Wipe target_dir and restore.
                for p in sorted(target_dir.rglob("*"), reverse=True):
                    if p.is_file():
                        p.unlink()
                    else:
                        p.rmdir()
                rargs = cache.parse_args(["restore", "--flavor", "check-lint", "--profile", "debug", "--target-dir", str(target_dir)])
                out3 = io.StringIO()
                with contextlib.redirect_stdout(out3):
                    self.assertEqual(cache.cmd_restore(repo, rargs, env), 0)
                self.assertIn("restored ", out3.getvalue())
                self.assertTrue((target_dir / "debug/deps/libserde-0123456789abcdef.rlib").is_file())
                self.assertTrue((target_dir / "debug/build/whisper-rs-sys-0123456789abcdef/out/libwhisper.a").is_file())
                self.assertFalse((target_dir / "debug/deps/libintent_services-0123456789abcdef.rlib").exists())
                self.assertFalse((target_dir / "debug/deps/intentd-0123456789abcdef").exists())
                self.assertFalse((target_dir / "debug/build/intent-store-0123456789abcdef/output").exists())

    def test_read_only_mode_skips_save_and_missing_creds_fail_soft(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = make_fixture_repo(Path(tmp))
            args = cache.parse_args(["save", "--flavor", "check-lint"])
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(cache.cmd_save(repo, args, {}), 0)
            self.assertIn("skipping save", out.getvalue())

            with FakeWebDav() as dav:
                env = {
                    "INTENT_SCCACHE_ENDPOINT": dav.url,
                    "INTENT_SCCACHE_TOKEN": dav.ro_token,
                    "INTENT_SCCACHE_MODE": "READ_ONLY",
                }
                out2 = io.StringIO()
                with contextlib.redirect_stdout(out2):
                    self.assertEqual(cache.cmd_save(repo, args, env), 0)
                self.assertIn("READ_ONLY", out2.getvalue())
                self.assertEqual(dav.requests, [])

    def test_unreachable_server_fails_soft_without_leaking_token(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = make_fixture_repo(Path(tmp))
            env = {
                "INTENT_SCCACHE_ENDPOINT": "http://127.0.0.1:1",
                "INTENT_SCCACHE_TOKEN": "super-secret-token",
            }
            args = cache.parse_args(["restore", "--flavor", "check-lint"])
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                self.assertEqual(cache.cmd_restore(repo, args, env), 0)
            combined = out.getvalue() + err.getvalue()
            self.assertNotIn("super-secret-token", combined)

    def test_restore_normalizes_vendor_mtimes_even_on_cache_miss(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = make_fixture_repo(Path(tmp))
            called = []
            orig = cache.normalize_vendor_mtimes
            try:
                cache.normalize_vendor_mtimes = lambda r: called.append(r)
                with FakeWebDav() as dav:
                    env = {
                        "INTENT_SCCACHE_ENDPOINT": dav.url,
                        "INTENT_SCCACHE_TOKEN": dav.token,
                    }
                    args = cache.parse_args(["restore", "--flavor", "check-lint"])
                    out = io.StringIO()
                    with contextlib.redirect_stdout(out):
                        self.assertEqual(cache.cmd_restore(repo, args, env), 0)
                    self.assertIn("miss for ", out.getvalue())
                    self.assertEqual(called, [repo])
            finally:
                cache.normalize_vendor_mtimes = orig

    def test_zstd_archive_places_target_dir_before_file_list(self):
        calls = []
        orig = cache.run_pipeline
        try:
            def fake_pipeline(up, down, out_fh=None):
                calls.append((up, down))
                return 0, 0, b"", b"", b""
            cache.run_pipeline = fake_pipeline
            with tempfile.TemporaryDirectory() as tmp:
                tdir = Path(tmp) / "target"
                tdir.mkdir()
                dest = Path(tmp) / "deps.tar.zst"
                cache.make_archive(tdir, [Path("debug/deps/libserde-0123456789abcdef.rlib")], dest, use_zstd=True)
            self.assertEqual(len(calls), 1)
            tar_cmd = calls[0][0]
            self.assertLess(tar_cmd.index("-C"), tar_cmd.index("-T"), tar_cmd)
        finally:
            cache.run_pipeline = orig

    def test_zstd_round_trip_from_outside_target_dir(self):
        if not cache.has_zstd():
            self.skipTest("zstd/tar not installed on this host")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            caller_cwd = root / "repo"
            src_target = root / "target-src"
            dst_target = root / "target-dst"
            caller_cwd.mkdir()
            (src_target / "debug/deps").mkdir(parents=True)
            (src_target / "debug/deps/libserde-0123456789abcdef.rlib").write_bytes(b"zstd-serde")
            archive = root / "deps.tar.zst"
            prev_cwd = os.getcwd()
            try:
                os.chdir(caller_cwd)
                cache.make_archive(
                    src_target,
                    [Path("debug/deps/libserde-0123456789abcdef.rlib")],
                    archive,
                    use_zstd=True,
                )
                cache.extract_archive(archive, dst_target, use_zstd=True)
            finally:
                os.chdir(prev_cwd)
            self.assertEqual(
                (dst_target / "debug/deps/libserde-0123456789abcdef.rlib").read_bytes(),
                b"zstd-serde",
            )

    def test_different_host_native_libraries_produce_different_keys(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = make_fixture_repo(Path(tmp))
            orig = cache.host_native_fingerprint
            try:
                cache.host_native_fingerprint = lambda _env: {
                    "os_release": "ubuntu:24.04",
                    "cc": "cc (Ubuntu 13.3.0)",
                    "pkg_config": ["openssl", "zlib"],
                    "headers": ["/usr/include/zlib.h"],
                    "runner_env": "self-hosted",
                }
                k_with_zlib = cache.compute_key(repo, "check-contracts", "", "debug", repo / "target", {})
                cache.host_native_fingerprint = lambda _env: {
                    "os_release": "ubuntu:24.04",
                    "cc": "cc (Ubuntu 13.3.0)",
                    "pkg_config": ["openssl"],
                    "headers": [],
                    "runner_env": "self-hosted",
                }
                k_without_zlib = cache.compute_key(repo, "check-contracts", "", "debug", repo / "target", {})
                self.assertNotEqual(k_with_zlib, k_without_zlib)
            finally:
                cache.host_native_fingerprint = orig

    def test_integration_test_binaries_in_deps_are_excluded(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = make_fixture_repo(Path(tmp))
            deps = repo / "target/debug/deps"
            deps.mkdir(parents=True)
            (deps / "libserde-0123456789abcdef.rlib").write_bytes(b"ok")
            (deps / "serde_derive-0123456789abcdef.dll").write_bytes(b"ok")
            (deps / "suite_e2e-0123456789abcdef").write_bytes(b"huge-elf")
            (deps / "e2e_wss_auth-0123456789abcdef.exe").write_bytes(b"huge-exe")
            (deps / "e2e_wss_auth-0123456789abcdef.pdb").write_bytes(b"huge-pdb")
            (deps / "suite_e2e-0123456789abcdef.dSYM").mkdir()
            kept = {
                p.name
                for p in cache.collect_external_paths(repo / "target", "", "debug", cache.workspace_crate_names(repo))
            }
            self.assertEqual(kept, {"libserde-0123456789abcdef.rlib", "serde_derive-0123456789abcdef.dll"})

    def test_cargo_zigbuild_and_cmake_versions_change_cache_key(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo = make_fixture_repo(root / "repo")
            bin_dir = root / "bin"
            bin_dir.mkdir()

            def write_tool(name: str, output: str) -> None:
                tool = bin_dir / name
                tool.write_text(f"#!/bin/sh\necho '{output}'\n", encoding="utf-8")
                tool.chmod(0o755)

            env = {
                "CARGO_HOME": str(root / "cargo-home"),
                "PATH": f"{bin_dir}:/usr/bin:/bin",
            }
            write_tool("cargo-zigbuild", "cargo-zigbuild 0.24.1")
            write_tool("zig", "0.17.1")
            write_tool("cmake", "cmake version 3.31.6")
            k_24 = cache.compute_key(repo, "daemon-dist", "aarch64-unknown-linux-musl", "dist", repo / "target", env)

            write_tool("cargo-zigbuild", "cargo-zigbuild 0.25.0")
            k_25 = cache.compute_key(repo, "daemon-dist", "aarch64-unknown-linux-musl", "dist", repo / "target", env)
            self.assertNotEqual(k_24, k_25)

            write_tool("zig", "0.17.2")
            k_zig = cache.compute_key(repo, "daemon-dist", "aarch64-unknown-linux-musl", "dist", repo / "target", env)
            self.assertNotEqual(k_25, k_zig)

            write_tool("cmake", "cmake version 4.0.0")
            k_cmake = cache.compute_key(repo, "daemon-dist", "aarch64-unknown-linux-musl", "dist", repo / "target", env)
            self.assertNotEqual(k_zig, k_cmake)

    def test_cmake_configure_state_excluded_on_save_and_pruned_on_restore(self):
        for use_zstd in (False, True):
            if use_zstd and not cache.has_zstd():
                continue
            with self.subTest(use_zstd=use_zstd), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                repo = make_fixture_repo(root / "repo")
                src_target = root / "target-src"
                dst_target = root / "target-dst"
                out_dir = src_target / "aarch64-unknown-linux-musl/dist/build/whisper-rs-sys-0123456789abcdef/out"
                (out_dir / "build/src").mkdir(parents=True)
                (out_dir / "build/CMakeFiles/3.31.6").mkdir(parents=True)
                (out_dir / "bindings.rs").write_text("pub fn whisper() {}\n", encoding="utf-8")
                (out_dir / "build/src/libwhisper.a").write_bytes(b"static-lib")
                (out_dir / "build/CMakeCache.txt").write_text(
                    "CMAKE_TOOLCHAIN_FILE:FILEPATH=/home/runner/.cache/cargo-zigbuild/0.24.1/toolchain.cmake\n",
                    encoding="utf-8",
                )
                (out_dir / "build/CMakeFiles/3.31.6/CMakeSystem.cmake").write_text(
                    'include("/home/runner/.cache/cargo-zigbuild/0.24.1/toolchain.cmake")\n',
                    encoding="utf-8",
                )

                rel_paths = cache.collect_external_paths(
                    src_target, "aarch64-unknown-linux-musl", "dist", cache.workspace_crate_names(repo)
                )
                archive = root / ("deps.tar.zst" if use_zstd else "deps.tar.gz")
                cache.make_archive(src_target, rel_paths, archive, use_zstd=use_zstd)
                cache.extract_archive(archive, dst_target, use_zstd=use_zstd)

                dst_out = dst_target / "aarch64-unknown-linux-musl/dist/build/whisper-rs-sys-0123456789abcdef/out"
                self.assertTrue((dst_out / "bindings.rs").is_file())
                self.assertTrue((dst_out / "build/src/libwhisper.a").is_file())
                self.assertFalse((dst_out / "build/CMakeCache.txt").exists())
                self.assertFalse((dst_out / "build/CMakeFiles").exists())

        # Defense in depth: even if a pre-existing archive contains CMake state,
        # cmd_restore prunes CMakeCache.txt and CMakeFiles while keeping libraries.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo = make_fixture_repo(root / "repo")
            src_target = root / "target-legacy"
            dst_target = root / "target-restored"
            out_dir = src_target / "aarch64-unknown-linux-musl/dist/build/whisper-rs-sys-0123456789abcdef/out"
            (out_dir / "build/src").mkdir(parents=True)
            (out_dir / "build/CMakeFiles/3.31.6").mkdir(parents=True)
            (out_dir / "build/src/libwhisper.a").write_bytes(b"static-lib")
            (out_dir / "build/CMakeCache.txt").write_text("stale\n", encoding="utf-8")
            (out_dir / "build/CMakeFiles/3.31.6/CMakeSystem.cmake").write_text("stale\n", encoding="utf-8")

            legacy_archive = root / "legacy.tar.gz"
            with tarfile.open(legacy_archive, "w:gz") as tf:
                tf.add(src_target / "aarch64-unknown-linux-musl", arcname="aarch64-unknown-linux-musl")

            with FakeWebDav() as dav:
                env = {
                    "INTENT_SCCACHE_ENDPOINT": dav.url,
                    "INTENT_SCCACHE_TOKEN": dav.token,
                    "CARGO_HOME": str(root / "cargo-home"),
                }
                key = cache.compute_key(repo, "daemon-dist", "aarch64-unknown-linux-musl", "dist", dst_target, env)
                dav.store[f"/{cache.DEFAULT_PREFIX}/{key}.tar.gz"] = legacy_archive.read_bytes()
                rargs = cache.parse_args(
                    [
                        "restore",
                        "--flavor",
                        "daemon-dist",
                        "--target",
                        "aarch64-unknown-linux-musl",
                        "--profile",
                        "dist",
                        "--target-dir",
                        str(dst_target),
                    ]
                )
                out = io.StringIO()
                with contextlib.redirect_stdout(out):
                    self.assertEqual(cache.cmd_restore(repo, rargs, env), 0)
                self.assertIn("restored ", out.getvalue())

            dst_out = dst_target / "aarch64-unknown-linux-musl/dist/build/whisper-rs-sys-0123456789abcdef/out"
            self.assertTrue((dst_out / "build/src/libwhisper.a").is_file())
            self.assertFalse((dst_out / "build/CMakeCache.txt").exists())
            self.assertFalse((dst_out / "build/CMakeFiles").exists())

    def test_normalize_vendor_mtimes_stable_across_shallow_clones_and_changes_on_edit(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            origin = make_fixture_repo(root / "origin")
            git_env = {
                **os.environ,
                "GIT_AUTHOR_NAME": "t",
                "GIT_AUTHOR_EMAIL": "t@t",
                "GIT_COMMITTER_NAME": "t",
                "GIT_COMMITTER_EMAIL": "t@t",
            }
            subprocess.run(["git", "init", "-q", "-b", "main"], cwd=origin, env=git_env, check=True)
            subprocess.run(["git", "add", "-A"], cwd=origin, env=git_env, check=True)
            subprocess.run(
                ["git", "commit", "-q", "-m", "init"],
                cwd=origin,
                env={**git_env, "GIT_AUTHOR_DATE": "2026-01-01T00:00:00Z", "GIT_COMMITTER_DATE": "2026-01-01T00:00:00Z"},
                check=True,
            )
            shallow1 = root / "shallow1"
            subprocess.run(
                ["git", "clone", "-q", "--depth=1", f"file://{origin}", str(shallow1)],
                env=git_env,
                check=True,
            )
            cache.normalize_vendor_mtimes(shallow1)
            mtime1 = int((shallow1 / "vendor/whisper-rs-sys/build.rs").stat().st_mtime)

            # Unrelated commit with a newer timestamp; shallow clone sees only HEAD.
            (origin / "crates/intentd/Cargo.toml").write_text('[package]\nname = "intentd"\nversion = "0.11.446"\n', encoding="utf-8")
            subprocess.run(["git", "add", "-A"], cwd=origin, env=git_env, check=True)
            subprocess.run(
                ["git", "commit", "-q", "-m", "bump"],
                cwd=origin,
                env={**git_env, "GIT_AUTHOR_DATE": "2026-06-01T00:00:00Z", "GIT_COMMITTER_DATE": "2026-06-01T00:00:00Z"},
                check=True,
            )
            shallow2 = root / "shallow2"
            subprocess.run(
                ["git", "clone", "-q", "--depth=1", f"file://{origin}", str(shallow2)],
                env=git_env,
                check=True,
            )
            cache.normalize_vendor_mtimes(shallow2)
            mtime2 = int((shallow2 / "vendor/whisper-rs-sys/build.rs").stat().st_mtime)
            self.assertEqual(mtime1, mtime2)

            # Editing a vendor/ file produces a different deterministic mtime.
            (shallow2 / "vendor/whisper-rs-sys/build.rs").write_text("fn main() { /* edited */ }\n", encoding="utf-8")
            cache.normalize_vendor_mtimes(shallow2)
            mtime3 = int((shallow2 / "vendor/whisper-rs-sys/build.rs").stat().st_mtime)
            self.assertNotEqual(mtime2, mtime3)


class ServerProfileTests(unittest.TestCase):
    def test_server_profile_key_is_isolated_from_release_and_tracks_debug_env(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = make_fixture_repo(Path(tmp))
            base_env = {"CARGO_HOME": str(Path(tmp) / "cargo-home")}
            k_release = cache.compute_key(repo, "server-images", "", "release", repo / "target", base_env)
            k_server = cache.compute_key(repo, "server-images", "", "server", repo / "target", base_env)
            k_server_debug = cache.compute_key(
                repo,
                "server-images",
                "",
                "server",
                repo / "target",
                {**base_env, "CARGO_PROFILE_SERVER_DEBUG": "true"},
            )
            self.assertNotEqual(k_release, k_server)
            self.assertIn("-server-server-images-", k_server)
            self.assertNotEqual(k_server, k_server_debug)

    def test_server_profile_round_trip_filters_workspace_server_crates(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = make_fixture_repo(Path(tmp))
            for name in ("intentd-server", "intentd-router", "intent-accounts", "intentd-repos", "intent-repo-engine"):
                crate_dir = repo / "crates" / name
                crate_dir.mkdir(parents=True, exist_ok=True)
                (crate_dir / "Cargo.toml").write_text(
                    f'[package]\nname = "{name}"\nversion = "0.0.0"\n', encoding="utf-8"
                )
            target_dir = repo / "target"
            for rel in (
                "server/deps/libserde-0123456789abcdef.rlib",
                "server/deps/libintentd_server-0123456789abcdef.rlib",
                "server/deps/intentd_server-0123456789abcdef",
                "server/deps/intent_repo_pre_receive-0123456789abcdef",
                "server/build/openssl-sys-0123456789abcdef/out/libssl.a",
                "server/build/intentd-server-0123456789abcdef/output",
                "server/.fingerprint/serde-0123456789abcdef/invoked.timestamp",
                "server/.fingerprint/intent-repo-engine-0123456789abcdef/invoked.timestamp",
                "server/intentd-server",
            ):
                p = target_dir / rel
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text("payload", encoding="utf-8")

            with FakeWebDav() as dav:
                env = {
                    "INTENT_SCCACHE_ENDPOINT": dav.url,
                    "INTENT_SCCACHE_TOKEN": dav.token,
                    "CARGO_HOME": str(Path(tmp) / "cargo-home"),
                }
                sargs = cache.parse_args(
                    ["save", "--flavor", "server-images", "--profile", "server", "--target-dir", str(target_dir)]
                )
                out = io.StringIO()
                with contextlib.redirect_stdout(out):
                    self.assertEqual(cache.cmd_save(repo, sargs, env), 0)
                self.assertIn("saved ", out.getvalue())

                for p in sorted(target_dir.rglob("*"), reverse=True):
                    if p.is_file():
                        p.unlink()
                    else:
                        p.rmdir()

                rargs = cache.parse_args(
                    ["restore", "--flavor", "server-images", "--profile", "server", "--target-dir", str(target_dir)]
                )
                out2 = io.StringIO()
                with contextlib.redirect_stdout(out2):
                    self.assertEqual(cache.cmd_restore(repo, rargs, env), 0)
                self.assertIn("restored ", out2.getvalue())

                self.assertTrue((target_dir / "server/deps/libserde-0123456789abcdef.rlib").is_file())
                self.assertTrue((target_dir / "server/build/openssl-sys-0123456789abcdef/out/libssl.a").is_file())
                self.assertTrue((target_dir / "server/.fingerprint/serde-0123456789abcdef/invoked.timestamp").is_file())
                self.assertFalse((target_dir / "server/deps/libintentd_server-0123456789abcdef.rlib").exists())
                self.assertFalse((target_dir / "server/deps/intentd_server-0123456789abcdef").exists())
                self.assertFalse((target_dir / "server/deps/intent_repo_pre_receive-0123456789abcdef").exists())
                self.assertFalse((target_dir / "server/build/intentd-server-0123456789abcdef/output").exists())
                self.assertFalse((target_dir / "server/.fingerprint/intent-repo-engine-0123456789abcdef/invoked.timestamp").exists())
                self.assertFalse((target_dir / "server/intentd-server").exists())

    def test_server_images_profile_contract(self):
        cargo = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))
        profiles = cargo.get("profile", {})
        self.assertEqual(
            profiles.get("server"),
            {
                "inherits": "release",
                "lto": "thin",
                "codegen-units": 1,
                "strip": "debuginfo",
            },
        )
        self.assertEqual(profiles.get("dist"), {"inherits": "release", "lto": "thin"})
        self.assertNotIn("release", profiles)

        workflow = (ROOT / ".github/workflows/server-images.yml").read_text(encoding="utf-8")
        dockerfile = (ROOT / "packaging/server/Dockerfile").read_text(encoding="utf-8")
        for label, text in (("server-images.yml", workflow), ("packaging/server/Dockerfile", dockerfile)):
            self.assertIn("cargo build --locked --profile server", text, label)
            self.assertNotIn("cargo build --locked --release", text, label)
            self.assertNotIn("CARGO_PROFILE_RELEASE_STRIP", text, label)
            self.assertNotIn("target/release/", text, label)
            for binary in (
                "intentd-server",
                "intentd-router",
                "intentd-accounts",
                "intentd-repos",
                "intent-repo-pre-receive",
            ):
                self.assertIn(f"target/server/{binary}", text, f"{label}: {binary}")
        self.assertIn("scripts/cargo-deps-cache.py restore --flavor server-images --profile server", workflow)
        self.assertIn("scripts/cargo-deps-cache.py save --flavor server-images --profile server", workflow)


if __name__ == "__main__":
    unittest.main()
