#!/usr/bin/env python3
"""Offline tests for scripts/cargo-deps-cache.py (key stability, filtering, round-trip, fail-soft)."""

import contextlib
import http.server
import importlib.util
import io
import os
from pathlib import Path
import threading
import tempfile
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

    def test_cross_compiler_and_cmake_versions_change_key(self):
        if os.name == "nt":
            self.skipTest("POSIX executable stub scripts")

        def make_bin_dir(base: Path, name: str, tools: dict[str, str]) -> str:
            bin_dir = base / name
            bin_dir.mkdir(parents=True, exist_ok=True)
            for tool, output in tools.items():
                script = bin_dir / tool
                script.write_text(f"#!/bin/sh\nprintf '%s\\n' '{output}'\n", encoding="utf-8")
                script.chmod(0o755)
            return str(bin_dir)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo = make_fixture_repo(root / "repo")
            cargo_home = str(root / "cargo-home")
            base_tools = {
                "cmake": "cmake version 3.31.6",
                "cargo-zigbuild": "cargo-zigbuild 0.24.1",
                "zig": "0.17.1",
            }
            p_base = make_bin_dir(root, "bin-base", base_tools)
            p_zigbuild = make_bin_dir(root, "bin-zb", {**base_tools, "cargo-zigbuild": "cargo-zigbuild 0.25.0"})
            p_zig = make_bin_dir(root, "bin-zig", {**base_tools, "zig": "0.17.2"})
            p_cmake = make_bin_dir(root, "bin-cmake", {**base_tools, "cmake": "cmake version 3.32.0"})

            env_base = {"CARGO_HOME": cargo_home, "PATH": p_base}
            fp_base = cache.host_native_fingerprint(env_base)
            self.assertEqual(fp_base["cargo_zigbuild"], "cargo-zigbuild 0.24.1")
            self.assertEqual(fp_base["zig"], "0.17.1")
            self.assertEqual(fp_base["cmake"], "cmake version 3.31.6")

            k_base = cache.compute_key(repo, "daemon-dist", "x86_64-unknown-linux-musl", "dist", repo / "target", env_base)
            k_base_again = cache.compute_key(repo, "daemon-dist", "x86_64-unknown-linux-musl", "dist", repo / "target", env_base)
            k_zigbuild = cache.compute_key(
                repo, "daemon-dist", "x86_64-unknown-linux-musl", "dist", repo / "target",
                {"CARGO_HOME": cargo_home, "PATH": p_zigbuild},
            )
            k_zig = cache.compute_key(
                repo, "daemon-dist", "x86_64-unknown-linux-musl", "dist", repo / "target",
                {"CARGO_HOME": cargo_home, "PATH": p_zig},
            )
            k_cmake = cache.compute_key(
                repo, "daemon-dist", "x86_64-unknown-linux-musl", "dist", repo / "target",
                {"CARGO_HOME": cargo_home, "PATH": p_cmake},
            )
            k_cache_dir = cache.compute_key(
                repo, "daemon-dist", "x86_64-unknown-linux-musl", "dist", repo / "target",
                {"CARGO_HOME": cargo_home, "PATH": p_base, "CARGO_ZIGBUILD_CACHE_DIR": "/custom/zigbuild-cache"},
            )

            self.assertEqual(k_base, k_base_again)
            self.assertNotEqual(k_base, k_zigbuild)
            self.assertNotEqual(k_base, k_zig)
            self.assertNotEqual(k_base, k_cmake)
            self.assertNotEqual(k_base, k_cache_dir)

    def test_zig_version_falls_back_to_python_zig(self):
        if os.name == "nt":
            self.skipTest("POSIX executable stub scripts")
        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = Path(tmp) / "bin"
            bin_dir.mkdir()
            for tool, output in (
                ("cargo-zigbuild", "cargo-zigbuild 0.25.0"),
                ("python-zig", "0.17.1"),
            ):
                script = bin_dir / tool
                script.write_text(f"#!/bin/sh\nprintf '%s\\n' '{output}'\n", encoding="utf-8")
                script.chmod(0o755)
            fp = cache.host_native_fingerprint({"PATH": str(bin_dir)})
            self.assertEqual(fp["cargo_zigbuild"], "cargo-zigbuild 0.25.0")
            self.assertEqual(fp["zig"], "0.17.1")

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


if __name__ == "__main__":
    unittest.main()
