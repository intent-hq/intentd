#!/usr/bin/env python3
"""Offline tests for scripts/install-nats-server.py.

A fake release archive stands in for the download: a good checksum installs
the binary, a bad one is refused and leaves nothing behind, a binary that
already reports the pin is kept, and --check reads DIR and PATH.

Run: python3 -I -B scripts/test-install-nats-server.py
"""
import contextlib
import hashlib
import importlib.util
import io
import os
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("install_nats_server", ROOT / "scripts" / "install-nats-server.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

FAKE = f"#!/bin/sh\n[ \"$1\" = --version ] && echo 'nats-server: v{mod.VERSION}' && exit 0\nexit 1\n"


def fake_archive(path: Path, plat: str, body: str = FAKE) -> None:
    name = f"nats-server-v{mod.VERSION}-{plat}"
    data = body.encode()
    with tarfile.open(path, "w:gz") as tar:
        info = tarfile.TarInfo(f"{name}/nats-server")
        info.size = len(data)
        info.mode = 0o755
        tar.addfile(info, io.BytesIO(data))


def quiet(fn, *args, **kwargs):
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        return fn(*args, **kwargs)


class InstallNatsServer(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.bindir = self.root / "bin"
        self.archive = self.root / "release.tar.gz"
        self.plat = mod.host_platform() or "linux-amd64"
        fake_archive(self.archive, self.plat)
        self.fetched = []
        env = {k: v for k, v in os.environ.items() if k != "GITHUB_PATH"}
        env["PATH"] = "/usr/bin:/bin"
        self.env = patch.dict(os.environ, env, clear=True)
        self.env.start()

    def tearDown(self):
        self.env.stop()
        self.tmp.cleanup()

    def fetch(self, url, dest):
        self.fetched.append(url)
        dest.write_bytes(self.archive.read_bytes())

    def pin_fake(self):
        digest = hashlib.sha256(self.archive.read_bytes()).hexdigest()
        return patch.dict(mod.SHA256, {self.plat: digest})

    def test_platforms(self):
        self.assertEqual(mod.host_platform("Linux", "x86_64"), "linux-amd64")
        self.assertEqual(mod.host_platform("Linux", "aarch64"), "linux-arm64")
        self.assertEqual(mod.host_platform("Darwin", "arm64"), "darwin-arm64")
        self.assertIsNone(mod.host_platform("Windows", "AMD64"))
        self.assertIsNone(mod.host_platform("Linux", "riscv64"))
        for plat in ("linux-amd64", "linux-arm64", "darwin-amd64", "darwin-arm64"):
            self.assertRegex(mod.SHA256[plat], r"^[0-9a-f]{64}$")

    def test_installs_verified_archive(self):
        with self.pin_fake(), patch.object(mod, "host_platform", return_value=self.plat):
            self.assertEqual(quiet(mod.main, ["--dir", str(self.bindir)], fetch=self.fetch), 0)
        self.assertEqual(len(self.fetched), 1)
        self.assertIn(f"/v{mod.VERSION}/nats-server-v{mod.VERSION}-{self.plat}.tar.gz", self.fetched[0])
        self.assertTrue(mod.reports_version(self.bindir / "nats-server"))
        self.assertEqual(sorted(p.name for p in self.bindir.iterdir()), ["nats-server"])

    def test_refuses_checksum_mismatch(self):
        with patch.dict(mod.SHA256, {self.plat: "0" * 64}), patch.object(mod, "host_platform", return_value=self.plat):
            with self.assertRaises(SystemExit) as raised:
                quiet(mod.main, ["--dir", str(self.bindir)], fetch=self.fetch)
        self.assertIn("SHA-256 mismatch", str(raised.exception))
        self.assertEqual(list(self.bindir.iterdir()), [])

    def test_keeps_pinned_binary_and_exports_path(self):
        self.bindir.mkdir()
        binary = self.bindir / "nats-server"
        binary.write_text(FAKE)
        binary.chmod(0o755)
        github_path = self.root / "github_path"
        os.environ["GITHUB_PATH"] = str(github_path)
        self.assertEqual(quiet(mod.main, ["--dir", str(self.bindir)], fetch=self.fetch), 0)
        self.assertEqual(self.fetched, [])
        self.assertEqual(github_path.read_text(), f"{self.bindir}\n")

    def test_replaces_wrong_version(self):
        self.bindir.mkdir()
        binary = self.bindir / "nats-server"
        binary.write_text(FAKE.replace(mod.VERSION, "2.0.0"))
        binary.chmod(0o755)
        with self.pin_fake(), patch.object(mod, "host_platform", return_value=self.plat):
            self.assertEqual(quiet(mod.main, ["--dir", str(self.bindir)], fetch=self.fetch), 0)
        self.assertEqual(len(self.fetched), 1)
        self.assertTrue(mod.reports_version(binary))

    def test_check_reads_dir_then_path(self):
        self.assertEqual(quiet(mod.main, ["--check", "--dir", str(self.bindir)]), 1)
        other = self.root / "other"
        other.mkdir()
        (other / "nats-server").write_text(FAKE)
        (other / "nats-server").chmod(0o755)
        os.environ["PATH"] = f"{other}:/usr/bin:/bin"
        self.assertEqual(quiet(mod.main, ["--check", "--dir", str(self.bindir)]), 0)

    def test_unsupported_host_fails(self):
        with patch.object(mod, "host_platform", return_value=None):
            self.assertEqual(quiet(mod.main, ["--dir", str(self.bindir)], fetch=self.fetch), 1)
        self.assertEqual(self.fetched, [])


if __name__ == "__main__":
    unittest.main()
