#!/usr/bin/env python3
"""Offline tests for scripts/release-plz-cargo-shim.py."""
import io
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/release-plz-cargo-shim.py"


class ReleasePlzCargoShimTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="release-plz-shim-")
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.log = self.dir / "cargo.log"
        self.target_dir = self.dir / "target"
        self.fake_cargo = self.dir / "fake-cargo"
        self.fake_cargo.write_text(
            f"#!{sys.executable} -S\n"
            "import io, os, sys, tarfile\n"
            "from pathlib import Path\n"
            "with open(os.environ['FAKE_CARGO_LOG'], 'a') as f:\n"
            "    f.write(' '.join(sys.argv[1:]) + '\\n')\n"
            "if os.environ.get('FAKE_CARGO_FAIL') == '1':\n"
            "    sys.exit(17)\n"
            "if sys.argv[1:5] == ['package', '--allow-dirty', '--workspace', '--no-verify']:\n"
            "    pkg_dir = Path(os.environ['CARGO_TARGET_DIR']) / 'package'\n"
            "    pkg_dir.mkdir(parents=True, exist_ok=True)\n"
            "    archive = pkg_dir / 'demo-0.1.0.crate'\n"
            "    with tarfile.open(archive, 'w:gz') as tar:\n"
            "        data = b'[package]\\nname = \"demo\"\\nversion = \"0.1.0\"\\n'\n"
            "        info = tarfile.TarInfo('demo-0.1.0/Cargo.toml')\n"
            "        info.size = len(data)\n"
            "        tar.addfile(info, io.BytesIO(data))\n",
            encoding="utf-8",
        )
        self.fake_cargo.chmod(0o755)

    def run_shim(self, *args, fail=False):
        env = {
            **os.environ,
            "RELEASE_PLZ_REAL_CARGO": str(self.fake_cargo),
            "FAKE_CARGO_LOG": str(self.log),
            "CARGO_TARGET_DIR": str(self.target_dir),
        }
        if fail:
            env["FAKE_CARGO_FAIL"] = "1"
        return subprocess.run(
            [sys.executable, "-I", "-B", str(SCRIPT), *args],
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
        )

    def test_intercepts_baseline_package_adds_no_verify_and_extracts(self):
        result = self.run_shim("package", "--allow-dirty", "--workspace")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.log.read_text().strip(), "package --allow-dirty --workspace --no-verify")
        manifest = self.target_dir / "package" / "demo-0.1.0" / "Cargo.toml"
        self.assertTrue(manifest.is_file())
        self.assertIn('name = "demo"', manifest.read_text())

    def test_propagates_cargo_package_failure_without_extracting(self):
        result = self.run_shim("package", "--allow-dirty", "--workspace", fail=True)
        self.assertEqual(result.returncode, 17)
        self.assertFalse((self.target_dir / "package").exists())

    def test_passes_other_cargo_commands_through_unchanged(self):
        result = self.run_shim("metadata", "--no-deps", "--format-version", "1")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.log.read_text().strip(), "metadata --no-deps --format-version 1")


if __name__ == "__main__":
    unittest.main()
