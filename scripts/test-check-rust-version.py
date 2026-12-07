#!/usr/bin/env python3
"""Tests for check-rust-version.py against throwaway trees, plus a run of the
real check on this repo (which must pass)."""
import importlib.util
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
CHECK = HERE / "check-rust-version.py"
SPEC = importlib.util.spec_from_file_location("rust_version_check", CHECK)
check = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check)


class FixtureTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="rust-version-check-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.write("rust-toolchain.toml", '[toolchain]\nchannel = "1.96.0"\n')
        self.write("Cargo.toml", '[workspace.package]\nrust-version = "1.96"\n')
        self.write("crates/a/Cargo.toml", '[package]\nname = "a"\nrust-version.workspace = true\n')
        self.write("intent-passkey/Cargo.toml", '[package]\nname = "p"\nrust-version = "1.96"\n')

    def write(self, relative, text):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def files(self):
        return [name for name, _ in check.problems(self.root)]

    def test_matching_tree_passes(self):
        self.assertEqual(self.files(), [])

    def test_patch_level_declaration_matches(self):
        self.write("Cargo.toml", '[workspace.package]\nrust-version = "1.96.0"\n')
        self.assertEqual(self.files(), [])

    def test_stale_workspace_fails(self):
        self.write("Cargo.toml", '[workspace.package]\nrust-version = "1.88"\n')
        self.assertEqual(self.files(), ["Cargo.toml"])

    def test_newer_declaration_fails(self):
        self.write("Cargo.toml", '[workspace.package]\nrust-version = "1.97"\n')
        self.assertEqual(self.files(), ["Cargo.toml"])

    def test_missing_workspace_declaration_fails(self):
        self.write("Cargo.toml", "[workspace]\n")
        self.assertEqual(self.files(), ["Cargo.toml"])

    def test_stale_standalone_fails(self):
        self.write("intent-passkey/Cargo.toml", '[package]\nname = "p"\nrust-version = "1.88"\n')
        self.assertEqual(self.files(), ["intent-passkey/Cargo.toml"])

    def test_crate_override_is_checked(self):
        self.write("crates/a/Cargo.toml", '[package]\nname = "a"\nrust-version = "1.80"\n')
        self.assertEqual(self.files(), ["crates/a/Cargo.toml"])

    def test_toolchain_bump_without_declaration_fails(self):
        self.write("rust-toolchain.toml", '[toolchain]\nchannel = "1.97.0"\n')
        self.assertEqual(self.files(), ["Cargo.toml", "intent-passkey/Cargo.toml"])

    def test_non_version_channel_exits_2(self):
        self.write("rust-toolchain.toml", '[toolchain]\nchannel = "stable"\n')
        self.assertEqual(check.main(["check", str(self.root)]), 2)

    def test_cli_exit_codes(self):
        self.assertEqual(check.main(["check", str(self.root)]), 0)
        self.write("Cargo.toml", '[workspace.package]\nrust-version = "1.88"\n')
        self.assertEqual(check.main(["check", str(self.root)]), 1)


class RealRepoTest(unittest.TestCase):
    def test_this_repo_passes(self):
        result = subprocess.run(
            [sys.executable, "-I", "-B", str(CHECK)], capture_output=True, text=True
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
