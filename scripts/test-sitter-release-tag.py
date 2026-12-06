#!/usr/bin/env python3
"""Offline tests: python3 -I -B scripts/test-sitter-release-tag.py.

Each case builds a throwaway main history and pushes to a local bare
repository standing in for origin. No network or credentials are used.
"""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/sitter-release-tag.py"
MANIFEST = "crates/intentd-sitter/Cargo.toml"
# setup-python exports the interpreter's library directory through these;
# its builds hard-code /opt/hostedtoolcache as their RUNPATH.
LOADER_PATH = ("LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH", "DYLD_FALLBACK_LIBRARY_PATH")


def manifest(version, dep="1.0.0"):
    return (
        '[package]\nname = "intentd-sitter"\n'
        f'version = "{version}"\nedition.workspace = true\n\n'
        f'[dependencies]\nserde = {{ version = "{dep}" }}\n'
    )


class SitterReleaseTagTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="sitter-release-tag-test-")
        self.addCleanup(temp.cleanup)
        base = Path(temp.name)
        self.origin = base / "origin.git"
        self.repo = base / "repo"
        self.env = {
            "PATH": os.environ["PATH"], "HOME": str(base),
            "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.invalid",
            "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.invalid",
        }
        self.env.update({name: os.environ[name] for name in LOADER_PATH if name in os.environ})
        self.git("init", "-q", "--bare", str(self.origin), cwd=base)
        self.git("init", "-q", "-b", "main", str(self.repo), cwd=base)
        self.git("remote", "add", "origin", str(self.origin))
        self.commit("feat: initial sitter", {MANIFEST: manifest("0.1.24"), "README": "x"})
        self.git("push", "-q", "origin", "HEAD:refs/tags/sitter-v0.1.24")

    def git(self, *args, cwd=None):
        return subprocess.run(
            ["git", *args], cwd=cwd or self.repo, env=self.env,
            check=True, capture_output=True, text=True,
        ).stdout.strip()

    def commit(self, subject, files):
        for name, text in files.items():
            path = self.repo / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        self.git("add", "-A")
        self.git("commit", "-q", "-m", subject)
        self.git("push", "-q", "origin", "HEAD:refs/heads/main")
        return self.git("rev-parse", "HEAD")

    def remote_tags(self):
        out = self.git("ls-remote", "--tags", "origin")
        return {line.split("\t")[1].removeprefix("refs/tags/"): line.split("\t")[0]
                for line in out.splitlines()}

    def run_script(self, *args):
        return subprocess.run(
            [sys.executable, "-I", "-B", str(SCRIPT), *args],
            cwd=self.repo, env=self.env, capture_output=True, text=True, timeout=30,
        )

    def test_release_merge_raising_the_version_pushes_its_tag(self):
        merge = self.commit("chore: release (#4077)", {MANIFEST: manifest("0.1.25")})
        result = self.run_script()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.remote_tags().get("sitter-v0.1.25"), merge)
        self.assertIn("sitter-v0.1.25", result.stdout)

    def test_single_package_release_titles_count(self):
        for n, subject in enumerate(("chore(intentd-sitter): release v0.1.25",
                                     "chore(intentd): release v0.11.2")):
            with self.subTest(subject=subject):
                version = f"0.1.{25 + n}"
                merge = self.commit(subject, {MANIFEST: manifest(version)})
                self.assertEqual(self.run_script().returncode, 0)
                self.assertEqual(self.remote_tags().get(f"sitter-v{version}"), merge)

    def test_dry_run_prints_the_plan_and_pushes_nothing(self):
        merge = self.commit("chore: release", {MANIFEST: manifest("0.1.25")})
        result = self.run_script("--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(f"would push sitter-v0.1.25 at {merge}", result.stdout)
        self.assertNotIn("sitter-v0.1.25", self.remote_tags())

    def test_missed_release_merge_is_tagged_from_a_later_push(self):
        merge = self.commit("chore: release (#4077)", {MANIFEST: manifest("0.1.25")})
        self.commit("fix: later daemon change", {"README": "y"})
        self.commit("fix: sitter dependency", {MANIFEST: manifest("0.1.25", dep="1.0.1")})
        result = self.run_script()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.remote_tags().get("sitter-v0.1.25"), merge)

    def test_tagged_version_is_a_noop_and_an_existing_tag_never_moves(self):
        self.commit("chore: release", {MANIFEST: manifest("0.1.25")})
        elsewhere = self.git("rev-parse", "HEAD~1")
        self.git("push", "-q", "origin", f"{elsewhere}:refs/tags/sitter-v0.1.25")
        result = self.run_script()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.remote_tags()["sitter-v0.1.25"], elsewhere)
        self.assertIn("already exists", result.stdout)

    def test_unchanged_version_pushes_nothing(self):
        self.commit("fix: daemon only", {"README": "y"})
        before = self.remote_tags()
        result = self.run_script()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.remote_tags(), before)

    def test_manual_bump_outside_a_release_pr_is_not_tagged(self):
        self.commit("fix: bump sitter by hand", {MANIFEST: manifest("0.1.25")})
        result = self.run_script()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("sitter-v0.1.25", self.remote_tags())
        self.assertIn("::warning::", result.stdout)
        self.assertIn("not a Release-PR merge", result.stdout)

    def test_rejected_push_fails_the_step(self):
        self.commit("chore: release", {MANIFEST: manifest("0.1.25")})
        hook = self.origin / "hooks/pre-receive"
        hook.write_text("#!/bin/sh\necho rejected >&2\nexit 1\n")
        hook.chmod(0o755)
        result = self.run_script()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("::error::", result.stdout + result.stderr)
        self.assertNotIn("sitter-v0.1.25", self.remote_tags())

    def test_lookalike_subjects_are_not_release_merges(self):
        for n, subject in enumerate(("chore: release-notes tweak", "chore: released the sitter",
                                     "chore(intentd-sitter): release-plz config")):
            with self.subTest(subject=subject):
                version = f"0.1.{25 + n}"
                self.commit(subject, {MANIFEST: manifest(version)})
                result = self.run_script()
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertNotIn(f"sitter-v{version}", self.remote_tags())

    def test_a_side_branch_bump_is_judged_by_its_first_parent_merge(self):
        self.git("checkout", "-q", "-b", "side")
        self.commit("fix: bump sitter on a branch", {MANIFEST: manifest("0.1.25")})
        self.git("checkout", "-q", "main")
        self.git("merge", "-q", "--no-ff", "-m", "chore: release (#9)", "side")
        merge = self.git("rev-parse", "HEAD")
        self.git("push", "-q", "origin", "HEAD:refs/heads/main")
        result = self.run_script()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.remote_tags().get("sitter-v0.1.25"), merge)

    def test_unreachable_remote_fails(self):
        self.commit("chore: release", {MANIFEST: manifest("0.1.25")})
        result = self.run_script("--remote", str(self.repo.parent / "missing.git"))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("::error::", result.stderr)

    def test_unreadable_manifest_fails(self):
        self.commit("chore: release", {MANIFEST: "[package]\nname = \"intentd-sitter\"\n"})
        result = self.run_script()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("version", result.stderr)


if __name__ == "__main__":
    unittest.main()
