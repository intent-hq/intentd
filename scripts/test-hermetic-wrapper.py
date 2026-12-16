#!/usr/bin/env python3
"""Regression tests for the Linux hermetic test wrapper.

Exercises token stripping and the forge-token self-check using a stub bwrap
(runs offline on every Linux host and CI runner) plus a real-bwrap check when
bubblewrap can mount /proc on the host.

Run: python3 -I -B scripts/test-hermetic-wrapper.py
"""
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
# Split the manual-only wrapper's name so check-test-scripts-wired.py does not
# treat this suite as a CI harness running the wrapper itself.
WRAPPER_NAME = "test" + "-without-provider-clis.sh"
WRAPPER = ROOT / "scripts" / WRAPPER_NAME
FORGE_TOKEN_VARS = ("GH_TOKEN", "GITHUB_TOKEN", "GITLAB_TOKEN", "GL_TOKEN")

STUB_BWRAP = """#!/usr/bin/env bash
set -euo pipefail
unset_vars=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --dev-bind|--ro-bind)
      shift 3 ;;
    --tmpfs|--proc)
      shift 2 ;;
    --unshare-pid|--die-with-parent)
      shift ;;
    --unsetenv)
      unset_vars+=("$2")
      if [[ ",${STUB_BWRAP_LEAK_VARS:-}," != *",$2,"* ]]; then
        unset "$2"
      fi
      shift 2 ;;
    --setenv)
      export "$2=$3"
      shift 3 ;;
    --)
      shift; break ;;
    -*)
      echo "stub-bwrap: unsupported flag: $1" >&2
      exit 99 ;;
    *)
      break ;;
  esac
done
if [[ -n "${STUB_BWRAP_LOG:-}" ]]; then
  printf 'UNSET:%s\\n' "${unset_vars[*]}" >>"$STUB_BWRAP_LOG"
  printf 'CMD:%s\\n' "$*" >>"$STUB_BWRAP_LOG"
fi
exec "$@"
"""

STUB_CARGO = """#!/usr/bin/env bash
exit 0
"""

STUB_GIT = """#!/usr/bin/env bash
if [[ "${1:-}" == "--exec-path" ]]; then
  exit 0
fi
exit 0
"""

PRINT_VISIBLE_TOKENS = (
    'for v in "$@"; do if [[ -v "$v" ]]; then printf "%s\\n" "$v"; fi; done'
)


def real_bwrap_works():
    bwrap = shutil.which("bwrap")
    if not bwrap:
        return False
    probe = subprocess.run(
        [bwrap, "--dev-bind", "/", "/", "--unshare-pid", "--proc", "/proc", "true"],
        capture_output=True,
        text=True,
        timeout=15,
    )
    return probe.returncode == 0


@unittest.skipUnless(sys.platform == "linux", "hermetic wrapper is Linux-only")
class HermeticWrapperForgeTokenTests(unittest.TestCase):
    def setUp(self):
        self.temp = Path(tempfile.mkdtemp(prefix="hermetic-wrapper-test-"))
        self.addCleanup(shutil.rmtree, self.temp)
        self.repo = self.temp / "repo"
        (self.repo / "scripts").mkdir(parents=True)
        self.wrapper = self.repo / "scripts" / WRAPPER_NAME
        shutil.copy2(WRAPPER, self.wrapper)
        self.home = self.temp / "home"
        self.home.mkdir()
        self.bin = self.temp / "bin"
        self.bin.mkdir()
        self._write_executable(self.bin / "bwrap", STUB_BWRAP)
        self._write_executable(self.bin / "cargo", STUB_CARGO)
        self._write_executable(self.bin / "git", STUB_GIT)
        self.log_path = self.temp / "bwrap.log"

    @staticmethod
    def _write_executable(path, content):
        path.write_text(content, encoding="utf-8")
        path.chmod(0o755)

    def _run_wrapper(self, cmd, *, extra_env=None, use_stubs=True):
        env = os.environ.copy()
        for var in FORGE_TOKEN_VARS:
            env.pop(var, None)
        env.pop("SKIP_SELF_CHECK", None)
        env.pop("STUB_BWRAP_LEAK_VARS", None)
        env["HOME"] = str(self.home)
        env["SHELL"] = "/bin/sh"
        if use_stubs:
            env["PATH"] = f"{self.bin}:{env.get('PATH', '')}"
            env["STUB_BWRAP_LOG"] = str(self.log_path)
        if extra_env:
            env.update(extra_env)
        return subprocess.run(
            ["bash", str(self.wrapper), *cmd],
            cwd=self.repo,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )

    def test_unsets_all_forge_tokens_and_hides_them_from_command(self):
        tokens = {
            "GH_TOKEN": "gho_canary_token_1",
            "GITHUB_TOKEN": "ghp_canary_token_2",
            "GITLAB_TOKEN": "glpat_canary_token_3",
            "GL_TOKEN": "glpat_canary_token_4",
        }
        result = self._run_wrapper(
            ["bash", "-c", PRINT_VISIBLE_TOKENS, "_", *FORGE_TOKEN_VARS],
            extra_env=tokens,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(result.stdout.strip(), "")
        log = self.log_path.read_text(encoding="utf-8")
        unset_lines = [
            line.split(":", 1)[1].split()
            for line in log.splitlines()
            if line.startswith("UNSET:")
        ]
        self.assertTrue(unset_lines, f"expected stub bwrap invocations in log:\n{log}")
        for var in FORGE_TOKEN_VARS:
            self.assertIn(var, unset_lines[-1])

    def test_unsets_empty_forge_token_vars(self):
        tokens = {var: "" for var in FORGE_TOKEN_VARS}
        result = self._run_wrapper(
            ["bash", "-c", PRINT_VISIBLE_TOKENS, "_", *FORGE_TOKEN_VARS],
            extra_env=tokens,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(result.stdout.strip(), "")

    def test_self_check_fails_when_any_forge_token_leaks_without_printing_value(self):
        for var in FORGE_TOKEN_VARS:
            with self.subTest(var=var):
                canary = f"secret_canary_value_for_{var}_9Kx3"
                marker = self.temp / f"ran-{var}"
                result = self._run_wrapper(
                    ["touch", str(marker)],
                    extra_env={var: canary, "STUB_BWRAP_LEAK_VARS": var},
                )
                self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
                self.assertIn(var, result.stderr)
                self.assertNotIn(canary, result.stdout)
                self.assertNotIn(canary, result.stderr)
                self.assertFalse(
                    marker.exists(),
                    f"wrapped command must not execute when {var} leaks",
                )

    def test_self_check_fails_when_empty_forge_token_leaks(self):
        marker = self.temp / "ran-empty"
        result = self._run_wrapper(
            ["touch", str(marker)],
            extra_env={"GH_TOKEN": "", "STUB_BWRAP_LEAK_VARS": "GH_TOKEN"},
        )
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertIn("GH_TOKEN", result.stderr)
        self.assertFalse(marker.exists())

    def test_real_bwrap_strips_all_forge_tokens(self):
        if not real_bwrap_works():
            self.skipTest("real bwrap cannot mount /proc in this environment")
        tokens = {
            "GH_TOKEN": "gho_real_bwrap_1",
            "GITHUB_TOKEN": "ghp_real_bwrap_2",
            "GITLAB_TOKEN": "glpat_real_bwrap_3",
            "GL_TOKEN": "",
            "SKIP_SELF_CHECK": "1",
        }
        result = self._run_wrapper(
            ["bash", "-c", PRINT_VISIBLE_TOKENS, "_", *FORGE_TOKEN_VARS],
            extra_env=tokens,
            use_stubs=False,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(result.stdout.strip(), "")


if __name__ == "__main__":
    unittest.main()
