#!/usr/bin/env python3
"""Offline tests for ci-job-budget.py: job-name matching against ci.yml,
the timeout/early-cancel split, the warn/fail thresholds, and the CLI's exit
codes and job summary. No network: jobs come from fixtures and `gh` is a
stub."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
SCRIPT = HERE / "ci-job-budget.py"
SPEC = importlib.util.spec_from_file_location("ci_job_budget", SCRIPT)
budget = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(budget)

WORKFLOW = """\
jobs:
  check:
    runs-on: ubuntu-24.04
    timeout-minutes: 40
    steps: [{run: "true"}]
  daemon-lifecycle:
    name: Daemon lifecycle (${{ matrix.platform }})
    strategy: {matrix: {include: [{platform: linux}]}}
    runs-on: ubuntu-24.04
    timeout-minutes: 60
    steps: [{run: "true"}]
  windows:
    strategy: {matrix: {target: [a, b]}}
    runs-on: ubuntu-24.04
    timeout-minutes: 120
    steps: [{run: "true"}]
  build:
    name: ${{ matrix.name }}
    strategy: {matrix: {include: [{target: mac, name: build (mac)}]}}
    runs-on: ubuntu-24.04
    timeout-minutes: 90
    steps: [{run: "true"}]
  dynamic:
    runs-on: ubuntu-24.04
    timeout-minutes: ${{ inputs.minutes }}
    steps: [{run: "true"}]
  cache-smoke:
    uses: ./.github/workflows/cache-smoke.yml
  unlimited:
    runs-on: ubuntu-24.04
    steps: [{run: "true"}]
"""


def job(name, minutes, conclusion="success", start="2026-12-03T06:59:00Z"):
    started = budget.parse_time(start)
    completed = started.timestamp() + minutes * 60
    return {
        "name": name,
        "conclusion": conclusion,
        "started_at": start,
        "completed_at": budget.format_time(completed),
    }


def rows_by_name(rows):
    return {row.name: row for row in rows}


class LimitTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="ci-job-budget-")
        self.addCleanup(temp.cleanup)
        self.workflow = Path(temp.name) / "ci.yml"
        self.workflow.write_text(WORKFLOW)
        self.limits = budget.load_limits(self.workflow)

    def test_integer_limits_only(self):
        self.assertEqual(sorted(self.limits), ["build", "check", "daemon-lifecycle", "windows"])
        self.assertEqual(self.limits["check"].minutes, 40)

    def test_names_match_templates_and_matrix_legs(self):
        cases = {
            "check": "check",
            "Daemon lifecycle (linux)": "daemon-lifecycle",
            "windows (a)": "windows",
            # A name that is only an expression resolves through the matrix
            # legs and never matches every job (it once mapped all to 90 min).
            "build (mac)": "build",
            "build (linux)": None,
            "coverage-all": None,
            "checker": None,
            "cache-smoke / smoke": None,
            "dynamic": None,
            "unlimited": None,
        }
        for name, key in cases.items():
            with self.subTest(name=name):
                found = budget.match(self.limits, name)
                self.assertEqual(found.key if found else None, key)

    def test_real_workflow_sees_the_queue_jobs(self):
        limits = budget.load_limits(ROOT / ".github/workflows/ci.yml")
        expected = {
            "check-lint": 30, "check-contracts": 35, "GitLab fixture suite": 30,
            "coverage-all (1/3)": 35, "coverage-all-report": 10, "coverage-e2e": 45,
            "store-postgres-backend (1/3)": 30, "store-postgres-repos": 30, "store-postgres-server": 30, "store-postgres-clippy": 25,
            "Daemon lifecycle (linux)": 60, "build (aarch64-apple-darwin)": 90,
        }
        for name, minutes in expected.items():
            with self.subTest(name=name):
                self.assertEqual(budget.match(limits, name).minutes, minutes)


class AssessTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="ci-job-budget-")
        self.addCleanup(temp.cleanup)
        workflow = Path(temp.name) / "ci.yml"
        workflow.write_text(WORKFLOW)
        self.limits = budget.load_limits(workflow)

    def assess(self, jobs, **kwargs):
        return rows_by_name(budget.assess(self.limits, jobs, **kwargs))

    def test_incident_47054288483_timeout_fails(self):
        # The check job cancelled at the 40-minute limit with every test green.
        jobs = [job("check", 25)] * 9 + [job("check", 40.2, "cancelled")]
        row = self.assess(jobs)["check"]
        self.assertEqual(row.timeouts, 1)
        self.assertEqual(row.level, "fail")

    def test_timed_out_conclusion_is_a_timeout(self):
        # GitHub's job schema also reports an explicit `timed_out` conclusion.
        jobs = [job("check", 25)] * 9 + [job("check", 40.1, "timed_out")]
        row = self.assess(jobs)["check"]
        self.assertEqual((row.timeouts, row.samples, row.level), (1, 10, "fail"))

    def test_annotated_timeout_counts_after_the_limit_is_raised(self):
        # GitHub concludes a timeout `cancelled`. After a limit is raised (check
        # went 40 -> 45 with run 47054288483 still in the window) the earlier
        # timeouts are no longer near the current limit; the annotation still
        # marks them. Here: a 30-minute timeout against today's 40.
        timed_out = {**job("check", 30.2, "cancelled"), budget.EXCEEDED: True}
        row = self.assess([job("check", 25)] * 9 + [timed_out])["check"]
        self.assertEqual((row.limit, row.timeouts, row.samples, row.level), (40, 1, 10, "fail"))

    def test_early_cancellation_is_not_a_timeout(self):
        # A superseded or ejected queue entry cancels its jobs early.
        jobs = [job("check", 20)] * 9 + [job("check", 21.3, "cancelled")]
        row = self.assess(jobs)["check"]
        self.assertEqual((row.timeouts, row.samples, row.level), (0, 9, "ok"))

    def test_p90_near_the_limit_warns(self):
        row = self.assess([job("check", 20)] * 8 + [job("check", 32)] * 2)["check"]
        self.assertEqual(row.level, "warn")

    def test_p90_at_the_fail_threshold_fails(self):
        row = self.assess([job("check", 20)] * 8 + [job("check", 35)] * 2)["check"]
        self.assertEqual(row.level, "fail")

    def test_failed_jobs_count_as_samples(self):
        row = self.assess([job("check", 20)] * 8 + [job("check", 35, "failure")] * 2)["check"]
        self.assertEqual((row.samples, row.level), (10, "fail"))

    def test_too_few_samples_is_reported_not_judged(self):
        row = self.assess([job("check", 39)] * 3)["check"]
        self.assertEqual(row.level, "few")

    def test_a_timeout_fails_even_with_few_samples(self):
        row = self.assess([job("check", 40.3, "cancelled")])["check"]
        self.assertEqual(row.level, "fail")

    def test_thresholds_are_configurable(self):
        jobs = [job("check", 20)] * 8 + [job("check", 32)] * 2
        self.assertEqual(self.assess(jobs, warn=0.9, fail=0.95)["check"].level, "ok")

    def test_rows_are_per_matrix_leg(self):
        jobs = [job("windows (a)", 110)] * 5 + [job("windows (b)", 10)] * 5
        rows = self.assess(jobs)
        self.assertEqual((rows["windows (a)"].level, rows["windows (b)"].level), ("fail", "ok"))

    def test_unfinished_skipped_and_unknown_jobs_are_ignored(self):
        jobs = [job("check", 20)] * 5 + [
            {"name": "check", "conclusion": None, "started_at": "2026-12-03T06:59:00Z", "completed_at": None},
            {"name": "check", "conclusion": "skipped", "started_at": None, "completed_at": None},
            job("check", 0, "skipped"),
            job("mystery", 500),
        ]
        rows = self.assess(jobs + [job("windows (a)", 0, "skipped"), job("Daemon lifecycle (linux)", 3, "cancelled")])
        self.assertEqual(list(rows), ["check"])
        self.assertEqual(rows["check"].samples, 5)

    def test_percentiles(self):
        row = self.assess([job("check", minutes) for minutes in range(1, 11)])["check"]
        self.assertEqual((row.p50, row.p90, row.longest), (5.5, 9.1, 10))


class CliTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="ci-job-budget-")
        self.addCleanup(temp.cleanup)
        self.dir = Path(temp.name)
        self.workflow = self.dir / "ci.yml"
        self.workflow.write_text(WORKFLOW)
        self.summary = self.dir / "summary.md"

    def run_cli(self, *args, stub_dir=None):
        env = dict(os.environ, GITHUB_STEP_SUMMARY=str(self.summary))
        if stub_dir:
            env["PATH"] = f"{stub_dir}{os.pathsep}{env['PATH']}"
        return subprocess.run(
            [sys.executable, "-I", "-B", str(SCRIPT), "--workflow-file", str(self.workflow), *args],
            capture_output=True, text=True, timeout=30, env=env,
        )

    def jobs_file(self, jobs):
        path = self.dir / "jobs.json"
        path.write_text(json.dumps(jobs))
        return str(path)

    def test_healthy_jobs_pass_and_write_a_summary(self):
        result = self.run_cli("--jobs-file", self.jobs_file([job("check", 20)] * 10))
        self.assertEqual(result.returncode, 0, result.stderr)
        summary = self.summary.read_text()
        self.assertIn("| check | 40 |", summary)
        self.assertNotIn("::error", result.stdout)

    def test_near_limit_warns_without_failing(self):
        result = self.run_cli("--jobs-file", self.jobs_file([job("check", 20)] * 8 + [job("check", 32)] * 2))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("::warning title=check is near its time limit::", result.stdout)

    def test_timeout_fails_with_an_annotation(self):
        result = self.run_cli("--jobs-file", self.jobs_file([job("check", 25)] * 9 + [job("check", 40.2, "cancelled")]))
        self.assertEqual(result.returncode, 1)
        self.assertIn("::error title=check is over its time budget::", result.stdout)
        self.assertIn("1 timeout", result.stdout)

    def test_fetch_failure_is_an_error_not_a_pass(self):
        bin_dir = self.dir / "bin"
        bin_dir.mkdir()
        gh = bin_dir / "gh"
        gh.write_text("#!/bin/sh\necho 'HTTP 403: rate limited' >&2\nexit 1\n")
        gh.chmod(0o755)
        result = self.run_cli("--repo", "intent-hq/intentd", stub_dir=bin_dir)
        self.assertEqual(result.returncode, 2)
        self.assertIn("rate limited", result.stderr)

    def test_fetch_reads_every_attempt_of_recent_runs(self):
        bin_dir = self.dir / "bin"
        bin_dir.mkdir()
        log = self.dir / "gh.log"
        gh = bin_dir / "gh"
        gh.write_text(
            "#!/bin/sh\n"
            f"echo \"$*\" >> {log}\n"
            "case \"$*\" in\n"
            "  *workflows/ci.yml/runs*) echo '{\"workflow_runs\": [{\"id\": 7}]}' ;;\n"
            "  *runs/7/jobs*) echo '{\"jobs\": [{\"id\": 70, \"name\": \"check\", \"conclusion\": \"cancelled\", "
            "\"started_at\": \"2026-12-03T06:59:00Z\", \"completed_at\": \"2026-12-03T07:39:12Z\"}, "
            "{\"id\": 71, \"name\": \"route\", \"conclusion\": \"cancelled\", "
            "\"started_at\": \"2026-12-03T06:59:00Z\", \"completed_at\": \"2026-12-03T06:59:30Z\"}]}' ;;\n"
            "  *check-runs/70/annotations*) echo '[{\"message\": \"The job has exceeded the maximum execution time of 40m0s\"}]' ;;\n"
            "  *) exit 9 ;;\n"
            "esac\n"
        )
        gh.chmod(0o755)
        result = self.run_cli("--repo", "intent-hq/intentd", "--runs", "5", stub_dir=bin_dir)
        self.assertEqual(result.returncode, 1, result.stderr)
        calls = log.read_text()
        self.assertIn("event=merge_group", calls)
        self.assertIn("status=completed", calls)
        self.assertIn("per_page=5", calls)
        self.assertIn("filter=all", calls)
        # Annotations are read only for cancelled jobs long enough to be a timeout.
        self.assertIn("check-runs/70/annotations", calls)
        self.assertNotIn("check-runs/71/annotations", calls)


    def test_fetch_pages_through_runs_and_jobs(self):
        # A run with many re-run attempts lists over 100 jobs; the timeout is
        # on the second page. --runs above 100 needs a second runs page.
        pages = self.dir / "pages"
        pages.mkdir()
        filler = {"name": "route", "conclusion": "success", "started_at": "2026-12-03T06:59:00Z", "completed_at": "2026-12-03T07:00:00Z"}
        timeout = {"name": "check", "conclusion": "cancelled", "started_at": "2026-12-03T06:59:00Z", "completed_at": "2026-12-03T07:39:12Z"}
        (pages / "runs1").write_text(json.dumps({"workflow_runs": [{"id": n} for n in range(1, 101)]}))
        (pages / "runs2").write_text(json.dumps({"workflow_runs": [{"id": 101}, {"id": 102}]}))
        (pages / "jobs1").write_text(json.dumps({"jobs": [filler] * 100}))
        (pages / "jobs2").write_text(json.dumps({"jobs": [timeout]}))
        (pages / "empty").write_text(json.dumps({"jobs": []}))
        bin_dir = self.dir / "bin"
        bin_dir.mkdir()
        log = self.dir / "gh.log"
        gh = bin_dir / "gh"
        gh.write_text(
            "#!/bin/sh\n"
            f"echo \"$*\" >> {log}\n"
            "case \"$*\" in\n"
            f"  *workflows/ci.yml/runs*\&page=1) cat {pages}/runs1 ;;\n"
            f"  *workflows/ci.yml/runs*\&page=2) cat {pages}/runs2 ;;\n"
            f"  *runs/102/jobs*\&page=1) cat {pages}/jobs1 ;;\n"
            f"  *runs/102/jobs*\&page=2) cat {pages}/jobs2 ;;\n"
            f"  *jobs*\&page=1) cat {pages}/empty ;;\n"
            "  *) exit 9 ;;\n"
            "esac\n"
        )
        gh.chmod(0o755)
        result = self.run_cli("--repo", "intent-hq/intentd", "--runs", "102", stub_dir=bin_dir)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("1 timeout", result.stdout)
        calls = log.read_text()
        self.assertIn("per_page=100&page=2", calls)
        self.assertNotIn("runs/103", calls)


if __name__ == "__main__":
    unittest.main()
