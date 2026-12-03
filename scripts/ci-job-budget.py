#!/usr/bin/env python3
"""Compare recent CI job durations with each job's `timeout-minutes`.

A job that runs close to its limit is ejected from the merge queue by a slow
runner even when every test passes: intentd's `check` job hit its 40-minute
limit in 5 of 60 merge-queue runs on 2026-12-02/03 (run 47054288483,
intentd#4035), after its median grew from ~17 to ~29 minutes in two weeks.
This makes that drift visible before the ejections start.

For each job of the workflow with an integer `timeout-minutes`, it reads the
jobs of the last N completed runs (every attempt, so a timed-out job that was
re-run still counts) and reports p50, p90 and the longest run. A cancelled job
whose check-run annotation says it exceeded the maximum execution time (or,
for offline job lists, that ran to within 30 seconds of its limit), or one
GitHub concludes `timed_out`, is a timeout; other cancellations (superseded
or ejected queue entries) are ignored.

Levels: `fail` on any timeout or p90 >= --fail of the limit, `warn` on
p90 >= --warn, `few` under --min-samples finished runs. Exit 1 on any
`fail`, 2 when the runs cannot be read, else 0.
"""

import argparse
from dataclasses import dataclass
import datetime as dt
import json
import os
from pathlib import Path
import re
import statistics
import subprocess
import sys

import yaml

ROOT = Path(__file__).resolve().parent.parent
TIMEOUT_SLACK_MINUTES = 0.5
# GitHub concludes a job that hit timeout-minutes `cancelled` and says why only
# in its check-run annotation; fetch() records it under this key.
EXCEEDED = "exceeded_time_limit"
EXCEEDED_MESSAGE = "exceeded the maximum execution time"
ANNOTATE_AFTER_MINUTES = 5


@dataclass(frozen=True)
class Limit:
    key: str
    minutes: int
    names: frozenset
    patterns: tuple


@dataclass(frozen=True)
class Row:
    name: str
    limit: int
    samples: int
    timeouts: int
    p50: float
    p90: float
    longest: float
    level: str


def parse_time(value):
    return dt.datetime.fromisoformat(value.replace("Z", "+00:00"))


def format_time(timestamp):
    return dt.datetime.fromtimestamp(timestamp, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


EXPRESSION = re.compile(r"\$\{\{\s*(.*?)\s*\}\}")


def job_names(key, job):
    """Exact names and name patterns a job's runs can carry."""
    name = job.get("name")
    matrix = (job.get("strategy") or {}).get("matrix")
    if not isinstance(name, str):
        return {key}, ((re.compile("^" + re.escape(key) + r" \(.+\)$"),) if matrix else ())
    if not EXPRESSION.search(name):
        return {name}, ()
    names = set()
    include = matrix.get("include") if isinstance(matrix, dict) else None
    for leg in include if isinstance(include, list) else []:
        def value(found):
            field = found[1].removeprefix("matrix.")
            return str(leg[field]) if found[1].startswith("matrix.") and field in leg else found[0]
        resolved = EXPRESSION.sub(value, name)
        if not EXPRESSION.search(resolved):
            names.add(resolved)
    parts = EXPRESSION.split(name)[::2]
    # A name that is only an expression would match every job.
    if not re.search(r"\w", "".join(parts)):
        return names, ()
    return names, (re.compile("^" + ".+".join(re.escape(part) for part in parts) + "$"),)


def load_limits(workflow_file):
    workflow = yaml.safe_load(Path(workflow_file).read_text())
    limits = {}
    for key, job in (workflow.get("jobs") or {}).items():
        minutes = job.get("timeout-minutes")
        if isinstance(minutes, int) and not isinstance(minutes, bool):
            names, patterns = job_names(key, job)
            limits[key] = Limit(key, minutes, frozenset(names), patterns)
    return limits


def match(limits, name):
    exact = next((limit for limit in limits.values() if name in limit.names), None)
    return exact or next((limit for limit in limits.values() if any(p.match(name) for p in limit.patterns)), None)


def minutes(job):
    if not job.get("started_at") or not job.get("completed_at"):
        return None
    return (parse_time(job["completed_at"]) - parse_time(job["started_at"])).total_seconds() / 60


def assess(limits, jobs, *, warn=0.75, fail=0.85, min_samples=5):
    durations = {}
    timeouts = {}
    owners = {}
    for job in jobs:
        limit = match(limits, job.get("name", ""))
        took = minutes(job)
        if limit is None or took is None:
            continue
        name = job["name"]
        conclusion = job.get("conclusion")
        timed_out = conclusion == "timed_out" or (conclusion == "cancelled" and (
            job.get(EXCEEDED) or took >= limit.minutes - TIMEOUT_SLACK_MINUTES))
        if conclusion not in ("success", "failure") and not timed_out:
            continue
        owners[name] = limit
        durations.setdefault(name, []).append(took)
        timeouts[name] = timeouts.get(name, 0) + timed_out
    rows = []
    for name, values in durations.items():
        limit = owners[name].minutes
        ordered = sorted(values)
        p50 = statistics.median(ordered)
        p90 = statistics.quantiles(ordered, n=10, method="inclusive")[-1] if len(ordered) > 1 else ordered[0]
        longest = ordered[-1]
        if timeouts[name] or (len(values) >= min_samples and p90 >= fail * limit):
            level = "fail"
        elif len(values) < min_samples:
            level = "few"
        elif p90 >= warn * limit:
            level = "warn"
        else:
            level = "ok"
        rows.append(Row(name, limit, len(values), timeouts[name], round(p50, 1), round(p90, 1), round(longest, 1), level))
    return sorted(rows, key=lambda row: (-row.p90 / row.limit, row.name))


def gh_json(path):
    result = subprocess.run(["gh", "api", path], capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"gh api {path} failed (exit {result.returncode}): {result.stderr.strip()}")
    return json.loads(result.stdout)


def pages(path, field, limit=None):
    """Items of a paginated list endpoint, up to `limit` (all when None)."""
    per_page = min(limit or 100, 100)
    items = []
    page = 1
    while limit is None or len(items) < limit:
        batch = gh_json(f"{path}&per_page={per_page}&page={page}").get(field, [])
        items.extend(batch)
        if len(batch) < per_page:
            break
        page += 1
    return items[:limit]


def fetch(repo, workflow, event, runs):
    listing = pages(f"repos/{repo}/actions/workflows/{workflow}/runs?event={event}&status=completed", "workflow_runs", runs)
    jobs = []
    for run in listing:
        # filter=all keeps earlier attempts, so a timed-out job that was re-run still counts.
        jobs.extend(pages(f"repos/{repo}/actions/runs/{run['id']}/jobs?filter=all", "jobs"))
    # A timeout from before a limit was raised is not near the current limit,
    # so ask GitHub why each cancelled job of some length stopped.
    for job in jobs:
        took = minutes(job)
        if job.get("conclusion") == "cancelled" and job.get("id") and took and took >= ANNOTATE_AFTER_MINUTES:
            notes = gh_json(f"repos/{repo}/check-runs/{job['id']}/annotations")
            job[EXCEEDED] = any(EXCEEDED_MESSAGE in str(note.get("message", "")) for note in notes)
    return jobs


def render(rows, *, event, runs, warn, fail):
    lines = [
        f"### CI job time budget ({event}, last {runs} runs)",
        "",
        f"Warn at p90 >= {warn:.0%} of the limit; fail at p90 >= {fail:.0%} or on any timeout.",
        "",
        "| Job | Limit (min) | Runs | Timeouts | p50 | p90 | Longest | p90 / limit | Level |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for row in rows:
        lines.append(
            f"| {row.name} | {row.limit} | {row.samples} | {row.timeouts} | {row.p50} | {row.p90} | "
            f"{row.longest} | {row.p90 / row.limit:.0%} | {row.level} |"
        )
    return "\n".join(lines) + "\n"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", "intent-hq/intentd"))
    parser.add_argument("--workflow", default="ci.yml")
    parser.add_argument("--workflow-file", default=str(ROOT / ".github/workflows/ci.yml"))
    parser.add_argument("--event", default="merge_group")
    parser.add_argument("--runs", type=int, default=40)
    parser.add_argument("--warn", type=float, default=0.75)
    parser.add_argument("--fail", type=float, default=0.85)
    parser.add_argument("--min-samples", type=int, default=5)
    parser.add_argument("--jobs-file", help="read jobs from this JSON list instead of the GitHub API")
    args = parser.parse_args(argv)

    limits = load_limits(args.workflow_file)
    try:
        if args.jobs_file:
            jobs = json.loads(Path(args.jobs_file).read_text())
        else:
            jobs = fetch(args.repo, args.workflow, args.event, args.runs)
    except (OSError, RuntimeError, ValueError) as error:
        print(f"ci-job-budget: cannot read recent jobs: {error}", file=sys.stderr)
        return 2
    rows = assess(limits, jobs, warn=args.warn, fail=args.fail, min_samples=args.min_samples)
    table = render(rows, event=args.event, runs=args.runs, warn=args.warn, fail=args.fail)
    print(table)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as handle:
            handle.write(table)
    for row in rows:
        detail = (f"p90 {row.p90} of {row.limit} min ({row.p90 / row.limit:.0%}), longest {row.longest}, "
                  f"{row.timeouts} timeout(s) in {row.samples} runs. Split the job or raise its limit with a reason.")
        if row.level == "fail":
            print(f"::error title={row.name} is over its time budget::{detail}")
        elif row.level == "warn":
            print(f"::warning title={row.name} is near its time limit::{detail}")
    return 1 if any(row.level == "fail" for row in rows) else 0


if __name__ == "__main__":
    sys.exit(main())
