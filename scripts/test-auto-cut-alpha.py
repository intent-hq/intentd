#!/usr/bin/env python3
"""Execute the actual workflow shell with offline gh fixtures and real git."""
import json
import os
import re
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[1]
OUTCOMES = 'noop|throttle|hold|defer|skip|refuse|dry-run|merge|queue|error'
DECISION = re.compile(r'^auto-cut-decision: (?P<outcome>%s) (?P<reason>[a-z0-9]+(?:-[a-z0-9]+)*) \S.*$' % OUTCOMES)
Fixture = runpy.run_path(str(ROOT / 'scripts/test-release-pr-fast-path.py'))['Fixture']
MOCK = r'''
import datetime, json, os, pathlib, subprocess, sys
path = pathlib.Path(os.environ['MOCK_STATE'])
s = json.loads(path.read_text())
a = sys.argv[1:]
s['calls'].append({'args': a, 'token': os.environ.get('GH_TOKEN')})
path.write_text(json.dumps(s))
def emit(value):
    if '--jq' in a:
        subprocess.run(['jq', '-r', a[a.index('--jq') + 1]], input=json.dumps(value), text=True, check=True)
    else:
        print(json.dumps(value))
if a[:2] == ['pr', 'list']:
    emit([s['pr']])
elif a[:2] == ['pr', 'view']:
    fields = a[a.index('--json') + 1].split(',')
    emit({k: s.get('pr_state', 'OPEN') if k == 'state' else s['detail'][k] for k in fields})
elif a[:2] == ['api', 'graphql']:
    query = a[a.index('-f') + 1]
    if 'viewer' in query:
        print('release-bot')
    elif 'ReopenedEvent' in query:
        if s.get('head_info_error'): sys.exit(1)
        reopened = s.get('reopened')
        emit({'data': {'repository': {'pullRequest': {
            'commits': {'nodes': [{'commit': {'oid': s['detail']['headRefOid'], 'committedDate': s.get('head_committed', '2000-01-01T00:00:00Z')}}]},
            'timelineItems': {'nodes': [{'createdAt': reopened}] if reopened else []}}}}})
    else:
        if s.get('thread_error'): sys.exit(1)
        print(s.get('unresolved', 0))
elif a[:2] == ['pr', 'merge']:
    if s.get('changed_head'):
        if '--match-head-commit' in a:
            print('head changed; refusing', file=sys.stderr)
            sys.exit(1)
    s['merged'] = '--admin' in a
    s['submitted'] = True
    path.write_text(json.dumps(s))
elif a[:2] in (['pr', 'close'], ['pr', 'reopen']):
    if s.get(a[1] + '_error'): sys.exit(1)
    if a[1] == 'reopen':
        s['reopened'] = datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    path.write_text(json.dumps(s))
elif a[:1] == ['api'] and '/actions/runs/' in ' '.join(a) and '/jobs?' in ' '.join(a):
    if s.get('run_jobs_error'): sys.exit(1)
    url = next(x for x in a[1:] if '/actions/runs/' in x)
    run_id = url.split('/actions/runs/', 1)[1].split('/jobs', 1)[0]
    default_jobs = [
        {'name': 'build (aarch64-apple-darwin)', 'status': 'completed', 'conclusion': 'success'},
        {'name': 'Windows post-merge (x86_64-pc-windows-msvc, unit)', 'status': 'completed', 'conclusion': 'success'},
        {'name': 'Windows post-merge (x86_64-pc-windows-msvc, integration)', 'status': 'completed', 'conclusion': 'success'},
        {'name': 'Windows post-merge (x86_64-pc-windows-msvc, e2e)', 'status': 'completed', 'conclusion': 'success'},
    ]
    jobs = s.get('run_jobs_by_id', {}).get(run_id, default_jobs)
    emit({'total_count': len(jobs), 'jobs': jobs})
elif a[:1] == ['api'] and '/actions/runs?' in a[1]:
    # Every workflow run on the Release PR head, of any workflow or event.
    if s.get('head_runs_error'): sys.exit(1)
    emit({'total_count': s.get('head_runs', 1), 'workflow_runs': []})
elif a[:1] == ['api'] and '/actions/workflows/ci.yml/runs' in ' '.join(a):
    if s.get('main_runs_error'): sys.exit(1)
    by_sha = s.get('main_runs_by_sha')
    runs = s['main_runs']
    if by_sha is not None and 'head_sha=' in a[1]:
        sha = a[1].split('head_sha=', 1)[1].split('&', 1)[0]
        runs = by_sha.get(sha, [])
    emit({'total_count': len(runs), 'workflow_runs': runs})
elif a[:1] == ['api'] and a[1].endswith('/git/ref/heads/main'):
    if s.get('main_error'): sys.exit(1)
    emit({'object': {'sha': s['main_tip']}})
elif a[:1] == ['api'] and 'matching-refs' in ' '.join(a):
    print('v0.9.134')
elif a[:1] == ['api'] and '/commits/' in ' '.join(a):
    print(s.get('last_cut', '2000-01-01T00:00:00Z'))
elif a[:1] == ['api'] and '/compare/' in ' '.join(a):
    if s.get('compare_error'): sys.exit(1)
    if 'compare' in s:
        status = s['compare']
    else:
        # Answer like GitHub's compare API, from the fixture repository.
        base, head = a[1].rsplit('/', 1)[1].split('...')
        def contains(old, new):
            return subprocess.run(['git', 'merge-base', '--is-ancestor', old, new], capture_output=True).returncode == 0
        if base == head:
            status = 'identical'
        elif contains(base, head):
            status = 'ahead'
        elif contains(head, base):
            status = 'behind'
        else:
            status = 'diverged'
    emit({'status': status})
else:
    raise SystemExit('unexpected gh call: ' + repr(a))
'''


class AutoCutTests(Fixture):
    def setUp(self):
        super().setUp()
        self.bump(sitter=True)
        self.head = self.commit()
        self.git('remote', 'add', 'origin', str(self.repo))
        self.bin = self.repo / 'bin'
        self.bin.mkdir()
        gh = self.bin / 'gh'
        gh.write_text(f'#!{sys.executable} -S\n' + MOCK)
        gh.chmod(0o755)
        self.forbid_polling()
        self.state = {
            'calls': [], 'pr': {'number': 42, 'title': 'chore: release', 'headRefName': 'release-plz-test', 'isDraft': False, 'labels': [], 'isCrossRepository': False, 'author': {'login': 'release-bot'}},
            'main_tip': self.base,
            'detail': {'isDraft': False, 'mergeable': 'MERGEABLE', 'mergeStateStatus': 'CLEAN', 'statusCheckRollup': [{'name': 'CI Gate', 'conclusion': 'SUCCESS'}], 'headRefOid': self.head, 'baseRefName': 'main', 'reviewDecision': ''},
            # The push-event ci.yml run on main's live tip (the commit being
            # released): carries the post-merge Windows validation.
            'main_runs': [self.main_run(1, 'completed', 'success')],
        }
        self.initial_state = json.loads(json.dumps(self.state))
        self.env = {**os.environ, 'PATH': f'{self.bin}:{os.environ["PATH"]}', 'MOCK_STATE': str(self.repo / 'state'), 'GH_TOKEN': 'read-token', 'RELEASE_PLZ_TOKEN': 'merge-token', 'GITHUB_REPOSITORY': 'intent-hq/intentd', 'EVENT_NAME': 'workflow_dispatch', 'DRY_RUN': 'false', 'HEAD_COMMIT_MSG': 'fix: example'}
        self.env.pop('GITHUB_TOKEN', None)
        # Execute trusted helpers from the workflow checkout, never PR blobs.
        dest = self.repo / 'scripts'
        dest.mkdir()
        for source in (ROOT / 'scripts').glob('release-pr-fast-path.*'):
            shutil.copy(source, dest / source.name)

    @staticmethod
    def merge_step():
        workflow = (ROOT / '.github/workflows/auto-cut-alpha.yml').read_text()
        step = workflow.split('      - name: Merge the Release PR when green\n', 1)[1]
        return textwrap.dedent(step.split('        run: |\n', 1)[1])

    def run_workflow(self, expect_status=0, **env):
        self.env.update(env)
        state_path = self.repo / 'state'
        state_path.write_text(json.dumps(self.state))
        summary = self.repo / 'step-summary'
        summary.write_text('')
        self.env['GITHUB_STEP_SUMMARY'] = str(summary)
        # Hang guard only; the longest fixture makes ~40 mocked polls.
        result = subprocess.run(['bash', '-euo', 'pipefail', '-c', self.merge_step()], cwd=self.repo, env=self.env, capture_output=True, text=True, timeout=60)
        self.state = json.loads(state_path.read_text())
        self.assertEqual(result.returncode, expect_status, result.stdout + result.stderr)
        # Decision contract (read by monorepo `make release-status`): every
        # run, on every exit path, prints exactly one decision line and
        # mirrors it to the step summary.
        lines = [line for line in result.stdout.splitlines() if line.startswith('auto-cut-decision:')]
        self.assertEqual(len(lines), 1, result.stdout)
        self.assertRegex(lines[0], DECISION)
        self.assertEqual(summary.read_text().splitlines(), lines)
        self.last_decision = tuple(DECISION.match(lines[0]).group('outcome', 'reason'))
        return result.stdout

    def forbid_polling(self):
        sleep = self.bin / 'sleep'
        sleep.write_text('#!/bin/sh\necho "Unexpected polling" >&2\nexit 97\n')
        sleep.chmod(0o755)

    def reset(self):
        # Fresh gh state, real clock and no-polling sleep for the next
        # subtest, reusing the fixture repository.
        self.state = json.loads(json.dumps(self.initial_state))
        (self.bin / 'date').unlink(missing_ok=True)
        self.forbid_polling()

    def finish_ci_after_polls(self, polls=1):
        # After `polls` sleeps, the Release PR's CI Gate turns green.
        self.update_after_polls(polls, {'mergeStateStatus': 'CLEAN', 'statusCheckRollup': [{'name': 'CI Gate', 'conclusion': 'SUCCESS'}]})

    def update_after_polls(self, polls, detail, seconds_per_poll=30, stages=None):
        # Each "sleep" records a poll and advances the fake clock; after
        # `polls` of them the Release PR detail takes the given values
        # (`stages` maps several poll counts to successive updates).
        stages = {str(k): v for k, v in (stages or {polls: detail}).items()}
        sleep = self.bin / 'sleep'
        sleep.write_text(f"""#!{sys.executable} -S
import json, os, pathlib
path = pathlib.Path(os.environ['MOCK_STATE'])
s = json.loads(path.read_text())
s['polls'] = s.get('polls', 0) + 1
update = json.loads({json.dumps(json.dumps(stages))}).get(str(s['polls']))
if update:
    s['detail'].update(update)
path.write_text(json.dumps(s))
""")
        sleep.chmod(0o755)
        # `date +%s` returns real start time plus seconds_per_poll per poll,
        # so wait budgets are exercised without real waiting; every other
        # date call goes to the real binary.
        real = shutil.which('date')
        date = self.bin / 'date'
        date.write_text(f"""#!{sys.executable} -S
import json, os, pathlib, sys
if sys.argv[1:] == ['+%s']:
    s = json.loads(pathlib.Path(os.environ['MOCK_STATE']).read_text())
    print(int(os.environ['FAKE_EPOCH']) + s.get('polls', 0) * {seconds_per_poll})
else:
    os.execv({real!r}, [{real!r}, *sys.argv[1:]])
""")
        date.chmod(0o755)
        import time
        self.env['FAKE_EPOCH'] = str(int(time.time()))

    def tearDown(self):
        (self.bin / 'date').unlink(missing_ok=True)
        super().tearDown()

    @staticmethod
    def main_run(run_id, status, conclusion):
        return {'id': run_id, 'status': status, 'conclusion': conclusion,
                'html_url': f'https://github.com/intent-hq/intentd/actions/runs/{run_id}'}

    def finish_main_ci_after_polls(self, polls=1):
        # Each "sleep" records a poll; after `polls` of them main's
        # post-merge CI run turns green.
        sleep = self.bin / 'sleep'
        sleep.write_text(f"""#!{sys.executable} -S
import json, os, pathlib
path = pathlib.Path(os.environ['MOCK_STATE'])
s = json.loads(path.read_text())
s['polls'] = s.get('polls', 0) + 1
if s['polls'] >= {polls}:
    for run in s['main_runs']:
        run['status'], run['conclusion'] = 'completed', 'success'
path.write_text(json.dumps(s))
""")
        sleep.chmod(0o755)

    def main_ci_calls(self):
        return [c['args'] for c in self.state['calls'] if '/actions/workflows/ci.yml/runs' in ' '.join(c['args'])]

    def pending_ci(self):
        self.state['detail']['mergeStateStatus'] = 'BLOCKED'
        self.state['detail']['statusCheckRollup'] = [{'name': 'CI Gate', 'status': 'IN_PROGRESS', 'conclusion': None}]

    def merge_calls(self):
        return [c for c in self.state['calls'] if c['args'][:2] == ['pr', 'merge']]

    @staticmethod
    def minutes_ago(minutes):
        import datetime
        moment = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=minutes)
        return moment.strftime('%Y-%m-%dT%H:%M:%SZ')

    def no_ci_runs(self, minutes_old=15, reopened=None):
        # GitHub delivered no pull_request event for the head: it has no
        # workflow run at all, so CI Gate never reports (intentd#3185, head
        # 3276c2c, 2026-11-09).
        self.state['detail']['mergeStateStatus'] = 'BLOCKED'
        self.state['detail']['statusCheckRollup'] = []
        self.state['head_runs'] = 0
        self.state['head_committed'] = self.minutes_ago(minutes_old)
        self.state['reopened'] = reopened

    def restart_calls(self):
        return [c for c in self.state['calls'] if c['args'][:2] in (['pr', 'close'], ['pr', 'reopen'])]

    @staticmethod
    def decision_line(output):
        return next(line for line in output.splitlines() if line.startswith('auto-cut-decision:'))

    def test_green_metadata_direct_merge_matches_tested_head(self):
        output = self.run_workflow()
        calls = self.merge_calls()
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]['token'], 'merge-token')
        self.assertEqual(calls[0]['args'], ['pr', 'merge', '42', '--repo', 'intent-hq/intentd', '--squash', '--match-head-commit', self.head, '--admin'])
        self.assertIn('Directly squash-merged', output)

    def test_green_main_post_merge_ci_on_the_release_base_allows_the_cut(self):
        output = self.run_workflow()
        calls = self.main_ci_calls()
        self.assertEqual(len(calls), 1)
        self.assertIn(f'repos/intent-hq/intentd/actions/workflows/ci.yml/runs?head_sha={self.base}&event=push&per_page=100', calls[0])
        self.assertEqual(len(self.merge_calls()), 1)
        self.assertIn("main's post-merge CI passed", output)

    def test_red_main_post_merge_ci_blocks_the_cut_without_waiting(self):
        # Windows validation runs only after merge; a red run on main must
        # hold the alpha until a fix or re-run turns it green.
        for event in ('push', 'schedule', 'workflow_dispatch'):
            for conclusion in ('failure', 'cancelled', 'timed_out', 'startup_failure', 'action_required', 'neutral', 'skipped', 'stale'):
                with self.subTest(event=event, conclusion=conclusion):
                    self.reset()
                    self.state['main_runs'] = [self.main_run(7, 'completed', conclusion)]
                    output = self.run_workflow(EVENT_NAME=event)
                    self.assertEqual(self.merge_calls(), [])
                    self.assertIn(f"main's post-merge CI concluded {conclusion}", output)
                    self.assertIn('actions/runs/7', output)

    def test_latest_main_run_decides(self):
        for runs, merged in (([self.main_run(1, 'completed', 'failure'), self.main_run(2, 'completed', 'success')], True),
                             ([self.main_run(3, 'completed', 'failure'), self.main_run(2, 'completed', 'success')], False)):
            with self.subTest(runs=runs):
                self.reset()
                self.state['main_runs'] = runs
                self.run_workflow(EVENT_NAME='schedule')
                self.assertEqual(len(self.merge_calls()), int(merged))

    def test_pending_main_post_merge_ci_waits_then_cuts(self):
        for event in ('push', 'schedule', 'workflow_dispatch'):
            for status in ('queued', 'in_progress', 'pending', 'waiting', 'requested'):
                with self.subTest(event=event, status=status):
                    self.reset()
                    self.state['main_runs'] = [self.main_run(5, status, None)]
                    self.finish_main_ci_after_polls(2)
                    output = self.run_workflow(EVENT_NAME=event)
                    self.assertEqual(self.state.get('polls'), 2)
                    self.assertEqual(len(self.merge_calls()), 1)
                    self.assertIn(f"main's post-merge CI is still {status} on {self.base} (https://github.com/intent-hq/intentd/actions/runs/5)", output)

    def test_pending_or_missing_main_ci_wait_is_bounded(self):
        for runs in ([self.main_run(5, 'in_progress', None)], []):
            with self.subTest(runs=runs):
                self.reset()
                self.state['main_runs'] = runs
                output = self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='0')
                self.assertEqual(self.merge_calls(), [])
                self.assertIn('budget exhausted', output)

    def test_missing_main_ci_gets_only_the_short_grace(self):
        self.state['main_runs'] = []
        self.finish_main_ci_after_polls(1)
        sleep = self.bin / 'sleep'
        sleep.write_text(sleep.read_text().replace("for run in s['main_runs']:", "s['main_runs'] = [{'id': 9, 'html_url': 'u'}]\n    for run in s['main_runs']:"))
        output = self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='25')
        self.assertEqual(self.state.get('polls'), 1)
        self.assertEqual(len(self.merge_calls()), 1)
        self.assertIn("main's post-merge CI has not started", output)

    def test_unreadable_main_ci_never_merges(self):
        self.state['main_runs_error'] = True
        output = self.run_workflow(EVENT_NAME='schedule')
        self.assertEqual(self.merge_calls(), [])
        self.assertIn('post-merge CI lookup failed', output)

    def test_dry_run_still_reports_a_red_main(self):
        self.state['main_runs'] = [self.main_run(4, 'completed', 'failure')]
        output = self.run_workflow(DRY_RUN='true')
        self.assertNotIn('DRY RUN: would', output)
        self.assertIn("main's post-merge CI concluded failure", output)

    def test_missing_or_failed_gate_skips(self):
        # A zero CI wait budget keeps the check-once behavior (the sleep stub
        # fails the run if anything polls).
        for checks in ([], [{'name': 'CI Gate', 'conclusion': 'FAILURE'}], [{'name': 'CI Gate', 'status': 'IN_PROGRESS', 'conclusion': None}]):
            with self.subTest(checks=checks):
                self.state['calls'] = []
                self.state['detail']['statusCheckRollup'] = checks
                self.run_workflow(AUTO_CUT_CI_WAIT_MINUTES='0')
                self.assertEqual(self.merge_calls(), [])

    def test_failed_gate_never_polls_even_with_ci_budget(self):
        # A failed required check is what makes GitHub report BLOCKED, so the
        # realistic shape is BLOCKED + FAILURE; push runs must not spend
        # their refresh budget on it either.
        for event in ('push', 'schedule', 'workflow_dispatch'):
            for merge_state in ('BLOCKED', 'CLEAN'):
                with self.subTest(event=event, merge_state=merge_state):
                    self.reset()
                    self.state['detail']['mergeStateStatus'] = merge_state
                    self.state['detail']['statusCheckRollup'] = [{'name': 'CI Gate', 'conclusion': 'FAILURE'}]
                    output = self.run_workflow(EVENT_NAME=event)
                    self.assertEqual(self.merge_calls(), [])
                    self.assertIn('CI Gate concluded unsuccessfully', output)

    def test_missing_gate_waits_only_a_short_grace(self):
        # CI that never starts must not hold every cron run for the full
        # budget (it gets a short grace instead). A zero budget proves no
        # wait; the green-after-one-poll case proves the grace still waits
        # for checks that are merely late.
        self.state['detail']['mergeStateStatus'] = 'BLOCKED'
        self.state['detail']['statusCheckRollup'] = []
        self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='0')
        self.assertEqual(self.merge_calls(), [])
        self.reset()
        self.state['detail']['mergeStateStatus'] = 'BLOCKED'
        self.state['detail']['statusCheckRollup'] = []
        self.finish_ci_after_polls(1)
        self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='25')
        self.assertEqual(self.state.get('polls'), 1)
        self.assertEqual(len(self.merge_calls()), 1)

    def test_unresolved_human_thread_exits_before_any_ci_wait(self):
        self.pending_ci()
        self.state['unresolved'] = 1
        output = self.run_workflow(EVENT_NAME='schedule')
        self.assertEqual(self.merge_calls(), [])
        self.assertIn('unresolved human review thread', output)

    def test_invalid_ci_wait_budget_fails_loudly(self):
        for value in ('40m', '31'):
            with self.subTest(value=value):
                output = self.run_workflow(expect_status=1, EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES=value)
                self.assertIn('AUTO_CUT_CI_WAIT_MINUTES must be whole minutes', output)
                self.assertEqual(self.last_decision, ('error', 'invalid-ci-wait'))

    def test_scheduled_and_dispatched_runs_wait_for_pending_release_ci(self):
        # Release-PR CI runs the ~13 min Linux checks; a cron run that checked
        # once kept finding it pending (intentd v0.11.8 stalled ~7 h).
        for event in ('schedule', 'workflow_dispatch'):
            with self.subTest(event=event):
                self.reset()
                self.pending_ci()
                self.finish_ci_after_polls(2)
                output = self.run_workflow(EVENT_NAME=event)
                self.assertEqual(self.state.get('polls'), 2)
                self.assertEqual(len(self.merge_calls()), 1)
                self.assertIn('waiting for CI Gate', output)

    def test_pending_ci_wait_is_bounded(self):
        self.pending_ci()
        self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='0')
        self.assertEqual(self.merge_calls(), [])

    def test_review_or_base_blockers_never_wait_for_ci(self):
        for field, value in (('reviewDecision', 'REVIEW_REQUIRED'), ('reviewDecision', 'CHANGES_REQUESTED'), ('baseRefName', 'other')):
            with self.subTest(field=field, value=value):
                self.reset()
                self.pending_ci()
                self.state['detail'][field] = value
                self.run_workflow(EVENT_NAME='schedule')
                self.assertEqual(self.merge_calls(), [])

    def test_held_draft_conflicted_behind_or_changes_requested_skips(self):
        original = json.loads(json.dumps(self.state))
        for field, value in [('hold', True), ('isDraft', True), ('mergeable', 'CONFLICTING'), ('mergeStateStatus', 'BEHIND'), ('mergeStateStatus', 'BLOCKED'), ('reviewDecision', 'CHANGES_REQUESTED'), ('reviewDecision', 'REVIEW_REQUIRED'), ('baseRefName', 'other')]:
            with self.subTest(field=field, value=value):
                self.state = json.loads(json.dumps(original))
                if field == 'hold':
                    self.state['pr']['labels'] = [{'name': 'hold-release'}]
                else:
                    self.state['detail'][field] = value
                self.run_workflow()
                self.assertEqual(self.merge_calls(), [])

    def test_unknown_mergeability_is_re_read_on_every_event(self):
        # intentd#2493: scheduled runs skipped on the first UNKNOWN read even
        # though GitHub recomputes mergeability within a minute.
        for event in ('schedule', 'workflow_dispatch', 'push'):
            with self.subTest(event=event):
                self.reset()
                self.state['detail']['mergeable'] = 'UNKNOWN'
                self.update_after_polls(1, {'mergeable': 'MERGEABLE'})
                output = self.run_workflow(EVENT_NAME=event)
                self.assertEqual(self.state.get('polls'), 1)
                self.assertEqual(len(self.merge_calls()), 1)
                self.assertIn('mergeable=UNKNOWN) — re-reading in 30s.', output)

    def test_persistent_unknown_mergeability_skips_after_bounded_reads(self):
        self.state['detail']['mergeable'] = 'UNKNOWN'
        self.update_after_polls(99, {})
        output = self.run_workflow(EVENT_NAME='schedule')
        self.assertEqual(self.state.get('polls'), 4)
        self.assertEqual(self.merge_calls(), [])
        self.assertIn('mergeable=UNKNOWN); skipping.', output)

    def test_unknown_after_push_budget_still_gets_bounded_reads(self):
        # The 07:39 shape from intentd#2493: a push run spends its 15-min
        # refresh budget waiting for CI; CI then goes green while GitHub
        # recomputes mergeability. That UNKNOWN must be re-read, not skipped.
        self.pending_ci()
        green = {'mergeStateStatus': 'CLEAN', 'mergeable': 'UNKNOWN',
                 'statusCheckRollup': [{'name': 'CI Gate', 'conclusion': 'SUCCESS'}]}
        self.update_after_polls(None, None, seconds_per_poll=8 * 60,
                                stages={2: green, 3: {'mergeable': 'MERGEABLE'}})
        output = self.run_workflow(EVENT_NAME='push')
        self.assertEqual(self.state.get('polls'), 3)
        self.assertEqual(len(self.merge_calls()), 1)
        self.assertIn('mergeable=UNKNOWN) — re-reading in 30s.', output)

    def test_missing_gate_beside_running_ci_gets_the_full_ci_budget(self):
        # CI Gate needs every CI job, so it only appears once CI finishes.
        # Three 400-second polls (20 min) outlast the 5-min missing grace;
        # with CI visibly running they fit the 25-min CI budget, and the
        # gate turns green on the third.
        running = [{'name': 'check', 'workflowName': 'CI', 'status': 'IN_PROGRESS', 'conclusion': None},
                   {'name': 'route', 'workflowName': 'CI', 'status': 'COMPLETED', 'conclusion': 'SUCCESS'}]
        self.state['detail']['mergeStateStatus'] = 'BLOCKED'
        self.state['detail']['statusCheckRollup'] = running
        self.update_after_polls(3, {'mergeStateStatus': 'CLEAN', 'statusCheckRollup': [{'name': 'CI Gate', 'workflowName': 'CI', 'status': 'COMPLETED', 'conclusion': 'SUCCESS'}]}, seconds_per_poll=400)
        output = self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='25')
        self.assertEqual(self.state.get('polls'), 3)
        self.assertEqual(len(self.merge_calls()), 1)
        self.assertIn('but CI is still running', output)

    def test_each_unknown_episode_gets_its_own_grace(self):
        # An UNKNOWN right after the refresh must not use up the grace for
        # the UNKNOWN that follows CI turning green after the push budget.
        self.state['detail']['mergeable'] = 'UNKNOWN'
        pending = {'mergeable': 'MERGEABLE', 'mergeStateStatus': 'BLOCKED',
                   'statusCheckRollup': [{'name': 'check', 'workflowName': 'CI', 'status': 'IN_PROGRESS', 'conclusion': None}]}
        green = {'mergeable': 'UNKNOWN', 'mergeStateStatus': 'CLEAN',
                 'statusCheckRollup': [{'name': 'CI Gate', 'workflowName': 'CI', 'status': 'COMPLETED', 'conclusion': 'SUCCESS'}]}
        self.update_after_polls(None, None, stages={4: pending, 40: green, 42: {'mergeable': 'MERGEABLE'}})
        self.run_workflow(EVENT_NAME='push')
        self.assertEqual(self.state.get('polls'), 42)
        self.assertEqual(len(self.merge_calls()), 1)

    def test_missing_gate_beside_a_failed_ci_job_keeps_the_short_grace(self):
        # A failed CI job dooms the gate; do not hold the run for 25 min.
        doomed = [{'name': 'check', 'workflowName': 'CI', 'status': 'COMPLETED', 'conclusion': 'FAILURE'},
                  {'name': 'coverage-changed', 'workflowName': 'CI', 'status': 'IN_PROGRESS', 'conclusion': None}]
        self.state['detail']['mergeStateStatus'] = 'BLOCKED'
        self.state['detail']['statusCheckRollup'] = doomed
        self.update_after_polls(99, {}, seconds_per_poll=400)
        output = self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='25')
        self.assertEqual(self.state.get('polls'), 1)
        self.assertEqual(self.merge_calls(), [])
        self.assertNotIn('but CI is still running', output)

    def test_missing_gate_without_ci_activity_keeps_the_short_grace(self):
        # Only finished CI jobs or other workflows: CI is not running, so the
        # 5-min grace applies — one 400-second poll exhausts it.
        idle = [{'name': 'route', 'workflowName': 'CI', 'status': 'COMPLETED', 'conclusion': 'SUCCESS'},
                {'name': 'probe', 'workflowName': 'Release', 'status': 'IN_PROGRESS', 'conclusion': None}]
        self.state['detail']['mergeStateStatus'] = 'BLOCKED'
        self.state['detail']['statusCheckRollup'] = idle
        self.update_after_polls(99, {}, seconds_per_poll=400)
        output = self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='25')
        self.assertEqual(self.state.get('polls'), 1)
        self.assertEqual(self.merge_calls(), [])
        self.assertIn('CI Gate has not reported on the current head yet; CI wait budget exhausted', output)

    def test_running_ci_wait_is_still_bounded(self):
        running = [{'name': 'check', 'workflowName': 'CI', 'status': 'QUEUED', 'conclusion': None}]
        self.state['detail']['mergeStateStatus'] = 'BLOCKED'
        self.state['detail']['statusCheckRollup'] = running
        self.update_after_polls(99, {}, seconds_per_poll=400)
        output = self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='25')
        self.assertEqual(self.state.get('polls'), 4)
        self.assertEqual(self.merge_calls(), [])
        self.assertIn('CI wait budget exhausted', output)

    def test_head_without_any_workflow_run_restarts_ci_then_cuts(self):
        # The reopen uses the PAT (a GITHUB_TOKEN reopen starts no
        # workflows), and the run keeps waiting for the restarted CI.
        self.no_ci_runs()
        self.finish_ci_after_polls(2)
        output = self.run_workflow(EVENT_NAME='schedule')
        calls = self.restart_calls()
        self.assertEqual([c['args'][:2] for c in calls], [['pr', 'close'], ['pr', 'reopen']])
        self.assertEqual({c['token'] for c in calls}, {'merge-token'})
        self.assertTrue(all(c['args'][2] == '42' for c in calls))
        self.assertEqual(len(self.merge_calls()), 1)
        self.assertEqual(self.last_decision, ('merge', 'direct-merge'))
        self.assertIn('restarted CI', self.decision_line(output))

    def test_restart_without_ci_budget_reports_it(self):
        self.no_ci_runs()
        output = self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='0')
        self.assertEqual(len(self.restart_calls()), 2)
        self.assertEqual(self.last_decision, ('defer', 'ci-restarted'))
        self.assertIn('no workflow runs for 15 min', self.decision_line(output))

    def test_push_run_restarts_once_when_the_head_ages_past_the_threshold(self):
        # Head 8 min old: polls 1-3 stay under 10 min, poll 4 restarts, and
        # the later missing reads must not close the PR again.
        self.no_ci_runs(minutes_old=8)
        self.finish_ci_after_polls(8)
        self.run_workflow(EVENT_NAME='push')
        self.assertEqual([c['args'][1] for c in self.restart_calls()], ['close', 'reopen'])
        restart = self.state['calls'].index(self.restart_calls()[0])
        polls_before = sum(1 for c in self.state['calls'][:restart] if c['args'][:2] == ['pr', 'view'])
        self.assertEqual(polls_before, 5)
        self.assertEqual(len(self.merge_calls()), 1)

    def test_ci_restart_needs_an_old_head_with_no_runs_and_no_earlier_restart(self):
        cases = [
            ('young head', lambda: self.no_ci_runs(minutes_old=5), {}),
            ('head has runs', lambda: (self.no_ci_runs(), self.state.update(head_runs=1)), {}),
            ('already reopened for this head', lambda: self.no_ci_runs(reopened=self.minutes_ago(5)), {}),
            ('head info unreadable', lambda: (self.no_ci_runs(), self.state.update(head_info_error=True)), {}),
            ('runs unreadable', lambda: (self.no_ci_runs(), self.state.update(head_runs_error=True)), {}),
            ('dry run', self.no_ci_runs, {'DRY_RUN': 'true'}),
        ]
        for name, setup, env in cases:
            with self.subTest(name):
                self.reset()
                setup()
                output = self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='0', **{'DRY_RUN': 'false', **env})
                self.assertEqual(self.restart_calls(), [])
                self.assertEqual(self.last_decision, ('defer', 'ci-gate-missing'))
                if name == 'already reopened for this head':
                    self.assertIn('already restarted', self.decision_line(output))
                if name == 'dry run':
                    self.assertIn('would close and reopen', output)

    def test_reopen_before_the_head_commit_does_not_count_as_a_restart(self):
        self.no_ci_runs(reopened=self.minutes_ago(30))
        self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='0')
        self.assertEqual(self.last_decision, ('defer', 'ci-restarted'))

    def test_failed_close_leaves_the_pr_open_and_waits_as_before(self):
        self.no_ci_runs()
        self.state['close_error'] = True
        self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='0')
        self.assertEqual(self.last_decision, ('defer', 'ci-gate-missing'))
        self.assertEqual([c['args'][1] for c in self.restart_calls()], ['close'])
        self.assertEqual(self.merge_calls(), [])

    def test_close_that_failed_but_took_effect_is_reopened(self):
        # The close reported an error yet the PR reads CLOSED: reopen it, and
        # fail loudly when that does not work either.
        self.no_ci_runs()
        self.state.update(close_error=True, pr_state='CLOSED')
        self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='0')
        self.assertEqual([c['args'][1] for c in self.restart_calls()], ['close', 'reopen'])
        self.assertEqual(self.last_decision, ('defer', 'ci-gate-missing'))
        self.reset()
        self.no_ci_runs()
        self.state.update(close_error=True, reopen_error=True, pr_state='CLOSED')
        self.run_workflow(expect_status=1, EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='0')
        self.assertEqual(self.last_decision, ('error', 'ci-restart-failed'))

    def test_failed_reopen_fails_loudly(self):
        # A closed Release PR stalls every later run; a red run asks a human
        # to reopen it.
        self.no_ci_runs()
        self.state['reopen_error'] = True
        output = self.run_workflow(expect_status=1, EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='0')
        self.assertEqual(self.last_decision, ('error', 'ci-restart-failed'))
        self.assertEqual([c['args'][1] for c in self.restart_calls()], ['close', 'reopen', 'reopen'])
        self.assertIn('reopen it by hand', output)

    def test_untrusted_or_fork_pr_skips(self):
        for key, value in [('author', {'login': 'outsider'}), ('isCrossRepository', True), ('headRefName', 'ordinary')]:
            with self.subTest(key=key):
                old = self.state['pr'][key]
                self.state['calls'] = []
                self.state['pr'][key] = value
                self.run_workflow()
                self.assertEqual(self.merge_calls(), [])
                self.state['pr'][key] = old

    def test_unresolved_human_threads_or_unreadable_threads_skip(self):
        for fixture in ({'unresolved': 1}, {'thread_error': True, 'unresolved': 0}):
            self.state.update(fixture)
            self.state['calls'] = []
            self.run_workflow()
            self.assertEqual(self.merge_calls(), [])

    def test_changed_head_cannot_merge(self):
        self.state['changed_head'] = True
        output = self.run_workflow()
        self.assertFalse(self.state.get('submitted', False))
        self.assertNotIn('Directly squash-merged', output)

    def test_dry_run_describes_direct_merge_without_mutation(self):
        output = self.run_workflow(DRY_RUN='true')
        self.assertEqual(self.merge_calls(), [])
        self.assertIn('direct', output.lower())

    def test_metadata_mismatch_uses_queue_without_claiming_merge(self):
        self.write('crates/intentd/src/main.rs', 'fn main() { panic!(); }\n')
        self.state['detail']['headRefOid'] = self.commit()
        output = self.run_workflow()
        call = self.merge_calls()[0]['args']
        self.assertNotIn('--admin', call)
        self.assertIn('--match-head-commit', call)
        self.assertIn('queue', output.lower())
        self.assertNotIn('Squash-merged', output)

    def test_pr_helper_is_never_executed(self):
        path = 'scripts/release-pr-fast-path.sh'
        trusted = (self.repo / path).read_text()
        self.write(path, '#!/bin/sh\ntouch unsafe-pr-code-ran\necho fast_path=true\n')
        self.state['detail']['headRefOid'] = self.commit()
        self.write(path, trusted)
        self.run_workflow()
        self.assertFalse((self.repo / 'unsafe-pr-code-ran').exists())
        self.assertNotIn('--admin', self.merge_calls()[0]['args'])

    def test_missing_objects_fall_back_to_queue(self):
        # GitHub knows the head (compare passes); only the local fetch fails.
        self.state['detail']['headRefOid'] = 'f' * 40
        self.state['compare'] = 'ahead'
        output = self.run_workflow()
        self.assertNotIn('--admin', self.merge_calls()[0]['args'])
        self.assertIn('queue', output.lower())

    def test_classifier_error_falls_back_to_queue(self):
        self.write('scripts/release-pr-fast-path.sh', '#!/bin/sh\nexit 2\n')
        self.run_workflow()
        self.assertNotIn('--admin', self.merge_calls()[0]['args'])

    def advance_main(self):
        # A commit lands on main that the Release PR head does not contain.
        self.git('checkout', '-q', self.base)
        self.write('unreleased', 'main advanced')
        self.git('add', 'unreleased')
        self.git('commit', '-qm', 'ci: main advanced')
        return self.git('rev-parse', 'HEAD')

    def refresh_head(self, tip):
        # release-plz rebuilds the release commit on top of main's tip.
        self.git('checkout', '-q', tip)
        self.git('cherry-pick', self.head)
        return self.git('rev-parse', 'HEAD')

    def test_stale_github_base_never_merges_behind_live_main(self):
        # v0.11.10 (cron run 39234998462, intentd#2506): GitHub reported the
        # PR's last-synced base (b4349bb0) as baseRefOid with CLEAN state
        # while main was already at 2d7c7bb0; the run merged one commit
        # behind main. Every event must compare against main's live tip.
        tip = self.advance_main()
        for event in ('schedule', 'workflow_dispatch', 'push'):
            with self.subTest(event=event):
                self.reset()
                self.state['main_tip'] = tip
                if event == 'push':
                    # Push runs retry within their 15-min budget, then skip.
                    self.update_after_polls(99, {}, seconds_per_poll=8 * 60)
                output = self.run_workflow(EVENT_NAME=event)
                self.assertEqual(self.merge_calls(), [])
                self.assertIn("behind main's live tip", output)
                self.assertEqual(self.state.get('polls', 0), 2 if event == 'push' else 0)

    def test_refreshed_head_on_live_main_merges_directly(self):
        # The classifier diffs against main's live tip, not the stale base:
        # against the stale base the main-only file would look like a
        # non-metadata change and force the queue path.
        tip = self.advance_main()
        refreshed = self.refresh_head(tip)
        for event in ('schedule', 'workflow_dispatch', 'push'):
            with self.subTest(event=event):
                self.reset()
                self.state['main_tip'] = tip
                self.state['detail']['headRefOid'] = refreshed
                self.run_workflow(EVENT_NAME=event)
                calls = self.merge_calls()
                self.assertEqual(len(calls), 1)
                self.assertIn('--admin', calls[0]['args'])
                self.assertIn(refreshed, calls[0]['args'])
                # Main's post-merge CI is read on the live tip being released.
                self.assertEqual([c[1] for c in self.main_ci_calls()], [f'repos/intent-hq/intentd/actions/workflows/ci.yml/runs?head_sha={tip}&event=push&per_page=100'])

    def test_unreadable_live_main_never_merges(self):
        for fixture in ({'main_error': True}, {'main_tip': 'not-a-sha'}, {'compare_error': True}):
            for event in ('schedule', 'workflow_dispatch', 'push'):
                with self.subTest(fixture=fixture, event=event):
                    self.reset()
                    self.state.update(fixture)
                    if event == 'push':
                        self.update_after_polls(99, {}, seconds_per_poll=8 * 60)
                    output = self.run_workflow(EVENT_NAME=event)
                    self.assertEqual(self.merge_calls(), [])
                    self.assertTrue("Could not read main's live tip" in output or "compare: unreadable" in output, output)

    def test_push_run_waits_for_refresh_past_live_main(self):
        tip = self.advance_main()
        refreshed = self.refresh_head(tip)
        self.state['main_tip'] = tip
        self.update_after_polls(2, {'headRefOid': refreshed})
        output = self.run_workflow(EVENT_NAME='push')
        self.assertEqual(self.state.get('polls'), 2)
        calls = self.merge_calls()
        self.assertEqual(len(calls), 1)
        self.assertIn(refreshed, calls[0]['args'])
        self.assertIn("behind main's live tip", output)

    def test_freshness_compares_live_main_with_the_tested_head(self):
        # One comparison per run, on every event: main's live tip against the
        # head that will be merged (on push runs this subsumes PUSH_SHA).
        for event in ('schedule', 'workflow_dispatch', 'push'):
            with self.subTest(event=event):
                self.reset()
                self.run_workflow(EVENT_NAME=event)
                comparisons = [c['args'][1] for c in self.state['calls'] if '/compare/' in ' '.join(c['args'])]
                self.assertEqual(comparisons, [f'repos/intent-hq/intentd/compare/{self.base}...{self.head}'])
                self.assertEqual(len(self.merge_calls()), 1)

    def test_identical_or_diverged_head_never_merges(self):
        for status in ('identical', 'diverged'):
            with self.subTest(status=status):
                self.reset()
                self.state['compare'] = status
                output = self.run_workflow(EVENT_NAME='schedule')
                self.assertEqual(self.merge_calls(), [])
                self.assertIn("behind main's live tip", output)
                self.assertEqual('::warning::' in output, status == 'diverged')

    def test_local_check_rejects_head_without_live_main_despite_compare(self):
        # A compare API answer that disagrees with the fetched objects must
        # not reach the --admin route (nor the queue).
        self.state['main_tip'] = self.advance_main()
        self.state['compare'] = 'ahead'
        output = self.run_workflow(EVENT_NAME='schedule')
        self.assertEqual(self.merge_calls(), [])
        self.assertIn("does not contain main's live tip", output)

    def test_recent_release_throttles(self):
        import datetime
        self.state['last_cut'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        self.run_workflow(EVENT_NAME='schedule')
        self.assertEqual(self.merge_calls(), [])

    def test_throttle_defaults_to_15_minutes_and_is_configurable(self):
        # 14 min ago throttles under default 15 min; 16 min ago passes.
        self.state['last_cut'] = self.minutes_ago(14)
        output = self.run_workflow(EVENT_NAME='schedule')
        self.assertEqual(self.merge_calls(), [])
        self.assertEqual(self.last_decision, ('throttle', 'recent-cut'))
        self.assertIn('<15 min', output)

        self.reset()
        self.state['last_cut'] = self.minutes_ago(16)
        self.run_workflow(EVENT_NAME='schedule')
        self.assertEqual(len(self.merge_calls()), 1)

        # AUTO_CUT_THROTTLE_MINUTES='0' disables the throttle on automated runs.
        self.reset()
        self.state['last_cut'] = self.minutes_ago(1)
        self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_THROTTLE_MINUTES='0')
        self.assertEqual(len(self.merge_calls()), 1)

        # Custom throttle window is enforced; workflow_dispatch still bypasses it.
        self.reset()
        self.state['last_cut'] = self.minutes_ago(20)
        output = self.run_workflow(EVENT_NAME='workflow_run', AUTO_CUT_THROTTLE_MINUTES='30')
        self.assertEqual(self.merge_calls(), [])
        self.assertEqual(self.last_decision, ('throttle', 'recent-cut'))
        self.assertIn('<30 min', output)

        self.reset()
        self.state['last_cut'] = self.minutes_ago(20)
        self.run_workflow(EVENT_NAME='workflow_dispatch', AUTO_CUT_THROTTLE_MINUTES='30')
        self.assertEqual(len(self.merge_calls()), 1)

        # Leading-zero values parse as base 10 (never bash octal).
        self.reset()
        self.state['last_cut'] = self.minutes_ago(7)
        self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_THROTTLE_MINUTES='08')
        self.assertEqual(self.merge_calls(), [])
        self.assertEqual(self.last_decision, ('throttle', 'recent-cut'))

        # Invalid value warns and falls back to 15 minutes (never blocks cuts).
        self.reset()
        self.state['last_cut'] = self.minutes_ago(16)
        output = self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_THROTTLE_MINUTES='bogus')
        self.assertIn('invalid AUTO_CUT_THROTTLE_MINUTES', output)
        self.assertEqual(len(self.merge_calls()), 1)

    def test_workflow_run_trigger_and_schedule_contract(self):
        workflow = (ROOT / '.github/workflows/auto-cut-alpha.yml').read_text()
        self.assertIn('- cron: "*/10 * * * *"', workflow)
        self.assertIn('workflows: ["CI", "Release-plz"]', workflow)
        self.assertIn('branches: [main, "release-plz-*"]', workflow)
        self.assertIn("github.event.workflow_run.conclusion == 'success'", workflow)
        self.assertIn('github.event.workflow_run.head_repository.full_name == github.repository', workflow)
        self.assertIn("AUTO_CUT_THROTTLE_MINUTES: ${{ vars.AUTO_CUT_THROTTLE_MINUTES || '15' }}", workflow)

        # Runtime behavior for workflow_run: merges when green, obeys throttle,
        # waits for pending CI, and does not busy-poll pr-stale.
        self.run_workflow(EVENT_NAME='workflow_run', AUTO_CUT_THROTTLE_MINUTES='15')
        self.assertEqual(len(self.merge_calls()), 1)

        self.reset()
        self.pending_ci()
        self.finish_ci_after_polls(2)
        self.run_workflow(EVENT_NAME='workflow_run', AUTO_CUT_THROTTLE_MINUTES='15')
        self.assertEqual(self.state.get('polls'), 2)
        self.assertEqual(len(self.merge_calls()), 1)

        self.reset()
        self.state['main_tip'] = self.advance_main()
        self.run_workflow(EVENT_NAME='workflow_run', AUTO_CUT_THROTTLE_MINUTES='15')
        self.assertEqual(self.merge_calls(), [])
        self.assertEqual(self.last_decision, ('defer', 'pr-stale'))

    def commit_on_main(self, base, files, msg):
        self.git('checkout', '-q', base)
        for rel, content in files.items():
            self.write(rel, content)
            self.git('add', rel)
        self.git('commit', '-qm', msg)
        return self.git('rev-parse', 'HEAD')

    def test_non_runtime_tail_accepts_green_runtime_ancestor_ci(self):
        # Two consecutive non-runtime commits (docs/repo metadata/test script)
        # atop a runtime commit whose push CI already succeeded: missing,
        # running, or cancelled tip CI must not starve the cut.
        docs_tip = self.commit_on_main(self.base, {'README.md': 'updated\n', 'docs/note.md': 'hi\n'}, 'docs: update')
        meta_tip = self.commit_on_main(docs_tip, {'.github/CODEOWNERS': '* @intent-hq\n', 'scripts/test-foo.py': '# ok\n'}, 'chore: update test')
        refreshed = self.refresh_head(meta_tip)
        for tip_runs in ([], [self.main_run(8, 'in_progress', None)], [self.main_run(9, 'completed', 'cancelled')]):
            with self.subTest(tip_runs=tip_runs):
                self.reset()
                self.state['main_tip'] = meta_tip
                self.state['detail']['headRefOid'] = refreshed
                self.state['main_runs_by_sha'] = {
                    meta_tip: tip_runs,
                    self.base: [self.main_run(1, 'completed', 'success')],
                }
                output = self.run_workflow(EVENT_NAME='workflow_run', AUTO_CUT_CI_WAIT_MINUTES='0')
                self.assertEqual(len(self.merge_calls()), 1)
                self.assertIn(f'non-runtime changes over {self.base}', output)

    def test_non_runtime_tail_still_fails_closed_on_tip_failure_or_red_ancestor(self):
        docs_tip = self.commit_on_main(self.base, {'README.md': 'updated\n'}, 'docs: update')
        refreshed = self.refresh_head(docs_tip)
        # Real failure on tip ALWAYS blocks even for a non-runtime commit.
        self.state['main_tip'] = docs_tip
        self.state['detail']['headRefOid'] = refreshed
        self.state['main_runs_by_sha'] = {
            docs_tip: [self.main_run(10, 'completed', 'failure')],
            self.base: [self.main_run(1, 'completed', 'success')],
        }
        self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='0')
        self.assertEqual(self.merge_calls(), [])
        self.assertEqual(self.last_decision, ('skip', 'main-ci-failed'))

        # Non-runtime tip with a non-green runtime ancestor must NOT cut.
        self.reset()
        self.state['main_tip'] = docs_tip
        self.state['detail']['headRefOid'] = refreshed
        self.state['main_runs_by_sha'] = {
            docs_tip: [self.main_run(11, 'in_progress', None)],
            self.base: [self.main_run(1, 'completed', 'failure')],
        }
        self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='0')
        self.assertEqual(self.merge_calls(), [])
        self.assertEqual(self.last_decision, ('defer', 'main-ci-pending'))

    def test_non_runtime_tail_rejects_superseded_ancestor_where_windows_or_build_was_skipped(self):
        # A superseded (or release_push) run on the runtime ancestor skips
        # `build` and `Windows post-merge` while CI Gate still reports success.
        # The ancestor fallback must refuse such a run and keep waiting on tip.
        docs_tip = self.commit_on_main(self.base, {'README.md': 'updated\n'}, 'docs: update')
        refreshed = self.refresh_head(docs_tip)
        cases = [
            ('both skipped (superseded)', [
                {'name': 'matrix.name', 'status': 'completed', 'conclusion': 'skipped'},
                {'name': 'Windows post-merge (${{ matrix.target }}, ${{ matrix.leg }})', 'status': 'completed', 'conclusion': 'skipped'},
                {'name': 'CI Gate', 'status': 'completed', 'conclusion': 'success'},
            ]),
            ('windows leg skipped', [
                {'name': 'build (aarch64-apple-darwin)', 'status': 'completed', 'conclusion': 'success'},
                {'name': 'Windows post-merge (x86_64-pc-windows-msvc, unit)', 'status': 'completed', 'conclusion': 'success'},
                {'name': 'Windows post-merge (x86_64-pc-windows-msvc, e2e)', 'status': 'completed', 'conclusion': 'skipped'},
            ]),
            ('build skipped', [
                {'name': 'build (aarch64-apple-darwin)', 'status': 'completed', 'conclusion': 'skipped'},
                {'name': 'Windows post-merge (x86_64-pc-windows-msvc, unit)', 'status': 'completed', 'conclusion': 'success'},
            ]),
            ('jobs lookup error', None),
        ]
        for label, jobs in cases:
            with self.subTest(label=label):
                self.reset()
                self.state['main_tip'] = docs_tip
                self.state['detail']['headRefOid'] = refreshed
                self.state['main_runs_by_sha'] = {
                    docs_tip: [self.main_run(15, 'in_progress', None)],
                    self.base: [self.main_run(1, 'completed', 'success')],
                }
                if jobs is None:
                    self.state['run_jobs_error'] = True
                else:
                    self.state['run_jobs_by_id'] = {'1': jobs}
                self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='0')
                self.assertEqual(self.merge_calls(), [])
                self.assertEqual(self.last_decision, ('defer', 'main-ci-pending'))

    def test_embedded_crate_docs_workflows_and_runtime_scripts_are_never_treated_as_non_runtime(self):
        # crates/intent-services/resources/assistant-app-guide.md is embedded
        # into the binary via include_str!, executable workflows/actions define
        # builds and Windows validation, and non-test scripts/ may run in
        # CI/packaging; none may bypass main's post-merge CI gate.
        for path in (
            'crates/intent-services/resources/assistant-app-guide.md',
            '.github/workflows/ci.yml',
            '.github/workflows/v-release.yml',
            '.github/actions/setup/action.yml',
            'scripts/helper.sh',
            'dist-workspace.toml',
        ):
            with self.subTest(path=path):
                self.reset()
                tip = self.commit_on_main(self.base, {path: 'changed\n'}, f'feat: touch {path}')
                refreshed = self.refresh_head(tip)
                self.state['main_tip'] = tip
                self.state['detail']['headRefOid'] = refreshed
                self.state['main_runs_by_sha'] = {
                    tip: [self.main_run(12, 'in_progress', None)],
                    self.base: [self.main_run(1, 'completed', 'success')],
                }
                self.run_workflow(EVENT_NAME='schedule', AUTO_CUT_CI_WAIT_MINUTES='0')
                self.assertEqual(self.merge_calls(), [])
                self.assertEqual(self.last_decision, ('defer', 'main-ci-pending'))

    def test_release_push_does_not_retrigger(self):
        self.run_workflow(EVENT_NAME='push', HEAD_COMMIT_MSG='chore: release v0.9.135')
        self.assertEqual(self.state['calls'], [])

    def test_every_exit_path_reports_its_decision(self):
        # One fixture per exit path of the merge step; run_workflow asserts
        # the single well-formed decision line, this pins outcome + reason.
        import datetime
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()
        def detail(**kw):
            return lambda: self.state['detail'].update(kw)
        def pr(**kw):
            return lambda: self.state['pr'].update(kw)
        def pending():
            self.pending_ci()
        def write_main_change():
            self.write('crates/intentd/src/main.rs', 'fn main() { panic!(); }\n')
            self.state['detail']['headRefOid'] = self.commit()
        def main_tip_moved():
            self.state['main_tip'] = self.advance_main()
        def main_tip_moved_compare_disagrees():
            main_tip_moved()
            self.state['compare'] = 'ahead'
        def no_release_pr():
            self.state['pr']['headRefName'] = 'ordinary'
        def two_release_prs():
            mock = (self.bin / 'gh').read_text().replace("emit([s['pr']])", "emit([s['pr'], {**s['pr'], 'number': 43}])")
            (self.bin / 'gh').write_text(mock)
        cases = [
            ('release-commit', {'EVENT_NAME': 'push', 'HEAD_COMMIT_MSG': 'chore: release v0.9.135'}, None, ('noop', 'release-commit')),
            ('throttled', {'EVENT_NAME': 'schedule'}, lambda: self.state.update(last_cut=now), ('throttle', 'recent-cut')),
            ('no release PR', {}, no_release_pr, ('noop', 'no-release-pr')),
            ('two release PRs', {}, two_release_prs, ('refuse', 'multiple-release-prs')),
            ('untrusted author', {}, pr(author={'login': 'outsider'}), ('refuse', 'untrusted-author')),
            ('hold-release', {}, pr(labels=[{'name': 'hold-release'}]), ('hold', 'hold-release')),
            ('draft', {}, detail(isDraft=True), ('skip', 'draft')),
            ('behind', {}, detail(mergeStateStatus='BEHIND'), ('defer', 'pr-behind')),
            ('unknown mergeability', {'EVENT_NAME': 'schedule'}, lambda: (detail(mergeable='UNKNOWN')(), self.update_after_polls(99, {})), ('defer', 'mergeable-unknown')),
            ('conflict', {}, detail(mergeable='CONFLICTING'), ('skip', 'not-mergeable')),
            ('review required', {}, detail(reviewDecision='REVIEW_REQUIRED'), ('defer', 'review-or-base')),
            ('human thread', {}, lambda: self.state.update(unresolved=1), ('skip', 'review-threads')),
            ('thread read error', {}, lambda: self.state.update(thread_error=True), ('defer', 'api-error')),
            ('failed gate', {}, detail(statusCheckRollup=[{'name': 'CI Gate', 'conclusion': 'FAILURE'}]), ('skip', 'ci-gate-failed')),
            ('missing gate', {'AUTO_CUT_CI_WAIT_MINUTES': '0'}, detail(mergeStateStatus='BLOCKED', statusCheckRollup=[]), ('defer', 'ci-gate-missing')),
            ('CI restarted', {'AUTO_CUT_CI_WAIT_MINUTES': '0'}, self.no_ci_runs, ('defer', 'ci-restarted')),
            ('pending gate', {'AUTO_CUT_CI_WAIT_MINUTES': '0'}, pending, ('defer', 'ci-gate-pending')),
            ('green but blocked', {}, detail(mergeStateStatus='BLOCKED'), ('defer', 'review-or-base')),
            ('unreadable head', {}, detail(headRefOid='nope'), ('defer', 'api-error')),
            ('stale push head', {'EVENT_NAME': 'push', 'AUTO_CUT_CI_WAIT_MINUTES': '0'}, lambda: (self.state.update(compare='behind'), self.update_after_polls(99, {}, seconds_per_poll=16 * 60)), ('defer', 'pr-stale')),
            ('main CI lookup error', {}, lambda: self.state.update(main_runs_error=True), ('defer', 'api-error')),
            ('main CI missing', {'AUTO_CUT_CI_WAIT_MINUTES': '0'}, lambda: self.state.update(main_runs=[]), ('defer', 'main-ci-pending')),
            ('main CI running', {'AUTO_CUT_CI_WAIT_MINUTES': '0'}, lambda: self.state.update(main_runs=[self.main_run(5, 'in_progress', None)]), ('defer', 'main-ci-pending')),
            ('main CI red', {}, lambda: self.state.update(main_runs=[self.main_run(7, 'completed', 'failure')]), ('skip', 'main-ci-failed')),
            ('behind live main', {}, main_tip_moved, ('defer', 'pr-stale')),
            ('live main not contained locally', {}, main_tip_moved_compare_disagrees, ('defer', 'pr-stale')),
            ('live main unreadable', {}, lambda: self.state.update(main_error=True), ('defer', 'api-error')),
            ('dry run direct', {'DRY_RUN': 'true'}, None, ('dry-run', 'direct-merge')),
            ('dry run queue', {'DRY_RUN': 'true'}, write_main_change, ('dry-run', 'merge-queue')),
            ('direct merge', {}, None, ('merge', 'direct-merge')),
            ('queued merge', {}, write_main_change, ('queue', 'merge-queue')),
            ('merge failed', {}, lambda: self.state.update(changed_head=True), ('error', 'merge-failed')),
        ]
        mock = (self.bin / 'gh').read_text()
        for name, env, setup, expected in cases:
            with self.subTest(name):
                self.tearDown()
                self.setUp()
                (self.bin / 'gh').write_text(mock)
                if setup:
                    setup()
                self.run_workflow(**env)
                self.assertEqual(self.last_decision, expected)

    def test_unplanned_failure_still_reports_a_decision(self):
        # A `set -e` failure outside every guard (here: the clock read that
        # arms the CI wait budget) must still leave one decision line, via
        # the EXIT trap, and keep the failing status.
        date = self.bin / 'date'
        date.write_text('#!/bin/sh\nexit 5\n')
        date.chmod(0o755)
        output = self.run_workflow(expect_status=5, EVENT_NAME='workflow_dispatch')
        self.assertEqual(self.last_decision, ('error', 'unexpected-exit'))
        self.assertIn('status 5', output)

    def test_merge_step_never_exits_around_decide(self):
        # Every exit goes through decide(); a new bare `exit` would bypass
        # the decision contract on a path no fixture covers yet.
        code = [line.split('#', 1)[0] for line in self.merge_step().splitlines()]
        exits = [line.strip() for line in code if re.search(r'(?<![-\w])exit\b', line)]
        self.assertEqual(exits, ['exit "${4:-0}"'])

    def test_missing_release_token_reports_a_decision(self):
        workflow = (ROOT / '.github/workflows/auto-cut-alpha.yml').read_text()
        step = workflow.split('      - name: Check release token\n', 1)[1].split('      - uses:', 1)[0]
        script = textwrap.dedent(step.split('        run: |\n', 1)[1])
        out, summary = self.repo / 'out', self.repo / 'summary'
        result = subprocess.run(['bash', '-e', '-c', script], env={**self.env, 'RELEASE_PLZ_TOKEN': '', 'GITHUB_OUTPUT': str(out), 'GITHUB_STEP_SUMMARY': str(summary)},
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        lines = [line for line in result.stdout.splitlines() if line.startswith('auto-cut-decision:')]
        self.assertEqual(len(lines), 1)
        self.assertRegex(lines[0], DECISION)
        self.assertTrue(lines[0].startswith('auto-cut-decision: skip no-release-token '))
        self.assertEqual(summary.read_text().splitlines(), lines)

if __name__ == '__main__':
    unittest.main()
