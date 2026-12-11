#!/usr/bin/env python3
"""Reject paid cloud pins while allowing free standard labels and named infrastructure exceptions."""
from pathlib import Path
import json
import re
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[1]
# Standard GitHub-hosted runners are free for public repositories, so jobs may pin
# them directly; the route never sends them to a self-hosted slot or WarpBuild.
FREE = {'ubuntu-22.04', 'ubuntu-24.04', 'ubuntu-latest', 'ubuntu-24.04-arm', 'windows-2022', 'windows-2025'}
# The probe must work when the fleet is offline; the cache smoke test needs a fresh hosted machine.
EXCEPTIONS = {('runner-route.yml', 'probe'), ('cache-smoke.yml', 'populate'), ('cache-smoke.yml', 'verify'), ('manual-signed-build.yml', 'smoke-macos')}
# Control jobs must remain independent of the queues they inspect or retire.
HOSTED_CONTROL = {('retire-obsolete-merge-runs.yml', 'cleanup'), ('retirement-credential-probe.yml', 'existing-read-credential')}
# The intent-cache Linux slots are unprivileged containers (no sudo, no Docker
# socket). These jobs need sudo on Linux, so their Linux legs take the burst
# runner (`cloud`: WarpBuild or GitHub) while macOS and Windows legs stay routed.
HOSTED_LINUX = {
    ('release-cache.yml', 'daemon'): 'apt configuration and retrying apt-get shim',
    ('release-build-check.yml', 'daemon'): 'apt configuration and retrying apt-get shim (same job as release-cache.yml)',
    ('release-sitter.yml', 'build'): 'installs qemu-user-static for the aarch64 smoke test',
    ('v-release.yml', 'build-local-artifacts'): 'cargo-dist apt configuration and cross-build packages',
}
# Merge-queue-only heavy jobs that ci.yml's route `heavy` step always sends to their burst runner.
HEAVY_HOSTED_ONLY = {}
MAINTENANCE = {('m1mac-smoke.yml', 'smoke'), ('provision-m1mac.yml', 'provision'), ('provision-m1mac.yml', 'verify'), ('macos-prune.yml', 'prune'), ('windows-prune.yml', 'prune')}

# GitHub's larger runners are off: every paid size bursts to its WarpBuild
# runner, read from the probe so the two never drift apart.
WARP = dict(re.findall(r"'([\w.-]+)': '(warp-[\w.-]+)'", re.search(r"const warp = \{(.*?)\};", (ROOT / '.github/workflows/runner-route.yml').read_text(), re.S)[1]))


def burst_label(label):
    """Where a label runs without a self-hosted slot: a paid size on WarpBuild, a free label itself."""
    return WARP.get(label, label)


def paid_label_violations(text):
    """Jobs that could still land on a GitHub larger runner (they are off).

    A paid size reaches a runner only through the probe's mapping. A literal
    fallback (used if the route job failed) names the WarpBuild label; a matrix
    fallback to the raw size label is allowed only in jobs that are skipped
    when the route job fails (no `!cancelled()` / `always()` in their `if`).
    """
    paid = '|'.join(map(re.escape, WARP))
    errors = []
    for job, body in jobs(text).items():
        runner = re.search(r'^    runs-on: (.+)$', body, re.M)
        runner = runner[1].strip() if runner else ''
        if re.fullmatch(paid, runner.strip('"\'')):
            errors.append(f'{job}: runs on the paid GitHub label {runner}')
        for found in re.findall(r"""(?:fromJSON\('|\|\| ')\[\"(%s)\"\]'""" % paid, body):
            errors.append(f'{job}: falls back to the paid GitHub label {found}')
        guard = re.search(r'^    if: (.+)$', body, re.M)
        survives = bool(guard and re.search(r'!cancelled\(\)|always\(\)', guard[1]))
        if survives and re.search(r'\|\| matrix\.(?:runner|os) \}\}', runner) and re.search(r'(?:runner|os): (?:%s)\b' % paid, body):
            errors.append(f'{job}: runs after a failed route job but falls back to a paid matrix label')
    return errors


def hosted_linux(key):
    return ("${{ (contains(%s, 'ubuntu') || contains(%s, 'linux')) && (fromJSON(needs.runner-route.outputs.cloud || '{}')[%s] || %s) || "
            "fromJSON(needs.runner-route.outputs.runners || '{}')[%s] || %s }}") % ((key,) * 6)


def jobs(text):
    body = text.split('\njobs:\n', 1)[-1]
    return dict(m.groups() for m in re.finditer(r'^  ([\w-]+):\s*\n(.*?)(?=^  [\w-]+:\s*$|\Z)', body, re.M | re.S))


def privileged_steps(body):
    """Steps that call Docker, or sudo outside an `if !` / `command -v ... ||` probe.

    A probe only helps when the intent-cache image already has what it checks
    for (it ships libssl-dev and pkg-config); otherwise list the job above.
    """
    found = []
    code = '\n'.join(line for line in body.splitlines() if not line.lstrip().startswith('#'))
    for step in re.split(r'^      - |^    - ', code, flags=re.M)[1:]:
        guarded = re.search(r'^\s+if ! |command -v [\w-]+ >/dev/null \|\|', step, re.M)
        if re.search(r'\bdocker\b', step) or (re.search(r'\bsudo\b', step) and not guarded):
            found.append(step.splitlines()[0])
    return found


def violations(text, filename):
    errors = []
    for match in re.finditer(r'^  ([\w-]+):\s*\n(.*?)(?=^  [\w-]+:\s*$|\Z)', text.split('\njobs:\n', 1)[-1], re.M | re.S):
        job, body = match.groups()
        runner = re.search(r'^    runs-on: (.+)$', body, re.M)
        if not runner:
            continue
        if (filename, job) in HOSTED_CONTROL and runner[1] == 'ubuntu-latest' and 'matrix:' not in body:
            continue
        runner = runner[1].strip('"\'')
        if runner in FREE or (filename, job) in EXCEPTIONS or (job == 'route' and 'id: decide' in body and 'listSelfHostedRunnersForOrg' in body):
            continue
        if runner.startswith('[self-hosted,') and (filename, job) in MAINTENANCE:
            continue
        routed = re.fullmatch(r"\$\{\{ fromJSON\(needs\.(route|runner-route)\.outputs\.(runners|slots|cloud|linux_labels|check_labels).*\}\}", runner)
        # Matrix legs that may take a pool read their own slot first.
        routed = routed or re.fullmatch(r"\$\{\{ [^|]+ && fromJSON\(needs\.(route|runner-route)\.outputs\.slots \|\| '\{\}'\)\[format\('[\w-]+-\{0\}', matrix\.\w+\)\] \|\| fromJSON\(needs\.(route|runner-route)\.outputs\.runners \|\| '\{\}'\)\[matrix\.(\w+)\] \|\| matrix\.\3 \}\}", runner)
        if (filename, job) in HOSTED_LINUX:
            key = 'matrix.os' if 'matrix.os' in runner else 'matrix.runner'
            routed = runner == hosted_linux(key)
        if not routed and not (runner == '${{ matrix.os }}' and 'needs.route.outputs.' in body):
            errors.append(job)
    return errors


# Free labels may still be listed; the route always gives them their GitHub label.
POOLED = {'gh-linux-8x', 'gh-linux-16x', 'ubuntu-22.04', 'ubuntu-24.04'}
# Pool -> the labels it serves, from runner-route.yml's `hosted` map (what a `pools` entry may name).
HOSTED = {pool: re.findall(r"'([\w.-]+)'", labels) for pool, labels in re.findall(
    r"^ +(\w+): \[([^\]]*)\],$", re.search(r"const hosted = \{(.*?)\};", (ROOT / '.github/workflows/runner-route.yml').read_text(), re.S)[1], re.M)}
SLOT_READ = re.compile(r"outputs\.slots \|\| '\{\}'\)\[(?:'([\w-]+)'|format\('([\w-]+)-\{0\}', matrix\.\w+\))\] \|\| (?:fromJSON\('\[\"([\w.-]+)\"\]'\)|fromJSON\(needs\.[\w-]+\.outputs\.runners \|\| '\{\}'\)\[matrix\.(\w+)\])")


def slot_list(text):
    """The workflow's slot_jobs / SLOT_JOBS list, or None when it lists no jobs."""
    match = re.search(r'^( +)(?:slot_jobs|SLOT_JOBS): >-\n((?:\1 +[^\n]*\n)+)', text, re.M)
    return json.loads(match[2]) if match else None


def slot_violations(text):
    """Listed jobs and the jobs reading outputs.slots must match one to one."""
    listed = slot_list(text) or []
    errors, used = [], set()
    by_key = {entry['key']: entry for entry in listed}
    if len(by_key) != len(listed):
        errors.append('duplicate slot key')
    for entry in listed:
        if entry.get('label') not in POOLED:
            errors.append(f"{entry['key']}: {entry.get('label')} is not an intent-cache pool label")
        # `burst` only upsizes a heavy job's burst runner (paid 8x to paid 16x); it
        # must never turn a free label paid or shrink a job.
        if 'burst' in entry and (entry.get('label'), entry['burst']) != ('gh-linux-8x', 'gh-linux-16x'):
            errors.append(f"{entry['key']}: burst {entry['burst']} must upsize gh-linux-8x to gh-linux-16x")
        if 'pools' in entry:
            pools, serving = entry['pools'], {pool for pool, labels in HOSTED.items() if entry.get('label') in labels}
            if not (isinstance(pools, list) and pools and all(pool in serving for pool in pools)):
                errors.append(f"{entry['key']}: pools {pools} must be a non-empty list of pools serving {entry.get('label')}")
    for job, body in jobs(text).items():
        runner = re.search(r'^    runs-on: (.+)$', body, re.M)
        # A matrix row may read its own slot in its `os` value (runs-on: matrix.os).
        rows = re.findall(r'^ +(?:- )?os: (\$\{\{ .*outputs\.slots.*)$', body, re.M) if runner and runner[1] == '${{ matrix.os }}' else []
        for row in rows:
            read = SLOT_READ.search(row)
            entry = by_key.get(read and read[1])
            if not entry:
                errors.append(f'{job}: reads an unlisted slot')
                continue
            used.add(entry['key'])
            if burst_label(entry['label']) != read[3]:
                errors.append(f"{job}: fallback {read[3]} differs from {burst_label(entry['label'])} for listed {entry['label']}")
            only = re.search(r"^    if: github\.event_name == '(\w+)'$", body, re.M)
            if only and entry.get('events') != [only[1]]:
                errors.append(f'{job}: runs only on {only[1]} but lists events {entry.get("events")}')
        if not runner or 'outputs.slots' not in runner[1]:
            continue
        read = SLOT_READ.search(runner[1])
        key = read and (read[1] or read[2])
        entry = by_key.get(key)
        if not entry:
            errors.append(f'{job}: reads an unlisted slot')
            continue
        used.add(key)
        if read[3] and burst_label(entry['label']) != read[3]:
            errors.append(f"{job}: fallback {read[3]} differs from {burst_label(entry['label'])} for listed {entry['label']}")
        if read[4] and entry['label'] not in body:
            errors.append(f"{job}: no matrix leg asks for the listed {entry['label']}")
        if bool(read[2]) != bool(entry.get('shards') or entry.get('legs')):
            errors.append(f'{job}: matrix legs and the slot list disagree')
        only = re.search(r"^    if: github\.event_name == '(\w+)'$", body, re.M)
        if only and entry.get('events') != [only[1]]:
            errors.append(f'{job}: runs only on {only[1]} but lists events {entry.get("events")}')
    errors += [f'{key}: listed but no job reads it' for key in by_key.keys() - used]
    return errors


POOL_OF = {'gh-linux-8x': 'heavy', 'gh-linux-16x': 'heavy'}
# Merge-queue-only heavy jobs that ci.yml's route `heavy` step always sends to their burst runner.
QUEUE_HOSTED = set()

def pool_reads(body):
    """(pool, several legs?) for a job reading a pool-level mapping, else None."""
    runner = re.search(r'^    runs-on: (.+)$', body, re.M)
    runner = runner[1] if runner else ''
    legs = '    strategy:' in body
    fixed = re.search(r"outputs\.runners \|\| '\{\}'\)\['([\w.-]+)'\]", runner)
    if fixed:
        return (POOL_OF[fixed[1]], legs) if fixed[1] in POOL_OF else None
    if re.search(r'outputs\.(linux_labels|check_labels)', runner):
        return ('heavy', legs)
    by_leg = re.search(r"outputs\.runners \|\| '\{\}'\)\[matrix\.(\w+)\]", runner)
    if by_leg and 'outputs.slots' not in runner and not re.search(r"contains\(matrix\.\w+, 'linux'\)\) && \(fromJSON\(needs\.runner-route\.outputs\.cloud", runner):
        labels = [label for label in POOL_OF if label in body]
        return (POOL_OF[labels[0]], True) if labels else None
    return None


def parallel_pool_violations(text, filename):
    """Pooled jobs that can run together must take per-job slots, not the shared mapping."""
    found = jobs(text)
    needs = {}
    for job, body in found.items():
        # `needs: a`, `needs: [a, b]` (possibly on the next line), or a `- a` list.
        match = re.search(r'^    needs:\s*(?:\[([^\]]*)\]|(\S+)$|((?:\n      - [\w-]+)+))', body, re.M)
        names = (match[1] or match[2] or match[3]) if match else ''
        needs[job] = {n.strip(' -\n') for n in re.split(r',|\n', names) if n.strip(' -\n')}
    def after(job, other, seen=()):
        return other in needs[job] or any(after(n, other, seen + (job,)) for n in needs[job] if n in needs and n not in seen)
    readers = {}
    for job, body in found.items():
        read = pool_reads(body)
        if read and (filename, job) not in QUEUE_HOSTED:
            readers.setdefault(read[0], []).append((job, read[1]))
    errors = []
    for pool, members in readers.items():
        for i, (job, legs) in enumerate(members):
            if legs:
                errors.append(f'{job}: several matrix legs share the {pool} pool mapping')
            for other, _ in members[i + 1:]:
                if not after(job, other) and not after(other, job):
                    errors.append(f'{job} and {other} can run together on the {pool} pool mapping')
    return errors


class RunnerPolicy(unittest.TestCase):
    def test_parallel_pooled_jobs_take_per_job_slots(self):
        for path in (ROOT / '.github/workflows').glob('*.yml'):
            with self.subTest(workflow=path.name):
                self.assertEqual(parallel_pool_violations(path.read_text(), path.name), [])

    def test_parallel_pool_detection(self):
        read = """    needs: [{}]\n    runs-on: ${{{{ fromJSON(needs.route.outputs.runners || '{{}}')['gh-linux-16x'] || fromJSON('["gh-linux-16x"]') }}}}\n"""
        two = 'jobs:\n  a:\n' + read.format('route') + '  b:\n' + read.format('route')
        self.assertEqual(len(parallel_pool_violations(two, 'x.yml')), 1)
        self.assertEqual(parallel_pool_violations('jobs:\n  a:\n' + read.format('route') + '  b:\n' + read.format('route, a'), 'x.yml'), [])
        legs = 'jobs:\n  a:\n    strategy:\n      matrix:\n        os: [gh-linux-8x]\n        node: [22, 24]\n    runs-on: ${{ fromJSON(needs.route.outputs.runners || \'{}\')[matrix.os] || matrix.os }}\n'
        self.assertEqual(parallel_pool_violations(legs, 'x.yml'), ['a: several matrix legs share the heavy pool mapping'])

    def test_slot_lists_match_their_jobs(self):
        for path in (ROOT / '.github/workflows').glob('*.yml'):
            with self.subTest(workflow=path.name):
                self.assertEqual(slot_violations(path.read_text()), [])

    def test_slot_list_checks(self):
        job = "  a:\n    if: github.event_name == 'merge_group'\n    runs-on: ${{ fromJSON(needs.route.outputs.slots || '{}')['a'] || fromJSON('[\"ubuntu-24.04\"]') }}\n"
        listing = '    with:\n      slot_jobs: >-\n        [{{"key":"a","label":"{}"{}}}]\njobs:\n'
        self.assertEqual(slot_violations(listing.format('ubuntu-24.04', ',"events":["merge_group"]') + job), [])
        self.assertEqual(len(slot_violations(listing.format('ubuntu-24.04', '') + job)), 1)
        self.assertEqual(len(slot_violations(listing.format('gh-linux-8x', ',"events":["merge_group"]') + job)), 1)
        self.assertEqual(len(slot_violations(listing.format('windows-2025', ',"events":["merge_group"]') + job)), 2)
        self.assertEqual(slot_violations('jobs:\n' + job), ['a: reads an unlisted slot'])
        row = "  b:\n    strategy:\n      matrix:\n        include:\n          - os: ${{ fromJSON(needs.route.outputs.slots || '{}')['b-linux'] || fromJSON('[\"warp-ubuntu-2404-x64-16x\"]') }}\n    runs-on: ${{ matrix.os }}\n"
        rows = '    with:\n      slot_jobs: >-\n        [{{"key":"b-linux","label":"{}"}}]\njobs:\n'
        self.assertEqual(slot_violations(rows.format('gh-linux-16x') + row), [])
        self.assertEqual(slot_violations(rows.format('gh-linux-8x') + row), ['b: fallback warp-ubuntu-2404-x64-16x differs from warp-ubuntu-2404-x64-8x for listed gh-linux-8x'])
        self.assertEqual(slot_violations('jobs:\n' + row), ['b: reads an unlisted slot'])
        # `pools` must be a non-empty list of pools that serve the entry's label (runner-route.yml `hosted`).
        pooled = '    with:\n      slot_jobs: >-\n        [{{"key":"b-linux","label":"gh-linux-16x","pools":{}}}]\njobs:\n'
        self.assertEqual(slot_violations(pooled.format('["xl"]') + row), [])
        self.assertEqual(slot_violations(pooled.format('["xl","bigmem"]') + row), [])
        for pools in ('"xl"', '[]', '["bigmen"]', '["linux"]'):
            with self.subTest(pools=pools):
                self.assertEqual(slot_violations(pooled.format(pools) + row),
                                 [f'b-linux: pools {json.loads(pools)} must be a non-empty list of pools serving gh-linux-16x'])
        # A queue-only matrix row must list only that event, or it holds a slot on other events.
        queued = row.replace('    strategy:', "    if: github.event_name == 'merge_group'\n    strategy:", 1)
        events = '    with:\n      slot_jobs: >-\n        [{{"key":"b-linux","label":"gh-linux-16x"{}}}]\njobs:\n'
        self.assertEqual(slot_violations(events.format(',"events":["merge_group"]') + queued), [])
        self.assertEqual(slot_violations(events.format('') + queued), ['b: runs only on merge_group but lists events None'])

        # A burst label only upsizes a heavy job; free or downsized bursts are rejected.
        bursts = '    with:\n      slot_jobs: >-\n        [{{"key":"a","label":"{}","burst":"{}","events":["merge_group"]}}]\njobs:\n'
        heavy = job.replace('ubuntu-24.04', 'warp-ubuntu-2404-x64-8x')
        self.assertEqual(slot_violations(bursts.format('gh-linux-8x', 'gh-linux-16x') + heavy), [])
        self.assertEqual(slot_violations(bursts.format('ubuntu-24.04', 'gh-linux-16x') + job),
                         ['a: burst gh-linux-16x must upsize gh-linux-8x to gh-linux-16x'])
        self.assertEqual(slot_violations(bursts.format('gh-linux-16x', 'gh-linux-8x') + job.replace('ubuntu-24.04', 'warp-ubuntu-2404-x64-16x')),
                         ['a: burst gh-linux-8x must upsize gh-linux-8x to gh-linux-16x'])
    def test_all_workloads_are_routed(self):
        for path in (ROOT / '.github/workflows').glob('*.yml'):
            with self.subTest(workflow=path.name):
                self.assertEqual(violations(path.read_text(), path.name), [])

    def test_queue_heavy_jobs_take_their_own_slots(self):
        # The merge-queue-only Rust jobs are listed for merge_group, so a free xl
        # or heavy slot can take them; the rest burst to WarpBuild. The slot hosts
        # raise fs.inotify.max_user_instances to 32768 (infra/runners/sysctl.conf).
        ci = (ROOT / '.github/workflows/ci.yml').read_text()
        listed = {entry['key']: entry for entry in slot_list(ci)}
        # coverage-build compiles the instrumented nextest archive once on an xl
        # slot (bursting to WarpBuild 16x when xl is busy); coverage-all (3 shards)
        # and coverage-e2e unpack and run the prebuilt archive without compiling Rust.
        self.assertEqual(listed['coverage-build'], {'key': 'coverage-build', 'label': 'gh-linux-16x', 'rust': True, 'minutes': 12,
                                                    'events': ['merge_group'], 'pools': ['xl']})
        self.assertEqual(listed['coverage-all'], {'key': 'coverage-all', 'label': 'gh-linux-16x', 'rust': False, 'minutes': 6,
                                                  'events': ['merge_group'], 'shards': 3})
        self.assertEqual(listed['coverage-e2e'], {'key': 'coverage-e2e', 'label': 'gh-linux-16x', 'rust': False, 'minutes': 5, 'events': ['merge_group']})
        self.assertEqual(listed['daemon-lifecycle-linux'], {'key': 'daemon-lifecycle-linux', 'label': 'gh-linux-16x', 'rust': True, 'minutes': 4, 'events': ['merge_group']})
        body = jobs(ci)
        self.assertIn("runs-on: ${{ fromJSON(needs.route.outputs.slots || '{}')['coverage-build'] || fromJSON('[\"warp-ubuntu-2404-x64-16x\"]') }}", body['coverage-build'])
        self.assertIn("runs-on: ${{ fromJSON(needs.route.outputs.slots || '{}')[format('coverage-all-{0}', matrix.shard)] || fromJSON('[\"warp-ubuntu-2404-x64-16x\"]') }}", body['coverage-all'])
        self.assertIn("runs-on: ${{ fromJSON(needs.route.outputs.slots || '{}')['coverage-e2e'] || fromJSON('[\"warp-ubuntu-2404-x64-16x\"]') }}", body['coverage-e2e'])
        self.assertIn("os: ${{ fromJSON(needs.route.outputs.slots || '{}')['daemon-lifecycle-linux'] || fromJSON('[\"warp-ubuntu-2404-x64-16x\"]') }}", body['daemon-lifecycle'])
        # Under the merge queue's 60-minute check response timeout.
        self.assertIn('    timeout-minutes: 30\n', body['coverage-build'])
        self.assertIn('    timeout-minutes: 35\n', body['coverage-all'])
        self.assertIn('    timeout-minutes: 45\n', body['coverage-e2e'])
        # The sysctl raise only runs where the limit is low (hosted runners); slots have no sudo.
        self.assertIn('if ! [ "$(cat /proc/sys/fs/inotify/max_user_instances)" -ge 4096 ]; then', body['coverage-all'])

    def test_check_ranks_below_the_coverage_suites(self):
        # check-lint and check-contracts may take xl slots, but only ones
        # coverage-changed (PRs) or coverage-build (merge queue) leave: the
        # probe ranks Rust jobs by minutes, so both stay below coverage-changed
        # (13) and coverage-build (12).
        ci = (ROOT / '.github/workflows/ci.yml').read_text()
        listed = {entry['key']: entry for entry in slot_list(ci)}
        for key, limit in (('check-lint', 30), ('check-contracts', 35)):
            self.assertEqual(listed[key], {'key': key, 'label': 'gh-linux-16x', 'rust': True, 'minutes': 8,
                                           'events': ['pull_request', 'merge_group']})
            self.assertLess(listed[key]['minutes'], listed['coverage-changed']['minutes'])
            self.assertLess(listed[key]['minutes'], listed['coverage-build']['minutes'])
            self.assertGreater(listed[key]['minutes'], listed['daemon-lifecycle-linux']['minutes'])
            self.assertIn(f'    timeout-minutes: {limit}\n', jobs(ci)[key])
        self.assertEqual(listed['coverage-changed']['label'], 'gh-linux-16x')
        self.assertTrue(listed['coverage-changed']['rust'])
        self.assertEqual(listed['coverage-changed']['events'], ['pull_request'])
        # store-postgres-clippy needs no Postgres service and uses 8-core slots.
        self.assertEqual(listed['store-postgres-clippy'], {'key': 'store-postgres-clippy', 'label': 'gh-linux-8x',
                                                           'rust': True, 'minutes': 3,
                                                           'events': ['pull_request', 'merge_group']})
        # The queue-only GitLab suite takes a slot last.
        self.assertEqual(listed['gitlab-fixtures']['events'], ['merge_group'])
        self.assertLessEqual(listed['gitlab-fixtures']['minutes'], listed['daemon-lifecycle-linux']['minutes'])

    def test_routed_linux_jobs_run_unprivileged(self):
        # A routed Linux job may land on an intent-cache slot, which has no sudo or Docker.
        skip = set(HOSTED_LINUX) | set(HEAVY_HOSTED_ONLY) | MAINTENANCE | EXCEPTIONS | HOSTED_CONTROL
        for path in (ROOT / '.github/workflows').glob('*.yml'):
            for job, body in jobs(path.read_text()).items():
                if (path.name, job) in skip or not re.search(r'needs\.(route|runner-route)\.outputs', body):
                    continue
                with self.subTest(workflow=path.name, job=job):
                    self.assertEqual(privileged_steps(body), [])

    def test_privileged_exceptions_are_still_needed(self):
        for (name, job), reason in {**HOSTED_LINUX, **HEAVY_HOSTED_ONLY}.items():
            with self.subTest(workflow=name, job=job, reason=reason):
                body = jobs((ROOT / '.github/workflows' / name).read_text())[job]
                self.assertRegex(body, r'\bsudo\b', 'drop the exception once the job is unprivileged')
        self.assertEqual(violations("jobs:\n  build-local-artifacts:\n    runs-on: ${{ fromJSON(needs.runner-route.outputs.runners || '{}')[matrix.runner] || matrix.runner }}\n", 'v-release.yml'), ['build-local-artifacts'])
        heavy = (ROOT / '.github/workflows/ci.yml').read_text().split('      - id: heavy\n', 1)[1].split('\n  pr-static:', 1)[0]
        self.assertIn('if [[ "$EVENT" == merge_group ]]', heavy)

    def test_privileged_step_detection(self):
        self.assertEqual(privileged_steps('      - run: |\n          if ! pkg-config --exists openssl; then\n            sudo apt-get install -y libssl-dev\n          fi\n'), [])
        self.assertEqual(len(privileged_steps('      - run: sudo apt-get install -y bison\n')), 1)
        self.assertEqual(len(privileged_steps('    - run: sudo tee /etc/apt/x\n')), 1)
        self.assertEqual(len(privileged_steps('      - run: sudo -n docker run --rm ubuntu\n')), 1)

    def test_no_tinybox_routing(self):
        for path in [*(ROOT / '.github').rglob('*.yml'), *(ROOT / '.github').rglob('*.yaml')]:
            self.assertNotRegex(path.read_text(), r'(?i)tinybox', str(path))
        for name in ('.github/workflows/runner-route.yml', '.github/workflows/ci.yml'):
            self.assertIn("linux: ['self-hosted', 'linux', 'x64', 'intent-cache'],", (ROOT / name).read_text())

    def test_pool_limits_and_xl_fleet(self):
        # Pool sizes are org/repo variables, so adding hosts needs no workflow change;
        # the defaults keep today's routing (no xl slots).
        route = (ROOT / '.github/workflows/runner-route.yml').read_text()
        for env, var, default in [('THRESHOLD', 'CI_LINUX_HEAVY_SLOTS', 2), ('XL_THRESHOLD', 'CI_LINUX_XL_SLOTS', 0), ('BIGMEM_THRESHOLD', 'CI_LINUX_BIGMEM_SLOTS', 0)]:
            self.assertIn(f"          {env}: ${{{{ vars.{var} || '{default}' }}}}\n", route)
        self.assertIn("xl: ['self-hosted', 'linux', 'x64', 'intent-cache-xl'],", route)
        # The Linux kill switch covers xl, and only 16-core jobs may take an xl slot.
        self.assertIn("xl: process.env.LINUX_RUNNER_DISABLED === 'true',", route)
        self.assertIn("xl: ['gh-linux-16x'],", route)
        # 16-core jobs overflow from xl only to bigmem heavy slots (30 GB or more),
        # never to plain heavy slots: a 12 GB slot OOM-kills their rustc.
        self.assertIn("bigmem: ['self-hosted', 'linux', 'x64', 'intent-cache', 'intent-cache-bigmem'],", route)
        self.assertIn("bigmem: process.env.LINUX_RUNNER_DISABLED === 'true',", route)
        self.assertLess(route.index("xl: ['gh-linux-16x'],"), route.index("bigmem: ['gh-linux-16x'],"))
        self.assertIn("linux: ['gh-linux-8x'],", route)
        self.assertNotRegex(route, r"linux: \[[^\]]*'gh-linux-16x'")
        ci = (ROOT / '.github/workflows/ci.yml').read_text()
        self.assertIn("  LINUX_BURST_THRESHOLD: ${{ vars.CI_LINUX_HEAVY_SLOTS || '2' }}\n", ci)
        self.assertIn("  LINUX_XL_BURST_THRESHOLD: ${{ vars.CI_LINUX_XL_SLOTS || '0' }}\n", ci)
        self.assertNotIn('SMALL', ci)
        # GitHub's larger runners are off, so there is no switch back to them.
        self.assertNotIn('WARPBUILD_DISABLED', ci)
        self.assertIn('          XL_THRESHOLD: ${{ env.LINUX_XL_BURST_THRESHOLD }}\n', ci)

    def test_no_job_can_land_on_a_github_larger_runner(self):
        for path in (ROOT / '.github/workflows').glob('*.yml'):
            if path.name == 'runner-route.yml':
                continue
            with self.subTest(workflow=path.name):
                self.assertEqual(paid_label_violations(path.read_text()), [])

    def test_paid_label_detection(self):
        self.assertEqual(sorted(WARP), ['gh-linux-16x', 'gh-linux-8x', 'gh-linux-arm64-8x', 'gh-windows-16x', 'gh-windows-8x', 'macos-15-xlarge', 'macos-26-xlarge'])
        slot = "${{ fromJSON(needs.route.outputs.slots || '{}')['a'] || fromJSON('[\"%s\"]') }}"
        job = 'jobs:\n  a:\n    runs-on: %s\n'
        self.assertEqual(paid_label_violations(job % (slot % 'warp-ubuntu-2404-x64-16x')), [])
        self.assertEqual(paid_label_violations(job % (slot % 'gh-linux-16x')), ['a: falls back to the paid GitHub label gh-linux-16x'])
        self.assertEqual(paid_label_violations(job % 'gh-windows-16x'), ['a: runs on the paid GitHub label gh-windows-16x'])
        windows = "${{ fromJSON(needs.route.outputs.windows_labels || '[\"gh-windows-16x\"]') }}"
        self.assertEqual(paid_label_violations('jobs:\n  a:\n    strategy:\n      matrix:\n        include:\n          - os: %s\n    runs-on: ${{ matrix.os }}\n' % windows),
                         ['a: falls back to the paid GitHub label gh-windows-16x'])
        # A matrix fallback matters only when the job still runs after the route job failed.
        matrix = "jobs:\n  a:\n%s    strategy:\n      matrix:\n        include:\n        - os: gh-linux-16x\n    runs-on: ${{ fromJSON(needs.runner-route.outputs.runners || '{}')[matrix.os] || matrix.os }}\n"
        self.assertEqual(paid_label_violations(matrix % "    if: github.ref == 'refs/heads/main'\n"), [])
        self.assertEqual(paid_label_violations(matrix % "    if: ${{ !cancelled() }}\n"),
                         ['a: runs after a failed route job but falls back to a paid matrix label'])

    def test_policy_rejects_new_paid_pins(self):
        for label in ['gh-linux-8x', 'gh-linux-16x', 'gh-windows-16x', 'macos-26-xlarge', 'macos-15-xlarge',
                      '${{ matrix.runner }}', '${{ needs.unrelated.outputs.runner }}']:
            self.assertEqual(violations(f'jobs:\n  new-work:\n    runs-on: {label}\n', 'new.yml'), ['new-work'])
        # Free standard labels and the cloud mapping are allowed.
        for label in sorted(FREE) + ["${{ fromJSON(needs.runner-route.outputs.cloud || '{}')['gh-linux-8x'] || fromJSON('[\"gh-linux-8x\"]') }}"]:
            self.assertEqual(violations(f'jobs:\n  new-work:\n    runs-on: {label}\n', 'new.yml'), [])

    def test_route_knows_the_free_labels(self):
        route = (ROOT / '.github/workflows/runner-route.yml').read_text()
        listed = re.search(r"const free = \[([^\]]*)\];", route)[1]
        self.assertEqual({label.strip(" '") for label in listed.split(',')}, FREE)

    def test_control_exceptions_are_exact(self):
        for filename, job in HOSTED_CONTROL:
            # A control job stays on one free GitHub label, never a matrix or a list.
            for label in ['[ubuntu-latest]', '${{ matrix.os }}']:
                self.assertEqual(violations(f'jobs:\n  {job}:\n    runs-on: {label}\n', filename), [job])
            self.assertEqual(violations(f'jobs:\n  {job}:\n    runs-on: ubuntu-latest\n', filename), [])

    def test_callback_fixture_jobs_clear_node_options(self):
        # WarpBuild runners preset NODE_OPTIONS and the fixture provisioner refuses it,
        # which ejected merge-queue PRs once coverage jobs burst there (intentd#2595).
        import yaml
        doc = yaml.safe_load((ROOT / '.github/workflows/ci.yml').read_text())
        builders = [name for name, job in doc['jobs'].items()
                    if any('scripts/prepare-acp-callback-fixture.py' in (step.get('run') or '') for step in job.get('steps', []))]
        self.assertTrue(builders)
        for name in builders:
            with self.subTest(job=name):
                self.assertEqual(doc['jobs'][name].get('env', {}).get('NODE_OPTIONS'), '')

    def test_routing_behavior(self):
        subprocess.run(['node', '--test', str(ROOT / 'scripts/runner-policy.test.cjs')], check=True)


if __name__ == '__main__':
    unittest.main()
