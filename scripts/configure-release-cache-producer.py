#!/usr/bin/env python3
"""Generate the build-only release workflows from release setup sources (requires PyYAML).

Writes release-cache.yml (main-only cache warming) and release-build-check.yml
(PR CI's release build legs, called by ci.yml when native build inputs change).
Run after changing .github/dist-build-setup.yml or sitter build setup. Daemon
matrix/native dependencies come from `dist plan` at run time, never a second
hand-maintained approximation of cargo-dist's flags or cross compiler choices.
"""
import argparse
from copy import deepcopy
import json
from pathlib import Path
import sys
import runpy
import tomllib

import yaml

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / '.github/workflows/release-cache.yml'
CHECK_OUTPUT = ROOT / '.github/workflows/release-build-check.yml'
NATIVE_PATHS = runpy.run_path(str(ROOT / 'scripts/native-build-inputs.py'))['NATIVE_PATHS']
MAIN_ONLY = "github.ref == 'refs/heads/main' && (github.event_name == 'push' || github.event_name == 'workflow_dispatch')"
# A release-metadata push (release-plz version bumps on the tree the previous
# push already warmed) changes only workspace crate versions, which the tag's
# release build compiles at the same time, so warming it buys nothing. Pushes
# of that shape skip the build jobs; workflow_dispatch always warms.
NOT_RELEASE_PUSH = "needs.plan.outputs.release_push != 'true'"
CLASSIFY_RUN = '''# Same classifier and contract as ci.yml's release-fast-path job: any
# failure or unknown shape is a miss, so the warm still runs.
git fetch --no-tags --depth=2 origin "$GITHUB_SHA" || true
out=$(./scripts/release-pr-fast-path.sh --exact-parent "$BASE_SHA" HEAD) || out="fast_path=false"
printf '%s\\n' "$out"
line=$(printf '%s\\n' "$out" | grep -E '^fast_path=(true|false)$' | tail -n1 || true)
line=${line:-fast_path=false}
echo "release_push=${line#fast_path=}" >> "$GITHUB_OUTPUT"
'''
CACHE_RUN = 'python3 scripts/setup-sccache.py'
# Producers run on main with secrets, so they write the self-hosted cache when
# INTENT_SCCACHE_ENDPOINT is set (INTENT_SCCACHE_MODE unset means READ_WRITE).
CACHE_ENV = {'INTENT_SCCACHE_ENDPOINT': '${{ vars.INTENT_SCCACHE_ENDPOINT }}',
             'INTENT_SCCACHE_TOKEN': '${{ secrets.INTENT_SCCACHE_TOKEN }}',
             'INTENT_SCCACHE_MODE': '${{ vars.INTENT_SCCACHE_MODE }}'}
# setup-sccache.py leaves no binary on PATH after a download outage.
STATS_RUN = ('if command -v sccache >/dev/null; then\n'
             '  sccache --show-stats >> "$GITHUB_STEP_SUMMARY"\n'
             'else\n'
             '  echo "sccache was unavailable; the build was uncached." >> "$GITHUB_STEP_SUMMARY"\n'
             'fi\n')
CHECKOUT = {'uses': 'actions/checkout@v7', 'with': {'persist-credentials': False}}
# The PR checkout is refs/pull/N/merge, so HEAD^1 is the base it merged onto
# and HEAD^1..HEAD is exactly the PR's change. A classifier failure or an
# unreadable result runs the build legs (fail closed). cargo metadata needs
# the pinned toolchain only when a Cargo manifest or the lockfile changed.
CLASSIFY_NATIVE_RUN = '''if git diff --name-only HEAD^1 HEAD | grep -E '(^|/)Cargo\\.(toml|lock)$' >/dev/null; then
  channel=$(sed -nE 's/^[[:space:]]*channel[[:space:]]*=[[:space:]]*"([^"]+)".*/\\1/p' rust-toolchain.toml | head -n1)
  rustup toolchain install "$channel" --profile minimal --no-self-update || true
  export RUSTUP_TOOLCHAIN="$channel"
fi
out=$(python3 scripts/native-build-inputs.py classify HEAD^1 HEAD) || {
  echo "::warning::native-build-inputs.py failed; running the release build legs"
  out="native=true"
}
printf '%s\\n' "$out" | tee -a "$GITHUB_STEP_SUMMARY"
line=$(printf '%s\\n' "$out" | grep -E '^native=(true|false)$' | head -n1 || true)
echo "${line:-native=true}" >> "$GITHUB_OUTPUT"
'''


class Dumper(yaml.SafeDumper):
    def ignore_aliases(self, data):
        return True


def string(dumper, value):
    return dumper.represent_scalar('tag:yaml.org,2002:str', value, style='|' if '\n' in value else None)


Dumper.add_representer(str, string)


def timed_build(step):
    step = deepcopy(step)
    if step.get('shell') != 'bash' or 'run' not in step:
        raise ValueError('cache build timing requires an explicit bash run step')
    step['run'] = ('start=$SECONDS\n' + step['run'].rstrip() + '\n'
                   'echo "Build duration: $((SECONDS - start)) seconds" >> "$GITHUB_STEP_SUMMARY"\n')
    return step


def deps_cache_step(action, flavor, target, profile):
    label = "Restore" if action == "restore" else "Save"
    return {
        'name': f'{label} prebuilt Cargo dependencies',
        'shell': 'bash',
        'env': deepcopy(CACHE_ENV),
        'run': (f'python3 -I -B scripts/cargo-deps-cache.py {action}'
                f' --flavor {flavor} --target "{target}" --profile {profile}'),
    }


def cache_steps(flavor, target, runner, builds):
    profile = 'dist' if flavor == 'daemon-dist' else 'release'
    return [
        {'name': 'Configure the self-hosted compiler cache', 'shell': 'bash', 'env': deepcopy(CACHE_ENV), 'run': CACHE_RUN},
        deps_cache_step('restore', flavor, target, profile),
        *[timed_build(step) for step in builds],
        deps_cache_step('save', flavor, target, profile),
        {'name': 'Report compiler cache statistics', 'shell': 'bash',
         'run': STATS_RUN},
    ]


def install_dist():
    version = tomllib.loads((ROOT / 'dist-workspace.toml').read_text())['dist']['cargo-dist-version']
    return f'curl --proto \'=https\' --tlsv1.2 --retry 5 --retry-connrefused -LsSf https://github.com/axodotdev/cargo-dist/releases/download/v{version}/cargo-dist-installer.sh | sh'


def daemon_job(condition):
    """cargo-dist's per-target build with the release's injected setup, minus publication."""
    # Consumers append the cache setup script. Exclude that step
    # here: producers call it exactly once below.
    daemon_setup = [s for s in yaml.safe_load((ROOT / '.github/dist-build-setup.yml').read_text())
                    if s.get('run') != CACHE_RUN]
    return {
        'if': condition, 'needs': 'plan',
        'strategy': {'fail-fast': False, 'matrix': '${{ fromJson(needs.plan.outputs.matrix) }}'},
        'runs-on': '${{ matrix.runner }}', 'timeout-minutes': 60,
        'steps': [{'name': 'Enable Windows long paths', 'shell': 'bash', 'run': 'git config --global core.longpaths true'}, deepcopy(CHECKOUT), *daemon_setup,
                  {'name': 'Install dist (Unix)', 'if': "runner.os != 'Windows'", 'shell': 'bash',
                   'env': {'INSTALL_DIST_RUN': '${{ matrix.install_dist.run }}',
                           'INSTALL_DIST_SHELL': '${{ matrix.install_dist.shell }}'},
                   'run': 'bash scripts/install-dist.sh'},
                  {'name': 'Install dist (Windows)', 'if': "runner.os == 'Windows'", 'shell': 'pwsh', 'run': '${{ matrix.install_dist.run }}'},
                  {'name': 'Install native build dependencies', 'shell': 'bash', 'run': '${{ matrix.packages_install }}'},
                  *cache_steps('daemon-dist', "${{ join(matrix.targets, ' ') }}", '${{ matrix.runner }}',
                               [{'name': 'Build cache inputs', 'shell': 'bash',
                                 'run': 'dist build --output-format=json ${{ matrix.dist_args }} > cache-build-manifest.json'}])],
    }


def generate():
    install = install_dist()
    sitter_source = yaml.safe_load((ROOT / '.github/workflows/release-sitter.yml').read_text())['jobs']['build']
    source_steps = sitter_source['steps']
    build_start = next(i for i, step in enumerate(source_steps) if step.get('name') == 'Build (cargo)')
    sitter_setup = [step for step in source_steps[:build_start]
                    if step.get('run') != CACHE_RUN and 'cargo-deps-cache.py' not in str(step.get('run', ''))]
    sitter_strategy = deepcopy(sitter_source['strategy'])
    sitter_strategy['matrix']['include'] = [row for row in sitter_strategy['matrix']['include']
                                            if row['target'] != 'x86_64-apple-darwin']
    sitter_builds = source_steps[build_start:build_start + 2]
    if [step.get('name') for step in sitter_builds] != ['Build (cargo)', 'Build (cargo-zigbuild)']:
        raise ValueError('expected adjacent sitter cargo/zigbuild steps; review the producer boundary')
    doc = {
        'name': 'Warm release Rust caches',
        'on': {
            'push': {'branches': ['main'], 'paths': [
                'Cargo.lock', '**/Cargo.toml', *NATIVE_PATHS,
                'scripts/cargo-deps-cache.py',
                '.github/workflows/release-cache.yml',
                '.github/workflows/release-sitter.yml', 'scripts/*release*cache*.py', 'scripts/optional-intel-release.py',
            ]},
            'workflow_dispatch': {},
        },
        'permissions': {'contents': 'read'},
        # Distinct from release writer locks; never warm on a source-only push.
        'concurrency': {'group': 'intentd-release-cache-producers', 'cancel-in-progress': False},
        'jobs': {
            'plan': {
                'if': MAIN_ONLY, 'runs-on': 'ubuntu-24.04', 'timeout-minutes': 10,
                'outputs': {'matrix': '${{ steps.plan.outputs.matrix }}',
                            'release_push': '${{ steps.release.outputs.release_push }}'},
                'steps': [deepcopy(CHECKOUT),
                          {'id': 'release', 'name': 'Classify release-metadata push', 'if': "github.event_name == 'push'",
                           'shell': 'bash', 'env': {'BASE_SHA': '${{ github.event.before }}'}, 'run': CLASSIFY_RUN},
                          {'name': 'Install dist', 'shell': 'bash', 'run': install},
                          {'id': 'plan', 'name': 'Plan build-only matrix', 'shell': 'bash',
                           'run': '''dist plan --output-format=json > cache-plan.json
python3 scripts/optional-intel-release.py matrix cache-plan.json --event cache --ref refs/heads/main
echo "matrix=$(jq -c '.ci.github.artifacts_matrix' cache-plan.json)" >> "$GITHUB_OUTPUT"
'''}],
            },
            'daemon': daemon_job(f'{MAIN_ONLY} && {NOT_RELEASE_PUSH}'),
            'sitter': {
                'if': f'{MAIN_ONLY} && {NOT_RELEASE_PUSH}', 'needs': 'plan', 'strategy': sitter_strategy,
                'runs-on': '${{ matrix.os }}', 'timeout-minutes': 30,
                'env': deepcopy(sitter_source.get('env', {})),
                'steps': [*sitter_setup,
                          *cache_steps('sitter-release', '${{ matrix.target }}', '${{ matrix.os }}',
                                       sitter_builds)],
            },

        },
    }
    output = '''# Generated by scripts/configure-release-cache-producer.py; do not edit.
# Main-only, build-only: warm the self-hosted sccache using the release build inputs.
# No cache archives, retention permissions, publication or notifications.
# Compare actual compiler hits and build duration before claiming a speedup.
''' + yaml.dump(doc, Dumper=Dumper, sort_keys=False, width=110)
    routed = runpy.run_path(str(ROOT / 'scripts/configure-runner-routing.py'))['configure'](output)
    return fit_sitter_slots(routed, sitter_strategy['matrix']['include'])


def generate_check():
    """PR CI's release build legs (ci.yml `release-build`), only when native build inputs change."""
    doc = {
        'name': 'Release build check',
        'on': {'workflow_call': {
            'secrets': {'INTENT_SCCACHE_TOKEN': {'required': False}, 'CI_QUEUE_READ_TOKEN': {'required': False}},
        }},
        'permissions': {'contents': 'read'},
        'jobs': {
            'plan': {
                'runs-on': 'ubuntu-24.04', 'timeout-minutes': 10,
                'outputs': {'native': '${{ steps.classify.outputs.native }}',
                            'matrix': '${{ steps.plan.outputs.matrix }}'},
                'steps': [{'uses': 'actions/checkout@v7', 'with': {'persist-credentials': False, 'fetch-depth': 2}},
                          {'id': 'classify', 'name': 'Classify native build inputs', 'shell': 'bash',
                           'run': CLASSIFY_NATIVE_RUN},
                          {'name': 'Install dist', 'if': "steps.classify.outputs.native == 'true'", 'shell': 'bash',
                           'run': install_dist()},
                          {'id': 'plan', 'name': 'Plan PR release legs', 'if': "steps.classify.outputs.native == 'true'",
                           'shell': 'bash',
                           'run': '''dist plan --output-format=json > pr-plan.json
echo "matrix=$(python3 scripts/native-build-inputs.py matrix pr-plan.json)" >> "$GITHUB_OUTPUT"
'''}],
            },
            'daemon': daemon_job("needs.plan.outputs.native == 'true'"),
        },
    }
    output = '''# Generated by scripts/configure-release-cache-producer.py; do not edit.
# Called by ci.yml (`release-build`) on same-repo PRs. A PR that changes native
# build inputs (scripts/native-build-inputs.py) builds the Linux musl and Apple
# Silicon release legs exactly as v-release.yml does, reading the sccache that
# release-cache.yml warms; other PRs finish after the classifier. Intentd#4046
# merged green and broke the x86_64 musl release leg (Release run 47331266031).
''' + yaml.dump(doc, Dumper=Dumper, sort_keys=False, width=110)
    return runpy.run_path(str(ROOT / 'scripts/configure-runner-routing.py'))['configure'](output)


def fit_sitter_slots(text, rows):
    """Give each heavy Linux sitter leg its own slot so parallel legs never share one free slot."""
    legs = [row['target'] for row in rows if row['os'] in ('gh-linux-8x', 'gh-linux-16x')]
    labels = {row['os'] for row in rows if row['target'] in legs}
    if len(labels) != 1:
        raise ValueError('sitter Linux legs must share one hosted label; review the slot list')
    slot_jobs = json.dumps([{'key': 'sitter', 'label': labels.pop(), 'rust': True, 'minutes': 20, 'legs': legs}],
                           separators=(',', ':'))
    route = '  runner-route:\n    uses: ./.github/workflows/runner-route.yml\n'
    old = "    runs-on: ${{ fromJSON(needs.runner-route.outputs.runners || '{}')[matrix.os] || matrix.os }}\n    timeout-minutes: 30\n"
    new = ("    runs-on: ${{ contains(matrix.os, 'gh-linux') && fromJSON(needs.runner-route.outputs.slots || '{}')"
           "[format('sitter-{0}', matrix.target)] || fromJSON(needs.runner-route.outputs.runners || '{}')[matrix.os]"
           " || matrix.os }}\n    timeout-minutes: 30\n")
    if text.count(route) != 1 or text.count(old) != 1:
        raise ValueError('release-cache routing changed; review the sitter slot list')
    text = text.replace(route, route + '    with:\n      # Each heavy Linux sitter leg reads its own slot (see runner-route.yml).\n'
                        '      slot_jobs: >-\n        ' + slot_jobs + '\n')
    return text.replace(old, new)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true')
    args = parser.parse_args()
    for path, expected in ((OUTPUT, generate()), (CHECK_OUTPUT, generate_check())):
        if args.check:
            if not path.exists() or path.read_text() != expected:
                sys.exit(f'{path.name} is stale; run python3 scripts/configure-release-cache-producer.py')
        else:
            path.write_text(expected)


if __name__ == '__main__':
    main()
