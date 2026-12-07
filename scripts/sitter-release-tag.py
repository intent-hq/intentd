#!/usr/bin/env python3
"""Push the sitter-v<version> tag that starts release-sitter.yml.

Runs in the Release-plz release job on every push to main. When the version
in crates/intentd-sitter/Cargo.toml at HEAD has no sitter-v tag on origin, it
tags the main commit that introduced that version, if that commit is a
Release-PR merge. A later push therefore repairs a run that missed the tag.
Manual bumps outside a Release PR are reported and never tagged, and an
existing tag is never moved.

Before this step a person pushed the tag by hand, and sitter releases
stalled at 0.1.24 while main reached 0.1.51 (intent-hq/intentd#4072).

Usage: python3 -I -B scripts/sitter-release-tag.py [--dry-run] [--remote NAME]
Exit 0 when the tag exists, was pushed, or is not due; 1 on any failure.
"""

import argparse
import re
import subprocess
import sys
import tomllib

MANIFEST = "crates/intentd-sitter/Cargo.toml"
# release-plz's Release PR squash titles: "chore: release", optionally
# followed by " vX.Y.Z" and/or the " (#N)" PR suffix (release-plz.yml's
# concurrency group lists the same prefixes).
RELEASE_SUBJECT = re.compile(
    r"chore(\((intentd|intentd-sitter)\))?: release( v[0-9]+\.[0-9]+\.[0-9]+\S*)?( \(#[0-9]+\))?"
)
VERSION = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?")


def git(*args, check=True):
    result = subprocess.run(["git", *args], capture_output=True, text=True)
    if check and result.returncode:
        raise RuntimeError(f"git {' '.join(args)} failed: {result.stderr.strip()}")
    return result


def version_at(rev):
    shown = git("show", f"{rev}:{MANIFEST}", check=False)
    if shown.returncode:
        return None
    try:
        version = tomllib.loads(shown.stdout).get("package", {}).get("version")
    except tomllib.TOMLDecodeError:
        return None
    return version if isinstance(version, str) else None


def introducing_commit(version):
    """The newest first-parent commit whose parent had another version."""
    commits = git("rev-list", "--first-parent", "HEAD", "--", MANIFEST).stdout.split()
    for commit in commits:
        if version_at(f"{commit}^") != version:
            return commit
    return None


def remote_tag(remote, tag):
    out = git("ls-remote", "--tags", remote, f"refs/tags/{tag}").stdout.split()
    return out[0] if out else None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--remote", default="origin")
    args = parser.parse_args()

    version = version_at("HEAD")
    if not version or not VERSION.fullmatch(version):
        print(f"::error::could not read the package version from {MANIFEST} at HEAD", file=sys.stderr)
        return 1
    tag = f"sitter-v{version}"
    existing = remote_tag(args.remote, tag)
    if existing:
        print(f"{tag} already exists at {existing}; nothing to push")
        return 0
    commit = introducing_commit(version)
    if not commit:
        print(f"::warning::no main commit introduced intentd-sitter {version}; {tag} not pushed")
        return 0
    subject = git("log", "-1", "--format=%s", commit).stdout.strip()
    if not RELEASE_SUBJECT.fullmatch(subject):
        print(f"::warning::intentd-sitter {version} came from {commit[:12]} \"{subject}\", "
              f"which is not a Release-PR merge; {tag} not pushed. Release the sitter "
              "through the Release PR, or push the tag by hand if this bump is intended.")
        return 0
    if args.dry_run:
        print(f"would push {tag} at {commit} (\"{subject}\")")
        return 0
    pushed = git("push", args.remote, f"{commit}:refs/tags/{tag}", check=False)
    if pushed.returncode:
        # A concurrent run may have pushed the same tag first.
        if remote_tag(args.remote, tag) == commit:
            print(f"{tag} was pushed at {commit} by another run")
            return 0
        print(f"::error::pushing {tag} at {commit} failed: {pushed.stderr.strip()}")
        return 1
    print(f"::notice::pushed {tag} at {commit} (\"{subject}\"); release-sitter.yml publishes it")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except RuntimeError as error:
        print(f"::error::{error}", file=sys.stderr)
        sys.exit(1)
