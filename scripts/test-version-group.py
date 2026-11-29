#!/usr/bin/env python3
"""Fail when a release-plz version_group can drift out of lockstep.

release-plz.toml puts intentd and its library crates in `version_group =
"intentd"` so they release together. Library code reads its own
`env!("CARGO_PKG_VERSION")` (MCP/ACP client info, user agents, transfer
manifests), so a release that bumps only some members ships a daemon that
misreports its version. Release intent-hq/intentd#2461 bumped intentd alone
(0.11.4 -> 0.11.5) because sitter, a dependency outside the group, was released:
release-plz 0.3.162's dependent-package pass ignores version_group.

Checks, per group:
  lockstep   every member has the same package version, and every path
             dependency on a member (any crate, any [target.*] table, and the
             root [workspace.dependencies]) pins that version (bare, "^" or "=").
  precision  a member's path dependency on a release-managed crate outside the
             group, direct or inherited with `workspace = true`, is major-only
             (e.g. "0"), so that crate's patch and minor releases never trigger
             the group-blind dependent bump.
  inherit    no crates/*/Cargo.toml carries a versioned path dependency on a
             member: it inherits the root [workspace.dependencies] entry with
             `workspace = true`, so a release rewrites one root line per crate
             instead of member lines that feature PRs also edit (intentd#3524).
  package    every non-dev path dependency of any crate (direct, [target.*] or
             inherited) has a version requirement and targets a crate without
             `publish = false`: release-plz runs `cargo package --workspace`,
             which rejects the first and cannot resolve the second (intentd#3867
             added an optional test-hooks dependency on intentd-test-support and
             broke every release-pr run). Path-only dev-dependencies are fine:
             cargo package strips them. This static check names the cause
             early; ci.yml's `check` job also runs the real `cargo package
             --workspace --no-verify --locked`, which catches every rejection.

Run:  python3 -S scripts/test-version-group.py [-v]       # unit tests + this tree
      python3 -S scripts/test-version-group.py --rev REV  # check a commit
      python3 -S scripts/test-version-group.py --rev REV --only lockstep
"""

import argparse
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import tomllib
import unittest


ROOT = Path(__file__).resolve().parents[1]
CHECKS = ("lockstep", "precision", "inherit", "package")
DEPENDENCY_KEYS = ("dependencies", "dev-dependencies", "build-dependencies")
PACKAGED_KEYS = ("dependencies", "build-dependencies")
GIT_ENV = {k: v for k, v in os.environ.items() if k not in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE")}


class Tree:
    """Read files from the working tree or, with `rev`, from a git commit."""

    def __init__(self, root, rev=None):
        self.root, self.rev = Path(root), rev

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, env=GIT_ENV, text=True)

    def read(self, path):
        if self.rev is None:
            return (self.root / path).read_text()
        return self.git("show", f"{self.rev}:{path}")

    def manifest_paths(self):
        if self.rev is None:
            return sorted(p.relative_to(self.root).as_posix() for p in self.root.glob("crates/*/Cargo.toml"))
        listing = self.git("ls-tree", "-r", "--name-only", self.rev, "--", "crates")
        return sorted(p for p in listing.splitlines() if p.count("/") == 2 and p.endswith("/Cargo.toml"))


def workspace_path_dependencies(workspace):
    """{alias: (package name, requirement)} for each versioned root [workspace.dependencies] path entry."""
    entries = workspace.get("workspace", {}).get("dependencies", {})
    return {alias: (spec.get("package", alias), spec["version"]) for alias, spec in entries.items()
            if isinstance(spec, dict) and "path" in spec and "version" in spec}


def path_dependencies(doc, inherited=None):
    """(table label, package name, requirement, is_inherited) for each versioned path dependency.

    Covers the same tables as dependency_tables() in release-pr-fast-path.py:
    top-level and per-[target.*] dependencies, dev- and build-dependencies.
    A `workspace = true` entry resolves through `inherited`
    (workspace_path_dependencies()).
    """
    inherited = inherited or {}
    sections = [("", doc), *((f"target.{t}.", s) for t, s in doc.get("target", {}).items())]
    for prefix, section in sections:
        for key in DEPENDENCY_KEYS:
            for name, spec in section.get(key, {}).items():
                if isinstance(spec, dict) and "path" in spec and "version" in spec:
                    yield f"[{prefix}{key}]", spec.get("package", name), spec["version"], False
                elif isinstance(spec, dict) and spec.get("workspace") is True and name in inherited:
                    yield f"[{prefix}{key}]", *inherited[name], True


def packaged_path_dependencies(doc, workspace):
    """(table label, package name, spec) for each non-dev path dependency, inherited ones resolved."""
    root = workspace.get("workspace", {}).get("dependencies", {})
    sections = [("", doc), *((f"target.{t}.", s) for t, s in doc.get("target", {}).items())]
    for prefix, section in sections:
        for key in PACKAGED_KEYS:
            for name, spec in section.get(key, {}).items():
                if isinstance(spec, dict) and spec.get("workspace") is True:
                    spec = root.get(name)
                if isinstance(spec, dict) and "path" in spec:
                    yield f"[{prefix}{key}]", spec.get("package", name), spec


def unpublishable(doc, workspace):
    """`publish = false` (or `publish = []`), direct or via `publish.workspace = true`:
    cargo package --workspace cannot resolve a dependency on it."""
    publish = doc.get("package", {}).get("publish", True)
    if isinstance(publish, dict) and publish.get("workspace") is True:
        publish = workspace.get("workspace", {}).get("package", {}).get("publish", True)
    return publish in (False, [])


def bare(requirement):
    """The version of a single "1.2.3" / "^1.2.3" / "=1.2.3" requirement, else None."""
    requirement = requirement.strip()
    stripped = requirement.lstrip("^=").strip()
    return stripped if "," not in requirement and not stripped.startswith(("~", ">", "<", "*")) else None


def package_version(doc, workspace):
    version = doc["package"].get("version")
    if isinstance(version, dict) and version.get("workspace") is True:
        return workspace.get("workspace", {}).get("package", {}).get("version")
    return version


def version_group_errors(tree, only=CHECKS):
    config = tomllib.loads(tree.read("release-plz.toml"))
    workspace = tomllib.loads(tree.read("Cargo.toml"))
    defaults = config.get("workspace", {})
    policies = {p["name"]: p for p in config.get("package", [])}
    groups = {}
    for name, policy in policies.items():
        if policy.get("version_group"):
            groups.setdefault(policy["version_group"], []).append(name)
    crates = {}
    for path in tree.manifest_paths():
        doc = tomllib.loads(tree.read(path))
        if doc.get("package", {}).get("name"):
            crates[doc["package"]["name"]] = (path, doc)
    errors = []
    for group, members in sorted(groups.items()):
        errors.extend(f"{group}: {m} is in release-plz.toml but has no crates/*/Cargo.toml"
                      for m in sorted(members) if m not in crates)
        versions = {m: package_version(crates[m][1], workspace) for m in members if m in crates}
        unreadable = sorted(m for m, v in versions.items() if not isinstance(v, str))
        errors.extend(f"{group}: cannot resolve the package version of {m}" for m in unreadable)
        versions = {m: v for m, v in versions.items() if m not in unreadable}
        lockstep = len(set(versions.values())) <= 1
        if "lockstep" in only and not lockstep:
            listing = ", ".join(f"{m}={v}" for m, v in sorted(versions.items()))
            errors.append(f"{group}: members disagree on version ({listing})")
        inherited = workspace_path_dependencies(workspace)
        for dep, requirement in sorted(inherited.values()):
            if "lockstep" in only and lockstep and dep in versions and bare(requirement) != versions[dep]:
                errors.append(f"{group}: Cargo.toml pins {dep} {requirement} in [workspace.dependencies], "
                              f"expected {versions[dep]}")
        for name, (path, doc) in sorted(crates.items()):
            for table, dep, requirement, is_inherited in path_dependencies(doc, inherited):
                if "lockstep" in only and lockstep and not is_inherited and dep in versions \
                        and bare(requirement) != versions[dep]:
                    errors.append(f"{group}: {path} pins {dep} {requirement} in {table}, "
                                  f"expected {versions[dep]}")
                if "inherit" in only and not is_inherited and dep in versions:
                    errors.append(f"{group}: {path} pins {dep} {requirement} in {table}; inherit the root "
                                  f"[workspace.dependencies] entry instead ({dep} = {{ workspace = true }}, "
                                  "plus its features) so releases do not rewrite this line (intentd#3524)")
                managed = {**defaults, **policies.get(dep, {})}.get("release", True)
                major = (bare(requirement) or requirement).split(".")[0]
                if "precision" in only and name in versions and dep not in versions and managed \
                        and bare(requirement) != major:
                    errors.append(f"{group}: {path} requires {dep} \"{requirement}\" in {table}; use "
                                  f"major-only (\"{major}\") so its releases do not bump this member "
                                  "outside the group (intent-hq/intentd#2461)")
    if "package" in only:
        for name, (path, doc) in sorted(crates.items()):
            for table, dep, spec in packaged_path_dependencies(doc, workspace):
                if "version" not in spec:
                    errors.append(f"{path} has a path dependency {dep} in {table} without a version; release-plz's "
                                  f"`cargo package` rejects it, so add version = \"<{dep}'s version>\" "
                                  "(intent-hq/intentd#3867)")
                if dep in crates and unpublishable(crates[dep][1], workspace):
                    errors.append(f"{path} depends on {dep} in {table}, but {dep} sets `publish = false`, so "
                                  "release-plz's `cargo package --workspace` cannot resolve it; drop `publish = "
                                  "false` (release-plz.toml already publishes nothing) or make it a dev-dependency "
                                  "(intent-hq/intentd#3867)")
    return errors


class VersionGroupTests(unittest.TestCase):
    def test_repository_version_groups_are_in_lockstep(self):
        self.assertEqual(version_group_errors(Tree(ROOT)), [])

    def fixture(self, versions, pin="1.0.0", sitter_req="0", extra="", workspace_release=False,
                member_pin=False, sitter_inherited=False, shared_extra=""):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        shared = f'core = {{ path = "crates/core", version = "{pin}" }}\n'
        if sitter_inherited:
            shared += f'sitter = {{ path = "crates/sitter", version = "{sitter_req}" }}\n'
        shared += shared_extra
        (root / "Cargo.toml").write_text('[workspace]\nmembers = ["crates/*"]\n\n'
                                         '[workspace.package]\nversion = "1.0.0"\n\n'
                                         f'[workspace.dependencies]\n{shared}')
        (root / "release-plz.toml").write_text(
            f'[workspace]\nrelease = {str(workspace_release).lower()}\n\n'
            + "".join(f'[[package]]\nname = "{n}"\nrelease = true\nversion_group = "daemon"\n\n' for n in versions)
            + '[[package]]\nname = "sitter"\nrelease = true\n')
        for name, version in {**versions, "sitter": "0.1.5", "voice": "0.4.1"}.items():
            crate = root / "crates" / name
            crate.mkdir(parents=True)
            deps = ""
            if name == "daemon":
                core = f'{{ path = "../core", version = "{pin}" }}' if member_pin else '{ workspace = true }'
                sitter = ('{ workspace = true }' if sitter_inherited
                          else f'{{ path = "../sitter", version = "{sitter_req}" }}')
                deps = (f'[dependencies]\ncore = {core}\nsitter = {sitter}\n'
                        'voice = { path = "../voice", version = "0.4.1" }\n'
                        '[dev-dependencies]\ntest-support = { path = "../test-support" }\n' + extra)
            version = "{ workspace = true }" if version == "workspace" else f'"{version}"'
            (crate / "Cargo.toml").write_text(f'[package]\nname = "{name}"\nversion = {version}\n{deps}')
        return Tree(root)

    def test_lockstep_group_passes_and_unmanaged_crates_are_ignored(self):
        self.assertEqual(version_group_errors(self.fixture({"daemon": "1.0.0", "core": "1.0.0"})), [])

    def test_member_pin_on_group_member_must_inherit(self):
        tree = self.fixture({"daemon": "1.0.0", "core": "1.0.0"}, member_pin=True)
        errors = version_group_errors(tree)
        self.assertEqual(len(errors), 1, errors)
        self.assertIn("crates/daemon/Cargo.toml pins core 1.0.0 in [dependencies]; inherit the root", errors[0])
        self.assertEqual(version_group_errors(tree, only=("lockstep", "precision")), [])

    def test_stale_member_pin_is_reported(self):
        tree = self.fixture({"daemon": "1.0.1", "core": "1.0.1"}, pin="1.0.0", member_pin=True)
        self.assertIn("daemon: crates/daemon/Cargo.toml pins core 1.0.0 in [dependencies], expected 1.0.1",
                      version_group_errors(tree, only=("lockstep",)))

    def test_caret_and_exact_operator_pins_are_lockstep(self):
        for pin in ("^1.0.0", "=1.0.0"):
            with self.subTest(pin=pin):
                self.assertEqual(version_group_errors(self.fixture({"daemon": "1.0.0", "core": "1.0.0"}, pin=pin)), [])

    def test_workspace_inherited_version_is_resolved(self):
        self.assertEqual(version_group_errors(self.fixture({"daemon": "1.0.0", "core": "workspace"})), [])
        errors = version_group_errors(self.fixture({"daemon": "1.0.1", "core": "workspace"}, pin="1.0.1"))
        self.assertEqual(errors, ["daemon: members disagree on version (core=1.0.0, daemon=1.0.1)"])

    def test_drifted_member_is_reported(self):
        errors = version_group_errors(self.fixture({"daemon": "1.0.1", "core": "1.0.0"}))
        self.assertEqual(errors, ["daemon: members disagree on version (core=1.0.0, daemon=1.0.1)"])

    def test_stale_internal_pin_is_reported(self):
        errors = version_group_errors(self.fixture({"daemon": "1.0.1", "core": "1.0.1"}, pin="1.0.0"))
        self.assertEqual(errors, ["daemon: Cargo.toml pins core 1.0.0 in [workspace.dependencies], "
                                  "expected 1.0.1"])

    def test_stale_target_table_pin_is_reported(self):
        extra = '[target.\'cfg(windows)\'.dependencies]\ncore2 = { package = "core", path = "../core", version = "1.0.0" }\n'
        tree = self.fixture({"daemon": "1.0.1", "core": "1.0.1"}, pin="1.0.1", extra=extra)
        errors = version_group_errors(tree, only=("lockstep",))
        self.assertEqual(errors, ["daemon: crates/daemon/Cargo.toml pins core 1.0.0 in "
                                  "[target.cfg(windows).dependencies], expected 1.0.1"])

    def test_non_major_pin_on_managed_crate_outside_group_is_reported(self):
        # "0.1.5" is rewritten by a sitter patch release (#2461); "0.1" by a minor one.
        for requirement in ("0.1.5", "0.1", "^0.1"):
            with self.subTest(requirement=requirement):
                tree = self.fixture({"daemon": "1.0.0", "core": "1.0.0"}, sitter_req=requirement)
                errors = version_group_errors(tree)
                self.assertEqual(len(errors), 1, errors)
                self.assertIn(f'requires sitter "{requirement}" in [dependencies]; use major-only ("0")', errors[0])
                self.assertEqual(version_group_errors(tree, only=("lockstep",)), [])

    def test_non_major_inherited_pin_on_managed_crate_outside_group_is_reported(self):
        tree = self.fixture({"daemon": "1.0.0", "core": "1.0.0"}, sitter_req="0.1.5", sitter_inherited=True)
        errors = version_group_errors(tree)
        self.assertEqual(len(errors), 1, errors)
        self.assertIn('requires sitter "0.1.5" in [dependencies]; use major-only ("0")', errors[0])
        tree = self.fixture({"daemon": "1.0.0", "core": "1.0.0"}, sitter_inherited=True)
        self.assertEqual(version_group_errors(tree), [])

    def test_crates_released_by_workspace_default_are_managed(self):
        errors = version_group_errors(self.fixture({"daemon": "1.0.0", "core": "1.0.0"}, workspace_release=True))
        self.assertEqual(len(errors), 1, errors)
        self.assertIn('requires voice "0.4.1"', errors[0])

    def test_unversioned_packaged_path_dependency_is_reported(self):
        # intentd#3867: an optional test-hooks dependency without a version failed release-plz's cargo package.
        cases = {
            "[dependencies]": ('[dependencies.helper]\npath = "../helper"\noptional = true\n', ""),
            "[target.cfg(unix).build-dependencies]": ("[target.'cfg(unix)'.build-dependencies]\n"
                                                      'helper = { path = "../helper" }\n', ""),
            "[dependencies] (inherited)": ('[dependencies.helper]\nworkspace = true\noptional = true\n',
                                           'helper = { path = "crates/helper" }\n'),
        }
        for table, (extra, shared_extra) in cases.items():
            with self.subTest(table=table):
                tree = self.fixture({"daemon": "1.0.0", "core": "1.0.0"}, extra=extra, shared_extra=shared_extra)
                errors = version_group_errors(tree)
                self.assertEqual(len(errors), 1, errors)
                self.assertIn(f"crates/daemon/Cargo.toml has a path dependency helper in {table.split(' ')[0]} "
                              "without a version", errors[0])

    def test_packaged_dependency_on_unpublishable_crate_is_reported(self):
        extra = '[dependencies.helper]\npath = "../helper"\nversion = "0.0.0"\noptional = true\n'
        for publish in ("false", "[]"):
            with self.subTest(publish=publish):
                tree = self.fixture({"daemon": "1.0.0", "core": "1.0.0"}, extra=extra)
                (tree.root / "crates/helper").mkdir()
                (tree.root / "crates/helper/Cargo.toml").write_text(
                    f'[package]\nname = "helper"\nversion = "0.0.0"\npublish = {publish}\n')
                errors = version_group_errors(tree)
                self.assertEqual(len(errors), 1, errors)
                self.assertIn("crates/daemon/Cargo.toml depends on helper in [dependencies], but helper sets "
                              "`publish = false`", errors[0])
                manifest = tree.root / "crates/test-support"
                manifest.mkdir()
                (manifest / "Cargo.toml").write_text('[package]\nname = "test-support"\nversion = "0.0.0"\n'
                                                     'publish = false\n')
                self.assertEqual(len(version_group_errors(tree)), 1, "a dev-dependency may be unpublishable")

    def test_packaged_dependency_on_workspace_inherited_unpublishable_crate_is_reported(self):
        extra = '[dependencies.helper]\npath = "../helper"\nversion = "0.0.0"\n'
        for publish, reported in (("false", True), ("[]", True), ("true", False)):
            with self.subTest(publish=publish):
                tree = self.fixture({"daemon": "1.0.0", "core": "1.0.0"}, extra=extra)
                root = tree.root / "Cargo.toml"
                root.write_text(root.read_text().replace('version = "1.0.0"\n',
                                                         f'version = "1.0.0"\npublish = {publish}\n', 1))
                (tree.root / "crates/helper").mkdir()
                (tree.root / "crates/helper/Cargo.toml").write_text(
                    '[package]\nname = "helper"\nversion = "0.0.0"\npublish.workspace = true\n')
                errors = [e for e in version_group_errors(tree) if "helper" in e]
                self.assertEqual(len(errors), int(reported), errors)

    def test_versioned_packaged_and_path_only_dev_dependencies_pass(self):
        for extra, shared_extra in (('[dependencies.helper]\npath = "../helper"\nversion = "0.0.0"\n', ""),
                                    ('[dependencies.helper]\nworkspace = true\n',
                                     'helper = { path = "crates/helper", version = "0.0.0" }\n'),
                                    ('[target.\'cfg(unix)\'.dev-dependencies]\nhelper = { path = "../helper" }\n', "")):
            with self.subTest(extra=extra):
                tree = self.fixture({"daemon": "1.0.0", "core": "1.0.0"}, extra=extra, shared_extra=shared_extra)
                self.assertEqual(version_group_errors(tree), [])

    def test_group_member_without_a_crate_is_reported(self):
        tree = self.fixture({"daemon": "1.0.0", "core": "1.0.0"})
        config = tree.root / "release-plz.toml"
        config.write_text(config.read_text() + '\n[[package]]\nname = "gone"\nversion_group = "daemon"\n')
        self.assertIn("daemon: gone is in release-plz.toml but has no crates/*/Cargo.toml",
                      version_group_errors(tree))

    def test_rev_mode_reads_the_commit_not_the_working_tree(self):
        tree = self.fixture({"daemon": "1.0.1", "core": "1.0.0"}, pin="1.0.1")
        env = {**GIT_ENV, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1",
               "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com",
               "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com"}
        for args in (["init", "-q"], ["add", "."], ["commit", "-qm", "drift"]):
            subprocess.run(["git", *args], cwd=tree.root, env=env, check=True)
        manifest = tree.root / "crates/core/Cargo.toml"
        manifest.write_text(manifest.read_text().replace("1.0.0", "1.0.1"))
        self.assertEqual(version_group_errors(tree), [])
        self.assertEqual(len(version_group_errors(Tree(tree.root, "HEAD"))), 1)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rev", help="check this commit instead of running the unit tests")
    parser.add_argument("--only", choices=CHECKS, action="append", help="restrict --rev to these checks")
    args, rest = parser.parse_known_args()
    if args.rev is None:
        if args.only:
            parser.error("--only requires --rev")
        unittest.main(argv=[sys.argv[0], *rest])
    if rest:
        parser.error(f"unrecognized arguments: {' '.join(rest)}")
    errors = version_group_errors(Tree(ROOT, args.rev), tuple(args.only or CHECKS))
    for error in errors:
        print(f"error: {error}", file=sys.stderr)
    print(f"{args.rev}: {'FAIL' if errors else 'ok'} (checked: {', '.join(args.only or CHECKS)})")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
