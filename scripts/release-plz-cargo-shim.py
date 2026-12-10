#!/usr/bin/env python3
"""Cargo shim for release-plz 0.3.162 git_only baseline packaging.

release-plz 0.3.162 calls `cargo package --allow-dirty --workspace` inside a
random temp worktree (`/tmp/.tmpXXXXXX`) with `CARGO_TARGET_DIR=<worktree>/target`
solely to extract `target/package/<name>-<version>/` for source diffing. Without
`--no-verify`, Cargo compiles all 23 workspace crates from scratch on every push
to main (~15-37m, 0% Rust sccache hit rate due to the random temp path).

This shim intercepts ONLY that exact invocation, adds `--no-verify`, and
extracts the generated `.crate` tarballs into `$CARGO_TARGET_DIR/package/` so
release-plz sees the exact directory layout it expects. Every other cargo
invocation passes straight through to `RELEASE_PLZ_REAL_CARGO`.
"""
import os
from pathlib import Path
import subprocess
import sys
import tarfile


INTERCEPT_ARGS = ["package", "--allow-dirty", "--workspace"]


def resolve_real_cargo() -> str:
    real = os.environ.get("RELEASE_PLZ_REAL_CARGO", "").strip()
    if not real:
        raise RuntimeError("RELEASE_PLZ_REAL_CARGO must point to the real cargo binary")
    return real


def safe_extract(archive: Path, dest: Path) -> None:
    dest_resolved = dest.resolve()
    with tarfile.open(archive, "r:gz") as tar:
        members = tar.getmembers()
        for member in members:
            target = (dest / member.name).resolve()
            if not target.is_relative_to(dest_resolved):
                raise ValueError(f"refusing path traversal in {archive.name}: {member.name}")
        tar.extractall(dest, members=members)


def extract_crates(target_dir: Path) -> int:
    package_dir = target_dir / "package"
    if not package_dir.is_dir():
        return 0
    extracted = 0
    for crate in sorted(package_dir.glob("*.crate")):
        safe_extract(crate, package_dir)
        extracted += 1
    return extracted


def main(argv=None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    real_cargo = resolve_real_cargo()

    if args != INTERCEPT_ARGS:
        os.execv(real_cargo, [real_cargo, *args])

    result = subprocess.run([real_cargo, *args, "--no-verify"])
    if result.returncode != 0:
        return result.returncode

    target_dir_env = os.environ.get("CARGO_TARGET_DIR", "").strip()
    target_dir = Path(target_dir_env) if target_dir_env else Path.cwd() / "target"
    extracted = extract_crates(target_dir)
    if extracted == 0:
        print(
            f"release-plz-cargo-shim: expected .crate archives in {target_dir / 'package'}, found none",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
