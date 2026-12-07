#!/usr/bin/env python3
"""Fail when a declared rust-version differs from the pinned toolchain.

Cargo refuses to build a dependency whose rust-version is newer than the
running rustc, so a manifest that declares the pinned toolchain's major.minor
also covers every dependency that builds. A declaration that lags the pin is
unchecked: the workspace said 1.88 while grep-searcher 0.1.18 needed 1.96 and
zip 9.9 needed 1.89 (found while verifying intentd#3907).

Checked manifests: the workspace Cargo.toml ([workspace.package]) and each
standalone manifest in STANDALONE. A crate in crates/* that sets its own
rust-version instead of `rust-version.workspace = true` is checked too.

Usage: python3 -I -B scripts/check-rust-version.py [repo-dir]
Exit 0 when all match, 1 when one differs (one ::error line each), 2 when a
file cannot be read.
"""
from pathlib import Path
import re
import sys
import tomllib

STANDALONE = ["intent-passkey/Cargo.toml"]


def major_minor(version):
    match = re.fullmatch(r"(\d+)\.(\d+)(?:\.\d+)?", version)
    return f"{match.group(1)}.{match.group(2)}" if match else None


def load(path):
    with path.open("rb") as handle:
        return tomllib.load(handle)


def problems(root):
    channel = load(root / "rust-toolchain.toml").get("toolchain", {}).get("channel", "")
    pinned = major_minor(channel)
    if pinned is None:
        raise ValueError(f"rust-toolchain.toml channel {channel!r} is not a version")

    declared = []
    workspace = load(root / "Cargo.toml")
    declared.append(("Cargo.toml", workspace.get("workspace", {}).get("package", {}).get("rust-version")))
    for manifest in sorted((root / "crates").glob("*/Cargo.toml")):
        value = load(manifest).get("package", {}).get("rust-version")
        if isinstance(value, str):
            declared.append((manifest.relative_to(root).as_posix(), value))
    for relative in STANDALONE:
        declared.append((relative, load(root / relative).get("package", {}).get("rust-version")))

    found = []
    for relative, value in declared:
        if not isinstance(value, str) or major_minor(value) != pinned:
            found.append((relative, f"rust-version is {value!r}; set it to \"{pinned}\" to match rust-toolchain.toml ({channel})"))
    return found


def main(argv):
    root = Path(argv[1]) if len(argv) > 1 else Path(__file__).resolve().parent.parent
    try:
        found = problems(root)
    except (OSError, tomllib.TOMLDecodeError, ValueError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    for relative, message in found:
        print(f"::error file={relative}::{message}")
    if found:
        return 1
    print("Declared rust-version matches the pinned toolchain.")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
