#!/usr/bin/env python3
"""Put the pinned, checksum-verified `minio` binary in a directory.

The S3 object-store tests (`intentd-test-support`'s `MinioServer` fixture and
`intent-object-store` contract tests) run a real `minio` server on a loopback
port. It is test-only: `minio` is never shipped. CI's test and coverage jobs
install it with this script and set `INTENTD_REQUIRE_MINIO=1`, so a missing
server fails there; locally, without it the S3 tests skip with a message.

    scripts/install-minio.py [--dir DIR] [--check] [--print-version]

--dir DIR        where to put the binary (default: $CARGO_HOME/bin, else
                 ~/.cargo/bin). Under GitHub Actions DIR is appended to
                 $GITHUB_PATH for the following steps.
--check          install nothing: exit 0 when DIR/minio or the one on
                 PATH reports VERSION, 1 otherwise.
--print-version  print VERSION and exit.

A DIR/minio that already reports VERSION is kept. Otherwise the release
binary is downloaded (bounded retries on transient failures), its SHA-256 is
checked against the pin below, and the binary is moved into DIR. Linux and
macOS, amd64 and arm64.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

VERSION = "RELEASE.2025-09-07T16-13-09Z"
# SHA256SUMS of the RELEASE.2025-09-07T16-13-09Z release (minio/minio).
SHA256 = {
    "linux-amd64": "7c5bd8512c6e966455b1d198209358b2d191c77a83ab377c4073281065fb855f",
    "linux-arm64": "5c83cd2cf151717ba0243f73e1c7802ff36e272b67144bdd7f1f7d684fd6f03d",
    "darwin-amd64": "4759080aeef7385aaceaac1131c30aaeb99605921553967dc6d3ef4e16ac64f9",
    "darwin-arm64": "7c3b3039b76e55a1b80935848ed83998d5e8d317374f87851f46a019ff5c0aa4",
}
URL = "https://github.com/minio/minio/releases/download/{version}/minio.{plat}.{version}"

_spec = importlib.util.spec_from_file_location("download_retry", Path(__file__).with_name("download_retry.py"))
download_retry = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(download_retry)


def host_platform(system: str | None = None, machine: str | None = None) -> str | None:
    """The release binary suffix for this host, or None when there is none."""
    system = (system or platform.system()).lower()
    machine = (machine or platform.machine()).lower()
    arch = {"x86_64": "amd64", "amd64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(machine)
    if system not in ("linux", "darwin") or arch is None:
        return None
    return f"{system}-{arch}"


def reports_version(binary: Path | str) -> bool:
    """True when `binary --version` names VERSION (`minio version RELEASE.2025-09-07T16-13-09Z ...`)."""
    try:
        out = subprocess.run([str(binary), "--version"], capture_output=True, text=True, timeout=10, check=False)
    except (OSError, subprocess.SubprocessError):
        return False
    return out.returncode == 0 and VERSION in out.stdout.split()


def default_dir() -> Path:
    cargo_home = os.environ.get("CARGO_HOME")
    return (Path(cargo_home) if cargo_home else Path.home() / ".cargo") / "bin"


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download(url: str, dest: Path) -> None:
    download_retry.retrying(
        lambda: urllib.request.urlretrieve(url, dest),  # noqa: S310 - fixed https URL
        "minio download",
        cleanup=lambda: dest.unlink(missing_ok=True),
    )


def export_path(bindir: Path) -> None:
    github_path = os.environ.get("GITHUB_PATH")
    if github_path:
        with open(github_path, "a", encoding="utf-8") as fh:
            fh.write(f"{bindir}\n")


def install(bindir: Path, plat: str, fetch=download) -> Path:
    """Download, verify and place minio VERSION in `bindir`; return its path."""
    asset = f"minio.{plat}.{VERSION}"
    bindir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=bindir, prefix=".minio-staging.") as tmp:
        staged = Path(tmp) / "minio"
        fetch(URL.format(version=VERSION, plat=plat), staged)
        actual = sha256_of(staged)
        if actual != SHA256[plat]:
            raise SystemExit(
                f"install-minio: {asset} SHA-256 mismatch (expected {SHA256[plat]}, got {actual})")
        staged.chmod(0o755)
        target = bindir / "minio"
        os.replace(staged, target)
    if not reports_version(target):
        raise SystemExit(f"install-minio: {target} does not report {VERSION} after installation")
    return target


def main(argv: list[str] | None = None, fetch=download) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dir", type=Path, default=None)
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--print-version", action="store_true")
    args = parser.parse_args(argv)
    if args.print_version:
        print(VERSION)
        return 0
    bindir = args.dir or default_dir()
    target = bindir / "minio"
    if args.check:
        for candidate in (target, shutil.which("minio")):
            if candidate and reports_version(candidate):
                print(f"install-minio: minio {VERSION} at {candidate}")
                return 0
        print(f"install-minio: minio {VERSION} is not installed")
        return 1
    if target.exists() and reports_version(target):
        print(f"install-minio: keeping minio {VERSION} at {target}")
    else:
        plat = host_platform()
        if plat is None:
            print(f"install-minio: no minio release binary for {platform.system()} {platform.machine()}",
                  file=sys.stderr)
            return 1
        install(bindir, plat, fetch)
        print(f"install-minio: installed minio {VERSION} at {target}")
    export_path(bindir)
    return 0


if __name__ == "__main__":
    sys.exit(main())
