#!/usr/bin/env python3
"""Put the pinned, checksum-verified `nats-server` in a directory.

The NATS tests (intentd-test-support's `NatsServer` fixture) run a real
nats-server on a loopback port. It is test-only: nats-server is never shipped.
CI's coverage jobs install it with this script and set
`INTENTD_REQUIRE_NATS=1`, so a missing server fails there; locally the
monorepo's `make bootstrap-dev-host` calls it, and without it the NATS tests
skip with a message.

    scripts/install-nats-server.py [--dir DIR] [--check] [--print-version]

--dir DIR        where to put the binary (default: $CARGO_HOME/bin, else
                 ~/.cargo/bin). Under GitHub Actions DIR is appended to
                 $GITHUB_PATH for the following steps.
--check          install nothing: exit 0 when DIR/nats-server or the one on
                 PATH reports VERSION, 1 otherwise.
--print-version  print VERSION and exit.

A DIR/nats-server that already reports VERSION is kept. Otherwise the release
archive is downloaded (bounded retries on transient failures), its SHA-256 is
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
import tarfile
import tempfile
import urllib.request
from pathlib import Path

VERSION = "2.15.3"
# SHA256SUMS of the v2.15.3 release (nats-io/nats-server).
SHA256 = {
    "linux-amd64": "32e18c1e78d7ef4f86e483070eef3abb2647c3d4d67e29668077c7ad81da0797",
    "linux-arm64": "4a2088b3ec7103bf79d6484f55e80ab5d10204811d9ae6f7a33e8544d98dd45d",
    "darwin-amd64": "d274cfb9d6e26ffbb04007bfe744d46a8b4f4e5d218741f8ee89aa687c658bc1",
    "darwin-arm64": "a7e25e32247024449e32dcb7129ff416dca3a2cd569fe3c205603ecf8fe5f810",
}
URL = "https://github.com/nats-io/nats-server/releases/download/v{version}/{name}.tar.gz"

_spec = importlib.util.spec_from_file_location("download_retry", Path(__file__).with_name("download_retry.py"))
download_retry = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(download_retry)


def host_platform(system: str | None = None, machine: str | None = None) -> str | None:
    """The release archive suffix for this host, or None when there is none."""
    system = (system or platform.system()).lower()
    machine = (machine or platform.machine()).lower()
    arch = {"x86_64": "amd64", "amd64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(machine)
    if system not in ("linux", "darwin") or arch is None:
        return None
    return f"{system}-{arch}"


def reports_version(binary: Path | str) -> bool:
    """True when `binary --version` names VERSION (`nats-server: v2.15.3`)."""
    try:
        out = subprocess.run([str(binary), "--version"], capture_output=True, text=True, timeout=10, check=False)
    except (OSError, subprocess.SubprocessError):
        return False
    return out.returncode == 0 and f"v{VERSION}" in out.stdout.split()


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
        "nats-server download",
        cleanup=lambda: dest.unlink(missing_ok=True),
    )


def export_path(bindir: Path) -> None:
    github_path = os.environ.get("GITHUB_PATH")
    if github_path:
        with open(github_path, "a", encoding="utf-8") as fh:
            fh.write(f"{bindir}\n")


def install(bindir: Path, plat: str, fetch=download) -> Path:
    """Download, verify and place nats-server VERSION in `bindir`; return its path."""
    name = f"nats-server-v{VERSION}-{plat}"
    bindir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=bindir, prefix=".nats-server-staging.") as tmp:
        archive = Path(tmp) / "nats-server.tar.gz"
        fetch(URL.format(version=VERSION, name=name), archive)
        actual = sha256_of(archive)
        if actual != SHA256[plat]:
            raise SystemExit(
                f"install-nats-server: {name}.tar.gz SHA-256 mismatch (expected {SHA256[plat]}, got {actual})")
        with tarfile.open(archive) as tar:
            member = tar.getmember(f"{name}/nats-server")
            if not member.isfile():
                raise SystemExit(f"install-nats-server: {name}/nats-server in the archive is not a regular file")
            source = tar.extractfile(member)
            staged = Path(tmp) / "nats-server"
            with source, open(staged, "wb") as out:
                shutil.copyfileobj(source, out)
        staged.chmod(0o755)
        target = bindir / "nats-server"
        os.replace(staged, target)
    if not reports_version(target):
        raise SystemExit(f"install-nats-server: {target} does not report v{VERSION} after installation")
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
    target = bindir / "nats-server"
    if args.check:
        for candidate in (target, shutil.which("nats-server")):
            if candidate and reports_version(candidate):
                print(f"install-nats-server: nats-server v{VERSION} at {candidate}")
                return 0
        print(f"install-nats-server: nats-server v{VERSION} is not installed")
        return 1
    if target.exists() and reports_version(target):
        print(f"install-nats-server: keeping nats-server v{VERSION} at {target}")
    else:
        plat = host_platform()
        if plat is None:
            print(f"install-nats-server: no nats-server release archive for {platform.system()} {platform.machine()}",
                  file=sys.stderr)
            return 1
        install(bindir, plat, fetch)
        print(f"install-nats-server: installed nats-server v{VERSION} at {target}")
    export_path(bindir)
    return 0


if __name__ == "__main__":
    sys.exit(main())
