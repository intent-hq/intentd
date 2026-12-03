#!/usr/bin/env python3
"""Make `cmake` available to the build: whisper.cpp (intent-voice's
`local-whisper`, Unix targets only) is configured with it.

A no-op when `cmake` is already on PATH or on Windows (no engine there).
Otherwise installs the pinned CMake wheel for this user with pip, which needs
no sudo (self-hosted slots have none), and falls back to Kitware's release
archive when pip is unavailable. Under GitHub Actions the new bin directory is
appended to $GITHUB_PATH for the following steps.
"""

from __future__ import annotations

import importlib.util
import os
import platform
import shutil
import subprocess
import sys
import sysconfig
import tarfile
import tempfile
import urllib.request
from pathlib import Path

VERSION = "3.31.6"

_spec = importlib.util.spec_from_file_location("download_retry", Path(__file__).with_name("download_retry.py"))
download_retry = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(download_retry)


def export_path(bindir: Path) -> None:
    github_path = os.environ.get("GITHUB_PATH")
    if github_path:
        with open(github_path, "a", encoding="utf-8") as fh:
            fh.write(f"{bindir}\n")
    print(f"ensure-cmake: using {bindir / 'cmake'}")


def via_pip() -> Path | None:
    env = dict(os.environ, PIP_BREAK_SYSTEM_PACKAGES="1", PIP_DISABLE_PIP_VERSION_CHECK="1")
    cmd = [sys.executable, "-m", "pip", "install", "--user", "--retries", "5", f"cmake=={VERSION}"]
    if subprocess.run(cmd, env=env, check=False).returncode != 0:
        return None
    bindir = Path(sysconfig.get_path("scripts", f"{os.name}_user"))
    return bindir if (bindir / "cmake").exists() else None


def via_archive() -> Path | None:
    system, machine = platform.system(), platform.machine().lower()
    if system == "Linux":
        arch = {"x86_64": "x86_64", "amd64": "x86_64", "aarch64": "aarch64", "arm64": "aarch64"}.get(machine)
        if arch is None:
            return None
        name, bin_rel = f"cmake-{VERSION}-linux-{arch}", "bin"
    elif system == "Darwin":
        name, bin_rel = f"cmake-{VERSION}-macos-universal", "CMake.app/Contents/bin"
    else:
        return None
    root = Path(os.environ.get("RUNNER_TOOL_CACHE") or Path.home() / ".cache") / "intent-cmake"
    bindir = root / name / bin_rel
    if (bindir / "cmake").exists():
        return bindir
    url = f"https://github.com/Kitware/CMake/releases/download/v{VERSION}/{name}.tar.gz"
    root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        archive = Path(tmp) / "cmake.tar.gz"
        download_retry.retrying(
            lambda: urllib.request.urlretrieve(url, archive),  # noqa: S310 - fixed https URL
            "CMake download",
            cleanup=lambda: archive.unlink(missing_ok=True),
        )
        with tarfile.open(archive) as tar:
            try:
                tar.extractall(tmp, filter="data")
            except TypeError:  # Python without extraction filters
                tar.extractall(tmp)  # noqa: S202 - Kitware's release archive
        shutil.move(str(Path(tmp) / name), str(root / name))
    return bindir if (bindir / "cmake").exists() else None


def main() -> int:
    if sys.platform == "win32":
        print("ensure-cmake: Windows builds do not compile whisper.cpp")
        return 0
    found = shutil.which("cmake")
    if found:
        print(f"ensure-cmake: {found} already on PATH")
        return 0
    bindir = via_pip() or via_archive()
    if bindir is None:
        print("ensure-cmake: could not install CMake; install it on this runner", file=sys.stderr)
        return 1
    export_path(bindir)
    return 0


if __name__ == "__main__":
    sys.exit(main())
