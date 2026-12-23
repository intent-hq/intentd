#!/usr/bin/env python3
"""Lockfile-keyed external Cargo dependency cache on the self-hosted WebDAV server.

Caches compiled external crates and native C/C++ build-script outputs (whisper.cpp,
openssl-src, libsqlite3-sys, libgit2-sys, rquickjs-sys, ring, etc.) under
`<target-dir>/{<profile>,<target>/<profile>}/{deps,build,.fingerprint}`, excluding
workspace crates.

The key hashes only *external* packages from Cargo.lock (entries carrying a
`source` field) plus rust-toolchain.toml, .cargo/config.toml, vendor/, target,
profile, and build paths, so release-plz bumps of internal workspace crate
versions do not invalidate the external dependency cache.

Always fail-soft: missing credentials, unreachable cache, 404s, or corrupt
archives emit a notice/warning and exit 0 so compilation continues uncached.
"""

import argparse
import gzip
import hashlib
import http.client
import json
import os
from pathlib import Path
import platform
import secrets
import shutil
import ssl
import subprocess
import sys
import tarfile
import tempfile
import time
import tomllib
import urllib.error
import urllib.parse
import urllib.request


SCHEMA_VERSION = 4
DEFAULT_PREFIX = "cargo-deps/v1"
HTTP_TIMEOUT = 120
HEAD_TIMEOUT = 20
IO_DEADLINE_SECS = 180
MAX_ARCHIVE_BYTES = 3 * 1024 * 1024 * 1024
EXTERNAL_DEPS_SUFFIXES = (".rlib", ".rmeta", ".so", ".dylib", ".dll", ".lib", ".exp", ".a", ".d")
CMAKE_STALE_NAMES = ("CMakeCache.txt", "CMakeFiles")
BUILD_ENV_KEYS = (
    "CARGO_PROFILE_DEV_DEBUG",
    "CARGO_PROFILE_TEST_DEBUG",
    "CARGO_PROFILE_RELEASE_DEBUG",
    "CARGO_PROFILE_DIST_DEBUG",
    "CARGO_PROFILE_SERVER_DEBUG",
    "RUSTFLAGS",
    "CARGO_ENCODED_RUSTFLAGS",
    "CARGO_LLVM_COV_TARGET_DIR",
    "CARGO_ZIGBUILD_CACHE_DIR",
    "XDG_CACHE_HOME",
    "CC",
    "CXX",
    "CFLAGS",
    "CXXFLAGS",
)
SUBDIRS = ("deps", "build", ".fingerprint")


def sanitize_error(error, token=""):
    text = str(error)
    if token:
        text = text.replace(token, "***")
    return text


def warn(message, token=""):
    safe = sanitize_error(message, token)
    if os.environ.get("GITHUB_ACTIONS"):
        print(f"::warning::{safe}", flush=True)
    else:
        print(f"cargo-deps-cache: warning: {safe}", file=sys.stderr, flush=True)


def notice(message):
    print(f"cargo-deps-cache: {message}", flush=True)


def cache_config(env):
    """Resolve (endpoint, token, mode) or None when caching is disabled."""
    if env.get("INTENT_SCCACHE_DISABLED") == "1":
        return None
    endpoint = (env.get("INTENT_SCCACHE_ENDPOINT") or env.get("SCCACHE_WEBDAV_ENDPOINT") or "").strip().rstrip("/")
    token = (env.get("INTENT_SCCACHE_TOKEN") or env.get("SCCACHE_WEBDAV_TOKEN") or "").strip()
    if not endpoint or not token:
        return None
    parts = urllib.parse.urlsplit(endpoint)
    loopback = parts.hostname in ("127.0.0.1", "localhost", "::1")
    if not parts.hostname or not (parts.scheme == "https" or (parts.scheme == "http" and loopback)):
        return None
    mode = (env.get("INTENT_SCCACHE_MODE") or env.get("SCCACHE_WEBDAV_RW_MODE") or "READ_WRITE").strip().upper()
    if mode not in ("READ_WRITE", "READ_ONLY"):
        mode = "READ_ONLY"
    prefix = (env.get("CARGO_DEPS_CACHE_PREFIX") or DEFAULT_PREFIX).strip("/")
    return endpoint, token, mode, prefix


def workspace_crate_names(repo_root: Path) -> set[str]:
    names = set()
    for manifest in sorted((repo_root / "crates").glob("*/Cargo.toml")):
        try:
            doc = tomllib.loads(manifest.read_text(encoding="utf-8"))
        except (OSError, tomllib.TOMLDecodeError):
            continue
        pkg = doc.get("package", {}).get("name")
        if isinstance(pkg, str) and pkg:
            names.add(pkg)
            names.add(pkg.replace("-", "_"))
    return names


def is_workspace_artifact(entry_name: str, crate_names: set[str]) -> bool:
    """True when an entry in deps/, build/, or .fingerprint/ belongs to a workspace crate."""
    candidates = [entry_name]
    if entry_name.startswith("lib"):
        candidates.append(entry_name[3:])
    for candidate in candidates:
        for crate in crate_names:
            if candidate == crate:
                return True
            if candidate.startswith(crate) and len(candidate) > len(crate) and candidate[len(crate)] in ("-", "."):
                return True
    return False


def external_lock_entries(lock_path: Path) -> list[list[str]]:
    doc = tomllib.loads(lock_path.read_text(encoding="utf-8"))
    entries = []
    for pkg in doc.get("package", []):
        source = pkg.get("source")
        if not source:
            # Workspace path crate (bumped by release-plz); excluded from key.
            continue
        entries.append([
            str(pkg.get("name", "")),
            str(pkg.get("version", "")),
            str(source),
            str(pkg.get("checksum", "")),
        ])
    entries.sort()
    return entries


def vendor_files(repo_root: Path) -> list[Path]:
    vendor_dir = repo_root / "vendor"
    if not vendor_dir.is_dir():
        return []
    try:
        out = subprocess.check_output(
            ["git", "ls-files", "-z", "vendor"],
            cwd=repo_root,
            stderr=subprocess.DEVNULL,
        )
        paths = [repo_root / p.decode("utf-8") for p in out.split(b"\0") if p]
        return [p for p in sorted(paths) if p.is_file()]
    except (OSError, subprocess.CalledProcessError):
        return sorted(p for p in vendor_dir.rglob("*") if p.is_file())


def hash_vendor(repo_root: Path) -> str:
    digest = hashlib.sha256()
    for path in vendor_files(repo_root):
        rel = path.relative_to(repo_root).as_posix().encode("utf-8")
        digest.update(rel + b"\0")
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def rust_channel(repo_root: Path) -> str:
    toolchain = repo_root / "rust-toolchain.toml"
    if not toolchain.is_file():
        return ""
    doc = tomllib.loads(toolchain.read_text(encoding="utf-8"))
    return str(doc.get("toolchain", {}).get("channel", ""))


def _tool_version_line(cmd: str, args: list[str], search_path: str | None) -> str:
    resolved = shutil.which(cmd, path=search_path)
    if not resolved:
        return ""
    try:
        out = subprocess.check_output([resolved, *args], stderr=subprocess.DEVNULL, text=True, timeout=5)
        return out.splitlines()[0].strip() if out else ""
    except (OSError, subprocess.SubprocessError):
        return ""


def host_native_fingerprint(env: dict[str, str]) -> dict[str, object]:
    """Capture host compiler and system -dev library presence so caches never cross incompatible runner images."""
    search_path = env.get("PATH")
    os_release = ""
    etc_os = Path("/etc/os-release")
    if etc_os.is_file():
        vals = {}
        for line in etc_os.read_text(encoding="utf-8", errors="replace").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                if k in ("ID", "VERSION_ID"):
                    vals[k] = v.strip().strip('"')
        os_release = f"{vals.get('ID', '')}:{vals.get('VERSION_ID', '')}"

    cc_ver = ""
    cc_cmd = env.get("CC") or (shutil.which("cc", path=search_path) or "")
    if cc_cmd:
        try:
            out = subprocess.check_output([cc_cmd, "--version"], stderr=subprocess.DEVNULL, text=True, timeout=5)
            cc_ver = out.splitlines()[0].strip() if out else ""
        except (OSError, subprocess.SubprocessError):
            pass

    cmake_ver = _tool_version_line("cmake", ["--version"], search_path)
    zigbuild_ver = _tool_version_line("cargo-zigbuild", ["--version"], search_path)
    zig_ver = _tool_version_line("zig", ["version"], search_path) or _tool_version_line(
        "python-zig", ["version"], search_path
    )

    pkg_config_pkgs: list[str] = []
    pkg_config_cmd = shutil.which("pkg-config", path=search_path)
    if pkg_config_cmd:
        try:
            out = subprocess.check_output([pkg_config_cmd, "--list-all"], stderr=subprocess.DEVNULL, text=True, timeout=5)
            pkg_config_pkgs = sorted({line.split()[0] for line in out.splitlines() if line.strip()})
        except (OSError, subprocess.SubprocessError):
            pass

    headers = [
        h
        for h in ("/usr/include/zlib.h", "/usr/include/openssl/ssl.h", "/usr/include/sqlite3.h", "/usr/include/lzma.h")
        if Path(h).is_file()
    ]
    return {
        "os_release": os_release,
        "cc": cc_ver,
        "cmake": cmake_ver,
        "cargo_zigbuild": zigbuild_ver,
        "zig": zig_ver,
        "pkg_config": pkg_config_pkgs,
        "headers": headers,
        "runner_env": env.get("RUNNER_ENVIRONMENT", ""),
    }


def compute_key(
    repo_root: Path,
    flavor: str,
    target: str,
    profile: str,
    target_dir: Path,
    env: dict[str, str],
) -> str:
    cargo_config = repo_root / ".cargo" / "config.toml"
    config_hash = hashlib.sha256(cargo_config.read_bytes()).hexdigest() if cargo_config.is_file() else ""
    cargo_home = str(Path(env.get("CARGO_HOME") or (Path.home() / ".cargo")).resolve())
    payload = {
        "schema": SCHEMA_VERSION,
        "flavor": flavor,
        "os": platform.system().lower(),
        "arch": platform.machine().lower(),
        "target": target or "host",
        "profile": profile,
        "rust_channel": rust_channel(repo_root),
        "cargo_config": config_hash,
        "workspace_root": str(repo_root.resolve()),
        "target_dir": str(target_dir.resolve()),
        "cargo_home": cargo_home,
        "host_native": host_native_fingerprint(env),
        "vendor_hash": hash_vendor(repo_root),
        "external_packages": external_lock_entries(repo_root / "Cargo.lock"),
        "env": {k: env[k] for k in BUILD_ENV_KEYS if env.get(k)},
    }
    digest = hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()[:24]
    safe_flavor = "".join(c if c.isalnum() or c in "-_" else "-" for c in flavor)
    safe_target = "".join(c if c.isalnum() or c in "-_" else "-" for c in (target or "host"))
    return f"{platform.system().lower()}-{platform.machine().lower()}-{safe_target}-{profile}-{safe_flavor}-{digest}"


def normalize_vendor_mtimes(repo_root: Path) -> None:
    """Set vendor/ file mtimes to a deterministic timestamp derived from vendor/ contents."""
    files = vendor_files(repo_root)
    if not files:
        return
    digest = hash_vendor(repo_root)
    ts = 1_700_000_000 + (int(digest[:8], 16) % 10_000_000)
    for path in files:
        try:
            os.utime(path, (ts, ts))
        except OSError:
            pass


def prune_cmake_state(target_dir: Path, target: str, profile: str) -> None:
    """Remove runner-specific CMake configure state from restored build/ directories."""
    for root in profile_roots(target_dir, target, profile):
        build_dir = root / "build"
        if not build_dir.is_dir():
            continue
        for dirpath, dirnames, filenames in os.walk(build_dir):
            base = Path(dirpath)
            if "CMakeCache.txt" in filenames:
                try:
                    (base / "CMakeCache.txt").unlink()
                except OSError:
                    pass
            if "CMakeFiles" in dirnames:
                dirnames.remove("CMakeFiles")
                shutil.rmtree(base / "CMakeFiles", ignore_errors=True)


def profile_roots(target_dir: Path, target: str, profile: str) -> list[Path]:
    roots = [target_dir / profile]
    if profile == "dist":
        roots.append(target_dir / "release")
    if target:
        roots.append(target_dir / target / profile)
    return roots


def collect_external_paths(target_dir: Path, target: str, profile: str, crate_names: set[str]) -> list[Path]:
    """Return relative paths under target_dir belonging to external crates only."""
    selected = []
    for root in profile_roots(target_dir, target, profile):
        if not root.is_dir():
            continue
        for subdir in SUBDIRS:
            sub = root / subdir
            if not sub.is_dir():
                continue
            for entry in sorted(sub.iterdir()):
                if subdir == "deps":
                    # External crates only produce libraries, proc-macros, and depfiles in deps/.
                    # Skipping directories (.dSYM) and binaries (extensionless ELF/Mach-O, .exe, .pdb)
                    # keeps workspace integration test binaries out of the cache archive.
                    if entry.is_dir() or entry.suffix.lower() not in EXTERNAL_DEPS_SUFFIXES:
                        continue
                if is_workspace_artifact(entry.name, crate_names):
                    continue
                selected.append(entry.relative_to(target_dir))
    return selected


def has_zstd() -> bool:
    return shutil.which("zstd") is not None


def run_pipeline(
    upstream_cmd: list[str], downstream_cmd: list[str], out_fh=None, timeout: int = IO_DEADLINE_SECS
) -> tuple[int, int, bytes, bytes, bytes]:
    """Run `upstream_cmd | downstream_cmd` with file-backed stderr so neither child can deadlock."""
    with tempfile.TemporaryFile() as up_err_fh, tempfile.TemporaryFile() as down_err_fh:
        up = subprocess.Popen(upstream_cmd, stdout=subprocess.PIPE, stderr=up_err_fh)
        try:
            down = subprocess.Popen(
                downstream_cmd,
                stdin=up.stdout,
                stdout=out_fh if out_fh is not None else subprocess.PIPE,
                stderr=down_err_fh,
            )
        except Exception:
            if up.stdout is not None:
                up.stdout.close()
            up.kill()
            up.wait()
            raise
        assert up.stdout is not None
        up.stdout.close()
        try:
            out, _ = down.communicate(timeout=timeout)
            up.wait(timeout=15)
        except subprocess.TimeoutExpired:
            down.kill()
            up.kill()
            down.wait()
            up.wait()
            raise RuntimeError(f"archive pipeline timed out after {timeout}s")
        up_err_fh.seek(0)
        down_err_fh.seek(0)
        return up.returncode, down.returncode, out or b"", up_err_fh.read(), down_err_fh.read()


def _exclude_cmake_state(tarinfo: tarfile.TarInfo) -> tarfile.TarInfo | None:
    parts = Path(tarinfo.name.replace("\\", "/")).parts
    if any(part in CMAKE_STALE_NAMES for part in parts):
        return None
    return tarinfo


def make_archive(target_dir: Path, rel_paths: list[Path], dest: Path, use_zstd: bool) -> None:
    if use_zstd:
        # Stream tar directly into zstd for speed and low memory overhead.
        list_file = dest.with_suffix(".files")
        try:
            list_file.write_bytes(b"\0".join(p.as_posix().encode("utf-8") for p in rel_paths) + b"\0")
            with open(dest, "wb") as out_fh:
                tar_rc, zstd_rc, _, tar_err, zstd_err = run_pipeline(
                    [
                        "tar",
                        "--exclude=CMakeCache.txt",
                        "--exclude=CMakeFiles",
                        "-cf",
                        "-",
                        "-C",
                        str(target_dir),
                        "--null",
                        "-T",
                        str(list_file),
                    ],
                    ["zstd", "-q", "-3", "-T0"],
                    out_fh=out_fh,
                )
            if tar_rc != 0:
                raise RuntimeError(f"tar failed ({tar_rc}): {tar_err.decode(errors='replace').strip()}")
            if zstd_rc != 0:
                raise RuntimeError(f"zstd failed ({zstd_rc}): {zstd_err.decode(errors='replace').strip()}")
        finally:
            list_file.unlink(missing_ok=True)
    else:
        with tarfile.open(dest, "w:gz", compresslevel=3) as tf:
            for rel in rel_paths:
                tf.add(target_dir / rel, arcname=rel.as_posix(), filter=_exclude_cmake_state)


def validate_tar_member(name: str) -> None:
    norm = name.replace("\\", "/")
    if norm.startswith("/") or ".." in norm.split("/"):
        raise ValueError(f"unsafe archive member path: {name!r}")


def extract_archive(archive_path: Path, target_dir: Path, use_zstd: bool) -> None:
    target_dir.mkdir(parents=True, exist_ok=True)
    if use_zstd:
        # Validate member paths before extracting.
        zstd_rc, tar_rc, out, zstd_err, tar_err = run_pipeline(
            ["zstd", "-dc", str(archive_path)],
            ["tar", "-tf", "-"],
        )
        if tar_rc != 0 or zstd_rc != 0:
            raise RuntimeError(
                f"archive verify failed: {zstd_err.decode(errors='replace')} {tar_err.decode(errors='replace')}".strip()
            )
        for line in out.decode("utf-8", errors="replace").splitlines():
            if line:
                validate_tar_member(line)
        zstd_rc, tar_rc, _, zstd_err, tar_err = run_pipeline(
            ["zstd", "-dc", str(archive_path)],
            ["tar", "-C", str(target_dir), "-xf", "-"],
        )
        if tar_rc != 0 or zstd_rc != 0:
            raise RuntimeError(
                f"archive extract failed: {zstd_err.decode(errors='replace')} {tar_err.decode(errors='replace')}".strip()
            )
    else:
        with tarfile.open(archive_path, "r:gz") as tf:
            members = tf.getmembers()
            for member in members:
                validate_tar_member(member.name)
            if sys.version_info >= (3, 12):
                tf.extractall(target_dir, members=members, filter="tar")
            else:
                tf.extractall(target_dir, members=members)


def open_connection(endpoint: str, timeout: int) -> tuple[http.client.HTTPConnection, str]:
    parts = urllib.parse.urlsplit(endpoint)
    base_path = parts.path.rstrip("/")
    if parts.scheme == "https":
        conn = http.client.HTTPSConnection(parts.hostname, parts.port or 443, timeout=timeout, context=ssl.create_default_context())
    else:
        conn = http.client.HTTPConnection(parts.hostname, parts.port or 80, timeout=timeout)
    return conn, base_path


def http_head(endpoint: str, token: str, rel_url: str) -> int:
    conn, base_path = open_connection(endpoint, HEAD_TIMEOUT)
    try:
        conn.request("HEAD", f"{base_path}/{rel_url.lstrip('/')}", headers={"Authorization": f"Bearer {token}"})
        resp = conn.getresponse()
        resp.read()
        return resp.status
    finally:
        conn.close()


def ensure_collections(endpoint: str, token: str, prefix: str) -> None:
    segments = [seg for seg in prefix.strip("/").split("/") if seg]
    path = ""
    for seg in segments:
        path = f"{path}/{seg}"
        conn, base_path = open_connection(endpoint, HEAD_TIMEOUT)
        try:
            conn.request("MKCOL", f"{base_path}{path}/", headers={"Authorization": f"Bearer {token}"})
            resp = conn.getresponse()
            resp.read()
            # 201 Created, 405 Method Not Allowed (already exists), 301/409 acceptable.
            if resp.status not in (200, 201, 204, 301, 405, 409):
                raise RuntimeError(f"MKCOL {path}/ returned HTTP {resp.status}")
        finally:
            conn.close()


def http_download(endpoint: str, token: str, rel_url: str, dest: Path, deadline: float | None = None) -> bool:
    conn, base_path = open_connection(endpoint, HTTP_TIMEOUT)
    try:
        conn.request("GET", f"{base_path}/{rel_url.lstrip('/')}", headers={"Authorization": f"Bearer {token}"})
        resp = conn.getresponse()
        if resp.status == 404:
            resp.read()
            return False
        if resp.status != 200:
            resp.read()
            raise RuntimeError(f"GET {rel_url} returned HTTP {resp.status}")
        with open(dest, "wb") as out_fh:
            while True:
                if deadline is not None and time.monotonic() > deadline:
                    raise RuntimeError(f"GET {rel_url} exceeded {IO_DEADLINE_SECS}s transfer deadline")
                chunk = resp.read(1024 * 1024)
                if not chunk:
                    break
                out_fh.write(chunk)
        return True
    finally:
        conn.close()


def http_put_file(endpoint: str, token: str, rel_url: str, source: Path, deadline: float | None = None) -> None:
    size = source.stat().st_size
    conn, base_path = open_connection(endpoint, HTTP_TIMEOUT)
    try:
        full_path = f"{base_path}/{rel_url.lstrip('/')}"
        conn.putrequest("PUT", full_path)
        conn.putheader("Authorization", f"Bearer {token}")
        conn.putheader("Content-Length", str(size))
        conn.putheader("Content-Type", "application/octet-stream")
        conn.endheaders()
        with open(source, "rb") as in_fh:
            while True:
                if deadline is not None and time.monotonic() > deadline:
                    raise RuntimeError(f"PUT {rel_url} exceeded {IO_DEADLINE_SECS}s transfer deadline")
                chunk = in_fh.read(1024 * 1024)
                if not chunk:
                    break
                conn.send(chunk)
        resp = conn.getresponse()
        resp.read()
        if resp.status not in (200, 201, 204):
            raise RuntimeError(f"PUT {rel_url} returned HTTP {resp.status}")
    finally:
        conn.close()


def http_move(endpoint: str, token: str, src_rel: str, dst_rel: str) -> bool:
    conn, base_path = open_connection(endpoint, HEAD_TIMEOUT)
    try:
        destination = f"{endpoint.rstrip('/')}/{dst_rel.lstrip('/')}"
        conn.request(
            "MOVE",
            f"{base_path}/{src_rel.lstrip('/')}",
            headers={
                "Authorization": f"Bearer {token}",
                "Destination": destination,
                "Overwrite": "T",
            },
        )
        resp = conn.getresponse()
        resp.read()
        return resp.status in (200, 201, 204)
    finally:
        conn.close()


def http_delete(endpoint: str, token: str, rel_url: str) -> None:
    conn, base_path = open_connection(endpoint, HEAD_TIMEOUT)
    try:
        conn.request("DELETE", f"{base_path}/{rel_url.lstrip('/')}", headers={"Authorization": f"Bearer {token}"})
        resp = conn.getresponse()
        resp.read()
    except Exception:
        pass
    finally:
        conn.close()


def cmd_restore(repo_root: Path, args: argparse.Namespace, env: dict[str, str]) -> int:
    cfg = cache_config(env)
    if cfg is None:
        notice("disabled or credentials absent; skipping restore.")
        return 0
    endpoint, token, _mode, prefix = cfg
    target_dir = Path(args.target_dir or env.get("CARGO_TARGET_DIR") or (repo_root / "target"))
    key = compute_key(repo_root, args.flavor, args.target, args.profile, target_dir, env)
    candidates = []
    if has_zstd():
        candidates.append((f"{prefix}/{key}.tar.zst", True))
    candidates.append((f"{prefix}/{key}.tar.gz", False))

    started = time.monotonic()
    deadline = started + IO_DEADLINE_SECS
    # Normalize vendor/ mtimes on BOTH cache hits and misses so the producer
    # build records the same deterministic git-commit timestamps that every
    # consumer restore sets before invoking Cargo (prevents whisper-rs-sys
    # fingerprint mismatches across runners).
    try:
        normalize_vendor_mtimes(repo_root)
    except Exception:
        pass
    try:
        with tempfile.TemporaryDirectory(dir=env.get("RUNNER_TEMP") or None, prefix="cargo-deps-restore-") as tmp:
            for rel_url, use_zstd in candidates:
                archive_path = Path(tmp) / ("deps.tar.zst" if use_zstd else "deps.tar.gz")
                if not http_download(endpoint, token, rel_url, archive_path, deadline=deadline):
                    continue
                size_mb = archive_path.stat().st_size / (1024 * 1024)
                extract_archive(archive_path, target_dir, use_zstd)
                prune_cmake_state(target_dir, args.target, args.profile)
                elapsed = time.monotonic() - started
                notice(f"restored {key} ({size_mb:.1f} MiB in {elapsed:.1f}s)")
                return 0
        notice(f"miss for {key}")
    except Exception as error:
        warn(f"cargo-deps-cache restore failed ({error}); building uncached.", token)
    return 0


def cmd_save(repo_root: Path, args: argparse.Namespace, env: dict[str, str]) -> int:
    cfg = cache_config(env)
    if cfg is None:
        notice("disabled or credentials absent; skipping save.")
        return 0
    endpoint, token, mode, prefix = cfg
    if mode == "READ_ONLY":
        notice("cache mode is READ_ONLY; skipping save.")
        return 0
    target_dir = Path(args.target_dir or env.get("CARGO_TARGET_DIR") or (repo_root / "target"))
    key = compute_key(repo_root, args.flavor, args.target, args.profile, target_dir, env)
    use_zstd = has_zstd()
    ext = "tar.zst" if use_zstd else "tar.gz"
    rel_url = f"{prefix}/{key}.{ext}"

    started = time.monotonic()
    deadline = started + IO_DEADLINE_SECS
    try:
        if http_head(endpoint, token, rel_url) == 200:
            notice(f"already cached ({key}); skipping upload.")
            return 0
        crate_names = workspace_crate_names(repo_root)
        rel_paths = collect_external_paths(target_dir, args.target, args.profile, crate_names)
        if not rel_paths:
            notice(f"no external artifacts found under {target_dir}; skipping save.")
            return 0
        ensure_collections(endpoint, token, prefix)
        with tempfile.TemporaryDirectory(dir=env.get("RUNNER_TEMP") or None, prefix="cargo-deps-save-") as tmp:
            archive_path = Path(tmp) / f"deps.{ext}"
            make_archive(target_dir, rel_paths, archive_path, use_zstd)
            size_bytes = archive_path.stat().st_size
            size_mb = size_bytes / (1024 * 1024)
            if size_bytes > MAX_ARCHIVE_BYTES:
                warn(
                    f"cargo-deps-cache archive {size_mb:.1f} MiB exceeds {MAX_ARCHIVE_BYTES // (1024 * 1024)} MiB limit; skipping upload.",
                    token,
                )
                return 0
            tmp_rel = f"{prefix}/.{key}.{secrets.token_hex(6)}.tmp"
            try:
                http_put_file(endpoint, token, tmp_rel, archive_path, deadline=deadline)
                if not http_move(endpoint, token, tmp_rel, rel_url):
                    http_delete(endpoint, token, tmp_rel)
                    http_put_file(endpoint, token, rel_url, archive_path, deadline=deadline)
            except Exception:
                http_delete(endpoint, token, tmp_rel)
                raise
        elapsed = time.monotonic() - started
        notice(f"saved {key} ({len(rel_paths)} entries, {size_mb:.1f} MiB in {elapsed:.1f}s)")
    except Exception as error:
        warn(f"cargo-deps-cache save failed ({error}); continuing.", token)
    return 0


def parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("restore", "save", "key"))
    parser.add_argument("--flavor", required=True, help="Logical CI build flavor (e.g. check-lint, coverage-build, daemon-dist)")
    parser.add_argument("--target", default="", help="Cargo target triple when cross-compiling")
    parser.add_argument("--profile", default="debug", help="Cargo profile output directory (debug, release, dist, server)")
    parser.add_argument("--target-dir", default="", help="Cargo target directory (defaults to CARGO_TARGET_DIR or <repo>/target)")
    parser.add_argument("--repo-root", default="", help="Override repository root")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    repo_root = Path(args.repo_root) if args.repo_root else Path(__file__).resolve().parents[1]
    env = dict(os.environ)
    if args.action == "key":
        target_dir = Path(args.target_dir or env.get("CARGO_TARGET_DIR") or (repo_root / "target"))
        print(compute_key(repo_root, args.flavor, args.target, args.profile, target_dir, env))
        return 0
    if args.action == "restore":
        return cmd_restore(repo_root, args, env)
    return cmd_save(repo_root, args, env)


if __name__ == "__main__":
    raise SystemExit(main())
