#!/usr/bin/env python3
"""Install pinned sccache without Actions caching and select the WebDAV cache.

When INTENT_SCCACHE_ENDPOINT is set, the self-hosted cache is used with
INTENT_SCCACHE_TOKEN and INTENT_SCCACHE_MODE (READ_WRITE by default). It
overwrites any SCCACHE_WEBDAV_* values the runner environment already carries.
Without the variable or a token (for example fork pull requests) compilation
is uncached. The job's server is started here; when it cannot start, the
WebDAV values are still exported but RUSTC_WRAPPER is not (and
INTENT_SCCACHE_DISABLED=1 is), so compilation runs uncached instead of failing.
When the release download still fails after its retries (a GitHub 5xx or
network outage), the same marker is exported, no WebDAV values are, and the
job compiles uncached: the cache only speeds builds up. A 4xx or a checksum
mismatch or a rejected TLS certificate still fails, since it means a wrong
pin or a tampered download.
"""
import contextlib
import hashlib
import importlib.util
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import socket
import ssl
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.parse
import urllib.request

try:
    import fcntl
except ImportError:
    fcntl = None

try:
    import tomllib
except ImportError:
    tomllib = None

VERSION = "0.17.0"
ASSETS = {
    ("Linux", "x86_64"): ("x86_64-unknown-linux-musl", "67c4a96dd237c1f518f6b36083f270f9976d516f1e57fce891755ea782e50006"),
    ("Linux", "aarch64"): ("aarch64-unknown-linux-musl", "821a86343191aa1cbab74bd42f9e93c9a63bf85e4742945f40d3ae84193c1c77"),
    ("Darwin", "arm64"): ("aarch64-apple-darwin", "0c560bfba31aef5bdfb4fb3d2677f6e61d71c5c00952f2a83344f47aa31f00f1"),
    ("Darwin", "x86_64"): ("x86_64-apple-darwin", "c2144cafbfe3d22e34ae637f9974ce53613543ac19477fdb287df22ea3668261"),
    ("Windows", "AMD64"): ("x86_64-pc-windows-msvc", "caf1932d76a909c909b7a2e41443cdfe3c79a49a380da1a22fa422e1d00d3ca7"),
}


MODES = ("READ_WRITE", "READ_ONLY")
# Inherited runner values that would otherwise leak into the self-hosted
# configuration. Present ones are blanked; the endpoint and token are replaced.
INHERITED_WEBDAV = ("SCCACHE_WEBDAV_KEY_PREFIX", "SCCACHE_WEBDAV_USERNAME", "SCCACHE_WEBDAV_PASSWORD")
WRAPPER = {
    "SCCACHE_GHA_ENABLED": "false",
    "CARGO_INCREMENTAL": "0",
    "RUSTC_WRAPPER": "sccache",
    "CMAKE_C_COMPILER_LAUNCHER": "sccache",
    "CMAKE_CXX_COMPILER_LAUNCHER": "sccache",
}


def self_hosted_endpoint(env):
    endpoint = (env.get("INTENT_SCCACHE_ENDPOINT") or "").strip()
    if not endpoint:
        return ""
    parts = urllib.parse.urlsplit(endpoint)
    loopback = parts.hostname in ("127.0.0.1", "localhost", "::1")
    if not parts.hostname or not (parts.scheme == "https" or (parts.scheme == "http" and loopback)):
        raise ValueError("INTENT_SCCACHE_ENDPOINT must be an https:// URL")
    return endpoint


def select(env):
    """Return (backend, mode, values); backend is self-hosted or uncached."""
    endpoint = self_hosted_endpoint(env)
    if not endpoint:
        return "uncached", None, {}
    token = (env.get("INTENT_SCCACHE_TOKEN") or "").strip()
    if not token:
        return "uncached-self-hosted", None, {}
    mode = (env.get("INTENT_SCCACHE_MODE") or "READ_WRITE").strip().upper()
    if mode not in MODES:
        raise ValueError("INTENT_SCCACHE_MODE must be READ_WRITE or READ_ONLY")
    result = {key: "" for key in INHERITED_WEBDAV if key in env}
    result.update(SCCACHE_WEBDAV_ENDPOINT=endpoint, SCCACHE_WEBDAV_TOKEN=token, SCCACHE_WEBDAV_RW_MODE=mode)
    result.update(WRAPPER)
    return "self-hosted", mode, result


def configuration(env):
    return select(env)[2]


DOWNLOAD_TIMEOUT = 60
_spec = importlib.util.spec_from_file_location("download_retry", Path(__file__).with_name("download_retry.py"))
download_retry = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(download_retry)
# Bounded retry on transient failures (intent-hq/intent#8613); see download_retry.py.
RETRY_DELAYS = download_retry.RETRY_DELAYS


def fetch(url, dest):
    """Download url to dest in one attempt."""
    with urllib.request.urlopen(url, timeout=DOWNLOAD_TIMEOUT) as response, open(dest, "wb") as output:
        shutil.copyfileobj(response, output)


def download(url, dest, delays=RETRY_DELAYS, sleep=None):
    """fetch() with bounded retries on transient failures; re-raises the last error."""
    return download_retry.retrying(lambda: fetch(url, dest), "sccache download", delays=delays, sleep=sleep)


# sccache 0.17 gives a new server a fixed 10 s to check the remote cache
# and listen, then fails the compiler call ("Timed out waiting for server
# startup"); SCCACHE_IGNORE_SERVER_IO_ERROR does not cover startup. A few
# bounded attempts here absorb a slow cache before any compile depends on it.
STARTUP_ATTEMPTS = 3
STARTUP_RETRY_DELAY = 5
# Bounds one client call in case it hangs instead of timing out.
STARTUP_CALL_TIMEOUT = 60


def binary_path(directory):
    return directory / ("sccache.exe" if platform.system() == "Windows" else "sccache")


def start_server(binary, env, run=subprocess.run, delay=None):
    """Start (or reach) the job's server; True once it answers.

    --zero-stats takes the same connect-or-start path as a compile, so it
    also reuses a server an earlier timed-out attempt left starting, where
    --start-server would collide with it on the port. --show-stats is no
    probe: it succeeds without starting a server.
    """
    delay = STARTUP_RETRY_DELAY if delay is None else delay
    for attempt in range(STARTUP_ATTEMPTS):
        if attempt:
            time.sleep(delay)
        try:
            result = run([str(binary), "--zero-stats"], env=env, stdout=subprocess.DEVNULL,
                         stderr=subprocess.DEVNULL, timeout=STARTUP_CALL_TIMEOUT)
        except (OSError, subprocess.TimeoutExpired):
            continue
        if result.returncode == 0:
            return True
    return False


def install(directory):
    target, checksum = ASSETS[(platform.system(), platform.machine())]
    stem = f"sccache-v{VERSION}-{target}"
    suffix = ".exe" if platform.system() == "Windows" else ""
    binary = binary_path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    # Keep downloads on the runner job volume; Windows system temp may be
    # on a different, nearly full drive than RUNNER_TEMP.
    with tempfile.TemporaryDirectory(dir=directory.parent) as scratch:
        archive = Path(scratch) / "sccache.tar.gz"
        download(f"https://github.com/mozilla/sccache/releases/download/v{VERSION}/{stem}.tar.gz", archive)
        if hashlib.sha256(archive.read_bytes()).hexdigest() != checksum:
            raise RuntimeError("sccache release checksum mismatch")
        with tarfile.open(archive) as tar:
            member = tar.extractfile(f"{stem}/sccache{suffix}")
            if member is None:
                raise RuntimeError("sccache binary missing from release")
            binary.write_bytes(member.read())
        binary.chmod(0o755)
    subprocess.run([str(binary), "--version"], check=True)
    return directory


def write_env(values):
    with open(os.environ["GITHUB_ENV"], "a", encoding="utf-8") as output:
        for key, value in values.items():
            if "\n" in value or "\r" in value:
                raise ValueError("Invalid cache configuration")
            output.write(f"{key}={value}\n")


def outage(error):
    """True for a transient failure; a rejected certificate still fails the job."""
    reason = getattr(error, "reason", error)
    if isinstance(error, ssl.SSLCertVerificationError) or isinstance(reason, ssl.SSLCertVerificationError):
        return False
    return download_retry.transient(error)


def unavailable(env, error):
    """Values that leave the job uncached when the binary could not be fetched.

    Inherited wrapper or WebDAV values are blanked so neither cargo nor the
    managed smoke test reaches for a binary that is not on PATH.
    """
    values = {
        key: ""
        for key in (
            "RUSTC_WRAPPER",
            "SCCACHE_WEBDAV_ENDPOINT",
            "CMAKE_C_COMPILER_LAUNCHER",
            "CMAKE_CXX_COMPILER_LAUNCHER",
        )
        if key in env
    }
    values["INTENT_SCCACHE_DISABLED"] = "1"
    print(f"::warning::Could not download sccache {VERSION} ({error}); "
          "Rust compilation is uncached for this job.")
    return values


def _dir_usable(path):
    return bool(path) and os.path.isdir(path) and os.access(path, os.W_OK | os.X_OK)


def server_tmpdir(env=None):
    """Return a durable, short, writable temp dir for the sccache daemon.

    On Unix, prefer /tmp (or explicit INTENT_SCCACHE_TMPDIR) over a caller's
    per-worktree TMPDIR so deleting a worktree cannot break the daemon and
    `<TMPDIR>/sccacheXXXXXX/sock` stays below SUN_LEN. On Windows, prefer
    RUNNER_TEMP so temporary files stay on the job volume.
    """
    env = os.environ if env is None else env
    candidates = []
    explicit = (env.get("INTENT_SCCACHE_TMPDIR") or "").strip()
    if explicit:
        candidates.append((explicit, True))
    if os.name == "nt":
        for key in ("RUNNER_TEMP", "TEMP", "TMP"):
            val = (env.get(key) or "").strip()
            if val:
                candidates.append((val, False))
    else:
        candidates.append(("/tmp", False))
        for key in ("RUNNER_TEMP", "XDG_RUNTIME_DIR"):
            val = (env.get(key) or "").strip()
            if val:
                candidates.append((val, False))
        home = (env.get("HOME") or "").strip()
        if home:
            candidates.append((os.path.join(home, ".cache", "intent", "sccache-tmp"), True))
    for path, create in candidates:
        if create and not os.path.isdir(path):
            try:
                os.makedirs(path, exist_ok=True)
            except OSError:
                continue
        if _dir_usable(path):
            return path
    fallback = tempfile.gettempdir()
    return fallback if _dir_usable(fallback) else None


def _is_sccache_name(wrapper):
    if not wrapper:
        return False
    base = wrapper.rsplit("/", 1)[-1].rsplit("\\", 1)[-1]
    return base in ("sccache", "sccache.exe")


def _read_cargo_config_wrapper(path):
    try:
        raw = Path(path).read_bytes()
    except OSError:
        return False, ""
    if tomllib is not None:
        try:
            data = tomllib.loads(raw.decode("utf-8-sig"))
        except (UnicodeDecodeError, ValueError):
            data = None
        if isinstance(data, dict):
            build = data.get("build")
            if isinstance(build, dict) and "rustc-wrapper" in build and isinstance(build["rustc-wrapper"], str):
                return True, build["rustc-wrapper"]
            return False, ""
    section = ""
    for line in raw.decode("utf-8-sig", errors="replace").splitlines():
        trimmed = line.strip()
        if not trimmed or trimmed.startswith("#"):
            continue
        if trimmed.startswith("[["):
            section = ""
            continue
        if trimmed.startswith("[") and "]" in trimmed:
            section = trimmed[1:trimmed.index("]")].strip()
            continue
        m = None
        if section == "build":
            m = re.match(r'^rustc-wrapper\s*=\s*(?:"([^"]*)"|\'([^\']*)\')', trimmed)
        elif not section:
            m = re.match(r'^build\.rustc-wrapper\s*=\s*(?:"([^"]*)"|\'([^\']*)\')', trimmed)
        if m:
            return True, m.group(1) if m.group(1) is not None else m.group(2)
    return False, ""


def _cargo_config_rustc_wrapper(probe_cwd, env):
    try:
        current = Path(probe_cwd).resolve() if probe_cwd else Path.cwd().resolve()
    except OSError:
        current = Path(probe_cwd) if probe_cwd else Path.cwd()
    for directory in (current, *current.parents):
        for name in ("config", "config.toml"):
            cfg = directory / ".cargo" / name
            if cfg.is_file():
                found, value = _read_cargo_config_wrapper(cfg)
                if found:
                    return value
                break
    cargo_home_raw = (env.get("CARGO_HOME") or "").strip()
    if cargo_home_raw:
        cargo_home = Path(cargo_home_raw)
        if not cargo_home.is_absolute():
            cargo_home = current / cargo_home
    elif (env.get("HOME") or "").strip():
        cargo_home = Path(env["HOME"]) / ".cargo"
    else:
        return ""
    for name in ("config", "config.toml"):
        cfg = cargo_home / name
        if cfg.is_file():
            found, value = _read_cargo_config_wrapper(cfg)
            if found:
                return value
            break
    return ""


def resolve_active_sccache(probe_cwd="", env=None):
    env = os.environ if env is None else env
    if env.get("INTENT_SCCACHE_DISABLED"):
        return None
    wrapper = ""
    if "RUSTC_WRAPPER" in env:
        raw = env["RUSTC_WRAPPER"]
        if not raw:
            return None
        base = raw.rsplit("/", 1)[-1].rsplit("\\", 1)[-1]
        if base == "rustc-parallel.sh":
            wrapper = env.get("INTENT_PARALLEL_INNER_WRAPPER", "")
        else:
            wrapper = raw
    elif "CARGO_BUILD_RUSTC_WRAPPER" in env:
        wrapper = env["CARGO_BUILD_RUSTC_WRAPPER"]
    else:
        wrapper = _cargo_config_rustc_wrapper(probe_cwd, env)
        if not wrapper:
            for key in ("CMAKE_C_COMPILER_LAUNCHER", "CMAKE_CXX_COMPILER_LAUNCHER"):
                candidate = env.get(key, "")
                if _is_sccache_name(candidate):
                    wrapper = candidate
                    break
    if not _is_sccache_name(wrapper):
        return None
    return shutil.which(wrapper, path=env.get("PATH"))


@contextlib.contextmanager
def _endpoint_lock(host_tmp, uds, port_str):
    if fcntl is None:
        yield True
        return
    uid = os.getuid() if hasattr(os, "getuid") else 0
    lock_dir = os.path.join(host_tmp, f".intent-sccache-locks-{uid}")
    fd = None
    timed_out = False
    try:
        os.makedirs(lock_dir, mode=0o700, exist_ok=True)
        st = os.lstat(lock_dir)
        if not stat.S_ISDIR(st.st_mode) or (hasattr(os, "getuid") and st.st_uid != uid):
            yield True
            return
        endpoint_id = f"uds:{os.path.realpath(uds)}" if uds else f"tcp:{port_str}"
        digest = hashlib.sha256(endpoint_id.encode("utf-8")).hexdigest()[:16]
        lock_path = os.path.join(lock_dir, f"{digest}.lock")
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        deadline = time.monotonic() + 20.0
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    os.close(fd)
                    fd = None
                    timed_out = True
                    break
                time.sleep(0.05)
    except OSError:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
            fd = None
    try:
        yield not timed_out
    finally:
        if fd is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(fd)
            except OSError:
                pass


def ensure_local_server(probe_cwd="", env=None):
    """Ensure a configured local sccache daemon runs on a durable host temp dir."""
    env = dict(os.environ if env is None else env)
    sccache_bin = resolve_active_sccache(probe_cwd, env)
    if not sccache_bin:
        return 0
    host_tmp = server_tmpdir(env)
    if not host_tmp:
        return 0

    uds = (env.get("SCCACHE_SERVER_UDS") or "").strip()
    port_str = (env.get("SCCACHE_SERVER_PORT") or "").strip() or "4226"

    def is_listening():
        if uds:
            if not hasattr(socket, "AF_UNIX"):
                return False
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.settimeout(0.5)
            try:
                sock.connect(uds)
                return True
            except OSError:
                return False
            finally:
                sock.close()
        try:
            port = int(port_str)
        except ValueError:
            return False
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return True
        except OSError:
            return False

    def daemon_env():
        out = dict(env)
        out["TMPDIR"] = host_tmp
        out["TEMP"] = host_tmp
        out["TMP"] = host_tmp
        return out

    def start_daemon():
        try:
            res = subprocess.run(
                [sccache_bin, "--start-server"],
                env=daemon_env(),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=15,
                check=False,
            )
            return res.returncode == 0
        except (OSError, subprocess.SubprocessError):
            return False

    def stop_daemon(stale_pids):
        try:
            subprocess.run(
                [sccache_bin, "--stop-server"],
                env=daemon_env(),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=5,
                check=False,
            )
        except (OSError, subprocess.SubprocessError):
            pass
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            if not is_listening():
                return
            time.sleep(0.05)
        for pid in stale_pids:
            try:
                os.kill(pid, signal.SIGTERM)
            except OSError:
                pass
        if stale_pids:
            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline:
                if not is_listening():
                    return
                time.sleep(0.05)

    def endpoint_matches(penv):
        if penv.get("SCCACHE_START_SERVER") != "1":
            return False
        p_uds = (penv.get("SCCACHE_SERVER_UDS") or "").strip()
        if uds:
            return p_uds == uds
        if p_uds:
            return False
        p_port = (penv.get("SCCACHE_SERVER_PORT") or "").strip() or "4226"
        return p_port == port_str

    def inspect_proc_env():
        uid = os.getuid() if hasattr(os, "getuid") else None
        matched = []
        if os.path.isdir("/proc"):
            for entry in os.listdir("/proc"):
                if not entry.isdigit():
                    continue
                proc_dir = f"/proc/{entry}"
                try:
                    if uid is not None and os.stat(proc_dir).st_uid != uid:
                        continue
                    raw = open(f"{proc_dir}/environ", "rb").read()
                except OSError:
                    continue
                penv = {}
                for chunk in raw.split(b"\0"):
                    if b"=" in chunk:
                        k, v = chunk.split(b"=", 1)
                        penv[k.decode("utf-8", "replace")] = v.decode("utf-8", "replace")
                if endpoint_matches(penv):
                    matched.append((int(entry), penv))
        elif sys.platform == "darwin" and uid is not None:
            ps = shutil.which("ps") or ("/bin/ps" if os.path.isfile("/bin/ps") else None)
            if ps:
                try:
                    listing = subprocess.run(
                        [ps, "-u", str(uid), "-o", "pid=,comm="],
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.DEVNULL,
                        text=True,
                        timeout=3,
                        check=False,
                    )
                    candidates = []
                    for line in listing.stdout.splitlines():
                        parts = line.strip().split(None, 1)
                        if len(parts) == 2 and parts[0].isdigit() and os.path.basename(parts[1]) == "sccache":
                            candidates.append(int(parts[0]))
                    for pid in candidates:
                        eww = subprocess.run(
                            [ps, "eww", "-p", str(pid), "-o", "command="],
                            stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE,
                            stderr=subprocess.DEVNULL,
                            text=True,
                            timeout=3,
                            check=False,
                        )
                        text = eww.stdout.strip()
                        if "SCCACHE_START_SERVER=1" not in text:
                            continue
                        penv = {"SCCACHE_START_SERVER": "1"}
                        for key in ("SCCACHE_SERVER_UDS", "SCCACHE_SERVER_PORT", "TMPDIR", "TEMP", "TMP"):
                            m = re.search(rf"(?:^|\s){key}=(.*?)(?=\s+[A-Za-z_][A-Za-z0-9_]*=|\s*$)", text)
                            if m:
                                penv[key] = m.group(1)
                        if endpoint_matches(penv):
                            matched.append((pid, penv))
                except (OSError, subprocess.SubprocessError):
                    pass

        if not matched:
            return "unknown", "", []
        pids = [pid for pid, _ in matched]
        for _, penv in matched:
            dirs = [penv.get("TMPDIR") or "/tmp"]
            for key in ("TEMP", "TMP"):
                val = penv.get(key)
                if val:
                    dirs.append(val)
            for path in dirs:
                if not _dir_usable(path):
                    return "stale", f"temp dir missing or unwritable: {path}", pids
        return "healthy", "", pids

    def stats_ok():
        try:
            res = subprocess.run(
                [sccache_bin, "--show-stats"],
                env=daemon_env(),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=5,
                check=False,
            )
            return res.returncode == 0
        except (OSError, subprocess.SubprocessError):
            return False

    def probe_compile_health():
        rustc = shutil.which("rustc", path=env.get("PATH"))
        if not rustc:
            return True, ""
        probe_env = daemon_env()
        probe_env.pop("RUSTC_WRAPPER", None)
        probe_env["CARGO_INCREMENTAL"] = "0"
        probe_run_cwd = probe_cwd if probe_cwd and os.path.isdir(probe_cwd) else None
        try:
            with tempfile.TemporaryDirectory(prefix="intent-sccache-probe-", dir=host_tmp) as work:
                src = os.path.join(work, "probe.rs")
                open(src, "w", encoding="utf-8").close()
                res = subprocess.run(
                    [
                        sccache_bin,
                        rustc,
                        "--crate-name",
                        "intent_sccache_probe",
                        "--crate-type=lib",
                        "--emit=dep-info,metadata",
                        src,
                        "--out-dir",
                        work,
                    ],
                    cwd=probe_run_cwd,
                    env=probe_env,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    text=True,
                    timeout=15,
                    check=False,
                )
                if res.returncode == 0:
                    return True, ""
                err = res.stderr or ""
                if res.returncode == 254 or "sccache:" in err or "Failed to create temp dir" in err:
                    return False, "health probe failed"
                return True, ""
        except subprocess.TimeoutExpired:
            return False, "health probe timed out"
        except OSError:
            return True, ""

    def restart(reason, pids):
        sys.stderr.write(f"[setup-sccache] restarting sccache server ({reason})\n")
        sys.stderr.flush()
        stop_daemon(pids)
        start_daemon()

    with _endpoint_lock(host_tmp, uds, port_str) as lock_ok:
        if not lock_ok:
            return 0
        if not is_listening():
            if start_daemon() or not is_listening():
                return 0
        status, reason, pids = inspect_proc_env()
        if not stats_ok():
            restart("server did not answer --show-stats", pids)
            return 0
        if env.get("INTENT_SCCACHE_FORCE_PROBE") == "1":
            status = "unknown"
        if status == "stale":
            restart(reason, pids)
        elif status == "unknown":
            ok, probe_reason = probe_compile_health()
            if not ok:
                restart(probe_reason, pids)
    return 0


def ensure_local_server_cli(argv):
    probe_cwd = ""
    i = 0
    while i < len(argv):
        if argv[i] == "--cwd" and i + 1 < len(argv):
            probe_cwd = argv[i + 1]
            i += 2
        else:
            i += 1
    try:
        return ensure_local_server(probe_cwd=probe_cwd)
    except Exception:
        return 0


def main():
    backend, mode, values = select(os.environ)
    # The local WebDAV fixture smoke test needs the pinned binary even without
    # managed credentials. It supplies its own isolated cache configuration.
    try:
        directory = install(Path(os.environ["RUNNER_TEMP"]) / "intent-sccache")
    except Exception as error:
        if not outage(error):
            raise
        write_env(unavailable(os.environ, error))
        return
    with open(os.environ["GITHUB_PATH"], "a", encoding="utf-8") as output:
        output.write(str(directory) + "\n")
    if backend == "uncached-self-hosted":
        print("::notice::INTENT_SCCACHE_ENDPOINT is set but INTENT_SCCACHE_TOKEN is empty "
              "(for example a fork pull request); Rust compilation is uncached.")
        return
    if not values:
        print("::notice::INTENT_SCCACHE_ENDPOINT is not set; Rust compilation is uncached.")
        return
    host_tmp = server_tmpdir(os.environ)
    # A self-hosted machine may already have an unrelated sccache server.
    # Isolate this job so it cannot inherit that server's backend or token.
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        values["SCCACHE_SERVER_PORT"] = str(listener.getsockname()[1])
    uds_dir = None
    if os.name != "nt" and "SCCACHE_SERVER_UDS" in os.environ:
        # GITHUB_ENV cannot unset an inherited variable; writing an empty
        # SCCACHE_SERVER_UDS= makes sccache treat "" as a socket path (EINVAL).
        # Give startup and all subsequent steps one fresh per-job socket path.
        uds_dir = Path(tempfile.mkdtemp(prefix="sc-", dir=host_tmp or None))
        values["SCCACHE_SERVER_UDS"] = str(uds_dir / "s.sock")
    # The idle timer measures time since the last request, even while rustc
    # is compiling. Long crates must not lose the server mid-request.
    # GitHub runners clean up job-owned processes at the end of the job.
    values["SCCACHE_IDLE_TIMEOUT"] = "0"
    host = urllib.parse.urlsplit(values["SCCACHE_WEBDAV_ENDPOINT"]).hostname
    server_env = {**os.environ, **values}
    server_env.pop("RUSTC_WRAPPER")
    if host_tmp:
        server_env["TMPDIR"] = host_tmp
        server_env["TEMP"] = host_tmp
        server_env["TMP"] = host_tmp
    if not start_server(binary_path(directory), server_env):
        # Cache-specific steps still see the backend; compilation skips it.
        # The marker stops the monorepo's scripts/with-sccache.sh re-adding
        # the wrapper because the WebDAV endpoint is set.
        del values["RUSTC_WRAPPER"]
        values.pop("CMAKE_C_COMPILER_LAUNCHER", None)
        values.pop("CMAKE_CXX_COMPILER_LAUNCHER", None)
        values["INTENT_SCCACHE_DISABLED"] = "1"
        if uds_dir is not None:
            shutil.rmtree(uds_dir, ignore_errors=True)
        print(f"::warning::The sccache server did not start after {STARTUP_ATTEMPTS} attempts "
              f"(is the self-hosted cache at {host} reachable?); Rust compilation is uncached for this job.")
    write_env(values)
    if "RUSTC_WRAPPER" in values:
        print(f"Rust compilation uses self-hosted sccache at {host} ({mode}).")


if __name__ == "__main__":
    if sys.argv[1:2] == ["--ensure-local-server"]:
        raise SystemExit(ensure_local_server_cli(sys.argv[2:]))
    main()
