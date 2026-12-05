#!/usr/bin/env python3
"""Prove local Whisper end to end: a spawned daemon transcribes real speech.

Downloads the catalog's `tiny` model (ggml-tiny.bin, ~78 MB) and the JFK
sample clip from whisper.cpp's v1.8.3 tag (the release the vendored
whisper-rs-sys bundles), checks both against pinned SHA-256 digests, then
runs the `e2e_voice_whisper` test with INTENT_WHISPER_E2E_MODEL/WAV/OUT set
and requires a transcript of the clip. The post-merge Windows CI job runs it
to prove the MSVC whisper.cpp build (bindings, C runtime, AVX2 baseline);
it works the same on macOS and Linux.

With --crt-static the test builds with the static C runtime
(-Ctarget-feature=+crt-static), the configuration cargo-dist ships on Windows.

Usage: python3 -I -B scripts/local-whisper-proof.py [--target TRIPLE] [--crt-static] [--cache-dir DIR]
Exit 0 on a matching transcript, 1 on a failed test or transcript, 2 on a
download or digest failure.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

_spec = importlib.util.spec_from_file_location("download_retry", Path(__file__).with_name("download_retry.py"))
download_retry = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(download_retry)

ROOT = Path(__file__).resolve().parent.parent

# Must match the `tiny` row of crates/intent-voice/src/whisper/models.rs.
MODEL = (
    "https://huggingface.co/ggerganov/whisper.cpp/resolve/main/ggml-tiny.bin",
    "ggml-tiny.bin",
    "be07e048e1e599ad46341c8d2a135645097a538221678b7acdd1b1919c6e1b21",
)
CLIP = (
    "https://raw.githubusercontent.com/ggml-org/whisper.cpp/v1.8.3/samples/jfk.wav",
    "jfk.wav",
    "59dfb9a4acb36fe2a2affc14bacbee2920ff435cb13cc314a08c13f66ba7860e",
)
# "... ask not what your country can do for you, ask what you can do for your country."
EXPECTED_WORDS = ("country",)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def fetch(cache: Path, url: str, name: str, digest: str) -> Path:
    """Return a cached file with `digest`, downloading it when absent or stale."""
    path = cache / name
    if path.exists() and sha256(path) == digest:
        print(f"local-whisper-proof: cached {name}")
        return path
    part = path.with_suffix(path.suffix + ".part")
    print(f"local-whisper-proof: downloading {url}")
    download_retry.retrying(
        lambda: urllib.request.urlretrieve(url, part),  # noqa: S310 - fixed https URL
        f"{name} download",
        cleanup=lambda: part.unlink(missing_ok=True),
    )
    actual = sha256(part)
    if actual != digest:
        part.unlink(missing_ok=True)
        raise ValueError(f"{name}: SHA-256 {actual}, expected {digest}")
    os.replace(part, path)
    return path


def transcript_matches(text: str) -> bool:
    lowered = text.lower()
    return all(word in lowered for word in EXPECTED_WORDS)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--target", help="cargo --target triple")
    parser.add_argument("--crt-static", action="store_true", help="build with the static C runtime")
    parser.add_argument(
        "--cache-dir",
        type=Path,
        default=Path(os.environ.get("RUNNER_TEMP") or tempfile.gettempdir()) / "intent-whisper-proof",
    )
    args = parser.parse_args(argv)
    args.cache_dir.mkdir(parents=True, exist_ok=True)
    try:
        model = fetch(args.cache_dir, *MODEL)
        clip = fetch(args.cache_dir, *CLIP)
    except (OSError, ValueError) as error:
        print(f"::error::local-whisper-proof: {error}", file=sys.stderr)
        return 2

    out = args.cache_dir / "transcript.json"
    out.unlink(missing_ok=True)
    cmd = ["cargo", "test", "--locked", "-p", "intentd", "--test", "suite_e2e"]
    if args.target:
        cmd += ["--target", args.target]
    cmd += ["e2e_voice_whisper::", "--", "--nocapture"]
    env = dict(
        os.environ,
        INTENT_WHISPER_E2E_MODEL=str(model),
        INTENT_WHISPER_E2E_WAV=str(clip),
        INTENT_WHISPER_E2E_OUT=str(out),
    )
    if args.crt_static:
        env["RUSTFLAGS"] = (env.get("RUSTFLAGS", "") + " -Ctarget-feature=+crt-static").strip()
    print("local-whisper-proof: " + " ".join(cmd), flush=True)
    if subprocess.run(cmd, cwd=ROOT, env=env, check=False).returncode != 0:
        print("::error::local-whisper-proof: e2e_voice_whisper failed", file=sys.stderr)
        return 1
    if not out.exists():
        # The test returns early (and passes) when the build has no engine.
        print("::error::local-whisper-proof: no transcript; was the daemon built without local Whisper?",
              file=sys.stderr)
        return 1
    reply = json.loads(out.read_text(encoding="utf-8"))
    text = reply.get("result", {}).get("text", "")
    print(f"local-whisper-proof: transcript: {text}")
    if not transcript_matches(text):
        print(f"::error::local-whisper-proof: transcript lacks {EXPECTED_WORDS}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
