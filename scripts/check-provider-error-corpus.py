#!/usr/bin/env python3
"""Check the provider error corpus against the pinned ACP adapter packages.

crates/intent-acp/tests/fixtures/provider-error-corpus.json lists every
structured error kind the pinned claude-agent-acp and codex-acp adapters can
attach to a failed prompt, and what the quota classifier should do with each
(intent-hq/intent#7615). This script downloads the exact pinned packages from
npm (versions from crates/intent-providers/data/adapter-cli-packages.json),
reads the kinds out of their code, and fails when:

- an adapter emits a kind the corpus does not list (a new limit wording would
  otherwise be missed silently by backup failover and the quota banner);
- the corpus lists a kind the adapter no longer emits;
- the adapter's own category for a kind (quota_exhausted / rate_limited versus
  anything else) disagrees with the corpus `expect`;
- a Claude Agent SDK USAGE_LIMIT_ERROR_PREFIXES entry has no corpus rendering;
- claude-agent-acp stops filing every SDK usage-limit message as quota_exhausted
  regardless of its errorKind (the corpus relies on that override);
- codex-acp raises a JSON-RPC prompt error for a different set of codexErrorInfo
  kinds than the corpus `raisedAsRpcError` list (today `isQuotaExceeded` raises
  `QuotaExceededError` `-32003` for `usageLimitExceeded` and the three
  spend-limit kinds; every other codex kind streams as agent text and never
  reaches the classifier).

A registry or network failure exits with NETWORK_EXIT (75) instead of 1, so CI
can warn on an npm outage without hiding real corpus drift.

CI runs it on every PR, so an adapter pin bump that adds an error kind fails
before it merges. To fix a failure, add the kind (with a real rendering) to the
corpus and run `make test-select E='package(intent-acp)'`.

Run from the intentd root: python3 -S scripts/check-provider-error-corpus.py
"""

import base64
import hashlib
import io
import json
from pathlib import Path
import re
import sys
import tarfile
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
CORPUS = "crates/intent-acp/tests/fixtures/provider-error-corpus.json"
METADATA = "crates/intent-providers/data/adapter-cli-packages.json"
REGISTRY = "https://registry.npmjs.org/"
# The adapters' own failure categories that mean "the account's allowance".
QUOTA_CATEGORIES = {"quota_exhausted", "rate_limited"}
# Bare SDK prefixes that only mean a usage limit on the SDK's synthetic
# message; the classifier deliberately ignores them, and the corpus covers them
# through the full limit wordings (e.g. "You've hit your weekly limit").
OPEN_PREFIXES = {"You've hit your", "You've reached your"}
RENDERED_PREFIX = "Internal error: "
NETWORK_EXIT = 75


class Refusal(Exception):
    """The packages, the metadata, or the corpus cannot be read as expected."""


class NetworkFailure(Refusal):
    """npm could not be reached; says nothing about the corpus."""


# --- Reading package source ------------------------------------------------

def js_strings(text):
    """The double- or single-quoted JS string literals in `text`, decoded."""
    out = []
    for match in re.finditer(r'"((?:[^"\\]|\\.)*)"|\'((?:[^\'\\]|\\.)*)\'', text):
        raw = match.group(1) if match.group(1) is not None else match.group(2)
        raw = re.sub(r"\\x([0-9a-fA-F]{2})", r"\\u00\1", raw).replace("\\'", "'")
        out.append(json.loads(f'"{raw}"'))
    return out


def claude_kinds(adapter_sources, sdk_types):
    """{kind: adapter category} for every errorKind claude-agent-acp can send.

    `adapter_sources` maps dist file names to their text; `sdk_types` is the
    Claude Agent SDK's sdk.d.ts.
    """
    union = re.search(r"type SDKAssistantMessageError\s*=\s*([^;]+);", sdk_types)
    if not union:
        raise Refusal("sdk.d.ts no longer declares SDKAssistantMessageError")
    sdk_kinds = js_strings(union.group(1))
    if not sdk_kinds:
        raise Refusal("SDKAssistantMessageError declares no kinds")

    categories = {}
    found_mapping = False
    for text in adapter_sources.values():
        body = re.search(
            r"function providerFailureCategory\([^)]*\)\s*\{(.*?)\n\}", text, re.DOTALL)
        if not body:
            continue
        found_mapping = True
        if not re.search(r'if \(isUsageLimit\)\s*return "quota_exhausted";', body.group(1)):
            raise Refusal(
                "claude-agent-acp's providerFailureCategory no longer files every SDK "
                "usage-limit message as quota_exhausted; re-check how limit results reach "
                f"intentd and update {CORPUS}")
        pending = []
        for token in re.finditer(r'case "([A-Za-z_]+)":|return "([A-Za-z_]+)";', body.group(1)):
            if token.group(1):
                pending.append(token.group(1))
            else:
                for kind in pending:
                    categories[kind] = token.group(2)
                pending = []
    if not found_mapping:
        raise Refusal("claude-agent-acp no longer defines providerFailureCategory")

    kinds = {kind: categories.get(kind, "provider_error") for kind in sdk_kinds}
    # Kinds the adapter attaches itself (errorKind: "x" / errorKindData("x")).
    for text in adapter_sources.values():
        for match in re.finditer(r'errorKind:\s*"([a-z_]+)"|errorKindData\("([a-z_]+)"\)', text):
            kinds.setdefault(match.group(1) or match.group(2), "adapter")
    return kinds


def claude_usage_limit_prefixes(sdk_types):
    """The SDK's USAGE_LIMIT_ERROR_PREFIXES, from its sdk.d.ts tuple type."""
    match = re.search(
        r"USAGE_LIMIT_ERROR_PREFIXES:\s*readonly\s*\[((?:\"(?:[^\"\\]|\\.)*\"|'(?:[^'\\]|\\.)*'|[\s,])*)\]",
        sdk_types)
    if not match:
        raise Refusal("the Claude Agent SDK no longer declares USAGE_LIMIT_ERROR_PREFIXES")
    prefixes = js_strings(match.group(1))
    if not prefixes:
        raise Refusal("USAGE_LIMIT_ERROR_PREFIXES is empty")
    return prefixes


def codex_kinds(index_js):
    """({string kind: category}, {structured kind: category}) for codex-acp."""
    tables = []
    for name in ("STRING_CODEX_ERROR_CATEGORIES", "STRUCTURED_CODEX_ERROR_CATEGORIES"):
        table = re.search(rf"\b{name}\s*=\s*\{{([^}}]*)\}}", index_js)
        if not table:
            raise Refusal(f"codex-acp no longer defines {name}")
        pairs = dict(re.findall(r'"?([A-Za-z_]+)"?\s*:\s*"([A-Za-z_]+)"', table.group(1)))
        if not pairs:
            raise Refusal(f"{name} is empty")
        tables.append(pairs)
    return tables[0], tables[1]


def codex_raised_kinds(index_js):
    """codexErrorInfo kinds codex-acp turns into a JSON-RPC prompt error when the
    client (like intentd) does not take typed session failures."""
    kinds = set()

    quota_fn = re.search(
        r'function isQuotaExceeded\(\s*([A-Za-z_$][\w$]*)\s*\)\s*\{([^}]*)\}',
        index_js)
    if quota_fn:
        quota_class = re.search(
            r'var QuotaExceededError\s*=\s*class\s+extends\s+RequestError\s*\{(.*?)\n\};',
            index_js, re.DOTALL)
        if not quota_class or not re.search(r'\bsuper\(\s*-32003\s*,', quota_class.group(1)):
            raise Refusal(
                "codex-acp's QuotaExceededError no longer uses JSON-RPC error code -32003; "
                "re-check intentd's quota classifier and update the corpus")
        if not re.search(r'\bquotaError\([^)]*\)\s*\{[^}]*return new QuotaExceededError\(', index_js, re.DOTALL):
            raise Refusal("codex-acp's quotaError no longer constructs QuotaExceededError")
        if not re.search(
            r'if\s*\([^)]*\bisQuotaExceeded\([^)]*\)[^{;\n]*\)\s*(?:\{[^}]*)?this\.failure\s*=\s*this\.quotaError\(',
            index_js, re.DOTALL,
        ):
            raise Refusal("codex-acp no longer raises isQuotaExceeded errors via this.quotaError")
        param = re.escape(quota_fn.group(1))
        kinds.update(re.findall(rf'\b{param}\s*===\s*"([A-Za-z_]+)"', quota_fn.group(2)))

    kinds.update(re.findall(
        r'if \(\s*[A-Za-z_$][\w$]*\s*===\s*"([A-Za-z_]+)"\s*\)\s*\{\s*this\.failure = RequestError\.internalError\(',
        index_js))

    if not kinds:
        raise Refusal("codex-acp no longer raises any codexErrorInfo as a prompt error")
    return sorted(kinds)


# --- Comparing with the corpus ---------------------------------------------

def compare_kinds(adapter, table_name, corpus_values, emitted):
    problems = []
    for kind in sorted(set(emitted) - set(corpus_values)):
        problems.append(
            f"{adapter}: the pinned adapter emits {table_name} `{kind}` (its category: "
            f"{emitted[kind]}) but the corpus does not classify it. Add it to {CORPUS} with "
            "the expect intentd needs, plus a real rendering if it is a limit.")
    for kind in sorted(set(corpus_values) - set(emitted)):
        problems.append(
            f"{adapter}: the corpus lists {table_name} `{kind}`, which the pinned adapter "
            "no longer emits. Remove it from the corpus.")
    for kind in sorted(set(emitted) & set(corpus_values)):
        entry = corpus_values[kind]
        adapter_says_quota = emitted[kind] in QUOTA_CATEGORIES
        corpus_says_quota = entry.get("expect") == "quota"
        if adapter_says_quota != corpus_says_quota and not entry.get("divergence"):
            problems.append(
                f"{adapter}: the pinned adapter files {table_name} `{kind}` under "
                f"{emitted[kind]}, but the corpus expects {entry.get('expect')}. Update "
                "`expect`, or add a `divergence` note explaining why intentd differs.")
    return problems


def compare_prefixes(corpus, prefixes):
    details = [
        r["message"][len(RENDERED_PREFIX):]
        for r in corpus["renderings"]
        if r.get("adapter") == "claude-code"
        and isinstance(r.get("message"), str) and r["message"].startswith(RENDERED_PREFIX)
    ]
    return [
        f"claude-code: the Claude Agent SDK treats messages starting {json.dumps(prefix)} as "
        f"usage limits, but no corpus rendering starts with it. Add the real wording to {CORPUS}."
        for prefix in prefixes
        if prefix not in OPEN_PREFIXES and not any(d.startswith(prefix) for d in details)
    ]


def check(corpus, claude_adapter_sources, claude_sdk_types, codex_index):
    kinds = corpus["kinds"]
    problems = compare_kinds(
        "claude-code", "errorKind", kinds["claude-code"]["values"],
        claude_kinds(claude_adapter_sources, claude_sdk_types))
    problems += compare_prefixes(corpus, claude_usage_limit_prefixes(claude_sdk_types))
    strings, structured = codex_kinds(codex_index)
    problems += compare_kinds("codex", "codexErrorInfo", kinds["codex"]["values"], strings)
    problems += compare_kinds(
        "codex", "structured codexErrorInfo", kinds["codex"]["structuredValues"], structured)
    raised = codex_raised_kinds(codex_index)
    if raised != sorted(kinds["codex"]["raisedAsRpcError"]):
        problems.append(
            f"codex: codex-acp now raises {raised} as JSON-RPC prompt errors, but the corpus "
            f"`raisedAsRpcError` says {sorted(kinds['codex']['raisedAsRpcError'])}. Add real "
            "renderings for the new kinds and update the list.")
    return problems


# --- Fetching the pinned packages -------------------------------------------

def fetch(url):
    last = None
    for attempt in range(2):
        try:
            with urllib.request.urlopen(url, timeout=20) as response:
                return response.read()
        except OSError as error:
            last = error
            time.sleep(2 * (attempt + 1))
    raise NetworkFailure(f"could not download {url}: {last}")


def package_files(name, version, wanted):
    """{path inside the package: text} for members `wanted(path)` selects.

    Checks the tarball against the registry's sha512 integrity and reads
    members in memory; nothing is extracted to disk.
    """
    document = json.loads(fetch(REGISTRY + urllib.parse.quote(name, safe="@") + "/" + version))
    dist = document.get("dist", {})
    integrity = dist.get("integrity", "")
    if document.get("name") != name or document.get("version") != version \
            or not integrity.startswith("sha512-"):
        raise Refusal(f"registry metadata for {name}@{version} is not as expected")
    tarball = fetch(dist["tarball"])
    digest = base64.b64encode(hashlib.sha512(tarball).digest()).decode()
    if digest != integrity[len("sha512-"):]:
        raise Refusal(f"{name}@{version} tarball does not match its registry integrity")
    files = {}
    with tarfile.open(fileobj=io.BytesIO(tarball), mode="r:gz") as archive:
        for member in archive.getmembers():
            path = member.name.split("/", 1)[-1]
            if member.isfile() and wanted(path):
                files[path] = archive.extractfile(member).read().decode("utf-8")
    return files


def pinned_versions(root):
    metadata = json.loads((root / METADATA).read_text())
    claude, codex = metadata["claude-code"], metadata["codex"]
    return {
        "claude-adapter": (claude["package"]["name"], claude["package"]["version"]),
        "claude-sdk": (claude["runtime"]["name"], claude["runtime"]["version"]),
        "codex-adapter": (codex["package"]["name"], codex["package"]["version"]),
    }


def main():
    corpus = json.loads((ROOT / CORPUS).read_text())
    pins = pinned_versions(ROOT)
    adapter = package_files(*pins["claude-adapter"],
                            lambda p: p.startswith("dist/") and p.endswith(".js"))
    sdk = package_files(*pins["claude-sdk"], lambda p: p == "sdk.d.ts")
    codex = package_files(*pins["codex-adapter"], lambda p: p == "dist/index.js")
    for label, files, needed in (("claude-agent-sdk", sdk, ("sdk.d.ts",)),
                                 ("codex-acp", codex, ("dist/index.js",))):
        missing = [path for path in needed if path not in files]
        if missing:
            raise Refusal(f"{label} no longer ships {', '.join(missing)}")
    problems = check(corpus, adapter, sdk["sdk.d.ts"], codex["dist/index.js"])
    checked = ", ".join(f"{name}@{version}" for name, version in pins.values())
    if problems:
        for problem in problems:
            print(f"::error::{problem}", file=sys.stderr)
        print(f"Provider error corpus is out of date for {checked}.", file=sys.stderr)
        return 1
    print(f"Provider error corpus covers every error kind in {checked}.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except NetworkFailure as error:
        print(f"::warning::{error}", file=sys.stderr)
        sys.exit(NETWORK_EXIT)
    except (Refusal, KeyError, TypeError, ValueError) as error:
        print(f"::error::{error}", file=sys.stderr)
        sys.exit(1)
