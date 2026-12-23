#!/usr/bin/env python3
"""Every place a daemon method must be registered, checked in one pass.

A new router method has to appear in a dozen hand-kept tables and generated
goldens across four crates. Each one is guarded by its own const assert or
test, and a failing const assert stops the build before the next one is
checked, so terminal.targets (intentd#4645) learned about them one failed run
at a time: about eight rounds over several hours. This script reads the
source text only (no build, about a second) and reports every gap at once.

    make method-registries METHOD=terminal.targets
        One table for that method: each registry, whether it lists the
        method, and how to fix the ones that do not. The method need not
        exist yet.

    make method-registries
        Every router arm and catalog method against every registry. Exit 1
        when anything is missing, with all the gaps in one report.

What it checks (the Rust tests named after each stay the real guard):

1. catalog.rs: ROUTER_METHODS lists every router.rs arm; ROUTER_METHODS,
   FASTPATH_METHODS, PAYLOAD_CLASSES and the other sorted tables are sorted.
2. catalog.rs PAYLOAD_CLASSES, request_role.rs REQUEST_WRITE_LABELS and the
   retired_gate.rs lists classify every router method.
3. replica_resource.rs REPLICA_RESOURCE_CLASSES maps every method a replica
   refuses (the decision is worked out as replica_gate.rs does).
4. The eight method goldens in intent-transport tests/goldens.
5. intent-app payload_budget/rows.rs has a row for each BoundedRead and
   ExternalProxy method; intentd-server request_write_scope.rs (Postgres,
   CI only) has a fixture for each RequestSafe method.
6. The client.hello capabilities fixture copy lists every capability
   client.rs announces.

Two tables depend on how the method behaves when called, which text cannot
tell: unbound_owner_only_methods.rs minimal_params and request_write_scope.rs
READ_ONLY_UNRUN. For a new method the report prints one test-select command
that runs those checks together.

Exit 0 when nothing is missing, 1 when something is, 2 when a source file
cannot be parsed (a layout change this script must follow).
"""
import argparse
import json
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
TRANSPORT = "crates/intent-transport"
CATALOG = f"{TRANSPORT}/src/catalog.rs"
ROUTER = f"{TRANSPORT}/src/router.rs"
CLIENT = f"{TRANSPORT}/src/client.rs"
REQUEST_ROLE = f"{TRANSPORT}/src/request_role.rs"
RETIRED_GATE = f"{TRANSPORT}/src/retired_gate.rs"
REPLICA_GATE = f"{TRANSPORT}/src/replica_gate.rs"
REPLICA_RESOURCE = f"{TRANSPORT}/src/replica_resource.rs"
GOLDENS = f"{TRANSPORT}/tests/goldens"
HELLO_FIXTURE = f"{TRANSPORT}/tests/fixtures/hello-capabilities.json"
PAYLOAD_ROWS = "crates/intent-app/tests/payload_budget/rows.rs"
PAYLOAD_BULK = "crates/intent-app/tests/payload_budget/seed_spec.rs"
UNBOUND_OWNER = "crates/intent-app/tests/unbound_owner_only_methods.rs"
WRITE_SCOPE = "crates/intentd-server/tests/request_write_scope.rs"

RETIRED_LISTS = ("RETIRED_GATED_METHODS", "RETIRED_EXEMPT_METHODS", "RETIRED_UNGATED_METHODS")
REGENERATE = "make update-method-goldens (from packages/intentd too), then review each changed row"
RUNTIME_TESTS = (
    "every_owner_only_router_method_is_forbidden_unbound",
    "payload_budget_rows_cover_the_catalog",
    "read_only_methods_open_no_write",
    "request_safe_methods_touch_only_shared_gates",
)
METHOD_NAME = re.compile(r"^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)+$")


class LayoutError(Exception):
    pass


def tokens(text):
    """(kind, value, depth) for each string literal and identifier, skipping comments.

    depth counts the open ( [ { around the token, so the first string of a
    `("m", ...)` or `bounded("m", ...)` entry has depth one more than the list.
    """
    out = []
    i, depth, n = 0, 0, len(text)
    while i < n:
        c = text[i]
        if text.startswith("//", i):
            i = text.find("\n", i)
            i = n if i < 0 else i
        elif text.startswith("/*", i):
            end = text.find("*/", i + 2)
            i = n if end < 0 else end + 2
        elif c == '"':
            j, buf = i + 1, []
            while j < n and text[j] != '"':
                if text[j] == "\\":
                    j += 1
                buf.append(text[j])
                j += 1
            out.append(("str", "".join(buf), depth))
            i = j + 1
        elif c.isalpha() or c == "_":
            j = i
            while j < n and (text[j].isalnum() or text[j] in "_:"):
                j += 1
            out.append(("ident", text[i:j], depth))
            i = j
        elif c in "([{":
            depth += 1
            i += 1
        elif c in ")]}":
            depth -= 1
            out.append(("close", c, depth))
            i += 1
        else:
            i += 1
    return out


def const_block(text, name, path):
    """The text between the `[` and its `]` of `const NAME: ... = &[ ... ];`."""
    match = re.search(r"\bconst " + re.escape(name) + r"\b[^=]*=\s*&\[", text)
    if not match:
        raise LayoutError(f"{path}: const {name} = &[...] not found")
    start = match.end()
    depth, i = 1, start
    in_str = False
    while i < len(text):
        c = text[i]
        if in_str:
            if c == "\\":
                i += 1
            elif c == '"':
                in_str = False
        elif text.startswith("//", i):
            i = text.find("\n", i)
            if i < 0:
                break
        elif text.startswith("/*", i):
            end = text.find("*/", i + 2)
            if end < 0:
                break
            i = end + 1
        elif c == '"':
            in_str = True
        elif c in "([{":
            depth += 1
        elif c in ")]}":
            depth -= 1
            if depth == 0:
                return text[start:i]
        i += 1
    raise LayoutError(f"{path}: const {name} is not closed")


def entries(text, name, path):
    """[(method, extras)] in source order: a bare string, or the first string of a tuple or call.

    extras holds the identifiers inside the entry (a label, a decision, the
    constructor name before the parenthesis).
    """
    out = []
    current = None
    pending_ident = None
    for kind, value, depth in tokens(const_block(text, name, path)):
        if kind == "close" and depth == 0:
            if current is not None:
                out.append((current[0], tuple(current[1])))
            current, pending_ident = None, None
            continue
        if depth == 0:
            if kind == "str":
                out.append((value, ()))
            elif kind == "ident":
                pending_ident = value
            continue
        if depth == 1 and kind == "str" and current is None:
            current = [value, [pending_ident] if pending_ident else []]
        elif kind == "ident" and current is not None:
            current[1].append(value)
    return out


def router_arms(text):
    """Method names matched by router.rs arms, as catalog/tests.rs extract_router_methods reads them."""
    found = set()
    for line in text.splitlines():
        if '"' not in line or "=>" not in line[line.find('"'):]:
            continue
        for part in line[: line.find("=>")].split('"'):
            part = part.strip()
            if "." in part and all(c.isalnum() or c in "._-" for c in part):
                found.add(part)
    return found


def golden_methods(text, column):
    out = set()
    for line in text.splitlines():
        if not line.strip() or line.startswith("#"):
            continue
        words = line.split()
        if len(words) > column:
            out.add(words[column])
    return out


def capabilities_announced(text):
    """Every capability client.rs sets: the server_json literal, and each later
    `capabilities["x"] =` / `["capabilities"]["x"] =` (runtime and mode-gated
    ones too), except the test-only monitor support."""
    if "fn server_json(" not in text:
        raise LayoutError(f"{CLIENT}: fn server_json not found")
    text = re.sub(r"fn apply_monitor_test_support\(.*?\n}\n", "", text, flags=re.S)
    keys = set(re.findall(r'capabilities(?:"\])?\["([A-Za-z0-9_]+)"\]\s*=(?!=)', text))
    literal = re.search(r"let capabilities = json!\(\{(.*?)\}\);", text, re.S)
    if not literal:
        raise LayoutError(f"{CLIENT}: the server_json capabilities literal is not found")
    keys |= set(re.findall(r'"([A-Za-z0-9_]+)"\s*:', literal.group(1)))
    return keys


def capabilities_in_fixture(text):
    keys = set()
    for profile in json.loads(text).get("profiles", []):
        keys |= set(profile.get("capabilities", {}))
    return keys


def out_of_order(names):
    """Entries that are not strictly after their predecessor (byte order, as Rust str sorts)."""
    return [f"{b} (after {a})" for a, b in zip(names, names[1:]) if a.encode() >= b.encode()]


class Tree:
    def __init__(self, root):
        self.root = root
        read = lambda rel: (root / rel).read_text(encoding="utf-8")
        catalog = read(CATALOG)
        self.router_methods = [m for m, _ in entries(catalog, "ROUTER_METHODS", CATALOG)]
        self.fastpath = [m for m, _ in entries(catalog, "FASTPATH_METHODS", CATALOG)]
        self.aliases = dict(re.findall(r'\(\s*"([^"]+)",\s*"([^"]+)"\s*\)',
                                      const_block(catalog, "METHOD_ALIASES", CATALOG)))
        self.channels = [m for m, _ in entries(catalog, "SUBSCRIPTION_CHANNEL_METHODS", CATALOG)]
        self.payload = [(m, x[0] if x else "") for m, x in entries(catalog, "PAYLOAD_CLASSES", CATALOG)]
        self.payload_class = dict(self.payload)
        self.collaborator = {m for m, _ in entries(catalog, "COLLABORATOR_METHODS", CATALOG)}
        self.node_mode = {m for m, _ in entries(catalog, "NODE_MODE_METHODS", CATALOG)}
        self.arms = router_arms(read(ROUTER)) - set(self.aliases)
        role = read(REQUEST_ROLE)
        self.labels_list = entries(role, "REQUEST_WRITE_LABELS", REQUEST_ROLE)
        self.labels = {m: (x[-1].split("::")[-1] if x else None) for m, x in self.labels_list}
        retired = read(RETIRED_GATE)
        self.retired = {name: [m for m, _ in entries(retired, name, RETIRED_GATE)] for name in RETIRED_LISTS}
        gate = read(REPLICA_GATE)
        self.refused_request_safe = {m for m, _ in entries(gate, "REPLICA_REFUSED_REQUEST_SAFE", REPLICA_GATE)}
        self.replica_reads = {m for m, _ in entries(gate, "REPLICA_READS", REPLICA_GATE)}
        self.replica_reads |= {m for m, _ in entries(gate, "REPLICA_PROCESS_READS", REPLICA_GATE)}
        self.non_unary = {m for m, _ in entries(gate, "REPLICA_NON_UNARY_REFUSED", REPLICA_GATE)}
        self.outside_router = {
            m: (x[0].split("::")[-1] if x else "")
            for m, x in entries(gate, "REPLICA_OUTSIDE_ROUTER", REPLICA_GATE)
        }
        self.resource_list = [m for m, _ in entries(read(REPLICA_RESOURCE), "REPLICA_RESOURCE_CLASSES", REPLICA_RESOURCE)]
        self.goldens = {
            "method_catalog.txt": golden_methods(read(f"{GOLDENS}/method_catalog.txt"), 1),
            "agent_rpc_classes.txt": golden_methods(read(f"{GOLDENS}/agent_rpc_classes.txt"), 1),
            "method_access.txt": golden_methods(read(f"{GOLDENS}/method_access.txt"), 0),
            "cloud_tenant_methods.txt": golden_methods(read(f"{GOLDENS}/cloud_tenant_methods.txt"), 0),
            "replica_methods.txt": golden_methods(read(f"{GOLDENS}/replica_methods.txt"), 0),
            "node_mode_refused.txt": golden_methods(read(f"{GOLDENS}/node_mode_refused.txt"), 0),
            "replica_resource_classes.txt": golden_methods(read(f"{GOLDENS}/replica_resource_classes.txt"), 0),
            "replica_forward_deadlines.txt": golden_methods(read(f"{GOLDENS}/replica_forward_deadlines.txt"), 0),
        }
        self.payload_rows = read(PAYLOAD_ROWS)
        self.payload_bulk = {m for m, _ in entries(read(PAYLOAD_BULK), "BULK_METHODS", PAYLOAD_BULK)}
        self.write_scope = read(WRITE_SCOPE)
        self.capabilities = capabilities_announced(read(CLIENT))
        self.fixture_capabilities = capabilities_in_fixture(read(HELLO_FIXTURE))
        for name, value in (("ROUTER_METHODS", self.router_methods), ("PAYLOAD_CLASSES", self.payload),
                            ("REQUEST_WRITE_LABELS", self.labels_list)):
            if len(value) < 100:
                raise LayoutError(f"{name}: parsed only {len(value)} entries; the layout changed")

    def universe(self):
        return sorted(self.arms | set(self.router_methods) | set(self.fastpath) | set(self.channels))

    def is_router(self, method):
        """A router method; a name not yet anywhere counts as one (the usual new method)."""
        if method in self.arms or method in self.router_methods:
            return True
        return method not in self.fastpath and method not in self.channels

    def replica_refuses(self, method):
        """replica_gate.rs const_method_decision; an unlabelled new router method falls through to Refuse."""
        label = self.labels.get(method)
        if label is not None or (self.is_router(method) and method not in self.outside_router):
            if label == "RequestSafe":
                return method in self.refused_request_safe
            if label == "ReadOnly":
                return method not in self.replica_reads
            return True
        return self.outside_router.get(method, "Refuse") == "Refuse"


def check(tree, method):
    """[(status, registry, file, detail)] for one method; status is ok, missing, maybe or run."""
    rows = []

    def add(ok, registry, path, fix, status_if_not="missing"):
        rows.append(("ok" if ok else status_if_not, registry, path, fix))

    router = tree.is_router(method)
    label = tree.labels.get(method)
    payload = tree.payload_class.get(method)
    if router:
        add(method in tree.router_methods, "ROUTER_METHODS", CATALOG,
            "add it in sorted position (and to docs/protocol/05-method-catalog.md in the monorepo)")
    channel_only = not router and method not in tree.fastpath
    if not channel_only:
        add(payload is not None, "PAYLOAD_CLASSES", CATALOG,
            "add one sorted row: bounded / bulk / proxy / subscription / mutation, with a short reason")
    if router:
        add(label is not None, "REQUEST_WRITE_LABELS", REQUEST_ROLE,
            "add (method, OwnerOnly | ReadOnly | RequestSafe) in ROUTER_METHODS order")
        add(any(method in tree.retired[name] for name in RETIRED_LISTS), "RETIRED_*_METHODS", RETIRED_GATE,
            "add it, sorted, to one of " + ", ".join(RETIRED_LISTS))
    refuses = tree.replica_refuses(method)
    if refuses:
        why = "a replica refuses it" if label else "a replica refuses it unless you label it RequestSafe or list it in REPLICA_READS"
        add(method in tree.resource_list, "REPLICA_RESOURCE_CLASSES", REPLICA_RESOURCE,
            f"{why}: map it, sorted, to its resource class (e.g. (\"{method}\", TM_WS))")

    goldens = [] if channel_only else ["method_catalog.txt", "agent_rpc_classes.txt"]
    goldens += ["method_access.txt", "cloud_tenant_methods.txt", "replica_methods.txt"]
    if method not in tree.node_mode:
        goldens.append("node_mode_refused.txt")
    if refuses:
        goldens.append("replica_resource_classes.txt")
        if method not in tree.non_unary:
            goldens.append("replica_forward_deadlines.txt")
    absent = [golden for golden in goldens if method not in tree.goldens[golden]]
    add(not absent, "method goldens", f"{GOLDENS}/" + ("{" + ",".join(absent) + "}" if absent else ""),
        REGENERATE)

    quoted = f'"{method}"'
    if payload in ("bounded", "proxy"):
        add(quoted in tree.payload_rows, "payload budget row", PAYLOAD_ROWS,
            f"{payload} methods need a sweep row (or a CANNOT_EXERCISE entry with its reason)")
    elif payload == "bulk":
        add(method in tree.payload_bulk, "payload budget bulk method", PAYLOAD_BULK,
            "bulk methods need an entry in BULK_METHODS (plus a cap check in bulk.rs, and only on a transfer connection)")
    elif payload is None and not channel_only:
        add(quoted in tree.payload_rows or method in tree.payload_bulk, "payload budget row", PAYLOAD_ROWS,
            f"needed if you classify it bounded or proxy (bulk: {PAYLOAD_BULK} BULK_METHODS)", "maybe")
    if router:
        if label == "RequestSafe":
            add(quoted in tree.write_scope, "RequestSafe fixture", WRITE_SCOPE,
                "add a fixture arm (setup, params, events, effect); Postgres, so it fails only in CI")
        elif label is None:
            add(quoted in tree.write_scope, "RequestSafe fixture", WRITE_SCOPE,
                "needed if you label it RequestSafe", "maybe")
        elif label == "ReadOnly" and quoted not in tree.write_scope:
            rows.append(("run", "READ_ONLY_UNRUN / read_call", WRITE_SCOPE,
                         "if it errors with the default params, give it read_call params or a READ_ONLY_UNRUN reason"))
        if method not in tree.collaborator and quoted not in (tree.root / UNBOUND_OWNER).read_text(encoding="utf-8"):
            rows.append(("run", "minimal_params", UNBOUND_OWNER,
                         "owner-only: if {} does not reach its gate (-32602), add a minimal_params row"))
    return rows


def global_problems(tree):
    rows = []
    for name, values in (
        ("ROUTER_METHODS", tree.router_methods),
        ("FASTPATH_METHODS", tree.fastpath),
        ("PAYLOAD_CLASSES", [m for m, _ in tree.payload]),
        ("REPLICA_RESOURCE_CLASSES", tree.resource_list),
        *((name, tree.retired[name]) for name in RETIRED_LISTS),
    ):
        for problem in out_of_order(values):
            rows.append((name, f"out of order or duplicate: {problem}"))
    if [m for m, _ in tree.labels_list] != tree.router_methods:
        order = [m for m, _ in tree.labels_list if m in set(tree.router_methods)]
        expected = [m for m in tree.router_methods if m in tree.labels]
        if order != expected:
            rows.append(("REQUEST_WRITE_LABELS", "not in ROUTER_METHODS order"))
    for name in sorted(tree.capabilities - tree.fixture_capabilities):
        rows.append(("hello capabilities", f"{HELLO_FIXTURE} lacks {name}: document it in the monorepo "
                     "docs/protocol/fixtures/hello/capabilities.json (make update-method-goldens rewrites it), "
                     "merge that, then re-export this copy with the monorepo's scripts/hello-capabilities-contract.mjs"))
    return rows


def runtime_command():
    selection = " | ".join(f"test(={name})" for name in RUNTIME_TESTS)
    return (f"make test-select PG=1 FEATURES=intentd-server/postgres NO_FAIL_FAST=1 LINTS=0 E='{selection}'")


def report_method(tree, method):
    rows = check(tree, method)
    marks = {"ok": "ok     ", "missing": "MISSING", "maybe": "maybe  ", "run": "run    "}
    print(f"Registries for {method}:")
    for status, registry, path, fix in rows:
        print(f"  {marks[status]} {registry:<30} {path}")
        if status != "ok":
            print(f"          {fix}")
    globals_ = global_problems(tree)
    for registry, detail in globals_:
        print(f"  MISSING {registry}: {detail}")
    missing = [r for r in rows if r[0] == "missing"] + globals_
    if any(r[0] == "run" for r in rows) or missing:
        print(f"\nThe run-time rows and the Rust guards, in one run:\n  {runtime_command()}")
    return 1 if missing else 0


def report_all(tree):
    problems = []
    runtime = False
    for method in tree.universe():
        rows = check(tree, method)
        gaps = [r for r in rows if r[0] == "missing"]
        if gaps:
            runtime = True
            for _, registry, path, fix in gaps:
                problems.append((method, registry, path, fix))
            for status, registry, path, fix in rows:
                if status in ("maybe", "run"):
                    problems.append((method, f"{registry} ({status})", path, fix))
    globals_ = global_problems(tree)
    if not problems and not globals_:
        print(f"method-registries: all {len(tree.universe())} methods are in every registry")
        return 0
    count = sum(1 for p in problems if not p[1].endswith(")")) + len(globals_)
    print(f"method-registries: {count} missing registration(s), all listed here:")
    for method, registry, path, fix in problems:
        print(f"  {method}: {registry} — {path}\n      {fix}")
    for registry, detail in globals_:
        print(f"  {registry}: {detail}")
    if runtime:
        print(f"\nThen run the run-time rows and the Rust guards in one go:\n  {runtime_command()}")
    return 1 if count else 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--method", help="report every registry for this one method")
    parser.add_argument("--root", type=Path, default=ROOT, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.method is not None and not METHOD_NAME.match(args.method):
        print(f"method-registries: {args.method!r} is not a method name like terminal.targets", file=sys.stderr)
        return 2
    try:
        tree = Tree(args.root)
    except (LayoutError, OSError, ValueError) as error:
        print(f"method-registries: cannot read the registries: {error}", file=sys.stderr)
        return 2
    if args.method in tree.aliases:
        print(f"{args.method} is an alias of {tree.aliases[args.method]}; checking that")
        args.method = tree.aliases[args.method]
    return report_method(tree, args.method) if args.method else report_all(tree)


if __name__ == "__main__":
    sys.exit(main())
