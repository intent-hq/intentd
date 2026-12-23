#!/usr/bin/env python3
"""Tests for scripts/method-registries.py (make method-registries).

Each case runs the check on a scratch copy of the real registry files, so a
layout change that the parser no longer follows fails on that PR.
"""
import importlib.util
import io
import re
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
import shutil
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("method_registries", ROOT / "scripts/method-registries.py")
mr = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(mr)

FILES = (
    mr.CATALOG, mr.ROUTER, mr.CLIENT, mr.REQUEST_ROLE, mr.RETIRED_GATE, mr.REPLICA_GATE,
    mr.REPLICA_RESOURCE, mr.HELLO_FIXTURE, mr.PAYLOAD_ROWS, mr.PAYLOAD_BULK, mr.UNBOUND_OWNER, mr.WRITE_SCOPE,
)
DUMMY = "zz.registryProbe"


class MethodRegistriesTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        for rel in FILES:
            (self.tmp / rel).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(ROOT / rel, self.tmp / rel)
        shutil.copytree(ROOT / mr.GOLDENS, self.tmp / mr.GOLDENS)

    def edit(self, rel, old, new):
        path = self.tmp / rel
        text = path.read_text(encoding="utf-8")
        self.assertIn(old, text, f"{rel}: anchor {old!r} is gone; update this test")
        path.write_text(text.replace(old, new, 1), encoding="utf-8")

    def run_check(self, *args):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = mr.main(["--root", str(self.tmp), *args])
        return code, out.getvalue() + err.getvalue()

    def add_router_arm(self):
        self.edit(mr.ROUTER, '        "terminal.targets" => {',
                  f'        "{DUMMY}" => Ok(serde_json::Value::Null),\n        "terminal.targets" => {{')

    def test_main_tree_is_complete(self):
        code, out = self.run_check()
        self.assertEqual(code, 0, out)
        self.assertIn("are in every registry", out)

    def test_router_only_method_names_every_missing_list_in_one_report(self):
        self.add_router_arm()
        code, out = self.run_check()
        self.assertEqual(code, 1, out)
        self.assertEqual(out.count("missing registration(s)"), 1, out)
        for registry in ("ROUTER_METHODS", "PAYLOAD_CLASSES", "REQUEST_WRITE_LABELS", "RETIRED_*_METHODS",
                         "REPLICA_RESOURCE_CLASSES", "method goldens", "payload budget row (maybe)",
                         "RequestSafe fixture (maybe)", "minimal_params (run)"):
            self.assertIn(f"{DUMMY}: {registry}", out)
        for golden in mr.Tree(self.tmp).goldens:
            self.assertIn(golden, out)
        self.assertIn("make update-method-goldens", out)
        self.assertIn("make test-select PG=1", out)
        self.assertNotIn("terminal.targets:", out)

    def test_classified_read_method_needs_a_payload_row_but_no_fixture(self):
        self.edit(mr.CATALOG, '    bounded("terminal.targets",', f'    bounded("{DUMMY}", "probe"),\n    bounded("terminal.targets",')
        self.edit(mr.REQUEST_ROLE, '    ("terminal.targets", ReadOnly),', f'    ("{DUMMY}", ReadOnly),\n    ("terminal.targets", ReadOnly),')
        code, out = self.run_check("--method", DUMMY)
        self.assertEqual(code, 1, out)
        self.assertRegex(out, r"ok +PAYLOAD_CLASSES")
        self.assertRegex(out, r"ok +REQUEST_WRITE_LABELS")
        self.assertRegex(out, r"MISSING payload budget row")
        self.assertRegex(out, r"run +READ_ONLY_UNRUN")
        self.assertNotIn("RequestSafe fixture", out)

    def test_request_safe_method_needs_a_write_scope_fixture_and_no_replica_mapping(self):
        self.edit(mr.REQUEST_ROLE, '    ("terminal.targets", ReadOnly),', f'    ("{DUMMY}", RequestSafe),\n    ("terminal.targets", ReadOnly),')
        code, out = self.run_check("--method", DUMMY)
        self.assertEqual(code, 1, out)
        self.assertRegex(out, r"MISSING RequestSafe fixture")
        self.assertNotIn("REPLICA_RESOURCE_CLASSES", out)
        self.assertNotIn("replica_resource_classes.txt", out)

    def test_existing_method_reports_every_registry_ok(self):
        code, out = self.run_check("--method", "terminal.targets")
        self.assertEqual(code, 0, out)
        self.assertNotIn("MISSING", out)
        self.assertRegex(out, r"ok +REPLICA_RESOURCE_CLASSES")

    def test_unsorted_table_is_reported(self):
        self.edit(mr.CATALOG, '    "terminal.targets",\n', "")
        self.edit(mr.CATALOG, '    "agent.appendMessage",\n', '    "terminal.targets",\n    "agent.appendMessage",\n')
        code, out = self.run_check()
        self.assertEqual(code, 1, out)
        self.assertIn("ROUTER_METHODS: out of order or duplicate", out)

    def test_capability_missing_from_the_fixture_copy_is_reported(self):
        self.edit(mr.CLIENT, '    capabilities["agentPlugins"] = json!(1);',
                  '    capabilities["agentPlugins"] = json!(1);\n    capabilities["registryProbe"] = json!(1);')
        code, out = self.run_check()
        self.assertEqual(code, 1, out)
        self.assertIn("lacks registryProbe", out)

    def test_runtime_capability_missing_from_the_fixture_copy_is_reported(self):
        self.edit(mr.CLIENT, 'capabilities["terminalTargets"] = json!(1);',
                  'capabilities["terminalTargets"] = json!(1);\n                capabilities["runtimeProbe"] = json!(1);')
        code, out = self.run_check()
        self.assertEqual(code, 1, out)
        self.assertIn("lacks runtimeProbe", out)

    def test_bulk_method_needs_a_bulk_entry(self):
        self.edit(mr.CATALOG, '    bounded("terminal.targets",',
                  f'    bulk("{DUMMY}", None, 1024, "probe"),\n    bounded("terminal.targets",')
        code, out = self.run_check("--method", DUMMY)
        self.assertEqual(code, 1, out)
        self.assertRegex(out, r"MISSING payload budget bulk method +" + re.escape(mr.PAYLOAD_BULK))
        self.assertIn("BULK_METHODS", out)

    def test_subscription_channels_and_aliases_are_clean(self):
        for method in ("chat.subscribe", "chat.unsubscribe", "agent.subscribe", "workspace.getBrowserClient"):
            code, out = self.run_check("--method", method)
            self.assertEqual(code, 0, out)
            self.assertNotIn("MISSING", out)

    def test_layout_change_exits_2(self):
        self.edit(mr.CATALOG, "pub const PAYLOAD_CLASSES:", "pub const PAYLOAD_CLASSES_RENAMED:")
        code, out = self.run_check()
        self.assertEqual(code, 2, out)
        self.assertIn("PAYLOAD_CLASSES", out)

    def test_rejects_a_non_method_name(self):
        code, out = self.run_check("--method", "terminal")
        self.assertEqual(code, 2, out)


if __name__ == "__main__":
    unittest.main()
