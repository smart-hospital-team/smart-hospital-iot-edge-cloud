"""Tests unitaires de l'évaluateur (J2.5.2-C, D173) : verdicts, lecture des sorties, entrées, indépendance."""
from __future__ import annotations

import ast
import base64
import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from evaluator import EVALUATION_FORMAT, EVALUATOR_VERSION
from evaluator.cli import main
from evaluator.evaluate import (CONSISTENCY, DETECTION, NOT_DETECTABLE, NOT_OBSERVED, OBSERVED, Index, _contains,
                                _eval_data, _event_verdict)
from evaluator.inputs import EdgeRecord, _event_counts, _payload_run_id, _payload_vitals, load_inputs, read_edge_records

PACKAGE = Path(__file__).resolve().parents[1]


def check(kind, verdict):
    return {"kind": kind, "verdict": verdict}


class VerdictTest(unittest.TestCase):
    def test_event_verdict(self):
        cases = [
            ([check(CONSISTENCY, OBSERVED), check(DETECTION, OBSERVED)], OBSERVED),
            ([check(CONSISTENCY, OBSERVED), check(DETECTION, NOT_DETECTABLE)], NOT_DETECTABLE),
            ([check(CONSISTENCY, OBSERVED)], NOT_DETECTABLE),           # rien de détectable : retard sans effet
            ([check(DETECTION, OBSERVED), check(DETECTION, NOT_DETECTABLE)], OBSERVED),
            ([check(CONSISTENCY, NOT_OBSERVED), check(DETECTION, OBSERVED)], NOT_OBSERVED),
            ([check(DETECTION, OBSERVED), check(DETECTION, NOT_OBSERVED)], NOT_OBSERVED),
        ]
        for checks, expected in cases:
            with self.subTest(checks=checks):
                self.assertEqual(_event_verdict(checks), expected)

    def test_gap_containment(self):
        self.assertTrue(_contains({"first": 10, "last": 11}, 10))
        self.assertTrue(_contains({"first": 10, "last": 11}, 11))
        self.assertFalse(_contains({"first": 10, "last": 11}, 12))
        self.assertFalse(_contains(None, 3))


class DataEventTest(unittest.TestCase):
    """J2.5.2-D (D175) : événements de données, sans fichier."""

    EVENT = {"index": 0, "mechanism": "data", "action": "set_null", "device_id": "MON-501", "sequence": 4,
             "signals": ["spo2"], "original": {"hr": 70, "pulse": 69, "resp": 15, "spo2": 98},
             "injected": {"spo2": None}, "changed_signals": ["spo2"], "combined_with": [],
             "expected": {"edge_status": "accepted", "edge_detection": "none", "qualified_in": "silver"}}

    def record(self, vitals, line=1):
        return EdgeRecord("accepted", line, line, "accepted", "t", "r", "MON-501", 4, "x", vitals=vitals)

    def verdicts(self, records, event=None, events=None):
        event = event or self.EVENT
        checks, layers = _eval_data(Index(records, "r"), event, events or [event], {"spo2"})
        return _event_verdict(checks), layers["in_stream"], checks

    def test_injected_values_received(self):
        vitals = {"hr_bpm": 70, "pulse_bpm": 69, "resp_rpm": 15, "spo2_pct": None}
        verdict, in_stream, checks = self.verdicts([self.record(vitals)])
        self.assertEqual((verdict, in_stream), (NOT_DETECTABLE, OBSERVED))
        self.assertEqual([c["kind"] for c in checks], [CONSISTENCY, DETECTION])

    def test_contradictions(self):
        ok = {"hr_bpm": 70, "pulse_bpm": 69, "resp_rpm": 15, "spo2_pct": None}
        cases = {"valeur non injectée": [self.record(dict(ok, spo2_pct=98))],
                 "fuite": [self.record(dict(ok, hr_bpm=71))],
                 "message absent": [],
                 "accepté deux fois": [self.record(ok), self.record(ok, 2)],
                 "mesures illisibles": [self.record(None)]}
        for label, records in cases.items():
            with self.subTest(label=label):
                self.assertEqual(self.verdicts(records)[:2], (NOT_OBSERVED, NOT_OBSERVED))

    def test_value_hidden_by_a_technical_injection(self):
        drop = {"index": 1, "mechanism": "publisher", "action": "drop", "device_id": "MON-501", "sequence": 4}
        event = dict(self.EVENT, combined_with=[1])
        verdict, in_stream, checks = self.verdicts([], event, [event, drop])
        self.assertEqual((verdict, in_stream), (NOT_DETECTABLE, "not_observable"))
        self.assertIn("perdu", checks[0]["justification"])
        ok = {"hr_bpm": 70, "pulse_bpm": 69, "resp_rpm": 15, "spo2_pct": None}
        self.assertEqual(self.verdicts([self.record(ok)], event, [event, drop])[:2], (NOT_OBSERVED, NOT_OBSERVED))

    def test_data_injected_counts_modified_messages(self):
        events = [dict(self.EVENT), dict(self.EVENT, index=1, signals=["hr"], injected={"hr": None}),
                  dict(self.EVENT, index=2, sequence=5, changed_signals=[]),            # référence d'un plateau
                  {"index": 3, "mechanism": "publisher", "action": "drop", "device_id": "MON-501", "sequence": 9}]
        self.assertEqual(_event_counts(events), {"dropped": 1, "duplicated": 0, "altered": 0, "delayed": 0,
                                                 "reordered": 0, "data_injected": 1})


class EdgeRecordsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)

    def write(self, name, lines: list[bytes]):
        (self.dir / f"{name}.jsonl").write_bytes(b"".join(lines))

    def test_truncated_last_line_is_ignored_and_flagged(self):
        line = json.dumps({"record_version": 1, "reception_seq": 1, "status": "accepted", "topic": "t", "run_id": "r",
                           "device_id": "MON-501", "sequence": 0, "payload_sha256": "a", "events": [],
                           "mqtt": {"dup": False}}).encode() + b"\n"
        self.write("accepted", [line, b'{"record_version":1,"sta'])
        self.write("rejected", [])
        self.write("duplicates", [json.dumps({"record_version": 2, "reception_seq": 2, "status": "duplicate",
                                             "payload_sha256": "a"}).encode() + b"\n"])
        records, files = read_edge_records(self.dir)
        self.assertEqual([r.reception_seq for r in records], [1, 2])
        self.assertTrue(files["accepted"]["truncated_last_line"])
        self.assertEqual(files["accepted"]["lines"], 1)
        self.assertEqual(files["duplicates"]["unexpected_record_version"], 1)

    def test_payload_run_id(self):
        self.assertEqual(_payload_run_id(base64.b64encode(b'{"run_id":"r1"}').decode()), "r1")
        deep_obj = b'{"run_id":"r","vitals":{"hr_bpm":70},"a":' + b'{"a":' * 20_000 + b"1" + b"}" * 20_000 + b"}"
        for raw in (b'{"run_id":"r', b"\xff{}", b"[1]", b'{"run_id":3}', b"[" * 100_000, deep_obj):
            with self.subTest(raw=raw[:32]):
                self.assertIsNone(_payload_run_id(base64.b64encode(raw).decode()))
                self.assertIsNone(_payload_vitals(base64.b64encode(raw).decode()))
        self.assertIsNone(_payload_run_id("%%%"))
        self.assertIsNone(_payload_run_id(None))
        self.assertIsNone(_payload_vitals(None))


class InputsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)

    def run_cli(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main(list(argv))
        return code, out.getvalue(), err.getvalue()

    def test_unreadable_ground_truth(self):
        (self.dir / "gt.json").write_text("{", encoding="utf-8")
        code, out, err = self.run_cli("--ground-truth", str(self.dir / "gt.json"), "--edge-run", str(self.dir))
        self.assertEqual((code, out), (2, ""))
        self.assertIn("illisible", err)
        code, _, _ = self.run_cli("--ground-truth", str(self.dir / "absent.json"), "--edge-run", str(self.dir))
        self.assertEqual(code, 2)

    def test_running_ground_truth_without_edge_run_is_not_evaluable(self):
        gt = {"ground_truth_format": 1, "kind": "scenario_ground_truth", "status": "running", "run_id": "r",
              "manifest": "r.json", "topic_root": "smart-hospital-test", "events": [], "counters": {},
              "invariant": None}
        (self.dir / "r.scenario.json").write_text(json.dumps(gt), encoding="utf-8")
        inputs = load_inputs(self.dir / "r.scenario.json", self.dir / "edge")
        failed = {p.check for p in inputs.preconditions if not p.ok}
        self.assertTrue({"ground_truth_final", "ground_truth_invariant", "simulator_manifest", "edge_manifest"}
                        <= failed)
        self.assertTrue(inputs.blocked)
        out = self.dir / "report.json"
        code, line, _ = self.run_cli("--ground-truth", str(self.dir / "r.scenario.json"), "--edge-run",
                                     str(self.dir / "edge"), "--output", str(out))
        self.assertEqual(code, 2)
        report = json.loads(out.read_text(encoding="utf-8"))
        self.assertEqual((report["evaluation_format"], report["evaluator_version"]), (EVALUATION_FORMAT,
                                                                                     EVALUATOR_VERSION))
        self.assertEqual((report["verdict"], report["events"]), ("not_evaluable", []))
        self.assertIn("verdict=not_evaluable", line)


class IndependenceTest(unittest.TestCase):
    """A-10 : l'évaluateur n'importe que la bibliothèque standard et lui-même ; ni simulator/, ni edge/."""

    def test_imports(self):
        allowed = set(sys.stdlib_module_names) | {"evaluator"}
        for path in sorted(PACKAGE.glob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    names = [a.name for a in node.names]
                elif isinstance(node, ast.ImportFrom) and node.level == 0:
                    names = [node.module]
                else:
                    continue
                for name in names:
                    with self.subTest(file=path.name, module=name):
                        self.assertIn(name.split(".")[0], allowed)
                        self.assertNotIn(name.split(".")[0], ("simulator", "edge", "paho", "jsonschema"))

    def test_tests_do_not_import_simulator_or_edge(self):
        for path in sorted((PACKAGE / "tests").glob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            modules = [a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names]
            modules += [n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) and n.module]
            with self.subTest(file=path.name):
                self.assertFalse([m for m in modules if m.split(".")[0] in ("simulator", "edge")], modules)


if __name__ == "__main__":
    unittest.main()
