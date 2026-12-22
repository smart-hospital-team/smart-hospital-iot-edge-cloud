"""Sorties JSONL de l'Edge (J2.5.1-C, D157, D159) : lignes, routage, fsync, fichiers neufs, JSON atomique."""
from __future__ import annotations

import base64
import json
import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from edge.models import Status
from edge.outputs import (FILE_NAMES, TARGET_BY_STATUS, EdgeOutputs, encode_line, reception_record,
                          write_json_atomic)
from edge.processor import EdgeProcessor
from edge.subscriber import Reception
from edge.tests import fixtures
from edge.tests.streams import message, received


def reception(seq, topic, payload, *, mid=None, dup=False):
    return Reception(seq, topic, payload, 1, False, dup, mid or seq, 1, datetime.now(timezone.utc), 0.0)


class RecordTest(unittest.TestCase):
    def setUp(self):
        self.p = EdgeProcessor()

    def process(self, m=None, raw=None, topic=None):
        topic = topic or fixtures.topic_for(m or "MON-501")
        raw = raw if raw is not None else fixtures.payload(m)
        return self.p.process(topic, raw, received_at=received(m) if m else None)

    def test_accepted_record(self):
        m = message(2)
        self.process(message(0))
        r = self.process(m)
        rec = reception_record("run-e", reception(7, r.topic, r.payload), r)
        self.assertEqual(TARGET_BY_STATUS[r.status], "accepted")
        self.assertEqual((rec["edge_run_id"], rec["reception_seq"], rec["status"], rec["sequence"]),
                         ("run-e", 7, "accepted", 2))
        self.assertEqual(rec["events"], ["sequence_gap"])
        self.assertEqual(rec["gap"], {"first": 1, "last": 1, "size": 1, "initial": False})
        self.assertEqual(rec["mqtt"], {"qos": 1, "retain": False, "dup": False, "mid": 7, "connection": 1})
        self.assertEqual(base64.b64decode(rec["payload_b64"]), fixtures.payload(m))   # octets exacts
        self.assertEqual((rec["message_id"], rec["run_id"], rec["device_id"]),
                         (m["message_id"], m["run_id"], "MON-501"))
        self.assertTrue(rec["received_at"].endswith("Z"))
        self.assertAlmostEqual(rec["latency_ms"], 10.0, places=2)

    def test_rejected_record_keeps_raw_bytes(self):
        raw = b"\xff\xfe{\n not json"
        r = self.process(raw=raw)
        rec = reception_record("run-e", reception(1, r.topic, raw), r)
        self.assertEqual(TARGET_BY_STATUS[r.status], "rejected")
        self.assertEqual(rec["rejection"]["reason"], "invalid_encoding")
        self.assertEqual(base64.b64decode(rec["payload_b64"]), raw)
        self.assertIsNone(rec["message_id"])
        line = encode_line(rec)
        self.assertEqual(line.count(b"\n"), 1)
        self.assertTrue(line.endswith(b"\n"))

    def test_duplicate_and_collision_records(self):
        m = message(0)
        self.process(m)
        dup = self.process(m)
        altered = message(0)
        altered["vitals"]["hr_bpm"] = 1
        coll = self.process(altered)
        rd = reception_record("e", reception(2, dup.topic, dup.payload, dup=True), dup)
        rc = reception_record("e", reception(3, coll.topic, coll.payload), coll)
        self.assertEqual((rd["status"], rd["duplicate_check"], rd["mqtt"]["dup"]), ("duplicate", "identical_bytes", True))
        self.assertEqual((rc["status"], rc["differing_fields"]), ("message_id_collision", ["vitals.hr_bpm"]))
        self.assertEqual({TARGET_BY_STATUS[dup.status], TARGET_BY_STATUS[coll.status]}, {"duplicates"})

    def test_every_status_has_a_target(self):
        self.assertEqual(set(TARGET_BY_STATUS), set(Status))
        self.assertEqual(set(FILE_NAMES), {"accepted", "rejected", "duplicates"})


class OutputsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_files_created_new_and_counts_follow_fsync(self):
        out = EdgeOutputs(self.root / "run1")
        self.addCleanup(out.close)
        self.assertEqual(sorted(p.name for p in (self.root / "run1").iterdir()), sorted(FILE_NAMES.values()))
        with mock.patch("edge.outputs.os.fsync", wraps=os.fsync) as fsync:
            out.write_batch([("accepted", {"a": 1}), ("accepted", {"a": 2}), ("duplicates", {"d": 1})])
        self.assertEqual(fsync.call_count, 2)                # un fsync par fichier touché
        self.assertEqual(out.lines, {"accepted": 2, "rejected": 0, "duplicates": 1})
        lines = (self.root / "run1" / "accepted.jsonl").read_bytes().splitlines()
        self.assertEqual([json.loads(x) for x in lines], [{"a": 1}, {"a": 2}])

    def test_existing_run_directory_is_refused(self):
        EdgeOutputs(self.root / "run1").close()
        with self.assertRaises(FileExistsError):
            EdgeOutputs(self.root / "run1")

    def test_failed_fsync_does_not_count(self):
        out = EdgeOutputs(self.root / "run2")
        self.addCleanup(out.close)
        with mock.patch("edge.outputs.os.fsync", side_effect=OSError(28, "No space left on device")):
            with self.assertRaises(OSError):
                out.write_batch([("accepted", {"a": 1})])
        self.assertEqual(out.lines["accepted"], 0)

    def test_close_is_idempotent(self):
        out = EdgeOutputs(self.root / "run3")
        out.close()
        out.close()
        self.assertTrue(out.closed)

    def test_atomic_json(self):
        target = self.root / "manifest.json"
        write_json_atomic(target, {"status": "running"})
        write_json_atomic(target, {"status": "completed", "é": 1})
        self.assertEqual(json.loads(target.read_text(encoding="utf-8")), {"status": "completed", "é": 1})
        self.assertEqual([p.name for p in self.root.iterdir()], ["manifest.json"])   # aucun .tmp restant


if __name__ == "__main__":
    unittest.main()
