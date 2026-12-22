"""Rejeu hors ligne d'un fichier JSONL du simulateur par l'instance de test (J2.5.2-C, A-06 (b), D172)."""
from __future__ import annotations

import base64
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from edge.cli import main
from edge.config import INSTANCE_TEST
from edge.mqtt_config import ConfigError, EdgeMqttConfig, instance_defaults
from edge.offline import COMPLETED, FAILED, EdgeFileReplay, InputLineError, read_simulator_line
from edge.tests import fixtures
from edge.tests.streams import message

TEST_TOPIC = "smart-hospital-test/v2/devices/MON-501/vitals"


def jsonl_line(topic: str, payload: bytes) -> bytes:
    """Ligne au format du simulateur (JsonlPublisher) : la charge utile est insérée telle quelle."""
    return b'{"topic":"' + topic.encode() + b'","qos":1,"retain":false,"payload":' + payload + b"}\n"


def read_jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_bytes().splitlines()]


class ReadLineTest(unittest.TestCase):
    def test_payload_is_extracted_byte_for_byte(self):
        for payload in (b'{"a":1}', b'{"schema_version":"2.0', b'\xff{"a":1}'):
            with self.subTest(payload=payload):
                self.assertEqual(read_simulator_line(jsonl_line(TEST_TOPIC, payload), 1),
                                 (TEST_TOPIC, 1, False, payload))

    def test_malformed_lines(self):
        # Une ligne privée de l'accolade finale de l'enveloppe n'est pas reconnaissable : la charge utile, insérée
        # telle quelle, peut elle-même être tronquée (S-01). Seules les formes indiscutables sont refusées.
        for line in (b"", b"{}\n", b'{"qos":1,"payload":{}}\n', b'not json,"payload":{}}\n',
                     b'{"topic":"t","payload":{"a":1}]\n'):
            with self.subTest(line=line):
                with self.assertRaises(InputLineError):
                    read_simulator_line(line, 7)


class OfflineReplayTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def config(self, **values) -> EdgeMqttConfig:
        base = dict(instance_defaults(INSTANCE_TEST), instance=INSTANCE_TEST, output_root=self.root / "edge",
                    batch_max=2)
        base.update(values)
        return EdgeMqttConfig(**base)

    def write_input(self, lines: list[bytes]) -> Path:
        path = self.root / "run.messages.jsonl"
        path.write_bytes(b"".join(lines))
        return path

    def test_same_outputs_as_a_mqtt_run(self):
        m = [message(s) for s in range(4)]
        payloads = [fixtures.payload(x) for x in m]
        lines = [jsonl_line(TEST_TOPIC, payloads[0]), jsonl_line(TEST_TOPIC, payloads[0]),     # doublon
                 jsonl_line(TEST_TOPIC, payloads[2]),                                         # trou (1)
                 jsonl_line(TEST_TOPIC, payloads[1][: len(payloads[1]) // 2]),                # JSON tronqué
                 jsonl_line("smart-hospital/v2/devices/MON-501/vitals", payloads[3])]         # topic de production
        path = self.write_input(lines)
        replay = EdgeFileReplay(self.config(), path, edge_run_id="r1")
        self.assertEqual(replay.run(), COMPLETED)
        d = self.root / "edge" / "r1"
        accepted, rejected, duplicates = (read_jsonl(d / f"{n}.jsonl") for n in ("accepted", "rejected", "duplicates"))
        self.assertEqual([r["reception_seq"] for r in accepted], [1, 3])
        self.assertEqual(accepted[1]["events"], ["sequence_gap"])
        self.assertEqual([r["duplicate_check"] for r in duplicates], ["identical_bytes"])
        self.assertEqual([r["rejection"]["reason"] for r in rejected], ["invalid_json", "invalid_topic"])
        for r in accepted + rejected + duplicates:
            self.assertEqual(r["mqtt"], {"qos": 1, "retain": False, "dup": None, "mid": None, "connection": None})
            self.assertEqual(r["edge_run_id"], "r1")
            self.assertEqual(r["record_version"], 1)
        truncated = rejected[0]
        self.assertEqual(base64.b64decode(truncated["payload_b64"]), payloads[1][: len(payloads[1]) // 2])
        self.assertEqual(truncated["payload_sha256"], hashlib.sha256(payloads[1][: len(payloads[1]) // 2]).hexdigest())
        manifest = json.loads((d / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual((manifest["status"], manifest["config"]["instance"], manifest["subscription"]),
                         (COMPLETED, INSTANCE_TEST, None))
        self.assertEqual(manifest["input"], {"type": "jsonl", "file": path.name,
                                             "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "lines": 5,
                                             "latency_meaningful": False})
        self.assertEqual(manifest["counters"]["receptions"],
                         {"read": 5, "processed": 5, "not_written": 0, "not_processed": 0})
        self.assertEqual(manifest["counters"]["outputs"], {"accepted": 2, "rejected": 2, "duplicates": 1})
        metrics = json.loads((d / "metrics.json").read_text(encoding="utf-8"))
        self.assertEqual(metrics["processor"]["received"], 5)

    def test_invalid_line_stops_the_replay(self):
        good = jsonl_line(TEST_TOPIC, fixtures.payload(message(0)))
        path = self.write_input([good, good, b"pas une ligne du simulateur\n", good])
        replay = EdgeFileReplay(self.config(), path, edge_run_id="r2")
        self.assertEqual(replay.run(), FAILED)
        manifest = json.loads((self.root / "edge" / "r2" / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["termination"]["reason"], "invalid_input_line")
        self.assertIn("ligne 3", manifest["termination"]["detail"])
        self.assertEqual(manifest["counters"]["receptions"]["processed"], 2)
        self.assertIsNone(manifest["input"]["lines"])

    def test_reserved_to_the_test_instance(self):
        path = self.write_input([])
        with self.assertRaisesRegex(ConfigError, "instance de test"):
            EdgeFileReplay(EdgeMqttConfig(output_root=self.root / "p"), path)
        with self.assertRaisesRegex(ConfigError, "introuvable"):
            EdgeFileReplay(self.config(), self.root / "absent.jsonl")

    def test_cli(self):
        path = self.write_input([jsonl_line(TEST_TOPIC, fixtures.payload(message(0)))])
        out = self.root / "cli"
        self.assertEqual(main(["--instance", "test", "--input-jsonl", str(path), "--output-root", str(out),
                               "--log-level", "ERROR"], env={}), 0)
        (run,) = out.iterdir()
        self.assertEqual(len(read_jsonl(run / "accepted.jsonl")), 1)
        self.assertEqual(main(["--instance", "test", "--input-jsonl", str(self.root / "absent.jsonl"),
                               "--output-root", str(out), "--log-level", "ERROR"], env={}), 2)
        self.assertEqual(len(list(out.iterdir())), 1)        # aucun répertoire créé pour une entrée absente


if __name__ == "__main__":
    unittest.main()
