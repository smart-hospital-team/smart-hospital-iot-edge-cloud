"""Références de non-régression du Replay V1 (D83) : empreintes stricte et normalisée.

Les valeurs attendues sont dans tests/reference/replay_v1_fingerprints.json, relevées sur le
commit bb769f8. Elles ne sont jamais remplacées pour faire passer un test : un écart est un
défaut à analyser. Méthode documentée dans le fichier de référence et dans docs/J2.4_PLAN_DE_TEST.md, § 2.1.
"""
from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
import uuid
from datetime import timedelta
from pathlib import Path

import support
from simulator.cli import EXIT_OK, main
from simulator.contract import NAMESPACE_MESSAGE_ID, parse_utc_ms
from simulator.reference import load_assignments, resolve
from simulator.replay import ReplayRunner
from simulator.source import sha256_file

REFERENCE_FILE = Path(__file__).resolve().parent / "reference" / "replay_v1_fingerprints.json"
REFERENCE_V2_FILE = Path(__file__).resolve().parent / "reference" / "replay_v2_fingerprints.json"
NORMALIZED_DROPPED = ("message_id", "run_id", "event_time", "sent_time")


def strict_fingerprint(messages: list[tuple[str, bytes]]) -> str:
    """SHA-256 de topic + "\\n" + octets exacts + "\\n", dans l'ordre de publication."""
    h = hashlib.sha256()
    for topic, payload in messages:
        h.update(topic.encode("utf-8") + b"\n" + payload + b"\n")
    return h.hexdigest()


def normalized_fingerprint(messages: list[tuple[str, bytes]], replay_start, topic_version: str = "v1") -> str:
    """Invariants vérifiés, puis champs variables retirés (ou relativisés pour event_time).

    topic_version : segment de version attendu dans les topics ("v1" pour les références V1,
    "v2" pour les références 2.0.0). Le reste de la méthode est identique pour les deux versions.
    """
    h = hashlib.sha256()
    run_ids, first_event = set(), None
    for topic, payload in messages:
        m = json.loads(payload)
        run_ids.add(m["run_id"])
        expected = str(uuid.uuid5(NAMESPACE_MESSAGE_ID, f'{m["run_id"]}:{m["device_id"]}:{m["sequence"]}'))
        if m["message_id"] != expected:
            raise AssertionError(f"D42 violé : {m['message_id']} != {expected}")
        if not topic.endswith(f'/{topic_version}/devices/{m["device_id"]}/vitals'):
            raise AssertionError(f"topic incohérent avec device_id : {topic}")
        et = parse_utc_ms(m["event_time"])
        first_event = et if first_event is None else min(first_event, et)
        n = {k: v for k, v in m.items() if k not in NORMALIZED_DROPPED}
        n["event_offset_ms"] = (et - replay_start) // timedelta(milliseconds=1)
        h.update(topic.encode("utf-8") + b"\n"
                 + json.dumps(n, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8") + b"\n")
    if len(run_ids) != 1:
        raise AssertionError(f"plusieurs run_id : {run_ids}")
    if first_event != replay_start:
        raise AssertionError(f"origine de event_time {first_event} différente de replay_start {replay_start}")
    return h.hexdigest()


def as_v1(messages: list[tuple[str, bytes]]) -> list[tuple[str, bytes]]:
    """Représentation V1 des messages publiés (D95).

    Depuis J2.4.1-A, le simulateur n'émet que du 2.0.0 (D89) : chaque message est d'abord vérifié
    (version 2.0.0, Replay, tick == sequence == sample_index en passage unique), puis projeté par
    support.project_v1. Les empreintes V1 de référence s'appliquent alors sans changement.
    Avant la migration (2026-12-20), cette fonction exigeait une sortie V1 et la laissait intacte :
    les cinq empreintes ont été reproduites ainsi sur le code non modifié.
    """
    out = []
    for topic, payload in messages:
        m = json.loads(payload)
        if m["schema_version"] != "2.0.0":
            raise AssertionError(f"sortie inattendue : le simulateur doit émettre le contrat 2.0.0 ({m['schema_version']})")
        if not m["simulation"]["tick"] == m["sequence"] == m["source"]["sample_index"]:
            raise AssertionError("passage unique : tick, sequence et sample_index doivent être égaux")
        out.append(support.project_v1(topic, payload))
    return out


def jsonl_messages(path: Path) -> list[tuple[str, bytes]]:
    """Relit une sortie JSONL en conservant les octets exacts du payload."""
    out = []
    for line in path.read_bytes().splitlines():
        prefix, sep, rest = line.partition(b',"payload":')
        if not sep or not rest.endswith(b"}"):
            raise AssertionError(f"ligne JSONL inattendue : {line[:80]!r}")
        env = json.loads(prefix + b"}")
        if (env["qos"], env["retain"]) != (1, False):
            raise AssertionError(f"QoS ou retain inattendus : {env}")
        out.append((env["topic"], rest[:-1]))
    return out


class _ReferenceCase:
    """Mixin : rejeu en passage unique, comparé à un fichier de références (une classe de test par contrat)."""
    REF_FILE: Path
    TOPIC_VERSION: str

    @staticmethod
    def convert(messages: list[tuple[str, bytes]]) -> list[tuple[str, bytes]]:
        raise NotImplementedError

    @classmethod
    def setUpClass(cls):
        cls.ref = json.loads(cls.REF_FILE.read_text(encoding="utf-8"))
        cls.expected = cls.ref["fingerprints"]
        actual_sha = sha256_file(support.NUMERICS_CSV)
        if actual_sha != cls.ref["source"]["sha256"]:
            raise AssertionError(f"source différente de celle des références ({actual_sha}) : références inapplicables")
        cls.rec = support.recordings()
        cls.assign = resolve(cls.rec, load_assignments(support.REFERENCE_DIR))

    def run_in_memory(self, speed: float):
        pub = support.RecordingPublisher()
        runner = ReplayRunner(self.rec, self.assign, pub, support.audited_integrity(), speed=speed,
                              test_mode=speed != 1.0, clock=support.FakeClock(),
                              run_id_factory=lambda: self.ref["conditions"]["run_id"])
        manifest = runner.run()
        self.assertEqual(manifest.status, "completed")
        self.assertTrue(all(q == 1 and r is False for _, _, q, r in pub.messages))   # D31
        messages = [(t, p) for t, p, _, _ in pub.messages]
        self.assertEqual(len(messages), self.ref["messages_per_run"])
        return self.convert(messages), manifest.replay_start

    def test_reference_file_is_complete(self):
        self.assertEqual(self.ref["conditions"]["run_id"], support.EXAMPLE_RUN_ID)
        self.assertEqual(set(self.expected), {"strict_speed_1", "strict_speed_10", "normalized_speed_1",
                                              "normalized_speed_10", "normalized_cli_speed_1000"})
        self.assertTrue(all(len(v) == 64 and int(v, 16) >= 0 for v in self.expected.values()))

    def test_speed_1_strict_and_normalized(self):
        messages, replay_start = self.run_in_memory(1.0)
        self.assertEqual(strict_fingerprint(messages), self.expected["strict_speed_1"])
        self.assertEqual(normalized_fingerprint(messages, replay_start, self.TOPIC_VERSION),
                         self.expected["normalized_speed_1"])

    def test_speed_10_strict_and_normalized(self):
        messages, replay_start = self.run_in_memory(10.0)
        self.assertEqual(strict_fingerprint(messages), self.expected["strict_speed_10"])
        self.assertEqual(normalized_fingerprint(messages, replay_start, self.TOPIC_VERSION),
                         self.expected["normalized_speed_10"])

    def test_real_cli_run_normalized(self):
        """Run réel (horloge réelle, run_id aléatoire) : seule l'empreinte normalisée est stable."""
        with tempfile.TemporaryDirectory() as tmp:
            runs = Path(tmp) / "runs"
            self.assertEqual(main(["--runs-dir", str(runs), "--speed", "1000", "--log-level", "ERROR"]), EXIT_OK)
            (manifest_path,) = list(runs.glob("*.json"))
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            messages = self.convert(jsonl_messages(runs / f"{manifest['run_id']}.messages.jsonl"))
        self.assertEqual(len(messages), self.ref["messages_per_run"])
        self.assertEqual(normalized_fingerprint(messages, parse_utc_ms(manifest["replay_start"]), self.TOPIC_VERSION),
                         self.expected["normalized_cli_speed_1000"])


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class ReplayV1ReferenceTest(_ReferenceCase, unittest.TestCase):
    """Références de D83 (commit bb769f8), retrouvées par projection des messages 2.0.0 (D95)."""
    REF_FILE, TOPIC_VERSION = REFERENCE_FILE, "v1"
    convert = staticmethod(as_v1)

    def test_reference_commit(self):
        self.assertEqual((self.ref["commit"], self.ref["contract_version"]), ("bb769f8", "1.0.0"))


def as_v2(messages: list[tuple[str, bytes]]) -> list[tuple[str, bytes]]:
    """Messages 2.0.0 tels que publiés : aucune transformation, version vérifiée."""
    for _, payload in messages:
        if json.loads(payload)["schema_version"] != "2.0.0":
            raise AssertionError("sortie inattendue : le simulateur doit émettre le contrat 2.0.0")
    return messages


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class ReplayV2ReferenceTest(_ReferenceCase, unittest.TestCase):
    """Références 2.0.0 ajoutées le 2026-12-20 (D95) : elles figent la sortie d'un passage unique."""
    REF_FILE, TOPIC_VERSION = REFERENCE_V2_FILE, "v2"
    convert = staticmethod(as_v2)

    def test_reference_contract(self):
        self.assertEqual((self.ref["contract_version"], self.ref["base_commit"]), ("2.0.0", "bb769f8"))

    def test_v2_references_differ_from_v1(self):
        """Les deux fichiers coexistent : aucune référence V1 n'a été remplacée."""
        v1 = json.loads(REFERENCE_FILE.read_text(encoding="utf-8"))["fingerprints"]
        self.assertEqual(set(v1), set(self.expected))
        self.assertTrue(set(v1.values()).isdisjoint(self.expected.values()))


if __name__ == "__main__":
    unittest.main()
