"""Non-régression sur des sorties JSONL du simulateur, lues sans modification (cadrage J2.5.1, § 11).

Les fichiers ne sont pas versionnés : ils sont désignés par la variable d'environnement EDGE_JSONL_CORPUS
(chemins séparés par os.pathsep). Sans elle, le test est ignoré, avec la raison affichée.

Chaque ligne JSONL du simulateur vaut {"topic":…,"qos":…,"retain":…,"payload":<octets du message>}
(simulator/publisher.py, JsonlPublisher) : les octets du message sont extraits tels quels, entre « "payload": »
et l'accolade finale, puis soumis à l'Edge avec leur topic. Attendu pour un run à vitesse 1.0 (topics de
production) : 100 % acceptés, y compris les anomalies naturelles (null, RESP = 0, discordances, time_s = -1).

J2.5.1-B : le même corpus passe ensuite par EdgeProcessor, sans aucun doublon, trou, désordre ni collision. Puis
une copie perturbée de façon déterministe (graine fixe : pertes, copies, retards) est rejouée ; ses compteurs
sont comparés à un oracle simple et indépendant, calculé sur l'ordre d'arrivée. Le fichier n'est jamais modifié.
"""
from __future__ import annotations

import json
import os
import random
import sys
import time
import unittest
from collections import Counter
from pathlib import Path

from edge.checker import MessageChecker
from edge.models import DuplicateCheck, Status
from edge.processor import EdgeProcessor

CORPUS = [Path(p) for p in os.environ.get("EDGE_JSONL_CORPUS", "").split(os.pathsep) if p]
SKIP = "EDGE_JSONL_CORPUS non défini : aucun corpus JSONL du simulateur à rejouer"
PAYLOAD_KEY = b'"payload":'


def jsonl_messages(path: Path):
    """(numéro, topic, octets de la charge utile) de chaque ligne, sans décoder la ligne entière.

    L'en-tête écrit par JsonlPublisher ({"topic":…,"qos":…,"retain":…,) précède toujours la charge utile ; il est
    seul décodé. Une charge utile altérée par un scénario (JSON tronqué, octets non UTF-8, J2.5.2-B) est donc
    rendue intacte, alors que la ligne entière n'est plus un JSON valide.
    """
    with path.open("rb") as f:
        for number, line in enumerate(f, 1):
            line = line.rstrip(b"\n")
            cut = line.find(b"," + PAYLOAD_KEY)
            if cut < 0 or not line.endswith(b"}"):
                raise AssertionError(f"{path}:{number} : ligne JSONL inattendue")
            header = json.loads(line[:cut] + b"}")
            yield number, header["topic"], line[cut + 1 + len(PAYLOAD_KEY):-1]


class JsonlReaderTest(unittest.TestCase):
    """J2.5.2-B : une charge utile altérée (JSON tronqué, octets non UTF-8) est relue intacte, sans corpus."""

    def test_altered_payloads_are_read_as_raw_bytes(self):
        import tempfile
        lines = [b'{"topic":"smart-hospital-test/v2/devices/MON-501/vitals","qos":1,"retain":false,"payload":'
                 + payload + b"}\n" for payload in (b'{"schema_version":"2.0', b'\xff{"a":1}', b'{"a":"\xc3\xa9"}')]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "m.jsonl"
            path.write_bytes(b"".join(lines))
            read = list(jsonl_messages(path))
        self.assertEqual([p for _, _, p in read], [b'{"schema_version":"2.0', b'\xff{"a":1}', b'{"a":"\xc3\xa9"}'])
        self.assertEqual({t for _, t, _ in read}, {"smart-hospital-test/v2/devices/MON-501/vitals"})
        self.assertEqual([n for n, _, _ in read], [1, 2, 3])


@unittest.skipUnless(CORPUS, SKIP)
class JsonlReplayTest(unittest.TestCase):
    def test_simulator_corpus_is_fully_accepted(self):
        checker = MessageChecker()
        for path in CORPUS:
            with self.subTest(corpus=path.name):
                self.assertTrue(path.is_file(), path)
                total, reasons, kinds = 0, Counter(), Counter()
                natural = Counter()
                first_rejections = []
                for number, topic, payload in jsonl_messages(path):
                    total += 1
                    decision = checker.check(topic, payload)
                    if not decision.accepted:
                        reasons[decision.reason.value] += 1
                        if len(first_rejections) < 5:
                            first_rejections.append((number, decision.rejection))
                        continue
                    message = decision.message
                    kinds[message["source"]["kind"]] += 1
                    vitals = message["vitals"]
                    natural["null_values"] += sum(v is None for v in vitals.values())
                    natural["resp_zero"] += vitals["resp_rpm"] == 0
                    natural["time_s_negative"] += message["source"].get("time_s", 0) < 0
                    hr, pulse = vitals["hr_bpm"], vitals["pulse_bpm"]
                    natural["hr_pulse_gap_gt_20"] += hr is not None and pulse is not None and abs(hr - pulse) > 20
                sys.stderr.write(f"\n[EDGE] {path.name} : {json.dumps({'messages': total, 'accepted': sum(kinds.values()), 'rejected': dict(reasons), 'kinds': dict(kinds), 'natural_anomalies_accepted': dict(natural)}, ensure_ascii=False)}\n")
                self.assertGreater(total, 0)
                self.assertEqual(dict(reasons), {}, first_rejections)
                self.assertEqual(sum(kinds.values()), total)

    def test_processor_finds_no_anomaly_in_simulator_corpus(self):
        for path in CORPUS:
            with self.subTest(corpus=path.name):
                processor = EdgeProcessor()
                total, statuses = 0, Counter()
                start = time.perf_counter()
                for _, topic, payload in jsonl_messages(path):
                    total += 1
                    statuses[processor.process(topic, payload).status] += 1
                elapsed = time.perf_counter() - start
                c = processor.counters
                sys.stderr.write(f"\n[EDGE-B] {path.name} : {json.dumps({'messages': total, 'contexts': len(processor.sequences.contexts()), 'us_per_message': round(elapsed / total * 1e6, 1), 'counters': c.as_dict()}, ensure_ascii=False)}\n")
                self.assertEqual(statuses, Counter({Status.ACCEPTED: total}))
                self.assertEqual((c.duplicates, c.message_id_collisions, c.gaps_detected, c.out_of_order,
                                  c.rejected, processor.missing_count()), (0, 0, 0, 0, 0, 0))

    def test_processor_on_deterministically_perturbed_corpus(self):
        for path in CORPUS:
            with self.subTest(corpus=path.name):
                rng = random.Random(20261221)
                keyed, dropped, copies, delayed = [], 0, 0, 0
                for index, (_, topic, payload) in enumerate(jsonl_messages(path)):
                    draw = rng.random()
                    if draw < 0.002:
                        dropped += 1                                      # perte : jamais soumis
                        continue
                    key = float(index)
                    if draw < 0.004:
                        delayed += 1
                        key = index + rng.randint(60, 400) + 0.5          # retard : plusieurs ticks plus tard
                    keyed.append((key, topic, payload))
                    if 0.004 <= draw < 0.006:
                        copies += 1
                        keyed.append((index + rng.randint(1, 50) + 0.25, topic, payload))   # copie identique
                keyed.sort(key=lambda item: item[0])
                # Oracle indépendant : séquences arrivées par contexte, dans l'ordre d'arrivée.
                arrived, highest = {}, {}
                expected = Counter()
                for _, _, payload in keyed:
                    m = json.loads(payload)
                    ctx, s = (m["run_id"], m["device_id"]), m["sequence"]
                    seen = arrived.setdefault(ctx, set())
                    if s in seen:
                        expected["duplicates"] += 1
                        continue
                    expected["out_of_order"] += s < highest.get(ctx, -1)
                    seen.add(s)
                    highest[ctx] = max(highest.get(ctx, -1), s)
                expected_missing = sum(highest[ctx] + 1 - len(seen) for ctx, seen in arrived.items())
                processor = EdgeProcessor()
                for _, topic, payload in keyed:
                    processor.process(topic, payload)
                c = processor.counters
                sys.stderr.write(f"\n[EDGE-B perturbé] {path.name} : {json.dumps({'dropped': dropped, 'delayed': delayed, 'copies': copies, 'expected': dict(expected), 'expected_missing': expected_missing, 'counters': c.as_dict(), 'missing_now': processor.missing_count()}, ensure_ascii=False)}\n")
                self.assertGreater(min(dropped, delayed, copies), 0)
                self.assertEqual(c.duplicates, copies)
                self.assertEqual(c.duplicates, expected["duplicates"])
                self.assertEqual(c.duplicates_by_check[DuplicateCheck.IDENTICAL_BYTES], copies)
                self.assertEqual(c.out_of_order, expected["out_of_order"])
                self.assertEqual(processor.missing_count(), expected_missing)
                self.assertLessEqual(expected_missing, dropped)           # une perte finale n'est pas détectable
                self.assertEqual(c.accepted, len(keyed) - copies)
                self.assertEqual((c.rejected, c.message_id_collisions), (0, 0))
                self.assertEqual(c.received, c.accepted + c.duplicates)


if __name__ == "__main__":
    unittest.main()
