"""Bout en bout : simulateur réel (vitesse 1.0) → Mosquitto réel → Edge (CLI) → JSONL (J2.5.1-C).

DÉSACTIVÉ PAR DÉFAUT (environ 9 minutes). Activation, broker déjà démarré :

    SMART_HOSPITAL_MQTT_IT=1 SMART_HOSPITAL_EDGE_E2E=1 .venv/Scripts/python -m unittest edge.tests.test_mqtt_e2e -v

Deux runs du simulateur, non modifié, sont lancés en même temps sur les topics de production : Replay complet
(53 patients, 25 493 messages) et Hybrid (53 + 7 patients, graine 42, 28 860 messages). L'Edge tourne dans son
propre processus (python -m edge), ce qui donne sa mémoire réelle (metrics.json), et il est arrêté par un vrai
signal. Le simulateur a besoin de data/raw/bidmc/Numerics.csv (non versionné).
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from collections import Counter, defaultdict
from pathlib import Path

from edge.config import PROJECT_ROOT
from edge.tests.test_mqtt_integration import ENABLED, purge_session, report, wait_for

E2E = ENABLED and os.environ.get("SMART_HOSPITAL_EDGE_E2E") == "1"
SOURCE = PROJECT_ROOT / "data" / "raw" / "bidmc" / "Numerics.csv"


class LineCounter:
    """Compte les lignes d'un fichier JSONL qui grandit, en ne relisant que les octets nouveaux."""

    def __init__(self, path):
        self.path, self.offset, self.count = path, 0, 0

    def update(self):
        if self.path.exists():
            with open(self.path, "rb") as f:
                f.seek(self.offset)
                data = f.read()
            self.offset += len(data)
            self.count += data.count(b"\n")
        return self.count


@unittest.skipUnless(E2E and SOURCE.is_file(),
                     "bout en bout désactivé : SMART_HOSPITAL_MQTT_IT=1 et SMART_HOSPITAL_EDGE_E2E=1 requis, "
                     "avec data/raw/bidmc/Numerics.csv")
class EndToEndTest(unittest.TestCase):
    def test_replay_and_hybrid_at_speed_1(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        client_id = f"edge-e2e-{uuid.uuid4().hex[:10]}"
        self.addCleanup(purge_session, client_id)
        env = dict(os.environ, PYTHONIOENCODING="utf-8")
        flags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
        edge = subprocess.Popen([sys.executable, "-m", "edge", "--client-id", client_id, "--output-root",
                                 str(root / "edge"), "--connect-timeout", "10"], cwd=PROJECT_ROOT,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8",
                                errors="replace", creationflags=flags, env=env)
        self.addCleanup(lambda: edge.poll() is None and edge.kill())
        log_lines = []
        threading.Thread(target=lambda: log_lines.extend(edge.stderr), daemon=True).start()
        self.assertTrue(wait_for(lambda: any("(QoS 1)" in x for x in log_lines), timeout=20), "".join(log_lines))
        run_dir = next((root / "edge").iterdir())
        sims = {}
        t0 = time.monotonic()
        for name, extra in (("replay", ["--mode", "replay"]),
                            ("hybrid", ["--mode", "hybrid", "--synthetic-patients", "7", "--synthetic-seed", "42"])):
            runs = root / f"sim_{name}"
            sims[name] = (runs, subprocess.Popen(
                [sys.executable, "-m", "simulator", *extra, "--output-mode", "mqtt", "--speed", "1.0",
                 "--runs-dir", str(runs)], cwd=PROJECT_ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, encoding="utf-8", errors="replace", env=env))
        for name, (_, proc) in sims.items():
            self.addCleanup(lambda p=proc: p.poll() is None and p.kill())
        outputs = {name: proc.communicate(timeout=900)[0] for name, (_, proc) in sims.items()}
        sim_seconds = time.monotonic() - t0
        manifests = {}
        for name, (runs, proc) in sims.items():
            self.assertEqual(proc.returncode, 0, outputs[name][-3000:])
            manifests[name] = json.loads(next(runs.glob("*.json")).read_text(encoding="utf-8"))
            self.assertEqual(manifests[name]["status"], "completed")
        published = {m["run_id"]: m["stats"]["messages_published"] for m in manifests.values()}
        self.assertEqual(sorted(published.values()), [25_493, 28_860])
        accepted_lines = LineCounter(run_dir / "accepted.jsonl")
        self.assertTrue(wait_for(lambda: accepted_lines.update() >= sum(published.values()), timeout=120))
        edge.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGINT)
        edge.wait(timeout=60)
        self.assertEqual(edge.returncode, 0, "".join(log_lines)[-3000:])

        per_run, per_device = Counter(), defaultdict(Counter)
        sequences = defaultdict(set)
        with open(run_dir / "accepted.jsonl", "rb") as f:
            for line in f:
                r = json.loads(line)
                per_run[r["run_id"]] += 1
                per_device[r["run_id"]][r["device_id"]] += 1
                sequences[(r["run_id"], r["device_id"])].add(r["sequence"])
        self.assertEqual(dict(per_run), published)
        for m in manifests.values():
            self.assertEqual(dict(per_device[m["run_id"]]), m["stats"]["messages_published_per_device"])
        self.assertTrue(all(s == set(range(len(s))) for s in sequences.values()))     # aucune séquence manquante
        metrics = json.loads((run_dir / "metrics.json").read_text(encoding="utf-8"))
        manifest = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["status"], "completed")
        self.assertEqual(metrics["outputs"]["lines"]["rejected"], 0)
        self.assertEqual(metrics["processor"]["open_missing_sequences"], 0)
        self.assertEqual(metrics["acks"]["pending"], 0)
        dups = metrics["outputs"]["lines"]["duplicates"]
        sim_mqtt = {name: m["stats"]["mqtt"] for name, m in manifests.items()}
        if all(s["disconnections"] == 0 for s in sim_mqtt.values()) and metrics["mqtt"]["reconnections"] == 0:
            self.assertEqual(dups, 0)
        report("bout en bout vitesse 1.0", {
            "simulator_seconds": round(sim_seconds, 1), "published": published, "edge_duplicates": dups,
            "edge_receptions": metrics["receptions"], "edge_acks": metrics["acks"], "edge_mqtt": metrics["mqtt"],
            "latency_sent_to_received_ms": metrics["latency_sent_to_received_ms"],
            "timings_ms": metrics["timings_ms"], "batch_size": metrics["batch_size"],
            "edge_peak_rss_bytes": metrics["process"]["peak_rss_bytes"], "outputs": metrics["outputs"],
            "simulator_mqtt": sim_mqtt,
            "simulator_sent_minus_event_ms": {n: m["stats"]["sent_minus_event_ms"] for n, m in manifests.items()}})


if __name__ == "__main__":
    unittest.main()
