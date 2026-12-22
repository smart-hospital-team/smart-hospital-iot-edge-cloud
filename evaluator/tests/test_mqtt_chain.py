"""Chaîne réelle sur le broker Mosquitto : simulateur, instance de test de l'Edge, évaluateur (J2.5.2-C).

DÉSACTIVÉ PAR DÉFAUT (D75). Activation, broker déjà démarré (il n'est ni arrêté ni redémarré ici) :

    SMART_HOSPITAL_MQTT_IT=1 .venv/Scripts/python -m unittest evaluator.tests.test_mqtt_chain -v

Déroulement :
1. une instance de **production** et une instance de **test** de l'Edge démarrent (sous-processus, identifiants
   clients uniques, sessions purgées à la fin), ainsi qu'un abonné de contrôle sur `smart-hospital/#` ;
2. six runs avec scénario sont publiés **en parallèle** à la vitesse 10 (racine de test, D146) : les six
   scénarios techniques (sc-technique.json), les neuf variantes d'altération, les effets combinés, un run
   Replay si `data/raw/bidmc/Numerics.csv` est présent, et, depuis J2.5.2-D, les trois scénarios de données
   (sc-donnees.json) et leur combinaison avec des anomalies techniques (c-data-combined.json) ;
3. l'instance de test est arrêtée quand elle a reçu toutes les publications, puis l'instance de production ;
4. chaque run est évalué sur les sorties de l'instance de test ; la production ne doit avoir rien reçu.

Hors couverture : coupure réseau, reconnexion et redémarrage du broker pendant un scénario.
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
from pathlib import Path

from evaluator.tests import chain

ENABLED = os.environ.get("SMART_HOSPITAL_MQTT_IT") == "1"
SKIP = "tests d'intégration MQTT désactivés : définir SMART_HOSPITAL_MQTT_IT=1 (broker déjà démarré)"
HOST, PORT = "127.0.0.1", 1883
FLAGS = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
STOP = signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGINT


def mqtt_client(client_id: str, clean_session: bool = True):
    import paho.mqtt.client as mqtt
    return mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=client_id,
                       protocol=mqtt.MQTTv311, clean_session=clean_session)


def purge_session(client_id: str) -> None:
    """Supprime la session persistante d'un client de test et les messages qu'elle retient."""
    c = mqtt_client(client_id)
    c.connect(HOST, PORT, 10)
    c.loop_start()
    time.sleep(0.2)
    c.disconnect()
    c.loop_stop()


def setUpModule():
    if not ENABLED:
        return
    probe = mqtt_client(f"eval-it-probe-{uuid.uuid4().hex[:8]}")
    try:
        probe.connect(HOST, PORT, 10)
    except OSError as exc:
        raise RuntimeError(f"SMART_HOSPITAL_MQTT_IT=1 mais Mosquitto est INACCESSIBLE sur {HOST}:{PORT} "
                           f"({exc})") from exc
    probe.disconnect()


def report(name, data):
    sys.stderr.write(f"\n[EVAL-IT] {name} : {json.dumps(data, ensure_ascii=False, sort_keys=True)}\n")


def wait_for(predicate, timeout: float, step: float = 0.1) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(step)
    return predicate()


class ControlSubscriber:
    """Abonné de contrôle : compte tout ce qui arrive sur un filtre (ici, la racine de production)."""

    def __init__(self, topic_filter: str):
        self.messages: list[str] = []
        self.ready = threading.Event()
        self.client = mqtt_client(f"eval-it-control-{uuid.uuid4().hex[:8]}")
        self.client.on_connect = lambda c, u, f, rc, p=None: c.subscribe(topic_filter, qos=1)
        self.client.on_subscribe = lambda *a: self.ready.set()
        self.client.on_message = lambda c, u, msg: self.messages.append(msg.topic)
        self.client.connect(HOST, PORT, 30)
        self.client.loop_start()

    def close(self):
        self.client.disconnect()
        self.client.loop_stop()


class EdgeProcess:
    def __init__(self, test_case: unittest.TestCase, instance: str, output_root: Path):
        self.client_id = f"eval-it-edge-{instance}-{uuid.uuid4().hex[:10]}"
        test_case.addCleanup(purge_session, self.client_id)
        self.output_root = output_root
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "edge", "--instance", instance, "--client-id", self.client_id, "--output-root",
             str(output_root), "--connect-timeout", "10"], cwd=chain.PROJECT_ROOT, env=chain.ENV,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace",
            creationflags=FLAGS)
        test_case.addCleanup(lambda: self.proc.poll() is None and self.proc.kill())
        self.log: list[str] = []
        threading.Thread(target=lambda: self.log.extend(self.proc.stderr), daemon=True).start()

    def ready(self) -> bool:
        return any("(QoS 1)" in x for x in self.log)

    @property
    def directory(self) -> Path:
        (directory,) = self.output_root.iterdir()
        return directory

    def lines(self) -> int:
        total = 0
        for name in ("accepted", "rejected", "duplicates"):
            path = self.directory / f"{name}.jsonl"
            if path.exists():
                total += path.read_bytes().count(b"\n")
        return total

    def stop(self) -> int:
        self.proc.send_signal(STOP)
        self.proc.wait(timeout=60)
        return self.proc.returncode


@unittest.skipUnless(ENABLED, SKIP)
class MqttChainTest(unittest.TestCase):
    def test_scenarios_on_the_real_broker(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        production = EdgeProcess(self, "production", root / "edge-production")
        test = EdgeProcess(self, "test", root / "edge-test")
        control = ControlSubscriber("smart-hospital/#")
        self.addCleanup(control.close)
        self.assertTrue(wait_for(lambda: production.ready() and test.ready() and control.ready.is_set(), 20),
                        "".join(production.log + test.log))

        runs = {"sc-technique": (chain.REFERENCE_SCENARIOS / "sc-technique.json", chain.SYNTHETIC_3),
                "c-variants": (chain.SCENARIOS / "c-variants.json",
                               ["--mode", "synthetic", "--synthetic-patients", "1", "--synthetic-seed", "42"]),
                "c-combined": (chain.SCENARIOS / "c-combined.json", chain.SYNTHETIC_3),
                "sc-donnees": (chain.REFERENCE_SCENARIOS / "sc-donnees.json", chain.SYNTHETIC_3),
                "c-data-combined": (chain.SCENARIOS / "c-data-combined.json", chain.SYNTHETIC_3)}
        if chain.NUMERICS.is_file():
            runs["c-replay"] = (chain.SCENARIOS / "c-replay.json", ["--mode", "replay", "--replay-patients", "3"])
        t0 = time.monotonic()
        procs = {}
        for name, (scenario, options) in runs.items():
            procs[name] = subprocess.Popen(
                [sys.executable, "-m", "simulator", *options, "--output-mode", "mqtt", "--speed", "10",
                 "--runs-dir", str(root / "runs" / name), "--scenario", str(scenario), "--log-level", "WARNING"],
                cwd=chain.PROJECT_ROOT, env=chain.ENV, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                encoding="utf-8", errors="replace")
            self.addCleanup(lambda p=procs[name]: p.poll() is None and p.kill())
        outputs = {name: p.communicate(timeout=300)[0] for name, p in procs.items()}
        simulator_s = round(time.monotonic() - t0, 1)
        sims = {}
        for name, p in procs.items():
            self.assertEqual(p.returncode, 0, outputs[name][-2000:])
            runs_dir = root / "runs" / name
            (gt,) = runs_dir.glob("*.scenario.json")
            manifest = json.loads((runs_dir / gt.name.replace(".scenario.json", ".json")).read_text(encoding="utf-8"))
            self.assertEqual(manifest["status"], "completed")
            self.assertEqual((manifest["isolation"]["topic_root"], manifest["stats"]["messages_pending"]),
                             ("smart-hospital-test", 0))
            sims[name] = (gt, manifest)
        published = sum(m["stats"]["messages_published"] for _, m in sims.values())
        self.assertTrue(wait_for(lambda: test.lines() >= published, 60), (test.lines(), published))
        time.sleep(1.5)                                     # renvois ou copies tardifs éventuels
        self.assertEqual(test.stop(), 0, "".join(test.log)[-3000:])
        self.assertEqual(production.stop(), 0, "".join(production.log)[-3000:])

        # Isolation : rien sur la racine de production, rien dans l'instance de production.
        self.assertEqual(control.messages, [])
        self.assertEqual(production.lines(), 0)
        production_manifest = json.loads((production.directory / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(production_manifest["counters"]["receptions"]["received"], 0)
        test_manifest = json.loads((test.directory / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual((test_manifest["status"], test_manifest["config"]["instance"]), ("completed", "test"))
        metrics = json.loads((test.directory / "metrics.json").read_text(encoding="utf-8"))
        self.assertEqual(metrics["acks"]["pending"], 0)

        results = {}
        for name, (gt, manifest) in sims.items():
            code, evaluation, line = chain.evaluate(gt, test.directory, root / f"{name}.evaluation.json")
            with self.subTest(run=name):
                self.assertEqual((code, evaluation["verdict"], evaluation["evaluation_status"]),
                                 (0, "passed", "complete"), line)
            results[name] = {"run_id": manifest["run_id"], "published": manifest["stats"]["messages_published"],
                             "acknowledged": manifest["stats"]["messages_acknowledged"],
                             "summary": evaluation["summary"]["by_verdict"],
                             "run_checks": evaluation["summary"]["run_checks"],
                             "data_events": evaluation["summary"]["data_events"],
                             "information": evaluation["information"],
                             "held_messages": evaluation["measures"]["held_messages"],
                             "latency_baseline_ms": evaluation["measures"]["latency_baseline_ms"],
                             "evaluator": evaluation["performance"]}
        report("chaîne MQTT réelle", {
            "simulators_s": simulator_s, "published_total": published,
            "edge_test": {"receptions": metrics["receptions"], "acks": metrics["acks"], "mqtt": metrics["mqtt"],
                          "outputs": metrics["outputs"]["lines"],
                          "peak_rss_bytes": metrics["process"]["peak_rss_bytes"],
                          "latency_sent_to_received_ms": metrics["latency_sent_to_received_ms"]},
            "production": {"control_subscriber": len(control.messages), "edge_lines": production.lines()},
            "runs": results})


if __name__ == "__main__":
    unittest.main()
