"""Instance de test de l'Edge sur le broker Mosquitto réel (J2.5.2-C, D172).

DÉSACTIVÉ PAR DÉFAUT (D75). Activation, broker déjà démarré (il n'est ni arrêté ni redémarré ici) :

    SMART_HOSPITAL_MQTT_IT=1 .venv/Scripts/python -m unittest edge.tests.test_mqtt_test_instance -v

Une instance de production et une instance de test tournent en même temps, avec des identifiants clients uniques,
purgés à la fin. Des messages sont publiés sur les deux racines : chaque instance ne reçoit que les siens.
"""
from __future__ import annotations

import json
import tempfile
import unittest
import uuid
from pathlib import Path

from edge.config import INSTANCE_PRODUCTION, INSTANCE_TEST
from edge.mqtt_config import PRODUCTION_SUBSCRIPTION, TEST_SUBSCRIPTION, EdgeMqttConfig, instance_defaults
from edge.subscriber import COMPLETED, EdgeSubscriber
from edge.tests import fixtures
from edge.tests.streams import message
from edge.tests.test_mqtt_integration import ENABLED, SKIP, Publisher, purge_session, report, wait_for
from edge.tests.test_mqtt_integration import setUpModule as _probe_broker

setUpModule = _probe_broker


def lines(sub: EdgeSubscriber, name: str) -> list[dict]:
    return [json.loads(x) for x in (sub.directory / f"{name}.jsonl").read_bytes().splitlines()]


@unittest.skipUnless(ENABLED, SKIP)
class TestInstanceIsolationTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.pub = Publisher()
        self.addCleanup(self.pub.close)

    def start(self, instance: str) -> EdgeSubscriber:
        client_id = f"edge-it-{instance}-{uuid.uuid4().hex[:10]}"
        self.addCleanup(purge_session, client_id)
        config = EdgeMqttConfig(instance=instance, subscription=instance_defaults(instance)["subscription"],
                                client_id=client_id, output_root=Path(self.tmp.name) / instance, connect_timeout_s=10,
                                reconnect_min_delay_s=1, reconnect_max_delay_s=2, kafka_enabled=False)
        sub = EdgeSubscriber(config)
        self.addCleanup(sub.close)
        sub.start()
        self.assertTrue(sub.wait_ready(10), f"instance {instance} non abonnée en 10 s")
        return sub

    def test_each_instance_receives_only_its_own_root(self):
        production, test = self.start(INSTANCE_PRODUCTION), self.start(INSTANCE_TEST)
        test_run, production_run = str(uuid.uuid4()), str(uuid.uuid4())
        for s in range(5):
            m = message(s, run_id=test_run)
            self.pub.publish(f"smart-hospital-test/v2/devices/{m['device_id']}/vitals", fixtures.payload(m))
        for s in range(3):
            self.pub.message(message(s, run_id=production_run))
        self.assertTrue(wait_for(lambda: test.receptions["processed"] >= 5 and production.receptions["processed"] >= 3))
        wait_for(lambda: False, timeout=1.0)          # aucune réception tardive attendue
        for sub in (production, test):
            sub.request_stop("test")
            self.assertEqual(sub.close(), COMPLETED)
        accepted_test, accepted_production = lines(test, "accepted"), lines(production, "accepted")
        # Le broker est partagé : seuls les messages de ces deux runs sont comptés ; l'isolation porte sur les racines.
        self.assertEqual([r["sequence"] for r in accepted_test if r["run_id"] == test_run], list(range(5)))
        self.assertEqual([r for r in accepted_test if r["run_id"] == production_run], [])
        self.assertEqual({r["topic"].split("/")[0] for r in accepted_test}, {"smart-hospital-test"})
        self.assertEqual([r["sequence"] for r in accepted_production if r["run_id"] == production_run], [0, 1, 2])
        self.assertEqual([r for r in accepted_production if r["run_id"] == test_run], [])
        self.assertEqual({r["topic"].split("/")[0] for r in accepted_production}, {"smart-hospital"})
        for sub, subscription, instance in ((test, TEST_SUBSCRIPTION, INSTANCE_TEST),
                                            (production, PRODUCTION_SUBSCRIPTION, INSTANCE_PRODUCTION)):
            manifest = json.loads((sub.directory / "manifest.json").read_text(encoding="utf-8"))
            self.assertEqual((manifest["subscription"], manifest["config"]["instance"]), (subscription, instance))
            self.assertEqual([r for r in lines(sub, "rejected") + lines(sub, "duplicates")
                              if r["run_id"] in (test_run, production_run)], [])
            metrics = json.loads((sub.directory / "metrics.json").read_text(encoding="utf-8"))
            self.assertEqual(metrics["acks"]["pending"], 0)
            self.assertEqual(metrics["mqtt"]["granted_qos"], 1)
        report("instances production et test", {"test_received": test.receptions["received"],
                                                "production_received": production.receptions["received"]})


if __name__ == "__main__":
    unittest.main()
