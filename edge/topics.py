"""Topics MQTT v2 et cohérence avec device_id (étapes E0 et E3, D72, D92, D172).

L'instance de production n'accepte que les topics smart-hospital/v2/devices/{device_id}/vitals (D92). Un topic de
test (smart-hospital-test/…, D69, D72, D146) présenté à l'instance de production est rejeté.

J2.5.2-C : l'instance de test (D70, point 4 ; D172) n'accepte, symétriquement, que les topics
smart-hospital-test/v2/devices/{device_id}/vitals. Un topic de production lui est rejeté. Aucun abonnement MQTT
n'est réalisé ici.
"""
from __future__ import annotations

import re

from edge.config import INSTANCE_PRODUCTION, PRODUCTION_TOPIC_ROOT, TEST_TOPIC_ROOT, TOPIC_VERSION_SEGMENT
from edge.models import EdgeRejection, Reason, Rejection, Stage

# Nom de topic (et non filtre) : le segment de l'appareil ne contient ni « / », ni joker MQTT, ni NUL.
_PRODUCTION_TOPIC = re.compile(
    rf"^{re.escape(PRODUCTION_TOPIC_ROOT)}/{TOPIC_VERSION_SEGMENT}/devices/(?P<device_id>[^/+#\x00]+)/vitals\Z")
_TEST_TOPIC = re.compile(
    rf"^{re.escape(TEST_TOPIC_ROOT)}/{TOPIC_VERSION_SEGMENT}/devices/(?P<device_id>[^/+#\x00]+)/vitals\Z")


def production_topic_device(topic: str) -> str:
    """Rend le device_id du topic de production, ou lève EdgeRejection(invalid_topic)."""
    match = _PRODUCTION_TOPIC.match(topic)
    if match:
        return match.group("device_id")
    if topic.split("/", 1)[0] == TEST_TOPIC_ROOT:
        detail = (f"topic de test {topic!r} présenté à l'instance de production : la racine {TEST_TOPIC_ROOT}/ "
                  "n'est jamais acceptée en production (D72, D146)")
    else:
        detail = (f"topic {topic!r} différent du motif de production "
                  f"{PRODUCTION_TOPIC_ROOT}/{TOPIC_VERSION_SEGMENT}/devices/{{device_id}}/vitals (D92)")
    raise EdgeRejection(Rejection(Reason.INVALID_TOPIC, Stage.TOPIC, detail))


def _test_topic_device(topic: str) -> str:
    """Instance de test : rend le device_id du topic de test, ou lève EdgeRejection(invalid_topic)."""
    match = _TEST_TOPIC.match(topic)
    if match:
        return match.group("device_id")
    if topic.split("/", 1)[0] == PRODUCTION_TOPIC_ROOT:
        detail = (f"topic de production {topic!r} présenté à l'instance de test : la racine {PRODUCTION_TOPIC_ROOT}/ "
                  "n'est jamais traitée par l'instance de test (D70, point 4 ; D172)")
    else:
        detail = (f"topic {topic!r} différent du motif de test "
                  f"{TEST_TOPIC_ROOT}/{TOPIC_VERSION_SEGMENT}/devices/{{device_id}}/vitals (D146, D172)")
    raise EdgeRejection(Rejection(Reason.INVALID_TOPIC, Stage.TOPIC, detail))


def instance_topic_device(topic: str, instance: str = INSTANCE_PRODUCTION) -> str:
    """Contrôle E0 selon l'instance : topic de production (inchangé, D92) ou topic de test (D172)."""
    if instance == INSTANCE_PRODUCTION:
        return production_topic_device(topic)
    return _test_topic_device(topic)


def check_topic_device(topic_device: str, message: dict) -> None:
    """Lève EdgeRejection(topic_device_mismatch) si le device_id du message diffère de celui du topic."""
    device_id = message.get("device_id")
    if device_id != topic_device:
        raise EdgeRejection(Rejection(Reason.TOPIC_DEVICE_MISMATCH, Stage.CONSISTENCY,
                                      f"device_id du message {device_id!r} différent de celui du topic "
                                      f"{topic_device!r}", "device_id"))
