"""Faux client paho pour les tests sans réseau de l'abonné (J2.5.1-C).

Il reproduit la surface utilisée par EdgeSubscriber. Le test déclenche lui-même les callbacks (connexion,
abonnement, messages, coupure), et chaque appel est enregistré dans `events`, partagé avec le test, pour vérifier
l'ordre écriture → fsync → accusé.
"""
from __future__ import annotations

import threading
from types import SimpleNamespace


class Code(int):
    """Code de retour ou de raison minimal (is_failure, value), comme ReasonCode de paho."""

    @property
    def value(self):
        return int(self)

    @property
    def is_failure(self):
        return int(self) >= 0x80


class FakeClient:
    def __init__(self, events: list):
        self.events = events
        self.acks: list[tuple[int, int]] = []
        self.subscriptions: list[tuple[str, int]] = []
        self.connected_to = None
        self.loop_running = False
        self.disconnected = False
        self.lock = threading.Lock()

    # Surface paho utilisée par EdgeSubscriber.
    def reconnect_delay_set(self, min_delay, max_delay):
        self.reconnect_delays = (min_delay, max_delay)

    def username_pw_set(self, username, password):
        self.credentials = (username, password)

    def connect_async(self, host, port, keepalive):
        self.connected_to = (host, port, keepalive)

    def loop_start(self):
        self.loop_running = True

    def loop_stop(self):
        self.loop_running = False
        self.events.append(("loop_stop",))

    def subscribe(self, topic, qos):
        self.subscriptions.append((topic, qos))
        return (0, len(self.subscriptions))

    def ack(self, mid, qos):
        with self.lock:
            self.acks.append((mid, qos))
        self.events.append(("ack", mid))
        return 0

    def disconnect(self):
        self.disconnected = True
        self.events.append(("disconnect",))
        return 0

    # Pilotage par le test (le « broker »).
    def broker_connect(self, session_present=False, rc=0):
        self.on_connect(self, None, SimpleNamespace(session_present=session_present), Code(rc), None)

    def broker_suback(self, granted=1):
        self.on_subscribe(self, None, 1, [Code(granted)], None)

    def broker_publish(self, topic, payload, mid, qos=1, dup=False, retain=False):
        msg = SimpleNamespace(topic=topic, payload=payload, mid=mid, qos=qos, dup=dup, retain=retain)
        self.on_message(self, None, msg)

    def broker_drop(self):
        self.on_disconnect(self, None, None, Code(7), None)
