"""Relais TCP local pour les tests d'intégration de l'Edge (J2.5.1-C).

Il s'intercale entre l'Edge et le broker partagé, ce qui permet de provoquer une coupure ou une
indisponibilité **sans arrêter ni redémarrer Mosquitto** :
- cut() ferme les connexions en cours, ce qui équivaut à une perte de réseau ;
- stop_listening() et start() rendent le port inaccessible, puis de nouveau disponible ;
- hold_upstream=True retient tout ce que l'Edge envoie au broker (PUBACK compris). Une coupure ultérieure
  l'abandonne : le broker ne reçoit pas les accusés, et renvoie les messages à la reconnexion.
"""
from __future__ import annotations

import os
import socket
import threading


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class TcpProxy:
    def __init__(self, upstream=("127.0.0.1", 1883), port: int | None = None):
        self.upstream = upstream
        self.port = port or free_port()
        self.hold_upstream = False
        self.connections_accepted = 0
        self._listener: socket.socket | None = None
        self._pairs: list[tuple[socket.socket, socket.socket]] = []
        self._lock = threading.Lock()

    def start(self) -> "TcpProxy":
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if os.name == "posix":   # réécoute sur le même port malgré TIME_WAIT (sous Windows, l'option autoriserait un vol de port)
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", self.port))
        listener.listen(8)
        self._listener = listener
        threading.Thread(target=self._accept, args=(listener,), name="proxy-accept", daemon=True).start()
        return self

    def _accept(self, listener):
        while True:
            try:
                client, _ = listener.accept()
            except OSError:
                return
            try:
                server = socket.create_connection(self.upstream, timeout=5)
                server.settimeout(None)
            except OSError:
                client.close()
                continue
            with self._lock:
                self._pairs.append((client, server))
                self.connections_accepted += 1
            threading.Thread(target=self._pump, args=(client, server, True), daemon=True).start()
            threading.Thread(target=self._pump, args=(server, client, False), daemon=True).start()

    def _pump(self, src, dst, upstream):
        try:
            while True:
                data = src.recv(65536)
                if not data:
                    break
                if upstream and self.hold_upstream:
                    continue        # retenu puis abandonné : jamais transmis au broker
                dst.sendall(data)
        except OSError:
            pass
        finally:
            for s in (src, dst):
                try:
                    s.close()
                except OSError:
                    pass

    def cut(self) -> None:
        with self._lock:
            pairs, self._pairs = self._pairs, []
        for pair in pairs:
            for s in pair:
                try:
                    s.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                s.close()

    def stop_listening(self) -> None:
        if self._listener is not None:
            try:
                self._listener.shutdown(socket.SHUT_RDWR)   # Linux : réveille accept() ; close() seul ne libère pas le port
            except OSError:
                pass
            self._listener.close()
            self._listener = None

    def close(self) -> None:
        self.stop_listening()
        self.cut()
