"""
heartbeat.py
============
Periodische Heartbeats + Failure Detection (Punkt 6).

Prinzip:
  * Alle Nodes tauschen periodisch Heartbeats aus (HEARTBEAT / HEARTBEAT_ACK).
  * Jeder empfangene Heartbeat (oder jede andere Nachricht) frischt einen
    "zuletzt gesehen"-Zeitstempel auf.
  * Fehlen Lebenszeichen laenger als HEARTBEAT_TIMEOUT, gilt der Node als
    crashed/departed und wird aufgeraeumt:
      - Follower faellt aus  -> aus Membership entfernen
      - Leader faellt aus    -> neue Wahl
      - Client faellt aus    -> aus Client-Liste entfernen

Diese Klasse kapselt nur das Buchhalten der Zeitstempel (thread-safe).
Das eigentliche Senden/Aufraeumen macht der Server bzw. Client.
"""

import time
import threading


class HeartbeatTracker:
    def __init__(self):
        self._lock = threading.Lock()
        self._last_seen = {}     # uuid -> letzter Zeitpunkt eines Lebenszeichens

    def mark(self, node_uuid):
        """Jede empfangene Nachricht eines Nodes frischt seinen Zeitstempel auf."""
        with self._lock:
            self._last_seen[node_uuid] = time.time()

    def drop(self, node_uuid):
        with self._lock:
            self._last_seen.pop(node_uuid, None)

    def expired(self, timeout):
        """Liefert alle Nodes, von denen seit 'timeout' Sekunden nichts kam."""
        now = time.time()
        dead = []
        with self._lock:
            for u, t in self._last_seen.items():
                if now - t > timeout:
                    dead.append(u)
        return dead

    def known(self):
        with self._lock:
            return list(self._last_seen.keys())
