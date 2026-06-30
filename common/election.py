"""
election.py
===========
Bully-Algorithmus (Garcia-Molina 1982) - KEIN Ring, kein LCR.

Idee (genau wie in der Vorlesung "12 elections", Folie 25-27):
  * Drei Nachrichtentypen:
      ELECTION     -> "election message"   (an Knoten mit HOEHERER UUID)
      ELECTION_OK  -> "answer message"     (ein hoeherer Knoten meldet sich)
      COORDINATOR  -> "coordinator message"(der Sieger verkuendet sich)
  * Ablauf, wenn ein Server eine Wahl startet:
      1. Er schickt ELECTION an ALLE Server mit hoeherer UUID.
      2. Antwortet KEINER mit ELECTION_OK  -> er gewinnt und schickt COORDINATOR.
      3. Antwortet ein hoeherer Server      -> er wartet auf dessen COORDINATOR.
         Kommt keiner -> neue Wahl.
  * Am Ende ist immer der aktive Server mit der HOECHSTEN UUID Leader.
  * "Bully": Ein Knoten mit hoeherer UUID draengt einen niedrigeren aus der
    Leader-Rolle, sobald er online kommt -> deshalb starten wir auch beim
    Beitritt eines (hoeheren) Servers eine Wahl.

UUIDs werden als Strings lexikografisch verglichen -> liefert eine konsistente
totale Ordnung. Mit den optionalen --uuid Werten (1000..., 2000..., 3000...)
ist die Reihenfolge in Tests reproduzierbar.
"""

import threading

from . import messages as M
from .node import ELECTION_TIMEOUT


class BullyElection:
    def __init__(self, own_uuid, get_alive_peer_uuids, send_to,
                 become_leader, set_leader, logfn):
        self.own_uuid = own_uuid
        self.get_alive_peer_uuids = get_alive_peer_uuids  # () -> list[uuid]
        self.send_to = send_to                            # (uuid, msg) -> bool
        self.become_leader = become_leader                # () -> wird Leader + broadcastet COORDINATOR
        self.set_leader = set_leader                      # (uuid) -> merkt sich Leader
        self.log = logfn

        self._lock = threading.Lock()
        self._in_progress = False
        self._ok_event = threading.Event()       # wurde ELECTION_OK empfangen?
        self._coord_event = threading.Event()    # wurde COORDINATOR empfangen?

    # ----- eingehende Wahl-Nachrichten ------------------------------------
    def on_election(self, from_uuid):
        """ELECTION von einem niedrigeren Knoten empfangen."""
        self.log("ELECTION von {0} -> antworte OK und starte eigene Wahl".format(from_uuid[:8]))
        # Wir haben eine hoehere UUID -> wir antworten OK ...
        self.send_to(from_uuid, M.make(M.ELECTION_OK, uuid=self.own_uuid))
        # ... und uebernehmen selbst (Bully).
        self.start()

    def on_ok(self, from_uuid):
        """ELECTION_OK von einem hoeheren Knoten empfangen."""
        self._ok_event.set()

    def on_coordinator(self, leader_uuid):
        """COORDINATOR empfangen -> es gibt einen neuen Leader."""
        self._coord_event.set()
        with self._lock:
            self._in_progress = False
        self.set_leader(leader_uuid)

    # ----- Wahl starten ----------------------------------------------------
    def start(self):
        with self._lock:
            if self._in_progress:
                return                 # laeuft bereits
            self._in_progress = True
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        self._ok_event.clear()
        self._coord_event.clear()

        higher = [u for u in self.get_alive_peer_uuids() if u > self.own_uuid]

        # Fall A: niemand hat eine hoehere UUID -> wir gewinnen sofort.
        if not higher:
            self._win()
            return

        # ELECTION an alle hoeheren Knoten schicken.
        self.log("starte Wahl, kontaktiere hoehere Knoten: {0}".format(
            [u[:8] for u in higher]))
        reachable = False
        for u in higher:
            if self.send_to(u, M.make(M.ELECTION, uuid=self.own_uuid)):
                reachable = True

        # Kein hoeherer Knoten erreichbar -> wir gewinnen.
        if not reachable:
            self._win()
            return

        # Auf ELECTION_OK warten.
        if not self._ok_event.wait(ELECTION_TIMEOUT):
            # Kein hoeherer hat geantwortet -> wir gewinnen.
            self._win()
            return

        # Ein hoeherer hat geantwortet -> auf dessen COORDINATOR warten.
        if not self._coord_event.wait(ELECTION_TIMEOUT):
            # Kein COORDINATOR gekommen -> erneut versuchen.
            with self._lock:
                self._in_progress = False
            self.log("kein COORDINATOR erhalten -> neue Wahl")
            self.start()
            return

        with self._lock:
            self._in_progress = False

    def _win(self):
        with self._lock:
            self._in_progress = False
        self.log("gewinne Wahl -> werde LEADER")
        self.become_leader()
