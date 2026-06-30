#!/usr/bin/env python3
"""
client.py
=========
Einfacher Terminal-Chat-Client (keine GUI, Punkt 10).

Was der Client macht:
  * findet ueber UDP-Broadcast automatisch einen aktiven Server (Punkt 4)
  * verbindet sich per TCP und meldet sich mit JOIN_CLIENT an
  * sendet Chat-Nachrichten (CLIENT_CHAT_MESSAGE)
  * zeigt eingehende Nachrichten mit Sequence Number + Sender-UUID
  * sendet Heartbeats an seinen Server (Punkt 6)
  * sucht automatisch neu, wenn der Server/Leader weg ist (Punkt 4)

Befehle:
  /help     Hilfe anzeigen
  /quit     beenden
  /leader   aktuellen Leader anzeigen
  /members  Cluster-Mitglieder anzeigen
  /history  bisherige Chat-Historie anzeigen

Start:
    python client.py --name Alice
"""

import argparse
import threading
import time

from common import messages as M
from common import tcp
from common import discovery
from common.node import new_uuid, short, HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT


class ChatClient:
    def __init__(self, name, uuid=None):
        self.uuid = uuid or new_uuid()
        self.name = name

        self.sock = None
        self.server_uuid = None
        self._sock_lock = threading.Lock()
        self._connected = False
        self._running = True
        self._last_seen = 0.0          # letzter Kontakt mit dem Server

        # gecachte Sicht (fuer /leader, /members, /history)
        self.leader_uuid = None
        self.members = []
        self.history = {}              # seq -> ordered_msg

    # ------------------------------------------------------------------
    def _print(self, text):
        print(text, flush=True)

    # ------------------------------------------------------------------
    # Verbindung aufbauen (mit Discovery)
    # ------------------------------------------------------------------
    def _discover_and_connect(self):
        """Sucht per UDP einen Server und verbindet sich per TCP."""
        while self._running:
            self._print("[discovery] suche aktiven Server per UDP-Broadcast ...")
            servers = discovery.discover_for_client(self.uuid)
            if servers:
                # Bevorzugt den Leader nehmen, sonst irgendeinen Server.
                servers.sort(key=lambda s: (not s.get("is_leader"),))
                for s in servers:
                    sock = tcp.connect(s["host"], s["port"])
                    if sock:
                        with self._sock_lock:
                            self.sock = sock
                            self.server_uuid = s["uuid"]
                            self._connected = True
                            self._last_seen = time.time()
                        # Anmelden
                        tcp.send_msg(sock, M.make(M.JOIN_CLIENT, uuid=self.uuid, name=self.name))
                        role = "LEADER" if s.get("is_leader") else "Follower"
                        self._print("[discovery] verbunden mit {0} ({1}) [{2}]".format(
                            s["name"], short(s["uuid"]), role))
                        # Reader-Thread fuer diese Verbindung starten
                        threading.Thread(target=self._receive_loop, args=(sock,), daemon=True).start()
                        return True
            self._print("[discovery] kein Server gefunden, neuer Versuch in 2s ...")
            time.sleep(2.0)
        return False

    # ------------------------------------------------------------------
    # Empfangen
    # ------------------------------------------------------------------
    def _receive_loop(self, sock):
        while self._running:
            msg = tcp.recv_msg(sock)
            if msg is None:
                break
            self._last_seen = time.time()
            self._handle(msg)
        # Verbindung verloren
        with self._sock_lock:
            if self.sock is sock:
                self._connected = False
        self._print("[!] Verbindung zum Server verloren.")

    def _handle(self, msg):
        t = msg.get("type")
        if t == M.ORDERED_CHAT_MESSAGE:
            self.history[msg["seq"]] = msg
            # Eingehende Nachricht mit Sequence Number + Sender-UUID anzeigen.
            self._print("#{0:<3} {1} [{2}]: {3}".format(
                msg["seq"], msg["sender_name"], short(msg["sender_uuid"]), msg["text"]))
        elif t == M.STATE_SYNC_RESPONSE:
            for m in msg.get("history", []):
                self.history[m["seq"]] = m
            if msg.get("history"):
                self._print("[sync] {0} alte Nachrichten geladen.".format(len(msg["history"])))
        elif t == M.MEMBERSHIP_UPDATE:
            self.members = msg.get("members", [])
            if msg.get("leader_uuid"):
                self.leader_uuid = msg["leader_uuid"]
        elif t == M.HEARTBEAT_ACK:
            pass   # _last_seen wurde oben aktualisiert
        elif t == M.HEARTBEAT:
            # Server pingt uns -> wir antworten.
            self._send(M.make(M.HEARTBEAT_ACK, uuid=self.uuid))

    # ------------------------------------------------------------------
    # Senden
    # ------------------------------------------------------------------
    def _send(self, msg):
        with self._sock_lock:
            s = self.sock if self._connected else None
        if s:
            return tcp.send_msg(s, msg)
        return False

    # ------------------------------------------------------------------
    # Heartbeats + Verbindungs-Ueberwachung
    # ------------------------------------------------------------------
    def _heartbeat_loop(self):
        while self._running:
            time.sleep(HEARTBEAT_INTERVAL)
            if self._connected:
                ok = self._send(M.make(M.HEARTBEAT, uuid=self.uuid))
                # Server zu lange still oder Senden fehlgeschlagen -> neu suchen.
                if not ok or (time.time() - self._last_seen > HEARTBEAT_TIMEOUT):
                    self._print("[!] Server reagiert nicht -> starte Neu-Discovery.")
                    with self._sock_lock:
                        self._connected = False
                        try:
                            self.sock.close()
                        except (OSError, AttributeError):
                            pass
            if not self._connected and self._running:
                self._discover_and_connect()

    # ------------------------------------------------------------------
    # Haupt-Eingabeschleife
    # ------------------------------------------------------------------
    def _print_help(self):
        self._print("Befehle: /help  /quit  /leader  /members  /history")
        self._print("Sonst: einfach Text eingeben und Enter zum Senden.")

    def run(self):
        self._print("=== Distributed Chat Client ===")
        self._print("Name: {0}  UUID: {1}".format(self.name, self.uuid))
        self._print_help()

        if not self._discover_and_connect():
            return
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()

        try:
            while self._running:
                try:
                    line = input()
                except EOFError:
                    break
                line = line.strip()
                if not line:
                    continue
                if line == "/quit":
                    break
                elif line == "/help":
                    self._print_help()
                elif line == "/leader":
                    if self.leader_uuid:
                        self._print("Leader: {0}".format(short(self.leader_uuid)))
                    else:
                        self._print("Leader: (noch unbekannt)")
                elif line == "/members":
                    if not self.members:
                        self._print("Mitglieder: (noch unbekannt)")
                    for m in self.members:
                        self._print("  - {0} ({1}) [{2}]".format(
                            m["name"], short(m["uuid"]), m["role"]))
                elif line == "/history":
                    if not self.history:
                        self._print("Noch keine Nachrichten.")
                    for seq in sorted(self.history):
                        m = self.history[seq]
                        self._print("  #{0:<3} {1} [{2}]: {3}".format(
                            seq, m["sender_name"], short(m["sender_uuid"]), m["text"]))
                else:
                    # Normale Chat-Nachricht an den eigenen Server schicken.
                    if not self._send(M.make(M.CLIENT_CHAT_MESSAGE, text=line)):
                        self._print("[!] Aktuell nicht verbunden - Nachricht nicht gesendet.")
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()

    def stop(self):
        self._running = False
        self._send(M.make(M.CLIENT_DISCONNECT, uuid=self.uuid))
        with self._sock_lock:
            try:
                if self.sock:
                    self.sock.close()
            except OSError:
                pass
        self._print("Client beendet.")


def main():
    parser = argparse.ArgumentParser(description="Distributed Chat - Client")
    parser.add_argument("--name", default="Client", help="Anzeigename")
    parser.add_argument("--uuid", default=None, help="optionale feste UUID")
    args = parser.parse_args()

    client = ChatClient(name=args.name, uuid=args.uuid)
    client.run()


if __name__ == "__main__":
    main()
