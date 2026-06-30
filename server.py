#!/usr/bin/env python3
"""
server.py
=========
Ein Chat-Server im Cluster. Mehrere dieser Server bilden zusammen den
Cluster: genau EINER ist Leader, die anderen sind Follower.

Was dieser Server kann (Abbildung auf die Anforderungen):
  * Dynamic Discovery ueber UDP-Broadcast (Punkt 3 + 4)
  * Server-zu-Server und Client-zu-Server Kommunikation ueber TCP (Punkt 3)
  * UUID-basierte Node-Identifikation (Punkt 2)
  * Heartbeats + Failure Detection (Punkt 6)
  * Bully Leader Election (Punkt 5)
  * Total Ordering: nur der Leader vergibt Sequence Numbers (Punkt 7)
  * Replikation der geordneten Nachrichten an alle Follower (Punkt 8)
  * Reliability ueber TCP + Replication-ACKs (Punkt 9)

Start:
    python server.py --port 51001 --name S1
    python server.py --port 51002 --name S2
    python server.py --port 51001 --uuid 10000000-0000-0000-0000-000000000001
"""

import argparse
import socket
import threading
import time

from common import messages as M
from common import tcp
from common import discovery
from common.node import (
    new_uuid, log, short,
    HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT,
)
from common.storage import MessageStore
from common.heartbeat import HeartbeatTracker
from common.election import BullyElection


class ChatServer:
    def __init__(self, port, name, uuid=None):
        self.uuid = uuid or new_uuid()
        self.name = name
        self.port = port

        # --- Cluster-Zustand (durch _mlock geschuetzt) ---------------------
        self._mlock = threading.RLock()
        self.peers = {}        # server_uuid -> {sock, host, port, name}
        self.clients = {}      # client_uuid -> {sock, name}
        self.leader_uuid = None

        # --- Bausteine -----------------------------------------------------
        self.store = MessageStore()
        self.hb_servers = HeartbeatTracker()   # Lebenszeichen anderer Server
        self.hb_clients = HeartbeatTracker()   # Lebenszeichen verbundener Clients

        self.election = BullyElection(
            own_uuid=self.uuid,
            get_alive_peer_uuids=self._peer_uuids,
            send_to=self.send_to_server,
            become_leader=self._become_leader,
            set_leader=self._set_leader,
            logfn=self._elog,
        )

        self._running = True
        self._listen_sock = None
        self._disc_listener = None

    # =====================================================================
    # kleine Helfer
    # =====================================================================
    def _log(self, text):
        log("SERVER " + self.name, short(self.uuid), text)

    def _elog(self, text):
        log("ELECTION " + self.name, short(self.uuid), text)

    @property
    def is_leader(self):
        return self.leader_uuid == self.uuid

    def _peer_uuids(self):
        with self._mlock:
            return list(self.peers.keys())

    # =====================================================================
    # Senden
    # =====================================================================
    def send_to_server(self, server_uuid, msg):
        """Schickt eine Nachricht an einen bestimmten Server (per UUID)."""
        with self._mlock:
            peer = self.peers.get(server_uuid)
        if not peer:
            return False
        return tcp.send_msg(peer["sock"], msg)

    def _broadcast_servers(self, msg, exclude=None):
        for u in self._peer_uuids():
            if u != exclude:
                self.send_to_server(u, msg)

    def _send_to_client(self, client_uuid, msg):
        with self._mlock:
            c = self.clients.get(client_uuid)
        if c:
            tcp.send_msg(c["sock"], msg)

    def _broadcast_clients(self, msg):
        with self._mlock:
            socks = [c["sock"] for c in self.clients.values()]
        for s in socks:
            tcp.send_msg(s, msg)

    # =====================================================================
    # Membership-Verwaltung
    # =====================================================================
    def _add_peer(self, server_uuid, sock, host, port, name):
        with self._mlock:
            self.peers[server_uuid] = {"sock": sock, "host": host,
                                       "port": port, "name": name}
        self.hb_servers.mark(server_uuid)
        self._log("Server beigetreten: {0} ({1})".format(name, short(server_uuid)))

    def _remove_peer(self, server_uuid):
        with self._mlock:
            p = self.peers.pop(server_uuid, None)
        self.hb_servers.drop(server_uuid)
        if p:
            try:
                p["sock"].close()
            except OSError:
                pass
            self._log("Server entfernt (crashed/departed): {0}".format(short(server_uuid)))
        # War es der Leader? -> neue Wahl (Punkt 6: Leader faellt aus -> Election)
        if server_uuid == self.leader_uuid:
            self._log("Der LEADER ist ausgefallen -> starte neue Wahl")
            with self._mlock:
                self.leader_uuid = None
            self.election.start()
        self._push_membership()

    def _add_client(self, client_uuid, sock, name):
        with self._mlock:
            self.clients[client_uuid] = {"sock": sock, "name": name}
        self.hb_clients.mark(client_uuid)
        self._log("Client verbunden: {0} ({1})".format(name, short(client_uuid)))
        self._push_membership()

    def _remove_client(self, client_uuid):
        with self._mlock:
            c = self.clients.pop(client_uuid, None)
        self.hb_clients.drop(client_uuid)
        if c:
            try:
                c["sock"].close()
            except OSError:
                pass
            self._log("Client entfernt: {0} ({1})".format(c["name"], short(client_uuid)))
            self._push_membership()

    def _members_snapshot(self):
        """Liste aller Server im Cluster (fuer /members beim Client)."""
        with self._mlock:
            members = [{"uuid": self.uuid, "name": self.name,
                        "role": "leader" if self.is_leader else "follower"}]
            for u, p in self.peers.items():
                members.append({"uuid": u, "name": p["name"],
                                "role": "leader" if u == self.leader_uuid else "follower"})
            leader = self.leader_uuid
        return members, leader

    def _push_membership(self):
        """Schickt allen Clients (und Servern) die aktuelle Sicht."""
        members, leader = self._members_snapshot()
        upd = M.make(M.MEMBERSHIP_UPDATE, members=members, leader_uuid=leader)
        self._broadcast_clients(upd)

    # =====================================================================
    # Leader-Logik (Bully-Callbacks)
    # =====================================================================
    def _become_leader(self):
        with self._mlock:
            self.leader_uuid = self.uuid
        self._log(">>> ICH BIN JETZT LEADER (seq weiter ab {0}) <<<".format(self.store.last_seq()))
        # COORDINATOR an alle anderen Server (Bully: Sieg verkuenden).
        self._broadcast_servers(M.make(M.COORDINATOR, uuid=self.uuid))
        self._push_membership()

    def _set_leader(self, leader_uuid):
        with self._mlock:
            self.leader_uuid = leader_uuid
        if leader_uuid == self.uuid:
            return
        self._log("Neuer LEADER ist {0}".format(short(leader_uuid)))
        # Zur Sicherheit komplette History vom neuen Leader anfragen.
        self.send_to_server(leader_uuid, M.make(M.STATE_SYNC_REQUEST, uuid=self.uuid))
        self._push_membership()

    # =====================================================================
    # Total Ordering + Replikation (nur Leader sequenziert)
    # =====================================================================
    def _sequence_and_broadcast(self, sender_uuid, sender_name, text):
        """
        NUR der Leader ruft das auf:
          1. vergibt die naechste globale Sequence Number
          2. speichert die Nachricht lokal
          3. repliziert sie an alle Follower (REPLICATE_MESSAGE)
          4. liefert sie an die eigenen Clients (ORDERED_CHAT_MESSAGE)
        So sehen ALLE Clients die Nachrichten in derselben Reihenfolge.
        """
        seq = self.store.next_seq()
        ordered = {
            "seq": seq,
            "sender_uuid": sender_uuid,
            "sender_name": sender_name,
            "text": text,
            "ts": time.time(),
        }
        self.store.add(ordered)
        self._log("sequenziert #{0}: {1}: {2}".format(seq, sender_name, text))

        # 3) Replikation an alle Follower
        self._broadcast_servers(M.make(M.REPLICATE_MESSAGE, **ordered))
        # 4) Auslieferung an eigene Clients
        self._broadcast_clients(M.make(M.ORDERED_CHAT_MESSAGE, **ordered))

    # =====================================================================
    # Verbindungs-Handler (eine TCP-Verbindung = ein Reader-Thread)
    # =====================================================================
    def _serve_connection(self, sock, host, known_uuid=None, known_kind=None):
        """
        Liest Nachrichten von einer TCP-Verbindung und verarbeitet sie.
        known_uuid/known_kind sind gesetzt, wenn wir die Gegenseite bereits
        kennen (z.B. ausgehende Server-Verbindung).
        """
        state = {"uuid": known_uuid, "kind": known_kind}  # kind: 'server'|'client'
        try:
            while self._running:
                msg = tcp.recv_msg(sock)
                if msg is None:
                    break                       # Verbindung geschlossen
                self._dispatch(sock, host, msg, state)
        except (OSError, ValueError):
            pass
        finally:
            # Verbindung ist weg -> Node aufraeumen
            if state["kind"] == "server" and state["uuid"]:
                self._remove_peer(state["uuid"])
            elif state["kind"] == "client" and state["uuid"]:
                self._remove_client(state["uuid"])
            try:
                sock.close()
            except OSError:
                pass

    def _dispatch(self, sock, host, msg, state):
        t = msg.get("type")

        # Jede Nachricht eines bekannten Nodes ist ein Lebenszeichen.
        if state["uuid"]:
            if state["kind"] == "server":
                self.hb_servers.mark(state["uuid"])
            elif state["kind"] == "client":
                self.hb_clients.mark(state["uuid"])

        # ---- Cluster-Beitritt -------------------------------------------
        if t == M.JOIN_SERVER:
            su = msg["uuid"]
            state["uuid"], state["kind"] = su, "server"
            self._add_peer(su, sock, host, msg.get("tcp_port"), msg.get("name", "?"))
            # Antwort: wer ist aktueller Leader?
            tcp.send_msg(sock, M.make(M.JOIN_SERVER_ACK, uuid=self.uuid,
                                      name=self.name, leader_uuid=self.leader_uuid))

        elif t == M.JOIN_SERVER_ACK:
            # Antwort auf unser eigenes JOIN_SERVER (ausgehende Verbindung).
            if msg.get("leader_uuid") and not self.leader_uuid:
                with self._mlock:
                    self.leader_uuid = msg["leader_uuid"]

        elif t == M.JOIN_CLIENT:
            cu = msg["uuid"]
            state["uuid"], state["kind"] = cu, "client"
            self._add_client(cu, sock, msg.get("name", "?"))
            # Dem neuen Client die bisherige History schicken ...
            tcp.send_msg(sock, M.make(M.STATE_SYNC_RESPONSE,
                                      history=self.store.history(),
                                      last_seq=self.store.last_seq()))
            # ... und die aktuelle Membership/Leader-Sicht.
            members, leader = self._members_snapshot()
            tcp.send_msg(sock, M.make(M.MEMBERSHIP_UPDATE, members=members,
                                      leader_uuid=leader))

        # ---- Heartbeats --------------------------------------------------
        elif t == M.HEARTBEAT:
            tcp.send_msg(sock, M.make(M.HEARTBEAT_ACK, uuid=self.uuid))
        elif t == M.HEARTBEAT_ACK:
            pass    # Zeitstempel wurde oben schon aktualisiert

        # ---- Bully Election ---------------------------------------------
        elif t == M.ELECTION:
            self.election.on_election(msg["uuid"])
        elif t == M.ELECTION_OK:
            self.election.on_ok(msg["uuid"])
        elif t == M.COORDINATOR:
            self.election.on_coordinator(msg["uuid"])

        # ---- Chat / Total Ordering --------------------------------------
        elif t == M.CLIENT_CHAT_MESSAGE:
            # Nachricht von einem unserer Clients.
            sender_uuid = state["uuid"]
            sender_name = self.clients.get(sender_uuid, {}).get("name", "?")
            if self.is_leader:
                self._sequence_and_broadcast(sender_uuid, sender_name, msg["text"])
            else:
                # Follower leitet an den Leader weiter (Punkt 7).
                self._forward_to_leader(sender_uuid, sender_name, msg["text"])

        elif t == M.FORWARD_TO_LEADER:
            # Wir sind der Leader und bekommen eine weitergeleitete Nachricht.
            if self.is_leader:
                self._sequence_and_broadcast(msg["sender_uuid"],
                                             msg.get("sender_name", "?"),
                                             msg["text"])

        elif t == M.REPLICATE_MESSAGE:
            # Wir sind Follower: geordnete Nachricht speichern + bestaetigen
            # + an eigene Clients ausliefern.
            ordered = {k: msg[k] for k in ("seq", "sender_uuid", "sender_name", "text", "ts")}
            is_new = self.store.add(ordered)
            if is_new:
                # Sichtbar machen, dass der Follower repliziert hat (fuer Praesentation/Logs).
                self._log("repliziert #{0}: {1}: {2} (last_seq={3})".format(
                    ordered["seq"], ordered["sender_name"], ordered["text"], self.store.last_seq()))
            # ACK an den Leader (Punkt 9: Follower bestaetigt Replikation).
            if state["uuid"]:
                self.send_to_server(state["uuid"],
                                    M.make(M.REPLICATION_ACK, seq=ordered["seq"], uuid=self.uuid))
            if is_new:
                self._broadcast_clients(M.make(M.ORDERED_CHAT_MESSAGE, **ordered))

        elif t == M.REPLICATION_ACK:
            # Leader-Buchhaltung: ein Follower hat Nachricht #seq bestaetigt.
            self._log("ACK von {0} fuer #{1}".format(short(msg.get("uuid", "?")), msg.get("seq")))

        # ---- State Sync --------------------------------------------------
        elif t == M.STATE_SYNC_REQUEST:
            tcp.send_msg(sock, M.make(M.STATE_SYNC_RESPONSE,
                                      history=self.store.history(),
                                      last_seq=self.store.last_seq()))
        elif t == M.STATE_SYNC_RESPONSE:
            self.store.load(msg.get("history", []), msg.get("last_seq", 0))
            self._log("State Sync erhalten: {0} Nachrichten, last_seq={1}".format(
                len(msg.get("history", [])), self.store.last_seq()))

        elif t == M.MEMBERSHIP_UPDATE:
            if msg.get("leader_uuid"):
                with self._mlock:
                    self.leader_uuid = msg["leader_uuid"]

        elif t == M.CLIENT_DISCONNECT:
            if state["uuid"]:
                self._remove_client(state["uuid"])

    def _forward_to_leader(self, sender_uuid, sender_name, text):
        with self._mlock:
            leader = self.leader_uuid
        if leader and leader != self.uuid:
            ok = self.send_to_server(leader, M.make(M.FORWARD_TO_LEADER,
                                                    sender_uuid=sender_uuid,
                                                    sender_name=sender_name, text=text))
            if not ok:
                self._log("Konnte nicht an Leader weiterleiten -> starte Wahl")
                self.election.start()
        else:
            # Kein Leader bekannt -> Wahl ausloesen.
            self.election.start()

    # =====================================================================
    # Discovery (UDP) - Antwort-Builder fuer den Listener
    # =====================================================================
    def _discovery_response(self, request, addr):
        t = request.get("type")
        if t == M.SERVER_DISCOVERY:
            if request.get("uuid") == self.uuid:
                return None    # eigenen Broadcast ignorieren
            return M.make(M.SERVER_DISCOVERY_RESPONSE, uuid=self.uuid,
                          name=self.name, tcp_port=self.port)
        if t == M.CLIENT_DISCOVERY:
            return M.make(M.CLIENT_DISCOVERY_RESPONSE, uuid=self.uuid,
                          name=self.name, tcp_port=self.port,
                          is_leader=self.is_leader, leader_uuid=self.leader_uuid)
        return None

    # =====================================================================
    # Hintergrund-Loops
    # =====================================================================
    def _accept_loop(self):
        while self._running:
            try:
                conn, addr = self._listen_sock.accept()
            except OSError:
                break
            conn.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            threading.Thread(target=self._serve_connection,
                             args=(conn, addr[0]), daemon=True).start()

    def _heartbeat_loop(self):
        """Sendet periodisch Heartbeats an alle anderen Server."""
        while self._running:
            hb = M.make(M.HEARTBEAT, uuid=self.uuid)
            self._broadcast_servers(hb)
            time.sleep(HEARTBEAT_INTERVAL)

    def _failure_loop(self):
        """Markiert Nodes ohne Lebenszeichen als ausgefallen."""
        while self._running:
            time.sleep(HEARTBEAT_INTERVAL)
            for u in self.hb_servers.expired(HEARTBEAT_TIMEOUT):
                self._log("Heartbeat-Timeout fuer Server {0}".format(short(u)))
                self._remove_peer(u)
            for u in self.hb_clients.expired(HEARTBEAT_TIMEOUT):
                self._log("Heartbeat-Timeout fuer Client {0}".format(short(u)))
                self._remove_client(u)

    # =====================================================================
    # Start / Beitritt
    # =====================================================================
    def start(self):
        # 1) TCP-Listener oeffnen
        self._listen_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listen_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listen_sock.bind(("", self.port))
        self._listen_sock.listen(50)
        threading.Thread(target=self._accept_loop, daemon=True).start()
        self._log("TCP-Listener auf Port {0} gestartet".format(self.port))

        # 2) UDP-Discovery-Listener starten (beantwortet Broadcasts)
        self._disc_listener = discovery.DiscoveryListener(self._discovery_response)
        self._disc_listener.start()
        self._log("UDP-Discovery-Listener auf Port {0} gestartet".format(discovery.DISCOVERY_PORT))

        # 3) Cluster suchen
        self._log("Suche nach existierenden Servern (UDP-Broadcast) ...")
        found = discovery.discover_servers(self.uuid, self.port)

        if not found:
            # Erster Server im Cluster -> sofort Leader.
            self._log("Keine anderen Server gefunden -> ich bin der erste (Leader)")
            self._become_leader()
        else:
            self._log("Gefundene Server: {0}".format(
                [f["name"] + "/" + short(f["uuid"]) for f in found]))
            # 4) TCP-Verbindung zu jedem gefundenen Server aufbauen (JOIN_SERVER)
            for f in found:
                self._connect_to_server(f["host"], f["port"], f["uuid"], f["name"])
            time.sleep(0.5)   # kurz warten, bis ACKs / Leader-Info da sind

            # State Sync vom aktuellen Leader (falls bekannt)
            with self._mlock:
                leader = self.leader_uuid
            if leader and leader in self._peer_uuids():
                self.send_to_server(leader, M.make(M.STATE_SYNC_REQUEST, uuid=self.uuid))

            # 5) Bully: beim Beitritt eine Wahl ausloesen, wenn es keinen Leader
            #    gibt oder wir eine HOEHERE UUID als der aktuelle Leader haben
            #    ("bully out" - ein hoeherer Knoten draengt sich nach vorne).
            if not leader or self.uuid > leader:
                self.election.start()

        # 6) Heartbeats + Failure Detection starten
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
        threading.Thread(target=self._failure_loop, daemon=True).start()

    def _connect_to_server(self, host, port, server_uuid, name):
        sock = tcp.connect(host, port)
        if not sock:
            self._log("Verbindung zu {0} fehlgeschlagen".format(short(server_uuid)))
            return
        self._add_peer(server_uuid, sock, host, port, name)
        # JOIN_SERVER senden (wir stellen uns vor).
        tcp.send_msg(sock, M.make(M.JOIN_SERVER, uuid=self.uuid,
                                  name=self.name, tcp_port=self.port))
        # Reader-Thread fuer diese (ausgehende) Verbindung.
        threading.Thread(target=self._serve_connection,
                         args=(sock, host, server_uuid, "server"), daemon=True).start()

    # =====================================================================
    # Einfache Server-Konsole (optional, fuer Demo)
    # =====================================================================
    def console(self):
        self._log("Konsole bereit. Befehle: /members /leader /history /quit")
        try:
            while self._running:
                try:
                    line = input()
                except EOFError:
                    time.sleep(0.5)
                    continue
                line = line.strip()
                if line == "/quit":
                    break
                elif line == "/leader":
                    with self._mlock:
                        l = self.leader_uuid
                    print("  Leader: {0}".format(short(l) if l else "(unbekannt)"))
                elif line == "/members":
                    members, leader = self._members_snapshot()
                    for m in members:
                        print("  - {0} ({1}) [{2}]".format(m["name"], short(m["uuid"]), m["role"]))
                    with self._mlock:
                        print("  Clients verbunden: {0}".format(len(self.clients)))
                elif line == "/history":
                    for m in self.store.history():
                        print("  #{0} {1}: {2}".format(m["seq"], m["sender_name"], m["text"]))
                elif line == "/help":
                    print("  /members /leader /history /quit")
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()

    def stop(self):
        self._running = False
        self._log("Server wird beendet ...")
        if self._disc_listener:
            self._disc_listener.stop()
        try:
            self._listen_sock.close()
        except (OSError, AttributeError):
            pass


def main():
    parser = argparse.ArgumentParser(description="Distributed Chat - Server")
    parser.add_argument("--port", type=int, required=True, help="TCP-Port (>5000)")
    parser.add_argument("--name", default="S", help="lesbarer Name (nur Logs)")
    parser.add_argument("--uuid", default=None, help="optionale feste UUID")
    args = parser.parse_args()

    if args.port <= 5000:
        parser.error("Port muss > 5000 sein.")

    server = ChatServer(port=args.port, name=args.name, uuid=args.uuid)
    server.start()
    server.console()


if __name__ == "__main__":
    main()
