"""
discovery.py
============
Dynamic Discovery ueber UDP-Broadcast.

Regeln aus der Aufgabe:
  * UDP-Broadcast wird AUSSCHLIESSLICH fuer Discovery benutzt.
  * Danach laeuft jede weitere Kommunikation ueber TCP.
  * Keine statische Serverliste - Server und Clients finden den Cluster
    automatisch.

Ablauf:
  1. Jeder Server lauscht dauerhaft auf DISCOVERY_PORT (50000) auf Broadcasts.
  2. Wer den Cluster sucht (neuer Server ODER Client), schickt einen Broadcast.
  3. Laufende Server antworten per UDP-Unicast mit ihrer UUID + TCP-Port.
  4. Der Sucher baut danach TCP-Verbindungen zu den gefundenen Servern auf.

Technischer Hinweis zum Mehr-Prozess-Betrieb auf EINEM Rechner:
  Damit mehrere Server auf demselben Host gleichzeitig auf Port 50000 lauschen
  koennen, werden SO_REUSEADDR und (falls vorhanden) SO_REUSEPORT gesetzt.
  Broadcast-Pakete werden dann an alle gebundenen Sockets zugestellt.
  Der Sucher broadcastet bewusst von einem SEPARATEN ephemeren Socket, damit
  die Unicast-Antworten eindeutig nur bei ihm ankommen.
"""

import socket
import threading
import time

from . import messages as M
from .node import DISCOVERY_PORT, BROADCAST_ADDRS, DISCOVERY_WAIT


def _make_udp_socket(broadcast=True):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    # SO_REUSEPORT erlaubt mehreren Servern auf demselben Host denselben Port.
    if hasattr(socket, "SO_REUSEPORT"):
        try:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        except OSError:
            pass
    if broadcast:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    return s


class DiscoveryListener(threading.Thread):
    """
    Laeuft im Server: lauscht auf DISCOVERY_PORT und beantwortet Broadcasts.

    response_builder(request_dict, src_addr) -> dict | None
        Wird fuer jeden empfangenen Broadcast aufgerufen und liefert die
        Antwort-Nachricht (oder None, um den Broadcast zu ignorieren, z.B.
        wenn man sich selbst gehoert hat).
    """

    def __init__(self, response_builder):
        super().__init__(daemon=True)
        self.response_builder = response_builder
        self._running = True
        self.sock = _make_udp_socket(broadcast=True)
        # Auf allen Interfaces lauschen ('' = INADDR_ANY).
        self.sock.bind(("", DISCOVERY_PORT))

    def run(self):
        import json
        while self._running:
            try:
                data, addr = self.sock.recvfrom(65535)
            except OSError:
                break
            try:
                request = json.loads(data.decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                continue
            response = self.response_builder(request, addr)
            if response is not None:
                try:
                    self.sock.sendto(json.dumps(response).encode("utf-8"), addr)
                except OSError:
                    pass

    def stop(self):
        self._running = False
        try:
            self.sock.close()
        except OSError:
            pass


def _broadcast_and_collect(request, want_type):
    """
    Schickt 'request' an alle Broadcast-Adressen und sammelt fuer
    DISCOVERY_WAIT Sekunden alle Antworten vom Typ 'want_type' ein.
    Liefert eine Liste von (src_ip, response_dict).
    """
    import json
    sender = _make_udp_socket(broadcast=True)
    sender.bind(("", 0))                       # ephemerer Port -> eindeutige Antworten
    sender.settimeout(0.3)
    payload = json.dumps(request).encode("utf-8")

    for addr in BROADCAST_ADDRS:
        try:
            sender.sendto(payload, (addr, DISCOVERY_PORT))
        except OSError:
            pass

    results = []
    deadline = time.time() + DISCOVERY_WAIT
    while time.time() < deadline:
        try:
            data, src = sender.recvfrom(65535)
        except socket.timeout:
            continue
        except OSError:
            break
        try:
            resp = json.loads(data.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            continue
        if resp.get("type") == want_type:
            results.append((src[0], resp))
    sender.close()
    return results


def discover_servers(my_uuid, my_tcp_port):
    """
    Von einem startenden SERVER benutzt.
    Liefert eine Liste bekannter Server: [{uuid, host, port}, ...]
    """
    request = M.make(M.SERVER_DISCOVERY, uuid=my_uuid, tcp_port=my_tcp_port)
    found = {}
    for src_ip, resp in _broadcast_and_collect(request, M.SERVER_DISCOVERY_RESPONSE):
        u = resp.get("uuid")
        if u and u != my_uuid:
            found[u] = {"uuid": u, "host": src_ip, "port": resp.get("tcp_port"),
                        "name": resp.get("name", "?")}
    return list(found.values())


def discover_for_client(my_uuid):
    """
    Von einem startenden CLIENT benutzt.
    Liefert gefundene Server: [{uuid, host, port, is_leader, leader_uuid}, ...]
    """
    request = M.make(M.CLIENT_DISCOVERY, uuid=my_uuid)
    found = {}
    for src_ip, resp in _broadcast_and_collect(request, M.CLIENT_DISCOVERY_RESPONSE):
        u = resp.get("uuid")
        if u:
            found[u] = {
                "uuid": u,
                "host": src_ip,
                "port": resp.get("tcp_port"),
                "name": resp.get("name", "?"),
                "is_leader": resp.get("is_leader", False),
                "leader_uuid": resp.get("leader_uuid"),
            }
    return list(found.values())
