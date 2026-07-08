"""
tcp.py
======
Zuverlaessiges Senden/Empfangen ganzer JSON-Nachrichten ueber TCP.

Problem: TCP ist ein Byte-Stream ohne Nachrichtengrenzen. Ein recv() kann
mehrere Nachrichten zusammen oder eine Nachricht nur teilweise liefern.

Loesung: Length-Prefix-Framing.
  [ 4 Byte Laenge (big endian) ][ JSON-Bytes ]
So weiss der Empfaenger immer genau, wie viele Bytes zu einer Nachricht
gehoeren. TCP selbst sorgt fuer zuverlaessige, geordnete Uebertragung
("Reliability": TCP sorgt fuer zuverlaessige Uebertragung).
"""

import json
import socket
import struct
import threading

# Pro Socket ein Lock, damit zwei Threads nicht gleichzeitig in denselben
# Socket schreiben und dadurch ein Frame zerschneiden.
_send_locks = {}
_send_locks_guard = threading.Lock()


def _lock_for(sock):
    with _send_locks_guard:
        if sock not in _send_locks:
            _send_locks[sock] = threading.Lock()
        return _send_locks[sock]


def send_msg(sock, msg):
    """
    Serialisiert ein dict zu JSON und sendet es laengenpraefixiert.
    Gibt True bei Erfolg zurueck, False wenn der Socket tot ist.
    """
    data = json.dumps(msg).encode("utf-8")
    header = struct.pack(">I", len(data))   # 4 Byte unsigned int, big endian
    try:
        with _lock_for(sock):
            sock.sendall(header + data)
        return True
    except (OSError, socket.error):
        return False


def _recv_exactly(sock, n):
    """Liest exakt n Bytes oder gibt None zurueck, wenn die Verbindung endet."""
    buf = bytearray()
    while len(buf) < n:
        try:
            chunk = sock.recv(n - len(buf))
        except OSError:
            return None        # Verbindung abgebrochen (reset/aborted)
        if not chunk:
            return None        # Gegenseite hat die Verbindung geschlossen
        buf.extend(chunk)
    return bytes(buf)


def recv_msg(sock):
    """
    Liest genau eine Nachricht (dict) vom Socket.
    Gibt None zurueck, wenn die Verbindung geschlossen wurde -> der Aufrufer
    interpretiert das als "Node weg / Verbindung verloren".
    """
    header = _recv_exactly(sock, 4)
    if header is None:
        return None
    (length,) = struct.unpack(">I", header)
    payload = _recv_exactly(sock, length)
    if payload is None:
        return None
    return json.loads(payload.decode("utf-8"))


def connect(host, port, timeout=3.0):
    """Baut eine TCP-Verbindung auf und liefert den Socket (oder None)."""
    try:
        s = socket.create_connection((host, port), timeout=timeout)
        s.settimeout(None)          # danach blockierend lesen
        # TCP keepalive an - hilft, tote Verbindungen zu erkennen
        s.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        return s
    except OSError:
        return None
