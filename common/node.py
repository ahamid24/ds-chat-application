"""
node.py
=======
Globale Konstanten und kleine Hilfsfunktionen, die Server UND Client teilen.

Hier ist auch die Node-Identifikation per UUID zentralisiert:
  * Jeder Node (Server oder Client) bekommt beim Start eine UUID.
  * Optional kann die UUID per CLI gesetzt werden (reproduzierbare Tests).
"""

import sys
import time
import uuid as uuidlib
import threading

# ---------------------------------------------------------------------------
# Netzwerk-Konstanten
# ---------------------------------------------------------------------------
# Fester UDP-Port, auf dem ALLE Server auf Discovery-Broadcasts lauschen.
# Liegt deutlich ueber 5000 (Vorgabe: alle Ports > 5000).
DISCOVERY_PORT = 50000

# An diese Broadcast-Adressen wird die Discovery-Anfrage geschickt.
#  * 255.255.255.255 -> normales LAN-Broadcast (echter Mehr-Rechner-Betrieb)
#  * 127.255.255.255 -> Loopback-Broadcast, damit Discovery auch dann
#                       funktioniert, wenn alle Server auf EINEM Rechner
#                       laufen (typischer Demo-/Testfall).
BROADCAST_ADDRS = ["255.255.255.255", "127.255.255.255"]

# ---------------------------------------------------------------------------
# Timing (Sekunden) - bewusst grosszuegig, damit man im Demo alles sieht
# ---------------------------------------------------------------------------
HEARTBEAT_INTERVAL   = 1.0    # wie oft Heartbeats gesendet werden
HEARTBEAT_TIMEOUT    = 4.0    # ohne Lebenszeichen so lange -> Node gilt als tot
DISCOVERY_WAIT       = 1.5    # wie lange auf Discovery-Antworten gewartet wird
ELECTION_TIMEOUT     = 3.0    # Bully: Wartezeit auf ELECTION_OK / COORDINATOR
REPLICATION_TIMEOUT  = 3.0    # Wartezeit auf REPLICATION_ACK eines Followers


def new_uuid():
    """Erzeugt eine neue, zufaellige UUID als String."""
    return str(uuidlib.uuid4())


# Ein globales Lock, damit Log-Zeilen aus verschiedenen Threads sich nicht
# ineinander verschachteln (saubere Ausgabe in der Praesentation).
_log_lock = threading.Lock()


def log(role, short_uuid, text):
    """
    Einheitliche Log-Ausgabe.
    role      -> z.B. "SERVER S1" oder "CLIENT Alice"
    short_uuid-> die ersten 8 Zeichen der UUID (Logs nutzen NUR UUIDs)
    """
    ts = time.strftime("%H:%M:%S")
    with _log_lock:
        sys.stdout.write("[{0}] {1} ({2}) | {3}\n".format(ts, role, short_uuid, text))
        sys.stdout.flush()


def short(u):
    """Kuerzt eine UUID fuer lesbare Logs auf die ersten 8 Zeichen."""
    return str(u)[:8]
