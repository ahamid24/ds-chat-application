"""
messages.py
===========
Zentrale Definition aller Nachrichtentypen und kleine Factory-Funktionen.

Jede Nachricht ist ein JSON-Objekt mit einem Pflichtfeld "type".
Die Typen sind in zwei Gruppen aufgeteilt:

  * UDP  -> wird NUR fuer Discovery benutzt (Broadcast)
  * TCP  -> die eigentliche Cluster-Kommunikation laeuft komplett ueber TCP

WICHTIG fuer die Bewertung:
In Application Logic, Logs und Nachrichten werden ausschliesslich UUIDs
verwendet. IP-Adressen / Ports tauchen nur in der Socket-/Discovery-Schicht
auf (sie werden aus dem UDP-Paket bzw. dem TCP-Socket gelesen).
"""

# ---------------------------------------------------------------------------
# UDP-Nachrichten (nur Discovery)
# ---------------------------------------------------------------------------
SERVER_DISCOVERY          = "SERVER_DISCOVERY"           # neuer Server sucht andere Server
SERVER_DISCOVERY_RESPONSE = "SERVER_DISCOVERY_RESPONSE"  # laufender Server antwortet
CLIENT_DISCOVERY          = "CLIENT_DISCOVERY"           # Client sucht einen Server
CLIENT_DISCOVERY_RESPONSE = "CLIENT_DISCOVERY_RESPONSE"  # Server antwortet dem Client

# ---------------------------------------------------------------------------
# TCP-Nachrichten (gesamte restliche Kommunikation)
# ---------------------------------------------------------------------------
JOIN_SERVER         = "JOIN_SERVER"          # Server tritt dem Cluster bei
JOIN_SERVER_ACK     = "JOIN_SERVER_ACK"      # Bestaetigung + aktueller Leader
JOIN_CLIENT         = "JOIN_CLIENT"          # Client meldet sich an einem Server an

HEARTBEAT           = "HEARTBEAT"            # Lebenszeichen
HEARTBEAT_ACK       = "HEARTBEAT_ACK"        # Antwort auf Heartbeat

ELECTION            = "ELECTION"             # Bully: "election message"
ELECTION_OK         = "ELECTION_OK"          # Bully: "answer message"
COORDINATOR         = "COORDINATOR"          # Bully: "coordinator message" (Sieg)

CLIENT_CHAT_MESSAGE = "CLIENT_CHAT_MESSAGE"  # Client -> sein Server (neue Chat-Nachricht)
FORWARD_TO_LEADER   = "FORWARD_TO_LEADER"    # Follower -> Leader (Weiterleitung)
ORDERED_CHAT_MESSAGE= "ORDERED_CHAT_MESSAGE" # Server -> Client (mit Sequence Number)
REPLICATE_MESSAGE   = "REPLICATE_MESSAGE"    # Leader -> Follower (Replikation)
REPLICATION_ACK     = "REPLICATION_ACK"      # Follower -> Leader (Bestaetigung)

STATE_SYNC_REQUEST  = "STATE_SYNC_REQUEST"   # neuer Node fragt komplette History an
STATE_SYNC_RESPONSE = "STATE_SYNC_RESPONSE"  # Antwort mit History + last_seq

MEMBERSHIP_UPDATE   = "MEMBERSHIP_UPDATE"    # aktuelle Mitglieder + Leader
CLIENT_DISCONNECT   = "CLIENT_DISCONNECT"    # Client meldet sich sauber ab


# ---------------------------------------------------------------------------
# Kleine Factory-Helfer: erzeugen fertige dicts. "type" ist immer dabei.
# Die uebrigen Felder werden als keyword arguments mitgegeben.
# ---------------------------------------------------------------------------
def make(msg_type, **fields):
    """Erzeugt eine Nachricht (dict) mit Pflichtfeld 'type'."""
    msg = {"type": msg_type}
    msg.update(fields)
    return msg
