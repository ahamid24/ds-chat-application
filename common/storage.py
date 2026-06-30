"""
storage.py
==========
Haelt die Chat-Historie und die globale Sequence Number.

Bezug zu den Anforderungen:
  * Total Ordering (Punkt 7): NUR der Leader vergibt Sequence Numbers ueber
    next_seq(). Jede Chat-Nachricht bekommt eine global eindeutige,
    aufsteigende Nummer.
  * Replication (Punkt 8): Follower speichern die History lokal via add().
  * Recovery (Punkt 8): Wird der Leader neu gewaehlt, macht er mit der
    hoechsten bekannten Sequence Number weiter -> last_seq().

Thread-safe, weil mehrere Threads (Empfang, Replikation, ...) zugreifen.
"""

import threading


class MessageStore:
    def __init__(self):
        self._lock = threading.Lock()
        self._messages = []     # Liste geordneter Nachrichten (nach seq sortiert)
        self._seq = 0           # zuletzt vergebene/gesehene Sequence Number
        self._seen = set()      # bereits gespeicherte seq-Nummern (Duplikatschutz)

    def next_seq(self):
        """Nur der Leader ruft das auf: vergibt die naechste Sequence Number."""
        with self._lock:
            self._seq += 1
            return self._seq

    def add(self, ordered_msg):
        """
        Speichert eine bereits sequenzierte Nachricht.
        ordered_msg enthaelt mindestens: seq, sender_uuid, sender_name, text.
        Duplikate (gleiche seq) werden ignoriert.
        Aktualisiert last_seq auf das Maximum -> wichtig fuer Leader-Recovery.
        """
        with self._lock:
            seq = ordered_msg["seq"]
            if seq in self._seen:
                return False
            self._seen.add(seq)
            self._messages.append(ordered_msg)
            self._messages.sort(key=lambda m: m["seq"])
            if seq > self._seq:
                self._seq = seq
            return True

    def last_seq(self):
        with self._lock:
            return self._seq

    def history(self):
        """Kopie der gesamten geordneten History."""
        with self._lock:
            return list(self._messages)

    def load(self, messages, last_seq):
        """
        Uebernimmt eine komplette History (State Sync beim Cluster-Beitritt).
        """
        with self._lock:
            for m in messages:
                if m["seq"] not in self._seen:
                    self._seen.add(m["seq"])
                    self._messages.append(m)
            self._messages.sort(key=lambda m: m["seq"])
            if last_seq > self._seq:
                self._seq = last_seq
            if self._messages:
                self._seq = max(self._seq, self._messages[-1]["seq"])
