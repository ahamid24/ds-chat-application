"""
common - gemeinsame Bausteine für Server und Client des Distributed Chat Systems.

Dieses Paket bündelt alle wiederverwendbaren Teile:
  messages   -> Nachrichtentypen + JSON-Helfer
  node       -> globale Konstanten, UUID-Erzeugung, Logging
  tcp        -> zuverlässiges, längenpräfixiertes Senden/Empfangen über TCP
  discovery  -> UDP-Broadcast Discovery (nur zum Finden von Servern)
  heartbeat  -> periodische Heartbeats + Failure Detection
  election   -> Bully-Algorithmus für die Leader-Wahl
  storage    -> Message History + globale Sequence Number (Total Ordering)
"""
