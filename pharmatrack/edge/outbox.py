"""File d'attente locale sur disque (store-and-forward).

Chaque message est écrit dans SQLite puis supprimé seulement après l'accusé de
réception de Kafka : une coupure réseau ne fait perdre aucun message déjà
accepté. Livraison « au moins une fois » ; Spark élimine les doublons ensuite.
"""
import json
import sqlite3
import threading


class Outbox:
    def __init__(self, path: str):
        self.lock = threading.Lock()
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.execute("CREATE TABLE IF NOT EXISTS outbox("
                        "id INTEGER PRIMARY KEY AUTOINCREMENT, topic TEXT, key TEXT, value TEXT)")
        self.db.execute("CREATE TABLE IF NOT EXISTS open_alerts(truck_id TEXT PRIMARY KEY, alert TEXT)")
        self.db.commit()

    def add(self, topic: str, key: str, value: str) -> int:
        with self.lock, self.db:
            return self.db.execute("INSERT INTO outbox(topic,key,value) VALUES(?,?,?)",
                                   (topic, key, value)).lastrowid

    def save_alert(self, truck_id: str, alert: dict | None) -> None:
        """Mémorise l'alerte ouverte d'un camion ; None l'efface à la clôture."""
        with self.lock, self.db:
            if alert is None:
                self.db.execute("DELETE FROM open_alerts WHERE truck_id=?", (truck_id,))
            else:
                self.db.execute("REPLACE INTO open_alerts VALUES(?,?)", (truck_id, json.dumps(alert)))

    def open_alerts(self) -> dict:
        with self.lock:
            return {t: json.loads(a) for t, a in self.db.execute("SELECT truck_id, alert FROM open_alerts")}

    def pending(self, limit: int = 1000) -> list:
        with self.lock:
            return self.db.execute("SELECT id,topic,key,value FROM outbox ORDER BY id LIMIT ?",
                                   (limit,)).fetchall()

    def ack(self, row_id: int) -> None:
        with self.lock, self.db:
            self.db.execute("DELETE FROM outbox WHERE id=?", (row_id,))

    def __len__(self) -> int:
        with self.lock:
            return self.db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]
