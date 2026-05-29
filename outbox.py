"""
Outbox persistente sobre SQLite (WAL mode).

Patrón: escribir ANTES de subir → marcar uploaded DESPUÉS de confirmar.
Si el proceso muere, los registros pending se reintentarán al reiniciar.
Thread-safe: SQLite WAL permite múltiples lectores + 1 escritor concurrente.
"""
from __future__ import annotations
import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Optional

from core.models import TestResult, UploadStatus

DB_PATH = Path("hackathon_outbox.db")
MAX_ATTEMPTS = 10


class Outbox:
    """
    Cola persistente de resultados pendientes de subir.
    Cada instancia abre su propia conexión (check_same_thread=False + mutex propio).
    """

    def __init__(self, db_path: Path = DB_PATH):
        self.db_path = db_path
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._init_schema()

    # ------------------------------------------------------------------
    # Esquema
    # ------------------------------------------------------------------

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("""
                CREATE TABLE IF NOT EXISTS pending_uploads (
                    project_id      TEXT PRIMARY KEY,
                    team            TEXT NOT NULL,
                    node_id         TEXT NOT NULL,
                    payload         TEXT NOT NULL,   -- JSON del TestResult
                    status          TEXT NOT NULL DEFAULT 'pending',
                    attempts        INTEGER NOT NULL DEFAULT 0,
                    last_attempt_at REAL,
                    created_at      REAL NOT NULL
                )
            """)
            self._conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_status ON pending_uploads(status)
            """)
            self._conn.commit()

    # ------------------------------------------------------------------
    # Escritura (llamada desde workers de multiprocessing, vía cola → hilo principal)
    # ------------------------------------------------------------------

    def enqueue(self, result: TestResult) -> None:
        """Persiste un TestResult antes de intentar subirlo."""
        payload = json.dumps({
            "project_id": result.project_id,
            "team": result.team,
            "node_id": result.node_id,
            "score": result.score,
            "total_tests": result.total_tests,
            "passed": result.passed,
            "failed": result.failed,
            "compile_ok": result.compile_ok,
            "cpu_time_s": result.cpu_time_s,
            "finished_at": result.finished_at,
            "error_log": result.error_log,
        })
        with self._lock:
            self._conn.execute("""
                INSERT OR REPLACE INTO pending_uploads
                    (project_id, team, node_id, payload, status, attempts, created_at)
                VALUES (?, ?, ?, ?, 'pending', 0, ?)
            """, (result.project_id, result.team, result.node_id, payload, time.time()))
            self._conn.commit()

    # ------------------------------------------------------------------
    # Lectura (llamada desde el event loop asyncio)
    # ------------------------------------------------------------------

    def get_pending(self, limit: int = 50) -> list[dict]:
        """Devuelve registros pendientes listos para reintentar."""
        with self._lock:
            rows = self._conn.execute("""
                SELECT project_id, payload, attempts
                FROM pending_uploads
                WHERE status = 'pending'
                ORDER BY created_at ASC
                LIMIT ?
            """, (limit,)).fetchall()
        return [
            {"project_id": r[0], "payload": json.loads(r[1]), "attempts": r[2]}
            for r in rows
        ]

    # ------------------------------------------------------------------
    # Actualización de estado (tras respuesta de la API)
    # ------------------------------------------------------------------

    def mark_uploaded(self, project_id: str) -> None:
        with self._lock:
            self._conn.execute("""
                UPDATE pending_uploads
                SET status = 'uploaded', last_attempt_at = ?
                WHERE project_id = ?
            """, (time.time(), project_id))
            self._conn.commit()

    def mark_attempt_failed(self, project_id: str) -> None:
        """Incrementa el contador; si supera MAX_ATTEMPTS → dead_letter."""
        with self._lock:
            self._conn.execute("""
                UPDATE pending_uploads
                SET attempts = attempts + 1,
                    last_attempt_at = ?,
                    status = CASE
                        WHEN attempts + 1 >= ? THEN 'dead_letter'
                        ELSE 'pending'
                    END
                WHERE project_id = ?
            """, (time.time(), MAX_ATTEMPTS, project_id))
            self._conn.commit()

    # ------------------------------------------------------------------
    # Stats (para el dashboard de logs)
    # ------------------------------------------------------------------

    def stats(self) -> dict:
        with self._lock:
            row = self._conn.execute("""
                SELECT
                    COUNT(*) FILTER (WHERE status='pending')      AS pending,
                    COUNT(*) FILTER (WHERE status='uploaded')     AS uploaded,
                    COUNT(*) FILTER (WHERE status='dead_letter')  AS dead_letter
                FROM pending_uploads
            """).fetchone()
        return {"pending": row[0], "uploaded": row[1], "dead_letter": row[2]}

    def close(self) -> None:
        self._conn.close()
