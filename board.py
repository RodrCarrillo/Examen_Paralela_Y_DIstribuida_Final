"""
Leaderboard incremental — actualización cada 30s con publicación de deltas.

Estructura de sincronización:
- `_scores`: dict {team → mejor_puntuación} protegido por RLock.
- `_last_published`: snapshot del último estado publicado.
- threading.RLock (reentrante): permite que el timer llame a métodos
  que internamente también adquieren el lock sin deadlock.

Por qué threading y no asyncio:
- La leaderboard es estado compartido que múltiples threads actualizan
  (hilo principal recibe resultados de mp.Queue y llama a update()).
- Un Lock de threading es la herramienta natural. asyncio.Lock no es
  thread-safe y no se puede usar desde fuera del event loop.

Por qué RLock en vez de Lock:
- El timer puede llamar a publish() que llama a snapshot(),
  que también adquiere el lock — RLock evita el auto-deadlock.
"""
from __future__ import annotations
import copy
import logging
import threading
import time
from typing import Callable, Optional

from core.models import TestResult

logger = logging.getLogger(__name__)


class Leaderboard:
    """
    Tabla de clasificación en memoria con publicación incremental de deltas.
    Thread-safe para actualizaciones desde múltiples hilos.
    """

    def __init__(
        self,
        publish_interval: float = 30.0,
        on_publish: Optional[Callable[[dict], None]] = None,
    ):
        self.publish_interval = publish_interval
        self.on_publish = on_publish or self._default_publish

        # Estado principal: mejor puntuación por equipo
        self._scores: dict[str, dict] = {}
        # Snapshot del último estado publicado (para calcular deltas)
        self._last_published: dict[str, int] = {}
        # Historial de resultados para stats
        self._results: list[TestResult] = []

        self._lock = threading.RLock()
        self._timer: Optional[threading.Timer] = None
        self._publish_count = 0
        self._running = False

    # ------------------------------------------------------------------
    # Ciclo de vida
    # ------------------------------------------------------------------

    def start(self) -> None:
        self._running = True
        self._schedule_next()
        logger.info("Leaderboard iniciada (intervalo=%.0fs)", self.publish_interval)

    def stop(self) -> None:
        self._running = False
        if self._timer:
            self._timer.cancel()

    # ------------------------------------------------------------------
    # Actualización (llamado desde hilo principal al recibir TestResult)
    # ------------------------------------------------------------------

    def update(self, result: TestResult) -> None:
        """
        Actualiza la leaderboard con un nuevo resultado.
        Solo guarda la mejor puntuación de cada equipo.
        """
        with self._lock:
            team = result.team
            current_best = self._scores.get(team, {}).get("score", -1)
            self._results.append(result)

            if result.score > current_best:
                self._scores[team] = {
                    "score": result.score,
                    "pct": result.pct,
                    "project_id": result.project_id,
                    "node_id": result.node_id,
                    "updated_at": result.finished_at,
                    "attempts": self._scores.get(team, {}).get("attempts", 0) + 1,
                }
            else:
                # Actualizar contador de intentos aunque no mejore
                if team in self._scores:
                    self._scores[team]["attempts"] = self._scores[team].get("attempts", 0) + 1

    # ------------------------------------------------------------------
    # Publicación incremental
    # ------------------------------------------------------------------

    def _schedule_next(self) -> None:
        if not self._running:
            return
        self._timer = threading.Timer(self.publish_interval, self._tick)
        self._timer.daemon = True
        self._timer.name = "LeaderboardTimer"
        self._timer.start()

    def _tick(self) -> None:
        """Callback del timer: calcula delta y publica."""
        try:
            self.publish()
        finally:
            self._schedule_next()  # Re-armar siempre, incluso si publish falla

    def publish(self) -> dict:
        """
        Calcula el delta respecto al último snapshot y lo publica.
        Retorna el delta para uso en tests/logging.
        """
        with self._lock:
            self._publish_count += 1

            # Ranking actual ordenado por puntuación descendente
            ranked = sorted(
                self._scores.items(),
                key=lambda x: x[1]["score"],
                reverse=True,
            )

            # Delta: equipos cuya mejor puntuación cambió desde la última publicación
            delta = {}
            for rank, (team, data) in enumerate(ranked, start=1):
                prev_score = self._last_published.get(team)
                if prev_score != data["score"]:
                    delta[team] = {
                        "rank": rank,
                        "score": data["score"],
                        "pct": data["pct"],
                        "prev_score": prev_score,
                        "node_id": data["node_id"],
                        "attempts": data["attempts"],
                    }

            # Actualizar snapshot
            self._last_published = {
                team: data["score"] for team, data in self._scores.items()
            }

            if delta:
                self.on_publish(delta)
            else:
                logger.debug("[Leaderboard] Sin cambios en publicación #%d", self._publish_count)

            return delta

    # ------------------------------------------------------------------
    # Consultas
    # ------------------------------------------------------------------

    def snapshot(self) -> list[dict]:
        """Devuelve el ranking completo actual."""
        with self._lock:
            ranked = sorted(
                self._scores.items(),
                key=lambda x: x[1]["score"],
                reverse=True,
            )
            return [
                {"rank": i + 1, "team": team, **data}
                for i, (team, data) in enumerate(ranked)
            ]

    def stats(self) -> dict:
        with self._lock:
            total = len(self._results)
            teams = len(self._scores)
            avg_score = (
                sum(d["score"] for d in self._scores.values()) / teams
                if teams else 0
            )
            return {
                "total_results_processed": total,
                "teams_active": teams,
                "avg_best_score": round(avg_score, 1),
                "publish_count": self._publish_count,
            }

    # ------------------------------------------------------------------
    # Publicación por defecto (a consola)
    # ------------------------------------------------------------------

    @staticmethod
    def _default_publish(delta: dict) -> None:
        sep = "─" * 62
        print(f"\n{sep}")
        print(f"  📊  LEADERBOARD UPDATE  ({len(delta)} cambios)")
        print(sep)
        for team, data in sorted(delta.items(), key=lambda x: x[1]["rank"]):
            prev = data["prev_score"]
            curr = data["score"]
            arrow = "↑" if (prev is None or curr > prev) else "↓" if curr < prev else "→"
            prev_str = f"{prev}" if prev is not None else "—"
            print(
                f"  #{data['rank']:2d}  {team:<16}  {curr:2d}/50  "
                f"({data['pct']:5.1f}%)  {arrow} desde {prev_str}  "
                f"[{data['node_id']}]"
            )
        print(sep)
