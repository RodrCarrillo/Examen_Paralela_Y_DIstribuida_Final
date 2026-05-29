"""
ResultDispatcher — consume TestResults del result_queue y los enruta.

Corre en el hilo principal (o un hilo dedicado).
Es el único punto que escribe en Outbox y Leaderboard, evitando
condiciones de carrera al centralizar el acceso.

Flujo:
  NodeExecutor._on_result() → result_queue → ResultDispatcher
    → Outbox.enqueue()    (para subida API)
    → Leaderboard.update() (para ranking)
"""
from __future__ import annotations
import logging
import queue
import threading

from core.models import TestResult
from core.outbox import Outbox
from leaderboard.board import Leaderboard

logger = logging.getLogger(__name__)


class ResultDispatcher(threading.Thread):
    """
    Hilo que drena result_queue y despacha a Outbox + Leaderboard.
    Al centralizarlo en un único hilo, eliminamos la necesidad de locks
    en Outbox.enqueue() y Leaderboard.update() para esta ruta de escritura.
    (El lock en Leaderboard sigue siendo necesario porque el timer también lee.)
    """

    def __init__(
        self,
        result_queue: queue.Queue,
        outbox: Outbox,
        leaderboard: Leaderboard,
        name: str = "ResultDispatcher",
    ):
        super().__init__(name=name, daemon=True)
        self.result_queue = result_queue
        self.outbox = outbox
        self.leaderboard = leaderboard
        self._stop_event = threading.Event()
        self._processed = 0

    def stop(self) -> None:
        self._stop_event.set()

    @property
    def processed_count(self) -> int:
        return self._processed

    def run(self) -> None:
        logger.info("ResultDispatcher iniciado.")
        while not self._stop_event.is_set():
            try:
                result: TestResult = self.result_queue.get(timeout=0.5)
            except queue.Empty:
                continue

            try:
                # 1. Persistir en outbox ANTES que cualquier otra cosa
                self.outbox.enqueue(result)

                # 2. Actualizar leaderboard en memoria
                self.leaderboard.update(result)

                self._processed += 1
                logger.info(
                    "[Dispatcher] ✓ %s/%s — score=%d/%d (%.1f%%) [%s] | total=%d",
                    result.team, result.project_id,
                    result.score, result.total_tests, result.pct,
                    result.node_id, self._processed,
                )
            except Exception as e:
                logger.error("[Dispatcher] Error procesando %s: %s", result.project_id, e)
            finally:
                self.result_queue.task_done()

        logger.info("ResultDispatcher detenido. Procesados: %d", self._processed)
