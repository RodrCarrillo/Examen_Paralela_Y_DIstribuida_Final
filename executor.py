"""
NodeExecutor — gestiona el multiprocessing.Pool y enruta resultados.

Corre en el proceso principal.
Consume proyectos de project_queue y despacha a Pool workers.
Los resultados llegan via callback y se colocan en result_queue
(hacia el outbox y la leaderboard).

Diseño deliberado:
- Pool.apply_async() con callback: no bloqueamos el hilo principal.
- El callback se ejecuta en un hilo interno del Pool (pool worker thread),
  por eso result_queue debe ser thread-safe → usamos queue.Queue.
"""
from __future__ import annotations
import logging
import multiprocessing
import os
import queue
import threading
from typing import Callable

from core.models import Project, TestResult
from nodes.runner import run_tests

logger = logging.getLogger(__name__)


class NodeExecutor:
    """
    Abstrae un 'nodo ejecutor'.
    En producción real, cada nodo correría en una máquina distinta
    consumiendo de una cola distribuida (RabbitMQ, Redis Streams).
    Aquí simulamos N nodos como N workers del mismo Pool en un ordenador.
    """

    def __init__(
        self,
        node_id: str,
        n_workers: int | None = None,
        result_queue: queue.Queue | None = None,
    ):
        self.node_id = node_id
        self.n_workers = n_workers or max(1, os.cpu_count() - 1)
        self.result_queue: queue.Queue = result_queue or queue.Queue()
        self._pool: multiprocessing.Pool | None = None
        self._active_jobs = 0
        self._jobs_lock = threading.Lock()
        self._shutdown = threading.Event()

    # ------------------------------------------------------------------
    # Ciclo de vida
    # ------------------------------------------------------------------

    def start(self) -> None:
        """Inicializa el Pool. Llamar antes de submit_project()."""
        logger.info("[%s] Iniciando Pool con %d workers", self.node_id, self.n_workers)
        # maxtasksperchild: recicla workers cada 20 tareas para liberar memoria
        self._pool = multiprocessing.Pool(
            processes=self.n_workers,
            maxtasksperchild=20,
        )

    def stop(self, timeout: float = 30.0) -> None:
        """Cierra el Pool esperando que terminen los jobs en vuelo."""
        self._shutdown.set()
        if self._pool:
            logger.info("[%s] Cerrando Pool...", self.node_id)
            self._pool.close()
            self._pool.join()
            logger.info("[%s] Pool cerrado.", self.node_id)

    # ------------------------------------------------------------------
    # Envío de proyectos
    # ------------------------------------------------------------------

    def submit_project(self, project: Project) -> None:
        """
        Envía un proyecto al Pool de forma no bloqueante.
        El resultado llegará via _on_result() en un hilo interno del Pool.
        """
        if not self._pool or self._shutdown.is_set():
            return

        with self._jobs_lock:
            self._active_jobs += 1

        self._pool.apply_async(
            run_tests,
            args=(project,),
            callback=self._on_result,
            error_callback=self._on_error,
        )

    # ------------------------------------------------------------------
    # Callbacks (ejecutados en hilo interno del Pool, son thread-safe)
    # ------------------------------------------------------------------

    def _on_result(self, result: TestResult) -> None:
        """Llamado cuando un worker termina exitosamente."""
        with self._jobs_lock:
            self._active_jobs -= 1
        # queue.Queue.put() es thread-safe
        self.result_queue.put(result)
        logger.debug(
            "[%s] ✓ %s/%s — %d/%d tests",
            self.node_id, result.team, result.project_id,
            result.score, result.total_tests,
        )

    def _on_error(self, exc: Exception) -> None:
        """Llamado si el worker lanza una excepción no capturada."""
        with self._jobs_lock:
            self._active_jobs -= 1
        logger.error("[%s] Error en worker: %s", self.node_id, exc)

    # ------------------------------------------------------------------
    # Propiedades de estado
    # ------------------------------------------------------------------

    @property
    def active_jobs(self) -> int:
        with self._jobs_lock:
            return self._active_jobs


class ProjectIngester(threading.Thread):
    """
    Hilo que consume de project_queue y despacha a los NodeExecutors.
    Simula un balanceador de carga round-robin entre nodos.
    """

    def __init__(
        self,
        project_queue: queue.Queue,
        executors: list[NodeExecutor],
        name: str = "ProjectIngester",
    ):
        super().__init__(name=name, daemon=True)
        self.project_queue = project_queue
        self.executors = executors
        self._stop_event = threading.Event()
        self._rr_idx = 0

    def stop(self) -> None:
        self._stop_event.set()

    def run(self) -> None:
        logger.info("ProjectIngester iniciado con %d nodos", len(self.executors))
        while not self._stop_event.is_set():
            try:
                project: Project = self.project_queue.get(timeout=0.5)
            except queue.Empty:
                continue

            # Round-robin entre ejecutores
            executor = self.executors[self._rr_idx % len(self.executors)]
            self._rr_idx += 1
            executor.submit_project(project)
            self.project_queue.task_done()
