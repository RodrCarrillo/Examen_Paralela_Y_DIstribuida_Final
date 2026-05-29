"""
Generador de proyectos — simula envíos continuos de concursantes.

Corre en el hilo principal y alimenta project_queue.
El intervalo de generación y el número de equipos son configurables.
"""
from __future__ import annotations
import logging
import queue
import random
import threading
import time

from core.models import Project

logger = logging.getLogger(__name__)

# Equipos participantes simulados
TEAMS = [
    "AlphaCoders", "ByteBusters", "CodeNinjas", "DataDragons",
    "EdgeRunners", "FuzzLogic", "GridHackers", "HexWizards",
]


class ProjectGenerator(threading.Thread):
    """
    Genera proyectos a un ritmo configurable y los coloca en project_queue.
    Simula que los concursantes envían código continuamente.

    submit_interval: segundos entre envíos (puede ser < 1 para carga alta)
    burst_size: proyectos por tick (simula ráfagas de envíos simultáneos)
    """

    def __init__(
        self,
        project_queue: queue.Queue,
        submit_interval: float = 1.5,
        burst_size: int = 1,
        teams: list[str] | None = None,
        max_projects: int | None = None,
        node_ids: list[str] | None = None,
    ):
        super().__init__(name="ProjectGenerator", daemon=True)
        self.project_queue = project_queue
        self.submit_interval = submit_interval
        self.burst_size = burst_size
        self.teams = teams or TEAMS
        self.max_projects = max_projects
        self.node_ids = node_ids or ["node-A"]
        self._stop_event = threading.Event()
        self._count = 0

    def stop(self) -> None:
        self._stop_event.set()

    @property
    def submitted_count(self) -> int:
        return self._count

    def run(self) -> None:
        logger.info(
            "Generador iniciado: %d equipos, intervalo=%.1fs, burst=%d",
            len(self.teams), self.submit_interval, self.burst_size
        )
        while not self._stop_event.is_set():
            for _ in range(self.burst_size):
                if self.max_projects and self._count >= self.max_projects:
                    logger.info("Generador: límite de %d proyectos alcanzado.", self.max_projects)
                    return

                team = random.choice(self.teams)
                node_id = random.choice(self.node_ids)
                project = Project.generate(team=team, node_id=node_id)
                self.project_queue.put(project)
                self._count += 1
                logger.debug("→ Proyecto generado: %s/%s [%s]", team, project.project_id, node_id)

            self._stop_event.wait(timeout=self.submit_interval)

        logger.info("Generador detenido. Total generados: %d", self._count)
