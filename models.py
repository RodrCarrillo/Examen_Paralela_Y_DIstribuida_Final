"""
Modelos de datos compartidos entre todos los componentes.
Usamos dataclasses para serialización limpia con pickle (requerido por multiprocessing).
"""
from __future__ import annotations
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class UploadStatus(str, Enum):
    PENDING = "pending"
    UPLOADED = "uploaded"
    DEAD_LETTER = "dead_letter"


@dataclass
class Project:
    """Proyecto enviado por un concursante."""
    project_id: str
    team: str
    code: str
    submitted_at: float = field(default_factory=time.time)
    node_id: str = "node-A"

    @classmethod
    def generate(cls, team: str, node_id: str = "node-A") -> "Project":
        pid = str(uuid.uuid4())[:8]
        code = _generate_fake_code(team, pid)
        return cls(project_id=pid, team=team, code=code, node_id=node_id)


@dataclass
class TestResult:
    """Resultado de compilar y ejecutar la suite de tests de un proyecto."""
    project_id: str
    team: str
    node_id: str
    score: int           # 0-50 (tests pasados)
    total_tests: int     # siempre 50
    passed: list[str]
    failed: list[str]
    compile_ok: bool
    cpu_time_s: float
    finished_at: float = field(default_factory=time.time)
    upload_status: UploadStatus = UploadStatus.PENDING
    upload_attempts: int = 0
    error_log: str = ""

    @property
    def pct(self) -> float:
        return round(self.score / self.total_tests * 100, 1)


def _generate_fake_code(team: str, pid: str) -> str:
    """Genera código Python sintético para simulación."""
    return f"""
# Proyecto {pid} — Equipo {team}
def solve(n):
    if n <= 1:
        return n
    return solve(n-1) + solve(n-2)

def main():
    results = [solve(i) for i in range(10)]
    print(results)

if __name__ == '__main__':
    main()
""".strip()
