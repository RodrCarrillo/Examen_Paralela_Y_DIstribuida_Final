"""
Runner de tests — ejecuta en workers de multiprocessing.Pool.

Cada llamada a `run_tests(project)` ocurre en un proceso OS separado,
eludiendo el GIL para trabajo CPU-intensivo real (~2s por suite).

NO importar aquí nada que tenga estado de threading/asyncio:
los procesos hijo heredan el estado del padre por fork, lo que puede
corromper locks y file descriptors.
"""
from __future__ import annotations
import random
import time

from core.models import Project, TestResult

NUM_TESTS = 50
# Simulamos ~2s de CPU real usando busy-wait proporcional a la complejidad del código
BASE_CPU_TIME = 1.8


def run_tests(project: Project) -> TestResult:
    """
    Punto de entrada para Pool.apply_async().
    Compila el proyecto y ejecuta NUM_TESTS tests deterministas.
    Retorna un TestResult serializable (pickle-safe).
    """
    t_start = time.perf_counter()

    # --- Fase 1: compilación ---
    compile_ok, compile_error = _compile_project(project.code)

    if not compile_ok:
        cpu_time = time.perf_counter() - t_start
        return TestResult(
            project_id=project.project_id,
            team=project.team,
            node_id=project.node_id,
            score=0,
            total_tests=NUM_TESTS,
            passed=[],
            failed=[f"test_{i:02d}" for i in range(NUM_TESTS)],
            compile_ok=False,
            cpu_time_s=round(cpu_time, 3),
            error_log=compile_error,
        )

    # --- Fase 2: ejecución de tests ---
    passed, failed = _execute_test_suite(project)

    cpu_time = time.perf_counter() - t_start
    return TestResult(
        project_id=project.project_id,
        team=project.team,
        node_id=project.node_id,
        score=len(passed),
        total_tests=NUM_TESTS,
        passed=passed,
        failed=failed,
        compile_ok=True,
        cpu_time_s=round(cpu_time, 3),
    )


# ------------------------------------------------------------------
# Implementación interna
# ------------------------------------------------------------------

def _compile_project(code: str) -> tuple[bool, str]:
    """Compila el código Python del proyecto."""
    try:
        compile(code, "<project>", "exec")
        return True, ""
    except SyntaxError as e:
        return False, f"SyntaxError: {e}"
    except Exception as e:
        return False, str(e)


def _execute_test_suite(project: Project) -> tuple[list[str], list[str]]:
    """
    Simula NUM_TESTS tests deterministas.

    La semilla es project_id → mismos tests producen mismo resultado
    (determinista), pero varía entre proyectos.

    El bucle incluye trabajo CPU real (cálculo de primos) para simular
    el coste de ~2s de una suite de tests real.
    """
    rng = random.Random(project.project_id)
    passed, failed = [], []

    for i in range(NUM_TESTS):
        test_name = f"test_{i:02d}"
        # Trabajo CPU: buscar primos hasta N (simula ejecución real)
        _cpu_work(rng.randint(200, 600))
        # Resultado determinista basado en proyecto + índice de test
        if rng.random() < _pass_probability(project.code):
            passed.append(test_name)
        else:
            failed.append(test_name)

    return passed, failed


def _pass_probability(code: str) -> float:
    """
    Heurística: código más largo → mayor probabilidad de pasar.
    Simula que proyectos más elaborados pasan más tests.
    """
    length = len(code)
    base = 0.45 + min(length / 2000, 0.45)  # entre 0.45 y 0.90
    return base


def _cpu_work(n: int) -> int:
    """Trabajo CPU real: criba de Eratóstenes hasta n."""
    sieve = [True] * (n + 1)
    sieve[0] = sieve[1] = False
    for i in range(2, int(n**0.5) + 1):
        if sieve[i]:
            for j in range(i * i, n + 1, i):
                sieve[j] = False
    return sum(sieve)
