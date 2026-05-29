"""
main.py — Punto de entrada del sistema de hackathon.

Orquesta todos los componentes:
  1. MockAPIServer      → servidor HTTP simulado (hilo daemon)
  2. NodeExecutor(s)    → multiprocessing.Pool(s) para tests CPU
  3. ProjectGenerator   → produce proyectos continuamente (hilo daemon)
  4. ProjectIngester    → despacha proyectos a nodos (hilo daemon)
  5. ResultDispatcher   → enruta resultados a Outbox + Leaderboard (hilo daemon)
  6. UploaderThread     → event loop asyncio para subidas (hilo daemon)
  7. Leaderboard        → ranking con timer de 30s (hilo daemon)

Uso:
  python main.py [--duration 120] [--nodes 2] [--workers 4] [--interval 1.5]

Ctrl+C: apagado ordenado con estadísticas finales.
"""
from __future__ import annotations
import argparse
import logging
import queue
import signal
import sys
import time
import threading
from pathlib import Path

# Importaciones del sistema
from api.mock_server import MockAPIServer
from api.uploader import UploaderThread
from core.outbox import Outbox
from leaderboard.board import Leaderboard
from nodes.executor import NodeExecutor, ProjectIngester
from utils.dispatcher import ResultDispatcher
from utils.generator import ProjectGenerator, TEAMS

# ------------------------------------------------------------------
# Logging
# ------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(threadName)-20s] %(levelname)-7s %(message)s",
    datefmt="%H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("hackathon.log", mode="w"),
    ],
)
logger = logging.getLogger(__name__)

# Silenciar httpx y urllib3 para no saturar logs
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("urllib3").setLevel(logging.WARNING)


# ------------------------------------------------------------------
# Argumentos
# ------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Sistema de evaluación para hackathon")
    p.add_argument("--duration",  type=float, default=60.0,  help="Segundos de ejecución (default: 60)")
    p.add_argument("--nodes",     type=int,   default=2,     help="Número de nodos simulados (default: 2)")
    p.add_argument("--workers",   type=int,   default=None,  help="Workers por nodo (default: cpu_count-1)")
    p.add_argument("--interval",  type=float, default=1.2,   help="Intervalo entre proyectos en segundos (default: 1.2)")
    p.add_argument("--api-port",  type=int,   default=18080, help="Puerto del mock API (default: 18080)")
    p.add_argument("--lb-interval", type=float, default=15.0, help="Intervalo de leaderboard en segundos (default: 15)")
    p.add_argument("--max-projects", type=int, default=None, help="Límite de proyectos a generar (opcional)")
    return p.parse_args()


# ------------------------------------------------------------------
# Orquestador principal
# ------------------------------------------------------------------

def main() -> None:
    args = parse_args()

    print("\n" + "═" * 62)
    print("  🏆  HACKATHON EVALUATION SYSTEM")
    print("═" * 62)
    print(f"  Nodos simulados : {args.nodes}")
    print(f"  Duración        : {args.duration}s")
    print(f"  Intervalo envíos: {args.interval}s")
    print(f"  Leaderboard cada: {args.lb_interval}s")
    print(f"  Equipos         : {len(TEAMS)}")
    print("═" * 62 + "\n")

    # Limpiar base de datos anterior si existe
    db_path = Path("hackathon_outbox.db")
    if db_path.exists():
        db_path.unlink()
        logger.info("Base de datos anterior eliminada.")

    # ------------------------------------------------------------------
    # 1. Estructuras compartidas
    # ------------------------------------------------------------------
    project_queue: queue.Queue = queue.Queue(maxsize=200)
    result_queue: queue.Queue = queue.Queue()
    outbox = Outbox(db_path)

    # ------------------------------------------------------------------
    # 2. Mock API Server
    # ------------------------------------------------------------------
    api_server = MockAPIServer(port=args.api_port)
    api_server.start()
    api_server.wait_ready()
    logger.info("Mock API listo en %s", api_server.base_url)

    # ------------------------------------------------------------------
    # 3. Leaderboard
    # ------------------------------------------------------------------
    leaderboard = Leaderboard(publish_interval=args.lb_interval)
    leaderboard.start()

    # ------------------------------------------------------------------
    # 4. Result Dispatcher
    # ------------------------------------------------------------------
    dispatcher = ResultDispatcher(result_queue, outbox, leaderboard)
    dispatcher.start()

    # ------------------------------------------------------------------
    # 5. Uploader asíncrono
    # ------------------------------------------------------------------
    uploader_thread = UploaderThread(outbox, api_server.base_url)
    uploader_thread.start()
    uploader_thread.wait_ready()
    logger.info("Uploader asíncrono listo.")

    # ------------------------------------------------------------------
    # 6. Nodos ejecutores (cada uno con su Pool)
    # ------------------------------------------------------------------
    node_ids = [f"node-{chr(65 + i)}" for i in range(args.nodes)]  # node-A, node-B, ...
    executors = []
    for node_id in node_ids:
        ex = NodeExecutor(
            node_id=node_id,
            n_workers=args.workers,
            result_queue=result_queue,
        )
        ex.start()
        executors.append(ex)
    logger.info("Nodos iniciados: %s", node_ids)

    # ------------------------------------------------------------------
    # 7. Generador + Ingester
    # ------------------------------------------------------------------
    generator = ProjectGenerator(
        project_queue=project_queue,
        submit_interval=args.interval,
        teams=TEAMS,
        max_projects=args.max_projects,
        node_ids=node_ids,
    )

    ingester = ProjectIngester(
        project_queue=project_queue,
        executors=executors,
    )

    # ------------------------------------------------------------------
    # Señal de apagado limpio con Ctrl+C
    # ------------------------------------------------------------------
    shutdown_event = threading.Event()

    def _handle_sigint(sig, frame):
        print("\n\n⚠  Señal de interrupción recibida. Apagando...\n")
        shutdown_event.set()

    signal.signal(signal.SIGINT, _handle_sigint)

    # ------------------------------------------------------------------
    # Arranque
    # ------------------------------------------------------------------
    ingester.start()
    generator.start()

    logger.info("Sistema en marcha. Ejecutando durante %.0fs...", args.duration)

    # Esperar duración o Ctrl+C
    shutdown_event.wait(timeout=args.duration)

    # ------------------------------------------------------------------
    # Apagado ordenado
    # ------------------------------------------------------------------
    print("\n" + "─" * 62)
    print("  Iniciando apagado ordenado...")
    print("─" * 62)

    # 1. Detener generación de nuevos proyectos
    generator.stop()
    ingester.stop()
    generator.join(timeout=3)
    ingester.join(timeout=3)
    logger.info("Generador e Ingester detenidos.")

    # 2. Esperar que los nodos terminen los jobs en vuelo
    logger.info("Esperando que los workers terminen jobs en vuelo...")
    for ex in executors:
        ex.stop(timeout=30)
    logger.info("Todos los workers terminados.")

    # 3. Esperar que el dispatcher procese la cola
    result_queue.join()
    dispatcher.stop()
    dispatcher.join(timeout=5)
    logger.info("Dispatcher detenido.")

    # 4. Publicación final de leaderboard
    leaderboard.publish()
    leaderboard.stop()

    # 5. Dar tiempo al uploader para terminar pendientes
    logger.info("Esperando subidas pendientes (máx 15s)...")
    time.sleep(5)
    uploader_thread.stop()

    # 6. Detener API mock
    api_server.stop()

    # ------------------------------------------------------------------
    # Estadísticas finales
    # ------------------------------------------------------------------
    print("\n" + "═" * 62)
    print("  📈  ESTADÍSTICAS FINALES")
    print("═" * 62)
    print(f"  Proyectos generados : {generator.submitted_count}")
    print(f"  Resultados procesados: {dispatcher.processed_count}")

    lb_stats = leaderboard.stats()
    print(f"  Equipos activos     : {lb_stats['teams_active']}")
    print(f"  Puntuación media    : {lb_stats['avg_best_score']:.1f}/50")
    print(f"  Publicaciones LB    : {lb_stats['publish_count']}")

    outbox_stats = outbox.stats()
    print(f"  Subidas completadas : {outbox_stats['uploaded']}")
    print(f"  Subidas pendientes  : {outbox_stats['pending']}")
    print(f"  Dead letters        : {outbox_stats['dead_letter']}")
    print(f"  Mock API recibió    : {api_server.received_count}")

    print("\n  🏆  RANKING FINAL")
    print("─" * 62)
    for entry in leaderboard.snapshot():
        print(
            f"  #{entry['rank']:2d}  {entry['team']:<16}  "
            f"{entry['score']:2d}/50  ({entry['pct']:5.1f}%)  "
            f"intentos={entry['attempts']}  [{entry['node_id']}]"
        )
    print("═" * 62)
    print(f"\n  Log completo en: hackathon.log")
    print(f"  Outbox en: hackathon_outbox.db\n")

    outbox.close()


if __name__ == "__main__":
    # IMPORTANTE: en macOS/Windows con spawn, el guard if __name__ == '__main__'
    # es OBLIGATORIO para evitar que los procesos hijo re-ejecuten el script.
    import multiprocessing
    multiprocessing.freeze_support()
    main()
