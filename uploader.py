"""
Uploader asíncrono — corre en un event loop dedicado dentro de un hilo secundario.

Usa urllib (stdlib) envuelto en asyncio.get_event_loop().run_in_executor()
para hacer las llamadas HTTP de forma no bloqueante.

Por qué asyncio aquí:
- Las subidas son I/O puras (esperar respuesta HTTP).
- asyncio + executor multiplexa N esperas sin overhead de proceso.

Por qué un hilo secundario y no el hilo principal:
- El hilo principal coordina multiprocessing y señales.
- asyncio.run() bloquea el hilo que lo llama; lo aislamos en su propio hilo.
- La comunicación main→uploader es solo a través del Outbox (SQLite).
"""
from __future__ import annotations
import asyncio
import json
import logging
import random
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

from core.outbox import Outbox

logger = logging.getLogger(__name__)

# ------------------------------------------------------------------
# Configuración de reintentos: backoff exponencial con jitter
# ------------------------------------------------------------------
INITIAL_BACKOFF = 1.0    # segundos
MAX_BACKOFF = 60.0       # cap
JITTER_FACTOR = 0.2      # ±20%
MAX_CONCURRENT = 10      # Semaphore: máximo uploads en vuelo
POLL_INTERVAL = 2.0      # segundos entre polls al outbox


def _backoff_delay(attempt: int) -> float:
    """
    Calcula el tiempo de espera para el intento `attempt` (0-indexed).
    Formula: min(cap, base * 2^attempt) * (1 ± jitter)
    """
    raw = min(MAX_BACKOFF, INITIAL_BACKOFF * (2 ** attempt))
    jitter = raw * JITTER_FACTOR * (2 * random.random() - 1)
    return max(0.1, raw + jitter)


def _http_post_sync(url: str, payload: dict, node_id: str) -> tuple[int, str]:
    """
    POST HTTP síncrono con urllib (stdlib).
    Retorna (status_code, body).
    Llamado desde un ThreadPoolExecutor para no bloquear el event loop.
    """
    data = json.dumps(payload).encode()
    req = urllib.request.Request(
        url,
        data=data,
        headers={
            "Content-Type": "application/json",
            "X-Node-Id": node_id,
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except urllib.error.URLError as e:
        raise ConnectionError(str(e)) from e


# ------------------------------------------------------------------
# Uploader asíncrono
# ------------------------------------------------------------------

class AsyncUploader:
    """
    Consume registros pendientes del Outbox y los sube a la API externa.
    Diseñado para correr en un event loop dedicado (ver UploaderThread).
    """

    def __init__(self, outbox: Outbox, api_base_url: str):
        self.outbox = outbox
        self.api_base_url = api_base_url
        self._semaphore: asyncio.Semaphore | None = None
        self._executor = ThreadPoolExecutor(max_workers=MAX_CONCURRENT, thread_name_prefix="http-worker")
        self._running = True

    async def run(self) -> None:
        """Loop principal: sondea el outbox y lanza uploads concurrentes."""
        self._semaphore = asyncio.Semaphore(MAX_CONCURRENT)
        while self._running:
            pending = self.outbox.get_pending(limit=MAX_CONCURRENT * 2)
            if pending:
                tasks = [
                    asyncio.create_task(self._upload_one(record))
                    for record in pending
                ]
                await asyncio.gather(*tasks, return_exceptions=True)
            else:
                # Sin trabajo: esperar antes de volver a sondear
                await asyncio.sleep(POLL_INTERVAL)

    async def _upload_one(self, record: dict) -> None:
        """
        Intenta subir un registro con backoff exponencial.
        El Semaphore limita los uploads simultáneos globalmente.
        """
        project_id = record["project_id"]
        payload = record["payload"]
        attempt = record["attempts"]

        async with self._semaphore:
            # Espera de backoff si no es el primer intento
            if attempt > 0:
                delay = _backoff_delay(attempt)
                logger.debug(
                    "Reintento #%d para %s — esperando %.1fs",
                    attempt, project_id, delay
                )
                await asyncio.sleep(delay)

            try:
                loop = asyncio.get_event_loop()
                status, body = await loop.run_in_executor(
                    self._executor,
                    _http_post_sync,
                    f"{self.api_base_url}/results",
                    payload,
                    payload.get("node_id", "unknown"),
                )

                if 200 <= status < 300:
                    self.outbox.mark_uploaded(project_id)
                    logger.info(
                        "✓ Subida OK: %s/%s (intento %d)",
                        payload.get("team"), project_id, attempt + 1
                    )
                else:
                    logger.warning(
                        "HTTP %d al subir %s: %s",
                        status, project_id, body[:100]
                    )
                    self.outbox.mark_attempt_failed(project_id)

            except ConnectionError as e:
                logger.warning("Error de red al subir %s: %s", project_id, e)
                self.outbox.mark_attempt_failed(project_id)
            except Exception as e:
                logger.error("Error inesperado subiendo %s: %s", project_id, e)
                self.outbox.mark_attempt_failed(project_id)

    def stop(self) -> None:
        self._running = False
        self._executor.shutdown(wait=False)


# ------------------------------------------------------------------
# Hilo contenedor del event loop
# ------------------------------------------------------------------

class UploaderThread(threading.Thread):
    """
    Hilo que posee y ejecuta el event loop de asyncio del Uploader.

    Por qué un hilo y no asyncio.run() en el main:
    - El hilo principal gestiona multiprocessing y señales (Ctrl+C).
    - Separar el event loop evita interferencias entre los dos mundos.
    - La comunicación main→uploader es solo a través del Outbox (SQLite),
      que es thread-safe. No hay colas compartidas entre asyncio y threads.
    """

    def __init__(self, outbox: Outbox, api_base_url: str, name: str = "UploaderThread"):
        super().__init__(name=name, daemon=True)
        self.outbox = outbox
        self.api_base_url = api_base_url
        self._loop: asyncio.AbstractEventLoop | None = None
        self._uploader: AsyncUploader | None = None
        self._ready = threading.Event()

    def run(self) -> None:
        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)
        self._uploader = AsyncUploader(self.outbox, self.api_base_url)
        self._ready.set()
        try:
            self._loop.run_until_complete(self._uploader.run())
        finally:
            self._loop.close()

    def wait_ready(self, timeout: float = 5.0) -> None:
        self._ready.wait(timeout=timeout)

    def stop(self) -> None:
        if self._uploader:
            self._uploader.stop()
