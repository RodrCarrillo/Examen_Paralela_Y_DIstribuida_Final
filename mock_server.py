"""
Servidor API externo simulado.

En vez de levantar un servidor HTTP real, usamos un servidor WSGI ligero
con http.server para simular una API lenta y poco fiable.
Corre en un hilo daemon separado.

Comportamiento simulado:
- 20% de las peticiones fallan con HTTP 503 (API poco fiable)
- 10% tienen latencia extra de 3-8s (API lenta)
- El resto responde en 0.1-0.5s con HTTP 200
"""
from __future__ import annotations
import json
import logging
import random
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import ClassVar

logger = logging.getLogger(__name__)

FAIL_RATE = 0.20       # 20% de fallos
SLOW_RATE = 0.10       # 10% de respuestas lentas
SLOW_DELAY_RANGE = (3, 8)
NORMAL_DELAY_RANGE = (0.05, 0.4)


class _MockAPIHandler(BaseHTTPRequestHandler):
    received_count: ClassVar[int] = 0
    _count_lock: ClassVar[threading.Lock] = threading.Lock()

    def do_POST(self):
        content_length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(content_length)

        roll = random.random()

        # Simular fallo
        if roll < FAIL_RATE:
            delay = random.uniform(0.05, 0.2)
            time.sleep(delay)
            self._respond(503, {"error": "Service Unavailable"})
            logger.debug("[MockAPI] 503 — fallo simulado")
            return

        # Simular lentitud
        if roll < FAIL_RATE + SLOW_RATE:
            delay = random.uniform(*SLOW_DELAY_RANGE)
            time.sleep(delay)
        else:
            delay = random.uniform(*NORMAL_DELAY_RANGE)
            time.sleep(delay)

        try:
            data = json.loads(body)
            with _MockAPIHandler._count_lock:
                _MockAPIHandler.received_count += 1
                n = _MockAPIHandler.received_count
            logger.debug("[MockAPI] 200 — recibido #%d: %s/%s", n, data.get("team"), data.get("project_id"))
            self._respond(200, {"ok": True, "count": n})
        except Exception as e:
            self._respond(400, {"error": str(e)})

    def _respond(self, status: int, body: dict) -> None:
        payload = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, fmt, *args):
        pass  # Silenciamos los logs por defecto de BaseHTTPRequestHandler


class MockAPIServer(threading.Thread):
    """Hilo daemon que sirve el MockAPI en localhost:PORT."""

    def __init__(self, port: int = 18080):
        super().__init__(name="MockAPIServer", daemon=True)
        self.port = port
        self.base_url = f"http://localhost:{port}"
        self._server: HTTPServer | None = None
        self._ready = threading.Event()

    def run(self) -> None:
        self._server = HTTPServer(("localhost", self.port), _MockAPIHandler)
        self._ready.set()
        logger.info("[MockAPI] Escuchando en %s (fail_rate=%.0f%%)", self.base_url, FAIL_RATE * 100)
        self._server.serve_forever()

    def wait_ready(self, timeout: float = 5.0) -> None:
        self._ready.wait(timeout=timeout)

    def stop(self) -> None:
        if self._server:
            self._server.shutdown()

    @property
    def received_count(self) -> int:
        return _MockAPIHandler.received_count
