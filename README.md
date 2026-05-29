Componentes del pipeline
Capa 1 — Ingesta (hilo principal + cola)
Un hilo principal ejecuta un generador de proyectos que simula envíos continuos. Cada proyecto se coloca en una queue.Queue thread-safe llamada project_queue. Esta cola actúa de buffer entre la velocidad de llegada de proyectos y la capacidad de procesamiento. Aquí no hace falta asyncio ni multiprocessing: es una operación de encolado pura y síncrona.
Capa 2 — Compilación y tests (multiprocessing.Pool)
Un pool de N workers (uno por núcleo lógico, típicamente os.cpu_count()) consume de project_queue. Cada worker recibe un proyecto, lo compila y ejecuta los ~50 tests deterministas. El resultado: un objeto TestResult con puntuación, logs y metadatos.
¿Por qué multiprocessing y no threading? El GIL de CPython impide que múltiples hilos ejecuten bytecode Python de forma paralela. Con 2 segundos de CPU intensiva por suite, usar threads significaría ejecución serie disfrazada de paralela. El Pool de procesos elude el GIL completamente.
Capa 3 — Subida a API externa (asyncio + httpx)
Los TestResult completados se colocan en una segunda estructura: una cola persistente (explicada más abajo). Un event loop de asyncio dedicado, corriendo en un hilo secundario (threading.Thread), consume esta cola y lanza corrutinas concurrentes con httpx.AsyncClient. Con asyncio.Semaphore se limita el número de subidas simultáneas (p. ej., máximo 10 en vuelo).
¿Por qué asyncio aquí y no más procesos? Las subidas son I/O puras: el proceso Python duerme esperando respuesta de la red. asyncio multiplexa miles de esperas en un solo hilo con coste de memoria mínimo. multiprocessing añadiría overhead de serialización innecesario para tareas que no consumen CPU.
Capa 4 — Leaderboard (hilo + RLock)
Un threading.Timer recurrente dispara cada 30 segundos. Lee el estado actual de resultados, recalcula el ranking y publica solo los cambios (delta) desde la última publicación. El estado compartido (un dict {equipo: puntuación}) está protegido por un threading.RLock para permitir lecturas reentrantes sin deadlock.




hackathon/
├── main.py                  ← Orquestador, arranque y apagado
├── core/
│   ├── models.py            ← Project, TestResult (pickle-safe)
│   └── outbox.py            ← SQLite WAL, patrón transactional outbox
├── nodes/
│   ├── runner.py            ← Función pura para multiprocessing.Pool
│   └── executor.py          ← NodeExecutor + ProjectIngester (round-robin)
├── api/
│   ├── uploader.py          ← AsyncUploader + UploaderThread (asyncio en hilo)
│   └── mock_server.py       ← Servidor HTTP con 20% fallos, latencia variable
├── leaderboard/
│   └── board.py             ← Leaderboard con RLock + timer de deltas
└── utils/
    ├── generator.py         ← Genera proyectos de equipos simulados
    └── dispatcher.py        ← Enruta TestResult → Outbox + Leaderboard

    # Ejecución básica (60s, 2 nodos, intervalo 1.2s)
python main.py

# Personalizado
python main.py --duration 120 --nodes 3 --workers 4 --interval 0.8 --lb-interval 30
