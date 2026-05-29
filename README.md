Explicación del diseño
Nodos de ejecución (multiprocessing)
Cada “nodo” es un proceso independiente (node_worker). Reciben proyectos de una cola compartida (JoinableQueue) y ejecutan run_test_suite, una función determinista que simula 50 tests pesados (~2 s de CPU cada uno, aquí acortados para la demo). Los resultados se vuelcan en otra cola results_queue.

Coordinación asíncrona (asyncio)
El bucle principal de asyncio:

Lanza un colector que, mediante un ThreadPoolExecutor, convierte la recepción bloqueante de results_queue.get() en una corrutina.

Ese colector introduce los resultados en una asyncio.Queue (async_results).

Un upload_worker consume esa cola y, para cada resultado nuevo, lo almacena en SQLite (patrón outbox persistente) y actualiza la Leaderboard (en memoria).

A continuación, el uploader revisa la tabla pending y, para cada entrada lista, intenta subir los datos a la API externa simulada. Si falla, aplica backoff exponencial y reprograma el intento; si tiene éxito, borra el registro.

Persistencia ante fallos (SQLite)
La clase UploadManager encapsula una base de datos SQLite. Los resultados se guardan antes de intentar la subida. Si el proceso muere o la API falla repetidamente, los datos no se pierden; al reiniciar, los pendientes se reintentarán automáticamente.

Leaderboard con actualización incremental (threading)

Leaderboard guarda un diccionario project_id -> score y una lista ordenada, protegidos por un Lock.

Cada vez que llega un nuevo resultado, se marca una bandera _dirty.

Un hilo separado (leaderboard_updater) espera 30 segundos y, si la bandera está activa, reconstruye la lista ordenada. Así se evita el cálculo innecesario cuando no hay cambios (tal como sugeriste).

Para exponer la tabla, un servidor HTTP asíncrono (aiohttp) responde a /leaderboard con la versión más reciente. Esto permite que múltiples clientes consulten sin bloquear el sistema principal.

Simulación de varios nodos en un solo ordenador
Se lanzan varios procesos (por ejemplo, 3) que comparten las colas. Cada uno actúa como un “nodo independiente” que tomaría proyectos de una cola distribuida real (Redis, RabbitMQ). La arquitectura es fácilmente escalable a máquinas distintas simplemente reemplazando las multiprocessing.Queue por una cola de mensajes en red.

Puntos clave de la combinación de concurrencia

CPU‑bound (tests): procesos separados, evitando el GIL.

I/O‑bound (subidas HTTP): asyncio con httpx (aunque en esta demo la subida se simula, la estructura está preparada para usar un httpx.AsyncClient).

Tarea periódica de la leaderboard: un hilo ligero, porque solo lee y reorganiza datos en memoria cada 30 s, sin interferir con el event loop de asyncio. Se sincroniza mediante un Lock y una bandera.

Puente entre procesos y asyncio: un ThreadPoolExecutor dedicado convierte operaciones bloqueantes (leer de una multiprocessing.Queue) en awaitables.

Esta implementación satisface todos los requisitos de tu caso práctico y muestra cómo integrar de manera limpia multiprocessing, asyncio y threading, justificando cada elección y previendo fallos.
