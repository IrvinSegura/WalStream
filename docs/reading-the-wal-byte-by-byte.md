# Leyendo el WAL de PostgreSQL byte por byte: cómo construí un CDC que no pierde eventos

Cada vez que una aplicación necesita enterarse de que algo cambió en su base de datos aparece la
misma tentación: un `SELECT ... WHERE updated_at > :ultimo` cada pocos segundos, o un trigger que
escribe en una tabla de "eventos", o publicar a una cola en el mismo método que hace el `INSERT`.
Las tres fallan de formas conocidas. El polling no ve los `DELETE` y llega tarde; los triggers
cuestan en cada escritura y viven en el esquema de otro equipo; la escritura doble se desincroniza
en cuanto una de las dos operaciones falla y la otra no.

PostgreSQL ya resuelve este problema para sí mismo. Cada cambio queda escrito, antes que en
cualquier otro lugar, en el *write-ahead log* (WAL), y las réplicas lógicas leen ese log para
mantenerse al día. WalStream es un motor de *change data capture* (CDC) que se conecta como una
de esas réplicas, lee el WAL a través del plugin integrado `pgoutput` y convierte cada `INSERT`,
`UPDATE`, `DELETE` y `TRUNCATE` en un evento JSON para un archivo, un webhook o Redis Streams.

Este artículo cuenta cómo funciona por dentro, qué decisiones tomé y, sobre todo, cómo comprobé
que no pierde eventos.

## El WAL, el LSN y el slot

El WAL es una secuencia de bytes que solo crece. Cada posición en él es un **LSN** (*log
sequence number*), un entero de 64 bits que PostgreSQL escribe como dos mitades en hexadecimal:
`0/1C244D8`. Todo lo que WalStream hace gira alrededor de ese número.

Para leer el WAL de forma lógica hacen falta dos objetos en el servidor:

- Una **publicación** (`CREATE PUBLICATION ... FOR TABLE ...`), que dice qué tablas interesan.
- Un **slot de replicación lógica**, que recuerda hasta dónde llegó el lector
  (`confirmed_flush_lsn`). PostgreSQL conserva todo el WAL posterior a esa posición, aunque el
  lector se desconecte durante horas, y una nueva conexión retoma justo ahí.

El slot es lo que hace posible no perder nada, y también lo más peligroso: un slot que nadie
avanza retiene WAL hasta llenar el disco. Por eso `max_slot_wal_keep_size` no es opcional, y por
eso WalStream expone el WAL retenido como métrica.

## Los bytes de un `UPDATE`

`pgoutput` envía mensajes binarios con un formato documentado pero austero. Decidí escribir el
decodificador a mano en lugar de usar `wal2json`: no requiere instalar nada en el servidor (viene
con PostgreSQL desde la versión 10) y obliga a entender el protocolo. Este es un `UPDATE` real,
capturado de PostgreSQL 18:

```text
55                      'U'  Update
00 00 40 07             OID de la tabla: 16391
4e                      'N'  sigue la tupla nueva
00 03                   3 columnas
74 00 00 00 01 31       't' texto, 1 byte:   "1"
74 00 00 00 13 6d 65…   't' texto, 19 bytes: "mechanical keyboard"
74 00 00 00 0f c3 bc…   't' texto, 15 bytes: "ünïcödé ✓" (UTF-8)
```

Varias cosas saltan a la vista:

- **El mensaje no dice qué tabla es**, solo su OID. El nombre y las columnas llegaron antes en un
  mensaje `Relation`, y el decodificador tiene que recordarlo. Si la tabla cambia (`ALTER TABLE`),
  llega otro `Relation` y los eventos siguientes usan la nueva versión del esquema.
- **Todos los valores van como texto**, en el formato de salida de cada tipo. Convertir
  `"1299.00"` en un `numeric` sin perder precisión, o `"2026-11-24 19:03:15.56+00"` en un
  instante UTC, es trabajo del `TypeConverter`, no del protocolo.
- **No hay fila anterior.** Con la *replica identity* por defecto, PostgreSQL solo envía la fila
  vieja si cambió la clave primaria. Con `REPLICA IDENTITY FULL` la envía completa, marcada con
  `O` en vez de `N`.
- **Hay un tercer marcador además de `t` (texto) y `n` (null): `u`**, "sin cambios". Un valor
  grande guardado fuera de la fila (TOAST) que no cambió no se reenvía. Tratarlo como `null` sería
  un error silencioso y grave, así que el evento lo lista aparte en `unchangedToast`.

El decodificador (`PgOutputDecoder`) es una función pura de bytes a registros tipados (`Begin`,
`Relation`, `Insert`, `Update`...), sin I/O. Lo pruebo con *golden files*: mensajes capturados byte
por byte de un PostgreSQL real, uno por tipo y variante.

## De mensajes a transacciones

Un cambio aislado no sirve de mucho; lo que importa es la transacción. `pgoutput` envía cada
transacción completa, después de su commit, entre un `Begin` y un `Commit`. El
`TransactionAssembler` junta los cambios de cada una en un `TransactionBatch` y les da a sus
eventos un **ID determinista**: `<LSN del commit>:<posición en la transacción>`, como
`0/1C6D8A8:1`. Si el mismo cambio se envía dos veces, llega con el mismo ID. Esa es la pieza que
permite la garantía siguiente.

## Al menos una vez, y nunca menos

Garantizar *exactly-once* de punta a punta requiere que el destino participe en una transacción
con el origen. Un webhook o un archivo no pueden. Así que WalStream garantiza **al menos una
vez**: un cambio puede llegar repetido, con el mismo ID, pero nunca se pierde. El consumidor
descarta duplicados por ID.

La regla que lo sostiene es simple de decir: **solo se confirma a PostgreSQL una posición cuando
todos los sinks la entregaron**. Cada sink tiene su propia cola acotada y su hilo virtual, y
reporta hasta dónde entregó. El `OffsetTracker` calcula el mínimo entre todos, y ese mínimo es lo
que se envía como `confirmed_flush_lsn`. Si el proceso muere en cualquier momento, el slot sigue
en una posición que todos los sinks ya tenían, y la siguiente ejecución reenvía lo demás.

Hay dos detalles que costaron más que la regla:

- **Un sink lento no puede tumbar la conexión.** Cuando su cola se llena, el lector deja de leer
  el stream, pero PostgreSQL cierra una conexión de replicación que no responde en
  `wal_sender_timeout` (60 s). Así que mientras espera, el lector sigue enviando *status updates*
  al menos una vez por segundo: deja de leer, nunca de contestar.
- **Un sink particionado no avanza en orden.** Con varias particiones por clave primaria, la
  partición 3 puede ir por delante de la 1. Cada sink lleva una marca de agua por transacción, y
  solo cuenta como entregada la posición hasta la cual todas las partes de todas las
  transacciones anteriores llegaron.

## Probarlo matándolo

Una garantía así no se demuestra con pruebas unitarias. `CrashRecoveryIT` corre WalStream como un
proceso aparte mientras otro hilo hace transacciones aleatorias de inserts, updates y deletes, y
lo mata con `SIGKILL` en momentos aleatorios, cien veces. Al final, la salida deduplicada por ID y
aplicada en orden tiene que ser idéntica a la tabla. Cero eventos perdidos en las cien.

Al final agregué otra clase de caos: la red. Con Toxiproxy entre WalStream y
PostgreSQL (`NetworkChaosIT`), probé latencia con jitter, una conexión cortada a mitad del stream y
un webhook cuyas respuestas se pierden. Las tres se comportaron como esperaba. La cuarta no.

**Una red que descarta paquetes sin cerrar la conexión dejaba a WalStream colgado para
siempre.** Es lo que pasa cuando un firewall o un NAT olvida una conexión, y desde el cliente es
indistinguible de una base tranquila: no llega nada, y los *status updates* salen sin error porque
el kernel los acepta en su buffer. El keepalive de TCP lo notaría, pero tras unas dos horas.
PostgreSQL manda sus propios keepalives solo si no oye al cliente, y WalStream le habla cada diez
segundos.

La solución reutiliza algo que ya existía. Para que el slot avance cuando solo cambian tablas no
publicadas, WalStream escribe cada 30 s un mensaje lógico en el WAL (`pg_logical_emit_message`), y
ese mensaje vuelve por el stream. Es decir: con heartbeats activos, un stream sano recibe algo al
menos cada 30 segundos. Si pasan cinco minutos sin recibir nada, la conexión es sospechosa, pero
todavía no está muerta: el servidor puede estar decodificando una transacción enorme. Así que
WalStream pregunta, por una conexión aparte y breve, si su propia conexión de replicación sigue
teniendo el slot (`active_pid` en `pg_replication_slots`). Si la tiene, espera otra vez; si no, o
si la pregunta ni siquiera llega, la aborta (cerrarla esperaría la respuesta del servidor, para
siempre) y termina con error para que su supervisor lo reinicie. La prueba que lo cubre falla,
colgada, si quito la comprobación. Está en el [ADR-0009](adr/0009-a-silent-connection-fails-the-run.md).

## Los números

Medí en dos niveles. Con JMH, el camino crítico aislado: decodificar un `INSERT` de una fila de
cinco columnas toma unos 106 ns; decodificarlo y ensamblarlo en un evento tipado, unos 1.2 µs; y
escribirlo como JSON, otros 1.2 µs. Un hilo lector daría para unos 850 000 eventos por segundo.

Con una prueba de carga de punta a punta (PostgreSQL 18 en Docker, la aplicación, y WalStream
escribiendo a un archivo que se fuerza a disco antes de confirmar, todo en una laptop con
Windows 11 y 12 CPUs), los resultados, mediana de tres corridas:

| Medida | Mediana |
|---|---|
| Inserts/s, PostgreSQL solo | 114 784 |
| Inserts/s, con un slot que nadie lee | 119 563 |
| Inserts/s, con WalStream leyendo hacia el archivo | 98 668 (−18,2 %) |
| Eventos/s de punta a punta durante esa ráfaga | 53 548 |
| Eventos/s drenando un backlog hacia el archivo (`fsync` por grupo) | **69 986** |
| Eventos/s drenando un backlog hacia un sink que descarta | 75 630 |
| Latencia con un flujo constante, sink de archivo, p50 / p99 | **2,0 / 16,1 ms** |
| Latencia con un flujo constante, sink que descarta, p50 / p99 | 1,6 / 10,6 ms |

La latencia va de justo antes del commit a justo después de la entrega, medida con un solo reloj
(el escritor y el sink corren en la misma JVM). Los rangos y el resto de las medidas están en
[docs/benchmarks.md](benchmarks.md).

Tres lecturas de esa tabla:

- **El techo no está en WalStream.** Drenando un backlog hacia un sink que descarta, WalStream
  procesa decenas de miles de eventos por segundo, muy por debajo de los 850 000 que permite su
  CPU según JMH. El lector pasa la mayor parte del tiempo esperando al *walsender* de PostgreSQL,
  que decodifica el WAL en un solo proceso.
- **La prueba de carga encontró un ajuste que valía la pena.** El lector dormía 10 ms cada vez
  que no había datos pendientes, y durante un backlog eso pasa entre cada ráfaga del servidor.
  Con 1 ms, el drenado subió cerca de un cuarto. Para no despertar mil veces por segundo en
  vano, ahora duerme 1 ms mientras hay actividad reciente y 10 ms cuando el stream lleva un rato
  quieto.
- **El costo para PostgreSQL es de CPU compartida.** Un slot sin lector no tiene un costo
  medible (esas corridas incluso salieron más rápidas, por ir después, con la base ya caliente).
  Con WalStream leyendo, el *walsender*
  decodifica el WAL y WalStream procesa los eventos en la misma máquina que la aplicación, y la
  aplicación escribe más lento. En hosts separados ese costo se reduce al *walsender*.

El criterio de aceptación del MVP pedía 10 000 eventos/s hacia el sink de archivo en una laptop;
WalStream sostiene varias veces eso, con cada transacción en disco antes de confirmarla.

## Lo que aprendí

- **El protocolo es la documentación.** Leer los bytes uno por uno (`walstream dump` imprime el
  hex dump de cada mensaje) aclaró más que cualquier diagrama: por qué el `Relation` llega con
  posición `0/0`, por qué un `UPDATE` no trae la fila vieja, qué significa `u`.
- **"No perder eventos" es una propiedad del sistema completo**, no de un componente: del slot,
  del orden de confirmación, de las colas, de los keepalives, del `fsync` del sink y del
  supervisor que reinicia el proceso. Cada pieza tiene una prueba que la rompe a propósito.
- **Las pruebas de caos encuentran lo que el diseño no previó.** La red silenciosa no estaba en
  ningún documento de diseño; apareció la primera vez que Toxiproxy la simuló.
- **Medir antes de optimizar.** La intuición decía que el `fsync` limitaba el throughput; el
  sink que descarta mostró que solo le quitaba una décima parte, porque el límite está en el
  *walsender*. Donde el `fsync` sí pesaba era en la cola de la latencia: con un `fsync` por
  transacción, la mediana era igual pero el p99 llegaba a 0,66 s. Agrupar en un solo `fsync` las
  transacciones que ya esperan en la cola (sin temporizador, así que nada espera de más) lo bajó
  a 16 ms, y el drenado quedó dentro del ruido del sink que descarta.

El código, los ADRs con cada decisión y las instrucciones para reproducir las pruebas y los
números están en el repositorio.
