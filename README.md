<div align="center">

# WalStream

**Change data capture para PostgreSQL: lee el write-ahead log como una réplica lógica y convierte cada `INSERT`,
`UPDATE`, `DELETE` y `TRUNCATE` en un evento, sin polling, triggers ni escrituras dobles.**

Decodifica a mano el protocolo `pgoutput`, entrega cada cambio al menos una vez a Kafka, Redis Streams, webhooks
firmados, archivos JSON Lines o una tabla de PostgreSQL (ahí, exactamente una vez) y solo le confirma una posición a
PostgreSQL cuando todos los destinos la tienen: matar el proceso nunca pierde un cambio.

[![CI](https://github.com/IrvinSegura/WalStream/actions/workflows/ci.yml/badge.svg)](https://github.com/IrvinSegura/WalStream/actions/workflows/ci.yml)
![Java 25](https://img.shields.io/badge/Java-25-ED8B00?logo=openjdk&logoColor=white)
![PostgreSQL 13-18](https://img.shields.io/badge/PostgreSQL-13%20a%2018-4169E1?logo=postgresql&logoColor=white)
![pgoutput](https://img.shields.io/badge/replicaci%C3%B3n%20l%C3%B3gica-pgoutput-336791)
![Netty](https://img.shields.io/badge/Netty-4.2-0B1220)
![Kafka](https://img.shields.io/badge/Kafka-sink-231F20?logo=apachekafka&logoColor=white)
![Redis Streams](https://img.shields.io/badge/Redis-Streams-DC382D?logo=redis&logoColor=white)
![Prometheus + Grafana](https://img.shields.io/badge/Prometheus-Grafana-E6522C?logo=prometheus&logoColor=white)
![Testcontainers](https://img.shields.io/badge/pruebas-Testcontainers%20%2B%20Toxiproxy-2496ED?logo=docker&logoColor=white)
[![Licencia MIT](https://img.shields.io/badge/licencia-MIT-green)](LICENSE)

[En acción](#walstream-en-acción) ·
[Funcionalidades](#funcionalidades) ·
[Inicio rápido](#inicio-rápido) ·
[Garantías](#garantías-de-entrega) ·
[Rendimiento](#rendimiento) ·
[Arquitectura](#arquitectura) ·
[Pruebas](#pruebas)

<br>

<img src="docs/images/watch.svg" alt="walstream init crea el slot; una transacción con dos inserts, un update y un delete en psql; walstream watch imprime cuatro eventos JSON: dos inserts que comparten el LSN del commit y el xid, un update y un delete" width="100%">

<sub><code>walstream watch</code> contra el PostgreSQL del demo: una transacción con dos tablas, un <code>UPDATE</code> y un
<code>DELETE</code>, cada cambio como una línea JSON con id determinista y valores tipados.</sub>

</div>

---

## Tabla de contenido

- [Resumen](#resumen)
- [WalStream en acción](#walstream-en-acción)
- [Funcionalidades](#funcionalidades)
- [Inicio rápido](#inicio-rápido)
  - [Snapshot inicial](#snapshot-inicial)
  - [Snapshot de una tabla durante el streaming](#snapshot-de-una-tabla-durante-el-streaming)
  - [Filtros, enmascaramiento y renombrado](#filtros-enmascaramiento-y-renombrado)
- [Garantías de entrega](#garantías-de-entrega)
- [Sinks](#sinks)
- [Ejecutar como servicio](#ejecutar-como-servicio)
  - [API de administración y métricas](#api-de-administración-y-métricas)
  - [Heartbeats](#heartbeats)
  - [Alta disponibilidad](#alta-disponibilidad)
  - [Cliente de replicación propio](#cliente-de-replicación-propio)
  - [Demo con Grafana](#demo-con-grafana)
- [Comandos](#comandos)
- [Preparar la base de datos](#preparar-la-base-de-datos)
- [Rendimiento](#rendimiento)
- [Stack tecnológico](#stack-tecnológico)
- [Arquitectura](#arquitectura)
- [Decisiones técnicas](#decisiones-técnicas)
- [Pruebas](#pruebas)
- [Desarrollo](#desarrollo)
- [Documentación](#documentación)

## Resumen

| | |
|---|---|
| **Problema** | Llevar los cambios de una base PostgreSQL a otros sistemas (un bus de eventos, una caché, un data warehouse, otro servicio) suele resolverse con polling, que pierde los borrados y carga la base, con triggers, que agregan trabajo a cada escritura, o con escrituras dobles desde la aplicación, que se desincronizan en cuanto una de las dos falla. |
| **Solución** | Leer el WAL, el registro que PostgreSQL ya escribe para cada transacción, como lo hace una réplica: WalStream decodifica `pgoutput` byte por byte, arma cada transacción en eventos con id determinista y valores tipados, los entrega a uno o varios destinos y solo entonces avanza el slot. Un reinicio, un `kill -9` o una red que se cae a mitad del stream nunca pierden un cambio. |
| **Para quién** | Equipos con PostgreSQL 13 o posterior que necesitan reaccionar a los cambios de sus tablas: invalidar cachés, alimentar Kafka o un data warehouse, auditar, sincronizar otro servicio o reconstruir una tabla en otro lado. |
| **Cómo se usa** | `walstream watch` para ver el stream en la terminal como JSON Lines, o `walstream run --config walstream.yml` como servicio, con API de administración, métricas de Prometheus y un dashboard de Grafana. |

> [!NOTE]
> **Estado: completo.** WalStream crea y valida el slot y la publicación, decodifica a mano cada mensaje de `pgoutput`,
> agrupa los cambios de cada transacción en eventos con IDs deterministas y valores tipados, y los entrega al menos una
> vez. Pruebas de caos de red con Toxiproxy, microbenchmarks JMH y una prueba de carga de punta a punta respaldan todo:
> los números están en [Rendimiento](#rendimiento).

> [!TIP]
> Para verlo todo funcionando sin instalar nada más que Docker:
> `docker compose -f deploy/docker-compose.yml --profile demo up --build` y abre <http://127.0.0.1:3000>
> ([Demo con Grafana](#demo-con-grafana)).

## WalStream en acción

Todas las imágenes salen de ejecuciones reales contra el entorno de [deploy/docker-compose.yml](deploy/docker-compose.yml)
(PostgreSQL 18) y de las pruebas de integración del repositorio.

### Byte por byte

`walstream dump` muestra lo mismo que `watch`, pero como lo envía PostgreSQL: cada mensaje de `pgoutput` con su
posición en el WAL, su tipo y su hex dump. Así se escribió el decodificador.

<p align="center"><img src="docs/images/dump.svg" alt="walstream dump: los mensajes Begin, Relation, Insert, Relation, Insert y Commit de la transacción del teclado mecánico, cada uno con su LSN, tipo, tamaño y hex dump" width="72%"></p>

<p align="center"><sub><b>La transacción del teclado mecánico.</b> <code>Begin</code>, la descripción de cada tabla (<code>Relation</code>, con posición <code>0/0</code> porque no viene de un registro del WAL), un <code>Insert</code> por fila con sus columnas como texto, y el <code>Commit</code>.</sub></p>

### Confirmar y continuar

Sin `--confirm`, el slot no avanza y la siguiente ejecución vuelve a recibir los mismos cambios. Con `--confirm`,
WalStream le confirma a PostgreSQL lo que ya escribió, y la siguiente ejecución empieza justo después.

<img src="docs/images/confirm-resume.svg" alt="walstream watch --confirm --limit 1 imprime y confirma la transacción de los dos inserts; la siguiente ejecución recibe el update y el delete" width="100%">

<p align="center"><sub><b>Al menos una vez, sin huecos.</b> La primera ejecución confirma la transacción de los inserts; la segunda continúa con el <code>UPDATE</code> y el <code>DELETE</code>, con los mismos ids que tenían antes.</sub></p>

### Enmascarar antes de entregar

Las reglas se aplican antes de que cualquier destino vea el evento: aquí el nombre del producto sale como un HMAC-SHA256,
la tabla `public.products` llega como `catalog.items` y la columna `observed_at` de `prices` desaparece.

<img src="docs/images/masking.svg" alt="walstream watch con --mask public.products:name:hash, --rename-table public.products=catalog.items y --exclude-columns public.prices:observed_at: el nombre sale como hash, la tabla como catalog.items y la columna observed_at no aparece" width="100%">

### Como servicio, con métricas

`walstream run` corre como servicio y expone una API de administración y métricas de Prometheus. El perfil `demo` del
compose levanta WalStream, Prometheus, Grafana y un proceso que escribe precios cada segundo; la captura es de una ráfaga
de unas 1,2 millones de filas en 100 segundos, con el lag por debajo de un segundo.

<img src="docs/images/grafana-dashboard.png" alt="Dashboard de Grafana de WalStream: estado Streaming, throughput de 9800 eventos por segundo, lag, WAL pendiente, sinks pausados, eventos por segundo por tabla y operación subiendo a 12 500, lag de replicación, WAL retenido, tiempo de entrega p50 y p99 por sink, profundidad de colas y reintentos, dead letters y heartbeats fallidos en cero" width="100%">

<table>
  <tr>
    <td width="50%" valign="top">
      <img src="docs/images/admin-status.svg" alt="curl a /health responde UP y STREAMING; /status muestra la fase, las posiciones recibida y entregada, el lag en bytes y segundos, el último heartbeat y cada sink con su posición y sus colas">
      <p><b>API de administración.</b> <code>/health</code> para el supervisor y <code>/status</code> con la posición recibida, la entregada por todos los sinks (la que se confirma), el lag y el estado de cada sink.</p>
    </td>
    <td width="50%" valign="top">
      <img src="docs/images/slot-status.svg" alt="walstream slot status del slot del demo: activo, posición confirmada, restart LSN, wal status reserved, lag de 0 bytes y el WAL retenido">
      <p><b>El slot, desde la terminal.</b> <code>walstream slot status</code> muestra la posición confirmada, el estado del WAL y cuánto WAL retiene el slot en el servidor.</p>
    </td>
  </tr>
</table>

### Las garantías, probadas

Las garantías no se suponen: hay una prueba para cada una. `CrashRecoveryIT` mata un `walstream watch --confirm` en
ejecución con `kill -9` y comprueba que todo cambio llega; `NetworkChaosIT` pone Toxiproxy entre WalStream, PostgreSQL y un
webhook para cortar la conexión, meter latencia o descartar paquetes sin cerrar nada, con los dos clientes de replicación.

<img src="docs/images/tests.svg" alt="Las pruebas de garantías de entrega: CrashRecoveryIT, SafeConfirmationIT, WebhookDeadLetterIT y los diez casos de NetworkChaosIT pasan; 14 pruebas, 0 fallas, BUILD SUCCESSFUL en 2 minutos 33 segundos" width="100%">

## Funcionalidades

- **Captura sin tocar la aplicación.** Replicación lógica con el plugin integrado `pgoutput`: no hay polling, triggers ni
  escrituras dobles, y el rol solo necesita `REPLICATION` y `SELECT`. `walstream init` valida las tablas, la *replica
  identity* y la publicación, y crea el slot.
- **Decodificador propio.** Cada mensaje del protocolo (`Begin`, `Relation`, `Insert`, `Update`, `Delete`, `Truncate`,
  `Message`, `Commit` y los del protocolo 2 para transacciones en curso) se lee byte por byte, sin I/O y con *golden files*
  capturados de un PostgreSQL real.
- **Eventos con sentido.** Una transacción completa a la vez, con id `<LSN del commit>:<índice>` que se repite igual en
  cada reenvío, valores tipados (`numeric` como string exacto, `timestamptz` en UTC, `jsonb` embebido, arrays) y valores
  TOAST sin cambios marcados en lugar de `null`.
- **Entrega al menos una vez, o exactamente una.** El slot solo avanza cuando todos los sinks entregaron; el sink `jdbc`
  guarda evento y posición en la misma transacción del destino, así que un cambio repetido nunca se inserta dos veces.
- **Seis destinos.** stdout, archivo JSON Lines con `fsync` por grupo de transacciones, webhook firmado con HMAC, Redis
  Streams, Kafka con llave por fila y una tabla de PostgreSQL; con particiones por clave primaria, reintentos con backoff
  y dead letter queue.
- **Snapshots sin huecos.** Un snapshot inicial que se une al stream sin repetir ni perder filas, y snapshots de una
  tabla durante el streaming con marcas de agua en el WAL, sin detener el stream ni tocar el slot.
- **Filtros, enmascaramiento y renombrado.** Excluir tablas y columnas, enmascarar con HMAC-SHA256 o `null`, y renombrar
  tablas y columnas antes de que los eventos salgan del proceso.
- **Listo para operar.** Configuración en YAML validada al arrancar, API de administración con token (pausar sinks,
  pedir snapshots), métricas de Prometheus, dashboard de Grafana, heartbeats que evitan que el slot retenga WAL y
  detectan una conexión muerta, y alta disponibilidad con varias instancias y un *advisory lock*.
- **Cliente de replicación propio.** Opcionalmente, el protocolo de replicación lo habla un cliente escrito sobre Netty
  (TLS, SCRAM-SHA-256, copy en ambos sentidos) en lugar de pgjdbc.

## Inicio rápido

Requiere un JDK 25 (el toolchain de Gradle busca uno instalado localmente y no lo descarga),
Docker y PostgreSQL 13 o posterior en el origen.

```bash
docker compose -f deploy/docker-compose.yml up -d --wait
./gradlew :walstream-cli:installDist
export WALSTREAM_JDBC_URL=jdbc:postgresql://localhost:5433/pricemonitor
export WALSTREAM_DB_PASSWORD=walstream
alias walstream=walstream-cli/build/install/walstream/bin/walstream

walstream init --tables public.products,public.prices   # valida las tablas y crea el slot
docker compose -f deploy/docker-compose.yml exec postgres psql -U postgres -d pricemonitor \
  -c "BEGIN; INSERT INTO products (name) VALUES ('Mechanical keyboard');
      INSERT INTO prices (product_id, amount, currency) SELECT max(id), 1299.00, 'MXN' FROM products;
      COMMIT" \
  -c "UPDATE prices SET amount = 1199.00" \
  -c "DELETE FROM prices"
walstream watch --limit 3   # tres transacciones; al correrlo otra vez llegan de nuevo
walstream watch --confirm   # confirma lo que imprime: la siguiente ejecución continúa después
```

En PowerShell, define las variables con `$env:WALSTREAM_JDBC_URL = "..."` y
`$env:WALSTREAM_DB_PASSWORD = "walstream"`, y ejecuta `walstream-cli\build\install\walstream\bin\walstream.bat`.

`watch` imprime un objeto JSON por cambio (JSON Lines, listo para `jq`), una transacción completa
a la vez; el banner va a stderr. Si quien lee deja de leer (un paginador abierto), WalStream deja
de leer el stream pero mantiene viva la conexión. Aquí, con `source` abreviado después de la
primera línea:

```text
{"id":"0/1C6D8A8:0","op":"c","source":{"database":"pricemonitor","schema":"public","table":"products","commitLsn":"0/1C6D8A8","xid":776,"commitTime":"2026-11-24T22:09:25.835188Z","snapshot":false},"key":{"id":4},"before":null,"after":{"id":4,"name":"Mechanical keyboard","created_at":"2026-11-24T22:09:25.823848Z"},"unchangedToast":[],"schemaVersion":1}
{"id":"0/1C6D8A8:1","op":"c","source":{...,"table":"prices","commitLsn":"0/1C6D8A8","xid":776,...},"key":{"id":2},"before":null,"after":{"id":2,"product_id":4,"amount":"1299.00","currency":"MXN","observed_at":"2026-11-24T22:09:25.823848Z"},"unchangedToast":[],"schemaVersion":1}
{"id":"0/1C6D948:0","op":"u","source":{...,"xid":777,...},"key":{"id":2},"before":null,"after":{"id":2,"product_id":4,"amount":"1199.00","currency":"MXN","observed_at":"2026-11-24T22:09:25.823848Z"},"unchangedToast":[],"schemaVersion":1}
{"id":"0/1C6D9C0:0","op":"d","source":{...,"xid":778,...},"key":{"id":2},"before":{"id":2},"after":null,"unchangedToast":[],"schemaVersion":1}
```

Cómo leer un evento:

- `id` es `<LSN del commit>:<índice en la transacción>`. Los dos inserts comparten el LSN del
  commit y el `xid`: son una sola transacción. Un cambio que se vuelve a enviar tras un reinicio
  conserva el mismo id, así que el consumidor descarta duplicados por él.
- `op` es `c` (insert), `u` (update), `d` (delete), `t` (truncate, un evento por tabla) o `r`
  (una fila del snapshot inicial).
- `key` contiene las columnas de la *replica identity*: la clave primaria por defecto, todas las
  columnas con `REPLICA IDENTITY FULL`.
- `before` es `null` salvo que PostgreSQL haya enviado la fila anterior: en un update, solo cuando
  cambió la clave o con `REPLICA IDENTITY FULL`. Con la identidad por defecto solo trae las
  columnas de la clave.
- `unchangedToast` lista valores grandes (TOAST) que no cambiaron y que por eso PostgreSQL no
  envió. No son `null`: conservan su valor anterior. Con `REPLICA IDENTITY FULL`, la fila anterior
  sí trae esos valores, así que WalStream los copia a `after` y la lista queda vacía.
- `schemaVersion` sube cada vez que cambian las columnas de la tabla durante el streaming.

Los valores se tipan según su tipo en PostgreSQL:

| PostgreSQL | JSON |
|---|---|
| `bool` | `true` / `false` |
| `int2`, `int4`, `oid` | número |
| `int8` | número; string con `pipeline.int8AsString` (o `watch --int8-as-string`), para consumidores JavaScript que redondean arriba de 2^53 |
| `float4`, `float8` | número; `"NaN"`, `"Infinity"` y `"-Infinity"` como strings |
| `numeric` | string, para no perder precisión (`"1299.00"`) |
| `date`, `timestamp` | string ISO-8601 (`"2026-11-24"`, `"2026-11-24T13:06:27.5"`) |
| `timestamptz` | string ISO-8601 en UTC (`"2026-11-24T19:06:27.341039Z"`) |
| `json`, `jsonb` | JSON embebido, en una línea |
| `bytea` | string en base64 |
| arrays de los anteriores o de tipos de texto | arreglo JSON, anidado si tiene varias dimensiones |
| arrays de otros tipos (enums, `inet`...) | string, tal como lo escribe PostgreSQL (`"{a,b}"`) |
| cualquier otro (`text`, `uuid`, `interval`, enums...) | string, tal como lo escribe PostgreSQL |

`walstream dump --limit 4` muestra el mismo stream como bytes crudos, que es como se escribió el
decodificador:

```text
0/1BE8630  B Begin    21 bytes
00000000  42 00 00 00 00 01 be 87  30 00 03 04 08 c7 17 9a  |B.......0.......|
00000010  aa 00 00 02 f7                                    |.....|

0/0  R Relation 70 bytes
00000000  52 00 00 40 02 70 75 62  6c 69 63 00 70 72 6f 64  |R..@.public.prod|
...
0/1BE8630  I Insert   72 bytes
00000000  49 00 00 40 02 4e 00 03  74 00 00 00 01 31 74 00  |I..@.N..t....1t.|
00000010  00 00 13 4d 65 63 68 61  6e 69 63 61 6c 20 6b 65  |...Mechanical ke|
00000020  79 62 6f 61 72 64 74 00  00 00 1d 32 30 32 36 2d  |yboardt....2026-|
...
0/1BE8760  C Commit   26 bytes
```

Leyendo el `Insert`: `49` es `I`, `00 00 40 02` el OID de la tabla, `4e` (`N`) una tupla nueva de
`00 03` columnas, y cada columna es `74` (`t`, texto) más una longitud de 4 bytes y el valor: `1`,
`Mechanical keyboard` y el timestamp. El mensaje `Relation` (las columnas de la tabla) no está
ligado a un registro del WAL, así que el servidor lo envía con posición `0/0`. El formato de cada
mensaje está descrito en [docs/pgoutput-protocol.md](docs/pgoutput-protocol.md).

### Snapshot inicial

El slot solo envía los cambios posteriores a su creación. Para recibir también las filas que ya
existen, deja que `watch --snapshot` cree el slot:

```bash
walstream init --tables public.products,public.prices --no-slot   # solo la publicación
walstream watch --snapshot --confirm
```

Primero llega cada fila existente como un evento `"op":"r"` con `"snapshot":true`, y después el
streaming normal. El slot y el snapshot se crean en el mismo punto, así que una escritura
concurrente aparece exactamente una vez: en el snapshot si hizo commit antes, en el stream si
después. Los IDs del snapshot (`<punto del slot - 1>:<n>`) van antes que cualquier ID del stream:

```text
{"id":"0/1C6D8A7:0","op":"r","source":{...,"table":"products","commitLsn":"0/1C6D8A7","xid":0,"snapshot":true},"key":{"id":1},"before":null,"after":{"id":1,"name":"Laptop",...},...}
```

Si el snapshot se interrumpe (Ctrl+C, un sink que falla, `kill -9`), la siguiente ejecución con
`--snapshot` lo empieza de nuevo, y una sin `--snapshot` se niega a hacer streaming para no saltarse
filas. Mientras tanto un slot físico, `<slot>_snapshot`, que no retiene WAL, marca el snapshot como
pendiente, y solo un proceso a la vez puede tomar el snapshot de un slot. Durante el snapshot hay
una transacción abierta en el origen y el slot retiene WAL. Las escrituras siguen, pero `TRUNCATE` y
DDL sobre las tablas esperan a que termine, y mientras uno espera PostgreSQL encola detrás todas las
consultas siguientes sobre esa tabla: las migraciones que corran durante un snapshot deben usar
`lock_timeout`. Se respetan las listas de columnas y los filtros de filas de la publicación, y las
columnas generadas almacenadas cuando la publicación las envía (`publish_generated_columns = stored`,
PostgreSQL 18); una tabla con row-level security que el rol no puede saltarse hace fallar el
snapshot en lugar de omitir filas. Con `source.snapshotReaders` mayor que 1, varias conexiones leen
tablas a la vez en el mismo snapshot (`pg_export_snapshot()`), cada una una tabla completa; la tabla
más grande sigue tardando lo que tarda sola. El diseño está en
[ADR-0006](docs/adr/0006-initial-snapshot-with-an-exported-snapshot.md).

### Snapshot de una tabla durante el streaming

Con `walstream run` en marcha, una tabla publicada se puede volver a copiar sin detener el stream
ni tocar el slot: por ejemplo, porque un consumidor perdió su copia, la tabla se agregó a la
publicación después de crear el slot, o un lote acabó en la dead letter queue.

```bash
curl -s -X POST -H "Authorization: Bearer $WALSTREAM_ADMIN_TOKEN" \
  "localhost:8090/snapshots?table=public.products"
curl -s localhost:8090/status | jq .tableSnapshot
```

La tabla se lee por llave primaria en bloques de 1,024 filas. Antes y después de cada bloque,
WalStream escribe una marca de agua baja y una alta en el WAL con `pg_logical_emit_message(true,
'walstream.snapshot', ...)`, como los heartbeats, y cada una llega al stream como su propia
transacción. Mientras tanto anota las llaves que el stream cambia en esa tabla. Cuando llega la marca
alta, descarta del bloque cada fila que el stream cambió entre las dos marcas (su versión más nueva
ya salió por el stream) y entrega las demás ahí mismo, como eventos `"op":"r"` con `"snapshot":true`,
antes de lo que venga después. Así el snapshot nunca pisa un cambio más reciente. Como en PostgreSQL
una transacción puede escribir su commit antes de volverse visible, también se descartan las filas
que cambió una transacción anterior a la marca baja si el bloque todavía no la veía. Los IDs de esas
filas son `<LSN del commit de la marca alta>:<n>` y quedan ordenados entre los del stream justo donde
se entregaron; el slot solo avanza más allá de la marca alta cuando todos los sinks tienen el bloque,
así que la entrega sigue siendo al menos una vez y el orden por fila se mantiene, también con
particiones.

Responde `202` al arrancar, `409` si ya corre otro o WalStream no está en streaming, `422` si la tabla
no se puede copiar así y `503` si la base de datos no responde. Se necesita PostgreSQL 14 o posterior,
una tabla publicada (si la publicación filtra sus filas, se copian solo las que el filtro acepta),
con llave primaria (cuyas columnas envíe la publicación y cuyo orden venga de `pg_catalog` o de una
extensión, como `citext`, que se compara con sus propios operadores; una clase de operadores que
no viene de una extensión se rechaza, porque ejecutaría código de cualquiera con los privilegios de
WalStream) y replica identity `DEFAULT` o `FULL` en la tabla y en cada partición. El snapshot queda en `FINISHED` cuando todos los
sinks entregaron el último bloque. Cada bloque toma `ACCESS SHARE` sobre la tabla (espera como
máximo 10 s si una migración la tiene) y lee como el snapshot inicial: sin row security, sin
funciones del dueño de la tabla, como texto. Si un bloque falla, el snapshot queda en `FAILED` con
el motivo (el detalle completo va a stderr) y el stream sigue; uno interrumpido no se reanuda, y
uno cuya llave primaria cambia a mitad se detiene: hay que pedirlo de nuevo. Los consumidores deben aplicar los eventos `r` como upserts por llave, porque
las filas que ya tenían llegan otra vez. El diseño está en
[ADR-0011](docs/adr/0011-incremental-snapshots-with-watermarks.md).

### Filtros, enmascaramiento y renombrado

`watch` aplica estas reglas a cada evento, del snapshot o del stream, antes de que lo vea
cualquier sink o dead letter queue. Todas se pueden repetir y nombran las tablas y columnas como
están en PostgreSQL:

```bash
export WALSTREAM_MASK_KEY="$(openssl rand -hex 32)"
walstream watch --exclude-table public.audit_log   --exclude-columns public.users:internal_notes   --mask public.users:email,phone:hash --mask public.users:ssn:redact   --rename-table public.users=crm.customers --rename-column public.users:email=mail
```

- `hash` reemplaza el valor por su HMAC-SHA256 en hexadecimal con la llave de la variable de
  entorno de `--mask-key-env` (por defecto `WALSTREAM_MASK_KEY`, al menos 16 bytes). Valores
  iguales dan resultados iguales, así que una columna enmascarada sigue sirviendo como clave o
  para unir datos, pero no se puede revertir ni adivinar con un diccionario sin la llave.
  `redact` la deja en `null`.
- El enmascaramiento también aplica a `key` y a `before`. Excluir una columna la quita de `key`,
  `before`, `after` y `unchangedToast`.
- Las reglas que se contradicen (excluir y enmascarar la misma columna, dos renombres al mismo
  nombre) se rechazan al arrancar. Una regla sobre una tabla que la publicación no publica detiene
  WalStream al arrancar, y una sobre una columna que las filas no tienen detiene el stream: un nombre
  mal escrito dejaría pasar la columna real sin enmascarar. Los nombres se comparan tal como los
  escribe PostgreSQL (`Email` no es `email`). El diseño está en
  [ADR-0007](docs/adr/0007-filters-masking-and-renaming.md).

Con `--confirm`, `watch` confirma lo que escribió en stdout; si stdout es una tubería
(`watch --confirm | consumidor`), lo escrito puede quedar en el búfer de la tubería cuando el
consumidor muere, y esas líneas ya confirmadas se pierden. Para no perder nada, usa `walstream run`
con un sink que entregue de verdad (archivo, webhook, Redis).

`dump`, y `watch` sin `--confirm`, nunca confirman una posición, así que el slot no avanza y los
mismos cambios se envían de nuevo en la siguiente ejecución. Mientras exista un slot, PostgreSQL
conserva el WAL que necesita: elimínalo al terminar.

## Garantías de entrega

Con `--confirm`, WalStream le dice a PostgreSQL que una transacción terminó solo después de que
todos los sinks la entregaron (en `watch`, después de vaciar sus líneas a stdout). Si el proceso
muere en cualquier momento, incluso con `kill -9`, la siguiente ejecución vuelve a enviar lo que no
se confirmó: un cambio puede llegar dos veces, con el mismo `id`, pero nunca se pierde. Mientras un
sink va lento, WalStream deja de leer pero mantiene viva la conexión de replicación. Los detalles,
y la prueba de caos que mata el proceso al azar, están en
[docs/delivery-guarantees.md](docs/delivery-guarantees.md). El sink `jdbc` va más allá: guarda cada
evento y su posición en la misma transacción del destino, así que un cambio repetido no se inserta
dos veces ([ADR-0014](docs/adr/0014-exactly-once-into-a-postgresql-table.md)). Las pruebas que
respaldan cada garantía están en [Pruebas](#pruebas).

```bash
walstream slot status    # posición, estado del WAL y cuánto WAL retiene el slot
walstream slot drop
```

## Sinks

Cada sink recibe los eventos en el formato JSON de arriba. El `SinkDispatcher` le da a cada uno
colas acotadas y sus propios hilos virtuales, y aplica su `SinkConfig`:

| Opción (clave en el YAML) | Qué hace |
|---|---|
| `partitions` | Con 1 (por defecto), cada transacción llega completa y en orden de commit. Con más, los eventos se reparten por tabla y clave primaria y se entregan en paralelo: los cambios de una misma fila conservan el orden de commit, pero un consumidor puede ver parte de una transacción antes que el resto. Un `TRUNCATE` o un cambio de clave se entrega como barrera, después de todo lo anterior y antes de todo lo siguiente |
| `maxBatchSize` | Máximo de eventos por llamada al sink; una transacción grande se entrega en varias llamadas, en orden. Por defecto 500 en `webhook`, `redis-stream` y `kafka`, para que una transacción enorme quepa en el timeout de cada llamada, y sin límite (0) en `file` y `stdout`. `jdbc` no lo acepta: cada transacción del origen es una transacción del destino |
| `retry` | Intentos máximos y backoff exponencial con jitter para los errores reintentables |
| `deadLetter` | A dónde van los eventos que no se pudieron entregar (al agotar los reintentos o con un error no reintentable); el stream sigue. Sin ella, ese error detiene el stream |

| Sink | Entrega | Errores reintentables |
|---|---|---|
| `StdoutSink` | Una línea JSON por evento, vaciada al sistema operativo | — |
| `JsonLinesFileSink` | Agrega una línea por evento y fuerza el archivo a disco (`fsync`) antes de confirmar. Si se atrasa, recibe juntas las transacciones que esperan en su cola y paga un solo `fsync` por grupo ([ADR-0012](docs/adr/0012-group-commit-for-sinks-that-fall-behind.md)). Al abrirlo corta una última línea incompleta que haya dejado un crash. Si falla un `fsync`, el archivo puede estar dañado: el stream se detiene, aun con dead letter queue, hasta reiniciar | Errores de escritura (disco lleno) |
| `WebhookSink` | `POST` de `{"events":[...]}` con la cabecera `WalStream-Signature: t=<segundos>,v1=<HMAC-SHA256 de "<t>.<body>">`. No sigue redirecciones ni acepta credenciales en la URL | Timeouts, errores de conexión, HTTP 408, 425, 429 y 5xx |
| `RedisStreamSink` | `XADD` a un stream por tabla (plantilla como `cdc.{schema}.{table}`) con los campos `id`, `op`, `table` y `event`; opcionalmente recortado con `MAXLEN ~`. En los nombres, todo lo que no sea letra, dígito, `_`, `$` o `-` va codificado con `%` (`.` es `%2E`), para que dos tablas nunca compartan stream | Timeouts y errores de conexión |
| `JdbcSink` | Inserta una fila por evento en una tabla de PostgreSQL (`walstream_events`: sink, `commit_lsn`, índice, operación, tabla, hora del commit y el evento completo en `json`, no `jsonb`, para que un valor `json` del origen que `jsonb` rechace no lo detenga) y, en la misma transacción, la posición del sink (`walstream_offsets`). Bloquea la fila de su posición y salta lo que el destino ya tiene, así que una repetición, un reintento o una segunda instancia con el mismo nombre nunca insertan un evento dos veces. Crea las tablas si faltan (el esquema debe existir) y solo admite 1 partición. Sin bloque `retry`, reintenta 10 veces, de 1 s a 1 min. Solo manda a la dead letter queue los errores del propio lote (datos o restricciones, SQLState `22` y `23`); una tabla borrada o un permiso revocado detienen el stream ([ADR-0014](docs/adr/0014-exactly-once-into-a-postgresql-table.md)) | Conexión perdida, un destino que pasó a standby, fallas de serialización y deadlocks, falta de recursos, timeouts de lock o de consulta |
| `KafkaSink` | Publica un registro por evento en un topic por tabla (plantilla como `cdc.{schema}.{table}`), con el evento como valor, la clave primaria en JSON (`{"id":991}`) como llave, para que los cambios de una fila caigan en la misma partición y en orden, y las cabeceras `walstream.id`, `walstream.op` y `walstream.table`. Un evento sin clave completa (un `TRUNCATE`, una tabla sin clave primaria) o cuya clave es la fila entera (`REPLICA IDENTITY FULL`, que cambia con cada `UPDATE`) usa el nombre de la tabla como llave. En los nombres de topic, todo lo que no sea letra, dígito o `_` va como `-` y dos dígitos hexadecimales (`.` es `-2E`). El productor es idempotente con `acks=all`: un lote cuenta como entregado cuando todas las réplicas sincronizadas lo tienen. Si parte del lote falla, el lote completo se vuelve a enviar, así que puede haber duplicados con el mismo `walstream.id`. TLS con verificación del nombre del broker, y SASL `PLAIN` o `SCRAM` ([ADR-0016](docs/adr/0016-a-kafka-sink-keyed-by-row.md)) | Timeouts, brokers o líderes de partición caídos, réplicas insuficientes, un topic que todavía no existe. Un registro demasiado grande o un topic inválido van a la dead letter queue; un error de autenticación o de permisos detiene el stream |

La dead letter queue en archivo (`JsonLinesDeadLetterQueue`) escribe una línea por evento:

```text
{"sink":"webhook","eventId":"0/1A2B3C40:0","attempts":5,"error":"SinkException: Webhook webhook answered HTTP 500","deadLetteredAt":"2026-11-24T19:03:15.123Z","event":{"id":"0/1A2B3C40:0","op":"u",...}}
```

Un evento que llega a la dead letter queue se confirma a PostgreSQL: desde ese momento el archivo
es su única copia fuera de la base, así que hay que vigilarlo y reenviar sus eventos cuando se
corrija la causa.

Quien recibe el webhook verifica la firma con el mismo secreto (al menos 16 bytes; se recomiendan
32 aleatorios), rechaza firmas con un timestamp lejano para evitar repeticiones, y descarta
duplicados por `id`. `HmacSigner.verify` lo hace en Java.

`watch` siempre imprime en stdout; los demás sinks se configuran con `walstream run`.

## Ejecutar como servicio

`walstream run --config walstream.yml` lee todo de un archivo YAML: el origen, las reglas del
pipeline, los sinks y la API de administración. Siempre confirma lo que entregaron todos los sinks
y corre hasta Ctrl+C o `SIGTERM`. Los secretos nunca van en el archivo: cada clave `...Env` nombra
la variable de entorno que los contiene. Una clave desconocida, una duplicada o un valor fuera de
rango detiene el arranque con la ruta exacta (`sinks[1].retry.maxAttempts: ...`) y el código de
salida `2`.

```yaml
source:
  # verify-full comprueba el certificado y el nombre del servidor; requireAuth solo acepta SCRAM
  jdbcUrl: jdbc:postgresql://db.internal:5432/pricemonitor?sslmode=verify-full&requireAuth=scram-sha-256
  user: walstream                     # por defecto
  passwordEnv: WALSTREAM_DB_PASSWORD  # por defecto
  slot: walstream_slot
  publication: walstream_pub
  snapshot: initial                   # o never (por defecto): ver "Snapshot inicial"
  snapshotReaders: 1                  # por defecto; hasta 16 conexiones leen tablas a la vez en el mismo snapshot
  heartbeat:
    interval: 30s                     # por defecto; 0s los apaga
    silenceTimeout: 5m                # por defecto: sin recibir nada en este tiempo, se pregunta al servidor si la conexión sigue viva
  maxTransactionBytes: 536870912      # ejemplo (512 MiB); por defecto, 1/8 del heap: una transacción mayor detiene el stream con un error claro; 0 sin límite
  streamInProgress: false             # por defecto; true (PostgreSQL 14+): protocolo 2, el servidor envía las transacciones grandes mientras siguen abiertas
  replicationClient: pgjdbc           # por defecto; native: el cliente propio sobre Netty, ver "Cliente de replicación propio"

pipeline:                             # las mismas reglas que las opciones de watch
  int8AsString: false                 # true: los int8 salen como strings, que JavaScript lee sin redondear
  excludeTables: [public.audit_log]
  excludeColumns:
    - { table: public.users, columns: [internal_notes] }
  masking:
    - { table: public.users, columns: [email, phone], strategy: hash }
    - { table: public.users, columns: [ssn], strategy: redact }
  maskKeyEnv: WALSTREAM_MASK_KEY
  renameTables:
    - { from: public.users, to: crm.customers }
  renameColumns:
    - { table: public.users, from: email, to: mail }

sinks:
  - name: archive
    type: file
    path: events.jsonl                # relativo al archivo de configuración
  - name: billing
    type: webhook
    url: https://billing.internal/cdc
    secretEnv: BILLING_WEBHOOK_SECRET
    timeout: 10s
    partitions: 4
    maxBatchSize: 500
    retry: { maxAttempts: 5, initialDelay: 200ms, maxDelay: 30s }
    deadLetter: { path: billing.dlq.jsonl }
    queueCapacity: 32                 # por defecto: lotes en espera por partición
    maxGroupEvents: 10000             # por defecto: eventos por group commit
  - name: bus
    type: kafka
    bootstrapServers: [kafka-1.internal:9093, kafka-2.internal:9093]
    tls: true                         # por defecto false; sin TLS, WalStream avisa aunque el bootstrap sea local
    # caFile: certs/ca.pem             # certificados de confianza en PEM; sin él, los de la JVM
    sasl: { mechanism: SCRAM-SHA-512, user: walstream, passwordEnv: KAFKA_PASSWORD }
    topic: walstream.{schema}.{table} # por defecto
    compression: zstd                 # none (por defecto), gzip, snappy, lz4 o zstd
    timeout: 10s                      # por defecto: lo que Kafka puede tardar en confirmar un lote
    partitions: 4
  - name: cache
    type: redis-stream
    url: rediss://cache.internal:6379
    passwordEnv: REDIS_PASSWORD
    stream: cdc.{schema}.{table}
    maxLength: 100000
  - name: warehouse
    type: jdbc
    url: jdbc:postgresql://dw.internal:5432/warehouse?sslmode=verify-full&requireAuth=scram-sha-256
    user: walstream_loader
    passwordEnv: WAREHOUSE_DB_PASSWORD
    eventsTable: public.walstream_events  # por defecto
    offsetsTable: public.walstream_offsets  # por defecto
    retry: { maxAttempts: 10, initialDelay: 1s, maxDelay: 1m }

admin:
  host: 127.0.0.1                     # por defecto
  port: 8090                          # por defecto
  tokenEnv: WALSTREAM_ADMIN_TOKEN     # por defecto
  # allowedHosts: [walstream.internal] # nombres de Host aceptados además de localhost; ver abajo

# highAvailability:                   # varias instancias con el mismo slot: ver "Alta disponibilidad"
#   checkInterval: 5s                 # por defecto; de 1s a 60s

requireTls: true                      # por defecto false (solo avisa); true: no arranca si alguna conexión a un host no local va sin TLS verificado
```

Los tipos de sink son `stdout`, `file`, `webhook`, `redis-stream`, `jdbc` y `kafka`, con las opciones de la tabla
de arriba. Todos aceptan `queueCapacity` y `maxGroupEvents`; `stdout` no acepta ninguna otra: imprime en orden de commit, y si la salida se cierra el
stream se detiene (código `3`). Sin un bloque `retry`, un error se manda a la dead letter queue (o
detiene el stream) al primer intento, salvo en `jdbc`, que reintenta por defecto. El stream por
defecto de `redis-stream` es `walstream.{schema}.{table}`. Los nombres de sink son únicos y aparecen
en las métricas y en la API.

Un sink `kafka` acepta además `bootstrapServers` (obligatorio, `host:port`), `tls`, `caFile`,
`sasl` (`mechanism`, `user` y `passwordEnv`), `topic`, `compression` y `timeout`, como en el
ejemplo. WalStream no crea topics: conviene crearlos antes y dejar `auto.create.topics.enable` en
`false` en el broker. Kafka no admite dos topics que solo difieran en `.` y `_`, así que las tablas
`a.b_c` y `a_b.c` (esquema y tabla) no pueden convivir con la plantilla por defecto: los lotes de la
segunda van a la dead letter queue.

Un sink `jdbc` acepta `partitions: 1` y nada más, y no acepta `maxBatchSize`, porque salta lo que
ya tiene por posición y necesita los eventos en orden de commit, una transacción del origen por
cada transacción del destino. Su nombre es su fila en la tabla de posiciones, así que apuntarlo a
otra base de origen exige otro nombre.

La tabla de eventos solo tiene la llave primaria, que ya sirve para leer los eventos de un sink en
orden de commit. Para leer una tabla del origen en orden (por ejemplo, para reconstruirla), crea un
índice parcial para esa tabla: crece solo por el final y no tuvo un costo medible en las
inserciones. Un índice por tabla para todas a la vez es mucho más caro (entre +37 % y +147 % en las
mediciones del [ADR-0014](docs/adr/0014-exactly-once-into-a-postgresql-table.md)), y uno por fecha
cuesta alrededor de +10 %. Créalos con `CONCURRENTLY`: un `CREATE INDEX` normal bloquea las
inserciones mientras se construye, y si eso dura más que todos los reintentos del sink, el lote va a
la dead letter queue. `CONCURRENTLY` no corre dentro de una transacción y, si falla, deja un índice
inválido que hay que borrar.

```sql
CREATE INDEX CONCURRENTLY walstream_events_orders ON walstream_events (commit_lsn, event_index)
    WHERE sink = 'warehouse' AND table_name = 'public.orders';           -- una tabla, en orden
CREATE INDEX CONCURRENTLY walstream_events_by_time ON walstream_events (committed_at);  -- por fecha
```

Variables de entorno que lee `run`, todas con nombre configurable:

| Variable (por defecto) | Clave | Obligatoria |
|---|---|---|
| `WALSTREAM_DB_PASSWORD` | `source.passwordEnv` | Sí |
| `WALSTREAM_MASK_KEY` | `pipeline.maskKeyEnv` | Si hay reglas con `strategy: hash` (al menos 16 bytes) |
| `WALSTREAM_ADMIN_TOKEN` | `admin.tokenEnv` | No; sin ella no se puede pausar ni pedir snapshots de tablas (al menos 32 caracteres, 8 distintos) |
| la que nombre cada webhook | `sinks[].secretEnv` | Sí (al menos 16 bytes) |
| la que nombre cada Redis o JDBC | `sinks[].passwordEnv` | Si se configura |

### API de administración y métricas

Con `admin` (activa por defecto, en `127.0.0.1:8090`; `enabled: false` la apaga):

| Endpoint | Qué devuelve |
|---|---|
| `GET /health` | `200 UP` durante el snapshot y el streaming, `200 STANDBY` mientras espera a ser líder; `503` al arrancar, al detenerse, tras un error o si otro rol tiene el lock de líder (`LOCKED_OUT`) |
| `GET /status` | JSON con la fase, la posición recibida (`receivedLsn`) y la que entregaron todos los sinks (`deliveredLsn`, la que se confirma), el lag en bytes y segundos, el último commit entregado, el último heartbeat y, si el último falló, por qué (`heartbeatFailure`), y por sink su posición entregada, si está pausado y la profundidad de sus colas |
| `GET /metrics` | Métricas en formato de texto de Prometheus |
| `PUT /sinks/{nombre}/paused` | Deja de entregarle eventos a un sink sin detener a los demás |
| `DELETE /sinks/{nombre}/paused` | Lo reanuda donde se quedó |
| `POST /snapshots?table=esquema.tabla` | Vuelve a copiar una tabla publicada sin detener el stream (ver "Snapshot de una tabla durante el streaming"); su avance aparece en `tableSnapshot` de `/status` |

Las acciones (`PUT`, `DELETE`, `POST`) requieren `Authorization: Bearer <token>`, con el token de
la variable de `tokenEnv` (al menos 32 caracteres y 8 distintos); sin esa variable, responden
`403`. Tras 5 tokens incorrectos en un minuto desde la misma dirección (en IPv6, la misma red /64),
los siguientes tokens incorrectos reciben `429` con `Retry-After` hasta que termine ese minuto. El
token correcto siempre pasa, para que otro proceso del mismo equipo no pueda dejar fuera al
operador; adivinarlo no es factible por su longitud mínima. No hay un
token por defecto, tampoco en `deploy/docker-compose.yml`: hay que exportar uno, por ejemplo
`WALSTREAM_ADMIN_TOKEN=$(openssl rand -hex 24)`. Todas las rutas aceptan solo un encabezado `Host`
local (`localhost`, `127.0.0.1`, `[::1]`) o uno de `admin.allowedHosts`, para que una página web no
pueda alcanzarlas con DNS rebinding; si la API escucha en una dirección no local sin
`allowedHosts`, WalStream lo avisa al arrancar. Mientras un sink está
pausado su cola se llena, WalStream deja de leer el stream para todos los sinks y el slot no
avanza, así que PostgreSQL retiene WAL: es para pausas cortas (un despliegue del consumidor), no
para apagar un sink.

```bash
curl -s localhost:8090/status | jq
curl -s -X PUT -H "Authorization: Bearer $WALSTREAM_ADMIN_TOKEN" localhost:8090/sinks/billing/paused
```

| Métrica | Qué mide |
|---|---|
| `walstream_captured_events_total{table,op}` | Eventos capturados y entregados a los sinks (tras filtros y renombres), por tabla y operación; `walstream_sink_events_total{sink}` cuenta lo que aceptó cada sink |
| `walstream_replication_lag_seconds` | Tiempo desde el commit de la transacción más reciente que entregaron todos los sinks |
| `walstream_replication_lag_bytes` | WAL escrito desde la posición confirmada del slot |
| `walstream_slot_retained_wal_bytes` | WAL que el slot retiene en el disco del servidor |
| `walstream_streaming` | `1` mientras se lee el stream |
| `walstream_standby` | `1` mientras otra instancia es la líder y esta espera |
| `walstream_sink_delivery_seconds{sink}` | Histograma del tiempo de cada entrega |
| `walstream_sink_events_total{sink}`, `walstream_sink_retries_total{sink}`, `walstream_sink_dead_letter_events_total{sink}` | Eventos entregados, reintentos y eventos en la dead letter queue |
| `walstream_sink_queue_depth{sink,partition}`, `walstream_sink_paused{sink}` | Trabajo en espera y sinks pausados |
| `walstream_heartbeats_total{result}` | Heartbeats enviados (`sent`) y fallidos (`failed`) |

Además están las métricas de la JVM (memoria, hilos, uptime). Un valor que todavía no se conoce (el
lag antes de la primera entrega) se publica como `NaN`. El WAL se mide con una consulta al slot cada
5 segundos.

### Heartbeats

Desde PostgreSQL 15, una transacción que solo toca tablas que la publicación no publica no llega al
slot. Si las tablas publicadas están quietas pero el resto de la base no, WalStream no recibe nada
que confirmar, el slot no avanza y PostgreSQL retiene WAL sin límite. Cada `heartbeat.interval`,
WalStream escribe un mensaje lógico (`pg_logical_emit_message`, con el prefijo
`walstream.heartbeat`) que pasa por el slot y le permite confirmar esa posición. No produce ningún
evento y no necesita más permisos que el rol `REPLICATION` con el que ya lee.

Los heartbeats también prueban que la conexión sigue viva. Una red que descarta paquetes sin
cerrar la conexión (un firewall o NAT que olvidó la conexión) se ve, desde WalStream, igual que una
base tranquila. Con heartbeats, algo llega al stream al menos cada `heartbeat.interval`; si no
llega nada durante `heartbeat.silenceTimeout` (5 minutos por defecto, al menos el doble del intervalo,
`0s` para no limitarlo), WalStream le pregunta al servidor, por una conexión aparte y breve, si
su conexión de replicación sigue teniendo el slot. Si la tiene, el servidor solo está ocupado
(decodificando una transacción enorme, o sin poder escribir heartbeats) y la espera vuelve a
empezar; si no la tiene o no se le puede preguntar, WalStream aborta la conexión y termina con
código `1` para que su supervisor (systemd, Kubernetes, `restart: on-failure`) lo reinicie desde
la posición confirmada. El tiempo esperando a un sink lento o pausado no cuenta. Sin heartbeats
(`watch` sin `--confirm`, o `heartbeat.interval: 0s`) la comprobación funciona igual: solo pregunta una vez por
timeout mientras la base está quieta. `heartbeat.silenceTimeout: 0s` la desactiva. El diseño está en
[ADR-0009](docs/adr/0009-a-silent-connection-fails-the-run.md).

### Alta disponibilidad

Con `highAvailability`, dos o más instancias con la misma configuración comparten un slot: una es
la líder y transmite, y las demás esperan (`standby`). La líder es la que tiene un *advisory lock*
de PostgreSQL en la base de origen, con una llave derivada del nombre del slot. Cada
`checkInterval` (5 s por defecto) cada standby intenta tomarlo, y la líder comprueba que lo
sigue teniendo.

Si la líder muere o pierde su conexión, el servidor libera el lock y una standby lo toma. Empieza
desde la posición confirmada del slot, así que puede volver a entregar, con los mismos `id`, lo
que la anterior entregó sin confirmar: la entrega sigue siendo *at-least-once*, y el sink `jdbc`
sigue siendo exactamente una vez. Si el servidor todavía no soltó el slot de la líder anterior
(tarda hasta `wal_sender_timeout`, 60 s por defecto, tras una caída), la nueva líder espera hasta
90 s a que lo suelte: PostgreSQL nunca transmite un slot a dos conexiones, así que dos líderes
nunca leen a la vez.

Una líder que pierde el lock lo nota en, a lo más, dos `checkInterval`; mientras tanto puede
seguir entregando lo que ya leyó, así que en un relevo puede haber duplicados (con los mismos
`id`) en todos los sinks salvo `jdbc`. Después entrega lo que tenía en cola, lo confirma y termina
con código `1`; su supervisor (systemd, Kubernetes, `restart: on-failure`) la vuelve a arrancar
como standby. Si la máquina de la líder se apaga de golpe, el servidor suelta el lock en unos
cuatro `checkInterval`, porque esa conexión pide keepalives TCP del lado del servidor.

Una standby responde `200` en `/health` con `"status": "STANDBY"`. Cualquier rol que pueda
conectarse a la base puede tomar el lock antes que WalStream y dejar a todas las instancias
esperando; si el lock lo tiene un rol distinto del de WalStream, la fase es `LOCKED_OUT`,
`/health` responde `503` y un aviso nombra ese rol. Por eso todas las instancias deben conectarse
con el mismo rol, y conviene quitarle `CONNECT` a `PUBLIC` en la base de origen. Cada instancia
necesita su propio puerto de administración, y los sinks de archivo escriben en el disco de cada
una. El diseño está en [ADR-0015](docs/adr/0015-high-availability-with-an-advisory-lock.md).

### Cliente de replicación propio

Por defecto, pgjdbc recibe el stream de replicación. Con `source.replicationClient: native` (o
`--replication-client native` en `watch` y `dump`), lo recibe el cliente propio de WalStream
(`walstream-pgwire`), escrito sobre Netty: habla el
protocolo de PostgreSQL desde el `SSLRequest` y el mensaje de inicio hasta SCRAM-SHA-256,
`IDENTIFY_SYSTEM`, `START_REPLICATION` y el modo copy en ambos sentidos, con sus mensajes
`XLogData`, keepalive y standby status update. Solo cambia el stream: los slots, la publicación,
los snapshots, los heartbeats y el lock de alta disponibilidad siguen usando pgjdbc.

Lee la misma URL JDBC con el parser de pgjdbc: hosts (como pgjdbc, prueba el siguiente si uno
no responde o rechaza la conexión), base, `sslmode`, `sslrootcert` (con el mismo archivo por
defecto que pgjdbc) y `connectTimeout`. Autentica solo con contraseña: SCRAM-SHA-256 (y exige
que el servidor pruebe que también conoce la contraseña), MD5, o texto plano solo sobre TLS que
verificó el servidor (`verify-ca` o `verify-full`), para que un intermediario no pueda pedirla.
Eso protege solo su propia conexión: las de pgjdbc a la misma URL (slots, snapshots, heartbeats,
el lock de alta disponibilidad) envían la contraseña en texto plano si el servidor la pide. Para
limitarlo en todas, agrega `requireAuth=scram-sha-256` a la URL (el `require_auth` de libpq):
pgjdbc lo respeta, y el cliente propio lo lee igual y rechaza cualquier otro método, incluso un
servidor que no pide nada. `channelBinding=require` (SCRAM-SHA-256-PLUS) solo funciona con
pgjdbc; el cliente propio lo rechaza. Contra un intermediario, lo que protege todo es verificar
el servidor con `verify-full`. Si la URL pide algo que no
soporta (certificados de cliente con `sslcert`/`sslkey`, un `sslfactory` o `sslhostnameverifier`
propio, plugins de autenticación, cifrado GSS, `sslNegotiation=direct`,
`channelBinding=require` o un `targetServerType`), la configuración no carga y el error nombra
el parámetro: quítalo o usa `replicationClient: pgjdbc`. `sslmode=allow` se lee como `prefer`.
Rechaza cualquier byte que el servidor envíe entre su respuesta al `SSLRequest` y el handshake
TLS (CVE-2021-23222).

Un hilo de Netty solo arma los mensajes; el hilo que lee decide todo lo demás y, como pgjdbc,
envía un status update cada 10 s mientras lee. Cuando no hay nada que leer, despierta en cuanto
llega un mensaje, en lugar de dormir pausas fijas de hasta 10 ms como con pgjdbc. Con más de 16 MiB sin leer, deja de leer el
socket hasta bajar de 4 MiB, así que un lector lento frena al servidor por TCP en lugar de
llenar el heap. No es el valor por defecto porque pgjdbc lleva años haciendo
este trabajo de seguridad (TLS, SCRAM). El diseño está en
[ADR-0017](docs/adr/0017-a-replication-client-of-its-own-on-netty.md).

### Demo con Grafana

El perfil `demo` del compose construye la imagen de WalStream y levanta Prometheus, Grafana y un
proceso que inserta precios cada segundo:

```bash
docker compose -f deploy/docker-compose.yml --profile demo up --build
```

El dashboard está en <http://127.0.0.1:3000> (sin iniciar sesión y solo de lectura; Grafana no
acepta ningún inicio de sesión, ni siquiera el de admin): throughput por
tabla y operación, lag en segundos y en bytes, WAL retenido, tiempo de entrega por sink (p50 y
p99), colas, reintentos, dead letters y heartbeats. La configuración está en
[deploy/walstream.yml](deploy/walstream.yml); los eventos también se ven con
`docker compose -f deploy/docker-compose.yml logs -f walstream`. El demo usa su propio slot,
`demo_slot`: elimínalo al terminar (`walstream slot drop --slot demo_slot`) o borra los volúmenes
con `down -v`. Una captura del dashboard durante una ráfaga de escrituras está en
[Como servicio, con métricas](#como-servicio-con-métricas).

## Comandos

| Comando | Qué hace |
|---|---|
| `run --config FILE` | Corre WalStream como servicio desde un archivo YAML, con API de administración y métricas (ver arriba) |
| `init --tables a.b,c.d` | Valida que cada tabla exista y tenga una replica identity utilizable, crea la publicación si falta (o valida que publique las tablas) y crea el slot `pgoutput`. `--no-slot` deja el slot a `watch --snapshot` |
| `watch` | Lee el slot e imprime cada cambio como una línea JSON, una transacción a la vez, con valores tipados. `--confirm` (avanza el slot tras lo impreso), `--snapshot` (crea el slot con un snapshot de las tablas si no existe), `--start-lsn`, `--limit` (transacciones con cambios), `--replication-client`, `--int8-as-string`, y los filtros: `--exclude-table`, `--exclude-columns`, `--mask`, `--mask-key-env`, `--rename-table`, `--rename-column` |
| `dump` | Lee el slot e imprime cada mensaje crudo: posición, tipo, tamaño y hex dump. `--start-lsn`, `--limit` (mensajes), `--replication-client` (`pgjdbc` o `native`) |
| `slot status` | Tipo de slot, plugin, `confirmed_flush_lsn`, `restart_lsn`, `wal_status`, WAL retenido y lag (WAL escrito desde la posición confirmada) |
| `slot drop` | Elimina el slot para que PostgreSQL deje de retener WAL por él |

Opciones de conexión (todos los comandos salvo `run`, que las toma del archivo):

- `--jdbc-url`, o la variable de entorno `WALSTREAM_JDBC_URL`. Obligatoria y sin valor por
  defecto, para que WalStream nunca se conecte a una base por accidente. Se rechazan credenciales
  en la URL.
- `--user` (por defecto `walstream`), `--slot` (por defecto `walstream_slot`) y `--publication`
  (por defecto `walstream_pub`). Los nombres de slot y publicación van en minúsculas.
- `--password-env`: el nombre de la variable de entorno que contiene la contraseña (por defecto
  `WALSTREAM_DB_PASSWORD`). La contraseña nunca se acepta en la línea de comandos, para que no
  quede en el historial del shell ni en la lista de procesos.

Códigos de salida: `0` éxito, `1` error de configuración o de base de datos, o un sink que falló
sin dead letter queue (mensaje de una línea), `2` argumentos o archivo de configuración inválidos, `3` la salida se cerró (`walstream watch | head`), `4` error
inesperado (con stack trace; un mensaje que el decodificador no entiende se imprime con su hex
dump).

## Preparar la base de datos

- PostgreSQL 13 o posterior: WalStream lee el `wal_status` del slot, que apareció en la 13. Los
  mensajes lógicos (`pg_logical_emit_message`) se envían a partir de PostgreSQL 14.
- `wal_level = logical`, más `max_replication_slots`, `max_wal_senders` y
  `max_slot_wal_keep_size`, que limita el WAL que puede retener un slot abandonado
  ([deploy/postgres/postgresql.conf](deploy/postgres/postgresql.conf)). `init` avisa cuando no hay
  límite.
- Un rol con `LOGIN REPLICATION` y `SELECT` sobre las tablas que se leen. No necesita ser
  superusuario.
- Una publicación. `CREATE PUBLICATION ... FOR TABLE` requiere ser dueño de las tablas, así que el
  entorno de compose la crea como dueño de la base, como lo haría un DBA; `walstream init` solo la
  crea cuando su rol tiene permiso.
- Cada tabla publicada necesita clave primaria, un índice de replica identity o
  `REPLICA IDENTITY FULL`. Sin eso, PostgreSQL rechaza `UPDATE` y `DELETE` sobre la tabla en cuanto
  se publica, lo que rompe la aplicación; `init` rechaza esas tablas.

### Seguridad

El atributo `REPLICATION` es más amplio de lo que parece: mediante un slot, el rol puede
decodificar cambios de cualquier tabla de la base, sin importar sus permisos de `SELECT`. En
producción:

- Permite el rol solo desde el host de WalStream en `pg_hba.conf`, con una línea para la base y
  otra para `replication`.
- Exige TLS y verifica el servidor: agrega `sslmode=verify-full` (y `sslrootcert=...`) a la URL
  JDBC. El entorno de compose solo escucha en `127.0.0.1` y no usa TLS. Al arrancar, `run` avisa
  de cada conexión a un host no local sin TLS verificado (PostgreSQL sin `verify-full` o con un
  `sslfactory` o `sslhostnameverifier` que se salte sus revisiones, un webhook `http`, Redis sin
  `rediss` o con `verifyPeer` distinto de `FULL`, un sink `jdbc` sin `verify-full`); con
  `requireTls: true` se niega a arrancar.
- Guarda la contraseña en un gestor de secretos que defina la variable de entorno.
- Guarda la llave de enmascaramiento igual que la contraseña: con ella, quien tenga los eventos
  puede comprobar si un valor enmascarado corresponde a uno que adivine. Cambiarla cambia todos
  los valores enmascarados.
- La API de administración escucha solo en `127.0.0.1` por defecto y no usa TLS. Si la expones,
  ponla detrás de un proxy con TLS. `/status` y `/metrics` no piden token (muestran nombres de
  tablas y de sinks, no datos); pausar, reanudar y pedir snapshots sí. Solo responde a peticiones
  con `Host: localhost` (o `127.0.0.1`, `[::1]`) o con uno de `admin.allowedHosts`, para que una
  página web no la lea con DNS rebinding, y limita las conexiones (64) y el tiempo de cada
  petición; las conexiones que nunca envían una petición no bloquean a las demás. Dentro de Docker
  escucha en `0.0.0.0`; el compose publica el puerto solo en `127.0.0.1` y acepta `Host: walstream`
  para Prometheus.
- Los archivos del sink y de la dead letter queue se crean solo para su dueño (`rw-------` en
  POSIX; en Windows, una ACL con una sola entrada para el usuario). Se rechaza un archivo existente
  que sea de otro usuario o que otros puedan leer o escribir: con POSIX por sus permisos, y en
  Windows si su ACL permite el acceso a cualquier otra cuenta o grupo (SYSTEM y Administradores
  incluidos; se comparan por SID, así que no depende del idioma) o si está vacía, lo que permite
  todo. Un archivo de Windows que pasa la revisión queda con una ACL de una sola entrada, sin las
  entradas que Java no sabe leer, y mientras está abierto no se puede renombrar ni borrar. En un
  proceso elevado, el archivo nuevo queda a nombre del usuario, no de Administradores. En todo
  sistema se rechaza un symlink en su lugar; en un sistema de archivos sin permisos ni ACL (FAT) no
  hay nada que revisar.
- Usa `https` para los webhooks y guarda su secreto HMAC igual que la contraseña. Para Redis, usa
  `rediss://` y pasa la contraseña aparte, no en la URL. La demo usa conexiones sin TLS dentro de
  la red de Docker, que son locales para esa revisión solo si el host es loopback: verás el aviso.
- Una transacción, o un mensaje lógico, se guarda entera en memoria hasta su commit:
  `source.maxTransactionBytes` (por defecto, 1/8 del heap) detiene el stream con un error claro
  antes de agotarlo. Con `source.streamInProgress: true` (protocolo 2), PostgreSQL envía una
  transacción que pasa su `logical_decoding_work_mem` mientras sigue abierta, en bloques, en lugar
  de volcarla a su disco y enviarla tras el commit: baja el disco del servidor y la espera tras un
  commit grande. WalStream la sigue entregando entera en su commit (sin lo de un savepoint
  revertido, ni nada si se revierte), y el tope cuenta lo que suman todas las transacciones abiertas
  a la vez. El mismo tope limita los bytes de las transacciones que los sinks aún no
  entregan: al pasarlo, la lectura espera. Da `EXECUTE` sobre `pg_logical_emit_message` solo a los roles que lo
  necesitan y dimensiona el heap y el tope para la transacción más grande.
- Para leer una tabla en chunks con una clave de `citext` (u otra clase de operadores de una
  extensión), WalStream usa los operadores de esa clase calificados con su esquema, y convierte
  ambos lados de cada comparación al tipo exacto de la clase (`"email"::"public"."citext"`). Así
  PostgreSQL solo puede elegir el operador de la propia extensión: uno con el mismo nombre que
  alguien cree en ese esquema (para un dominio o para `text`, aunque sea su dueño) nunca se usa.
  Las columnas cuya clase está en `pg_catalog` (un `enum` junto a un `citext`, por ejemplo) no se
  convierten: ahí solo un superusuario crea operadores, y su tipo puede ser un pseudotipo como
  `anyenum`. Se rechaza la clase de una extensión cuyo tipo es un pseudotipo. Una clave así de
  varias columnas se lee con una consulta por prefijo (`k0 = v0 AND k1 > v1`, luego `k0 > v0`)
  dentro de la misma transacción del chunk, para que cada chunk empiece justo después del anterior
  y no vuelva a leer las filas ya leídas del mismo `k0`.
- Las pruebas de integración usan Testcontainers: su contenedor Ryuk, y el sshd que
  `NetworkChaosIT` usa para llegar a un puerto del host, publican puertos en todas las interfaces
  del host mientras corren, y Testcontainers no permite limitarlos a loopback. Córrelas en una
  máquina sin puertos expuestos a una red que no controlas, o con el firewall del host cerrado.

## Rendimiento

Medido en una laptop (Windows 11, 12 CPUs) con PostgreSQL 18 en Docker, `fsync` activo, y la
aplicación, PostgreSQL y WalStream en la misma máquina; mediana de tres corridas de la prueba de
carga:

| Medida | Resultado |
|---|---|
| Eventos/s hacia el sink de archivo (`fsync` por grupo de transacciones), drenando un backlog | 69 986 |
| Eventos/s de punta a punta con la aplicación escribiendo a toda velocidad | 53 548 |
| Latencia del commit a la entrega, p99, flujo constante, sink que descarta / de archivo | 10,6 ms / 16,1 ms |
| Costo para PostgreSQL: inserts/s con un slot sin leer / con WalStream leyendo | sin costo medible / −18,2 % |
| Decodificar un `INSERT` / decodificarlo y ensamblar el evento / escribirlo como JSON (JMH) | 106 ns / 1,2 µs / 1,2 µs |

<img src="docs/images/throughput.svg" alt="Eventos por segundo de punta a punta, mediana de 3 corridas: 53 548 con la aplicación escribiendo a la vez, 69 986 drenando un backlog hacia el sink de archivo con fsync y 75 630 hacia un sink que descarta; la meta del MVP era 10 000" width="100%">

El criterio del MVP era 10 000 eventos/s hacia el archivo. El límite está en el *walsender* de
PostgreSQL, que decodifica el WAL en un solo proceso, no en WalStream ni en el disco: agrupando
en un solo `fsync` las transacciones que esperan en la cola, el sink de archivo queda dentro del
ruido del que descarta, y su p99 bajó de 0,66 s a 16 ms
([ADR-0012](docs/adr/0012-group-commit-for-sinks-that-fall-behind.md)). Los rangos, la metodología y cómo
reproducirlo están en [docs/benchmarks.md](docs/benchmarks.md) y el
[ADR-0010](docs/adr/0010-how-performance-is-measured.md). La historia completa del proyecto está
en el artículo [Leyendo el WAL byte por byte](docs/reading-the-wal-byte-by-byte.md).

## Stack tecnológico

| Capa | Tecnologías |
|---|---|
| Lenguaje | Java 25 con hilos virtuales, sin frameworks de aplicación |
| Build | Gradle multi-módulo con Kotlin DSL y catálogo de versiones, `-Xlint:all -Werror` |
| Origen | PostgreSQL 13 a 18, replicación lógica con `pgoutput` (protocolos 1 y 2), pgjdbc |
| Cliente de replicación propio | Netty 4.2: TLS, SCRAM-SHA-256, MD5 y el modo copy del protocolo de replicación |
| Destinos | `java.net.http` (webhook con HMAC-SHA256), Lettuce (Redis Streams), kafka-clients, pgjdbc (sink JDBC) |
| CLI y configuración | picocli, Jackson 3 con YAML validado a mano |
| Operación | `com.sun.net.httpserver` (API de administración), Micrometer, Prometheus y Grafana |
| Pruebas | JUnit 6, AssertJ, Awaitility, Testcontainers (PostgreSQL, Redis, Kafka) y Toxiproxy |
| Rendimiento | JMH, una prueba de carga de punta a punta y JFR para el pico del heap |
| Entrega | Docker (imagen con solo el JRE), Docker Compose, GitHub Actions con escaneo de la imagen con Trivy |

## Arquitectura

Un pipeline de una sola dirección: el origen recibe los mensajes del slot, el decodificador los convierte en mensajes
tipados, el ensamblador arma cada transacción en eventos, las transformaciones aplican las reglas y el dispatcher entrega
a cada sink en sus propias colas. La posición vuelve en sentido contrario: solo se confirma a PostgreSQL lo que todos los
sinks ya entregaron.

```mermaid
flowchart LR
    PG[("PostgreSQL<br/>slot + publicación")] -->|"XLogData<br/>(pgoutput)"| SRC["ReplicationSource<br/>pgjdbc o walstream-pgwire"]
    SRC --> DEC["PgOutputDecoder<br/>bytes → mensajes"]
    DEC --> ASM["TransactionAssembler<br/>SchemaRegistry, TypeConverter"]
    SNAP["InitialSnapshot<br/>TableSnapshot"] --> ASM
    ASM --> TR["EventTransformer<br/>filtros, máscaras, renombres"]
    TR --> DISP["SinkDispatcher<br/>colas, particiones,<br/>reintentos, DLQ"]
    DISP --> FILE["stdout / archivo"]
    DISP --> HOOK["webhook"]
    DISP --> REDIS["Redis Streams"]
    DISP --> KAFKA["Kafka"]
    DISP --> JDBC[("PostgreSQL destino<br/>exactamente una vez")]
    DISP -.->|"posición entregada<br/>por cada sink"| OFF["OffsetTracker"]
    OFF -.->|"confirmed_flush_lsn"| PG
```

### Vida de una transacción

```mermaid
sequenceDiagram
    autonumber
    participant App as Aplicación
    participant PG as PostgreSQL
    participant WS as WalStream
    participant S as Sinks
    App->>PG: COMMIT
    PG->>WS: Begin, Relation, Insert/Update/Delete, Commit (pgoutput)
    WS->>WS: Decodifica y arma la transacción, con un id por evento
    WS->>S: Entrega el lote a cada sink (reintentos, DLQ)
    S-->>WS: Entregado
    WS->>WS: OffsetTracker: la posición que todos entregaron
    WS->>PG: Standby status update (confirma esa posición)
    Note over PG,WS: Si WalStream muere antes de confirmar,<br/>el slot reenvía la transacción con los mismos ids
```

### Módulos

| Módulo | Contenido |
|---|---|
| `walstream-core` | Modelo de dominio sin dependencias: `Lsn`, `TableId`, `TableSchema`, `ChangeEvent`, `TransactionBatch` y la interfaz `Sink` |
| `walstream-pgoutput` | `PgOutputDecoder`: de bytes a mensajes tipados (`Begin`, `Insert`, ...). Sin I/O y sin dependencias salvo core |
| `walstream-pgwire` | `ReplicationConnection`: el protocolo de replicación escrito a mano sobre Netty (TLS, SCRAM-SHA-256, MD5, copy en ambos sentidos). Sin dependencias de WalStream; lo usa `walstream-postgres` con `replicationClient: native` |
| `walstream-postgres` | Todo lo que habla con PostgreSQL: `PostgresUrl` (las reglas de URL y TLS del origen y del sink JDBC), `LeaderLock` (la elección de líder), `SlotManager`, `PublicationManager`, `ReplicationSetup`, `ReplicationSource`, `InitialSnapshot`, `TableChunkReader`, `PublishedTables` (lo que la publicación envía de cada tabla), `ReplicationStream` (el stream con pgjdbc o con el cliente propio), conexiones |
| `walstream-pipeline` | De mensajes a eventos: `SchemaRegistry`, `TypeConverter`, `TransactionAssembler`, `SnapshotAssembler`, `SnapshotWindow` (la mezcla de cada bloque con el stream) y `EventTransformer` (filtros, `Masking` y renombrado). Sin I/O |
| `walstream-offsets` | `OffsetTracker`: la posición que todos los sinks entregaron, segura de confirmar. Sin I/O |
| `walstream-sinks` | A dónde van los eventos: `SinkDispatcher` (colas acotadas, particiones, reintentos y dead letters), `ChangeEventJson` (el formato JSON del evento), y los sinks de stdout, archivo y webhook |
| `walstream-sinks-redis` | `RedisStreamSink`: cada lote con un script Lua atómico. Aparte por el peso de Lettuce (Netty y Reactor) |
| `walstream-sinks-kafka` | `KafkaSink`: un productor idempotente con `acks=all`, compartido por las particiones. Aparte por el cliente de Kafka y sus librerías de compresión |
| `walstream-sinks-jdbc` | `JdbcSink`: eventos y posición en una sola transacción de un PostgreSQL de destino, exactamente una vez. Aparte, como cada destino con sus propias dependencias; toma de `walstream-postgres` las reglas de URL y TLS |
| `walstream-engine` | `CaptureEngine`: snapshot, origen, decodificador, ensamblador, transformaciones, sinks y confirmación conectados, más heartbeats, estado, pausa de sinks y snapshots de una tabla durante el streaming (`TableSnapshotCoordinator` y `TableSnapshot`) |
| `walstream-server` | WalStream como servicio: `ConfigLoader` (YAML), `WalStreamApplication` (con la espera como standby), `AdminServer` y `WalStreamMetrics` (Micrometer y Prometheus) |
| `walstream-cli` | El comando `walstream` (picocli) |
| `walstream-testkit` | `LogicalPostgresContainer` y `RecordingSink` para pruebas |
| `walstream-benchmarks` | Microbenchmarks JMH del camino crítico y la prueba de carga de punta a punta (`LoadTest`). No corren con `build` |
| `walstream-integration-tests` | Pruebas contra un PostgreSQL real en Docker (Testcontainers), que también es el destino del sink JDBC, Redis para su sink y Toxiproxy para fallas de red |


## Decisiones técnicas

Cada decisión está registrada como un ADR en [docs/adr](docs/adr), con el contexto, las alternativas descartadas y sus
consecuencias.

| ADR | Decisión |
|---|---|
| [0001](docs/adr/0001-decode-pgoutput-by-hand.md) | Decodificar a mano `pgoutput`, el plugin integrado, en un módulo sin I/O, en lugar de `wal2json` o `decoderbufs`, que exigen extensiones en el servidor |
| [0002](docs/adr/0002-decoded-message-model.md) | Un modelo de mensajes que representa la ausencia de forma explícita (tupla anterior, `NULL`, TOAST sin cambios) |
| [0003](docs/adr/0003-change-events-and-transaction-batches.md) | Id de evento `<LSN del commit>:<índice>`, determinista en cada reenvío, y la transacción como unidad de entrega |
| [0004](docs/adr/0004-confirm-what-every-sink-delivered.md) | El slot es la única posición durable, y solo se confirma lo que todos los sinks entregaron |
| [0005](docs/adr/0005-partitions-retries-and-dead-letters.md) | Particiones, reintentos y dead letters en el dispatcher, no en cada sink |
| [0006](docs/adr/0006-initial-snapshot-with-an-exported-snapshot.md) | El snapshot inicial y el slot en el mismo punto, con un snapshot exportado |
| [0007](docs/adr/0007-filters-masking-and-renaming.md) | Un solo `EventTransformer` antes de cualquier sink o dead letter queue |
| [0008](docs/adr/0008-running-as-a-service.md) | `walstream run`: un módulo de servidor, YAML validado a mano y secretos solo en variables de entorno |
| [0009](docs/adr/0009-a-silent-connection-fails-the-run.md) | Los heartbeats también prueban que la conexión sigue viva; una conexión muda termina la ejecución |
| [0010](docs/adr/0010-how-performance-is-measured.md) | Cómo se mide el rendimiento: JMH para el camino crítico y una prueba de carga de punta a punta |
| [0011](docs/adr/0011-incremental-snapshots-with-watermarks.md) | Snapshots de una tabla durante el streaming con marcas de agua en el WAL |
| [0012](docs/adr/0012-group-commit-for-sinks-that-fall-behind.md) | *Group commit*: un sink atrasado entrega juntas las transacciones en cola, con un solo `fsync` |
| [0013](docs/adr/0013-names-that-say-what-they-mean.md) | Nombres que dicen lo que significan, en el JSON, la configuración y el código |
| [0014](docs/adr/0014-exactly-once-into-a-postgresql-table.md) | Exactamente una vez en una tabla de PostgreSQL: evento y posición en la misma transacción |
| [0015](docs/adr/0015-high-availability-with-an-advisory-lock.md) | Alta disponibilidad con un *advisory lock* de PostgreSQL |
| [0016](docs/adr/0016-a-kafka-sink-keyed-by-row.md) | Un sink de Kafka con la clave primaria como llave, para conservar el orden por fila |
| [0017](docs/adr/0017-a-replication-client-of-its-own-on-netty.md) | Un cliente de replicación propio sobre Netty, opcional junto a pgjdbc |

## Pruebas

64 clases de pruebas unitarias y 23 de integración. Las de integración corren contra PostgreSQL real en Docker
(Testcontainers), que también es el destino del sink JDBC, junto con Redis, Kafka y Toxiproxy.

| Prueba | Qué comprueba |
|---|---|
| `GoldenFilesTest`, `PgOutputDecoderIT` | Cada mensaje del protocolo 1 se decodifica, contra bytes capturados de un PostgreSQL real |
| `CrashRecoveryIT` | Matar `walstream watch --confirm` con `kill -9` en momentos al azar (10 veces en el build, 100 a pedido) nunca pierde un cambio |
| `SafeConfirmationIT` | Nunca se confirma más allá del sink más lento, y un sink detenido no hace que se pierda la conexión |
| `NetworkChaosIT` | Latencia con jitter, una conexión cortada, una red que descarta todo sin cerrar nada y un webhook cuyas respuestas se pierden, con pgjdbc y con el cliente propio |
| `WebhookDeadLetterIT` | Un lote que el webhook rechaza se reintenta, va a la dead letter queue y el stream sigue |
| `SnapshotIT`, `IncrementalSnapshotIT` | El snapshot inicial y el de una tabla durante el streaming se unen al stream sin huecos ni repeticiones |
| `JdbcSinkIT`, `KafkaSinkIT`, `RedisStreamSinkIT` | Cada destino, contra el servicio real |
| `HighAvailabilityIT` | Dos instancias con el mismo slot: una transmite, la otra espera y toma el relevo cuando la líder se detiene o pierde el lock |
| `ToastAndReplicaIdentityIT`, `StreamingTransactionsIT` | Valores TOAST, cada *replica identity* y transacciones grandes enviadas en curso (protocolo 2) |
| `ReplicationConnectionIT` | El cliente propio sobre Netty: una captura completa sobre TLS, la verificación del servidor, `requireAuth` y la contraseña en texto plano solo sobre TLS verificado |

Cómo correrlas está en [Desarrollo](#desarrollo).

## Desarrollo

```bash
./gradlew build                            # -Xlint:all -Werror, pruebas unitarias y de integración (requiere Docker)
./gradlew build -x :walstream-integration-tests:test # sin Docker
```

El build incluye la prueba de caos de reinicio, `CrashRecoveryIT`, que mata un
`walstream watch --confirm` en ejecución 10 veces. Para las 100 completas (unos 3 minutos):

```bash
./gradlew :walstream-integration-tests:test --tests '*CrashRecoveryIT' '-Pwalstream.chaos.restarts=100'
```

Los argumentos `-P` van entre comillas en estos comandos: sin ellas, PowerShell parte
`-Pwalstream.chaos.restarts=100` en el primer punto. Así funcionan igual en bash y en PowerShell
(con `./gradlew.bat` en Windows).

`NetworkChaosIT` pone Toxiproxy entre WalStream y PostgreSQL, y entre WalStream y un webhook:
latencia con jitter, una conexión cortada a mitad del stream, una red que descarta todo sin
cerrar nada y un webhook cuyas respuestas se pierden. En todos los casos cada cambio llega al
menos una vez, y una falla termina la ejecución en lugar de dejarla colgada. Los casos están en
[docs/delivery-guarantees.md](docs/delivery-guarantees.md#network-failures).

Los benchmarks no corren con `build`:

```bash
./gradlew :walstream-benchmarks:jmh                                   # unos 3 minutos
./gradlew :walstream-benchmarks:jmh '-Pwalstream.jmh.args=-f 1 -i 3 DecoderBenchmark'
./gradlew :walstream-benchmarks:loadTest                              # requiere Docker, unos 3 minutos
./gradlew :walstream-benchmarks:loadTest '-Pwalstream.load.rows=500000' '-Pwalstream.load.writers=8'
./gradlew :walstream-benchmarks:loadTest '-Pwalstream.load.soak-minutes=60'         # además, una hora a ritmo constante: latencia, lag y heap estables
./gradlew :walstream-benchmarks:loadTest '-Pwalstream.load.big-transaction-rows=2000000' '-Pwalstream.load.heap=4g'   # una transacción de 2 millones de filas a mitad de la carga, a archivo (1 y 4 particiones), Redis y webhook, con el pico de heap medido con JFR
```

Los resultados quedan en `walstream-benchmarks/build/results/` (JSON de JMH y el reporte en
Markdown de la prueba de carga).

Los *golden files* del decodificador son mensajes reales capturados del PostgreSQL que usan las
pruebas de integración. Para capturarlos de nuevo (para otra versión de PostgreSQL), ejecuta
`GoldenFileCapture` y luego actualiza `GoldenFilesTest` con los nuevos LSN, OIDs y timestamps:

```bash
./gradlew :walstream-integration-tests:test --tests '*GoldenFileCapture' \
  "-Pwalstream.golden.dir=$PWD/walstream-pgoutput/src/test/resources/golden"
```

### Convenciones

- Java 25 con Gradle multi-módulo (Kotlin DSL); las versiones están en `gradle/libs.versions.toml`.
- Todo warning del compilador es un error (`-Xlint:all -Werror`): se corrige cuando aparece.
- El código, los identificadores y los comentarios van en inglés.
- Commits con [Conventional Commits](https://www.conventionalcommits.org/) y ramas `feat/...`.
- Cada decisión de diseño se registra como un ADR numerado en `docs/adr/`.
- Cada cambio termina con el build en verde
  (`./gradlew build`, que incluye las pruebas de integración) y una revisión de calidad,
  mantenibilidad, nombres, seguridad y rendimiento de lo que cambió.

## Documentación

| Documento | Contenido |
|---|---|
| [Protocolo pgoutput](docs/pgoutput-protocol.md) | El formato de cada mensaje que decodifica WalStream |
| [Garantías de entrega](docs/delivery-guarantees.md) | Qué se entrega, cuándo se confirma y cómo se comporta ante cada falla, con las pruebas de caos |
| [Benchmarks](docs/benchmarks.md) | Metodología, rangos de cada medición y cómo reproducirlas |
| [Leyendo el WAL byte por byte](docs/reading-the-wal-byte-by-byte.md) | La historia del proyecto, en forma de artículo |
| [ADRs](docs/adr) | Las 17 decisiones de diseño |

## Licencia

[MIT](LICENSE).

---

<div align="center">
<sub>Hecho por <a href="https://github.com/IrvinSegura">Irvin Segura</a> · <a href="LICENSE">MIT</a></sub>
</div>
