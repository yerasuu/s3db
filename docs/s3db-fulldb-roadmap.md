# Rediseño: `s3db` como motor LSM sobre object storage (S3-only, un binario)

> **Status: implemented (phases 1-8).** The text below is the original
> design, in Spanish, annotated as phases landed. It is a design record, not
> a reference: `crates/s3db/src/lsm/` and its module docs are authoritative.
> Two things to know before relying on it. The drivers that exist are S3, R2
> and the two local engines (`files`, `redb`); there is no Azure or GCS
> driver. A `Table` has a single writer, which `WriterLease` enforces
> unless the caller opts out when opening it (`lsm/lease.rs`); other processes use
> `Table::open_read_only` and see only what has been flushed.
>
> The scope has since been widened (any workload, no acknowledged write lost,
> no disorder, multi-writer and cross-table transactions open to revision):
> see [Parte 2: alcance ampliado](#parte-2-alcance-ampliado) at the end. What
> follows here is kept as history.
>
> Restricción que se mantiene, sin negociar: **solo object storage
> S3-compatible como primitivo, sin daemon de coordinación, un binario**
> (heredado de gitquarry, donde nació el crate). Nada acá agrega un proceso
> nuevo, un puerto nuevo, ni un protocolo de consenso.
>
> La sección de cifrado más abajo (opcional, algoritmo elegible/
> expansible) es política de este proyecto, ya independiente: un
> consumidor puede seguir exigiendo cifrado obligatorio por su cuenta
> (gitquarry lo hace), pero eso es decisión suya, no del motor.

## Diagnóstico raíz: por qué el diseño actual no llega a "full DB"

El documento anterior asumía que el problema era de *API* (falta rango,
falta tipo libre, falta join) y proponía resolverlo capa por capa arriba
del modelo actual. Pero el modelo actual tiene un problema de *layout
físico* que ninguna API nueva arregla:

- **1 registro = 1 objeto S3 = 1 request.** `Collection::put`/`get` hacen
  un `put_cas`/`get` por entidad. Con miles de writes/seg eso choca
  directo contra el techo de partición de S3 ya documentado en
  `docs/s3db.md` (~3,500 PUT/s, ~5,500 GET/s por rango de prefijo).
  `KeyEntropy::HashPrefix` reparte el hot-spot entre más particiones, pero
  no cambia que siga siendo 1 request por fila — sube el techo, no cambia
  la pendiente.
- **`SecondaryIndex` es un puntero exact-match**, no una estructura
  ordenada real. Un rango ("edad > 30") con `Segment::OrderedInt` (lo que
  proponía el documento anterior) devolvería keys ordenadas, sí, pero
  cada resultado sigue siendo un objeto individual — un scan de 10,000
  filas sigue siendo 10,000 `GET`s, no una lectura contigua.
- **CAS protege un objeto, nunca da una vista barata de "todo lo
  reciente".** No hay estructura donde leer 10,000 filas cueste menos que
  10,000 requests, porque nunca se agrupan físicamente.

Ningún ajuste de *tipo* o de *índice* resuelve esto — es una limitación
de cómo se agrupan los bytes en objetos, no de qué API se expone encima.
La solución real es la que ya usan los sistemas que resuelven este mismo
problema (motor de datos real sobre object storage puro, sin servidor de
coordinación): **SlateDB, WarpStream (Kafka sobre S3), Turbopuffer, el
storage layer de Neon, el formato de tabla Iceberg/Delta Lake** — todos
convergen en el mismo patrón cuando el sustrato es "objeto inmutable +
list + CAS". No es un diseño nuevo inventado acá, es el patrón que ya
ganó en la industria para este problema exacto.

## Arquitectura: LSM-tree con manifest CAS-controlado

**1. WAL local** (proceso, disco o memoria del propio binario). Cada
write entra acá primero — ack rápido al caller sin tocar S3 por write
individual. Implementado en `crates/s3db/src/lsm/wal.rs`.

**2. Memtable** — `BTreeMap<Key, Row>` en memoria, acumula writes desde
el último flush. Da orden real sin ningún request de red.

**3. Flush → SSTable inmutable en S3.** Al cruzar un umbral (tamaño o
tiempo), la memtable completa se serializa como **un solo objeto S3**,
formato columnar por bloques:

```rust
struct SSTable {
    blocks: Vec<Block>,        // filas ordenadas por key, agrupadas
    block_index: Vec<(Key, Key, u64, u32)>, // (min, max, offset, len) por bloque
    bloom: BloomFilter,        // descarta la tabla entera sin leer nada
}
```

Un flush de 10,000 filas = **1 PUT**, no 10,000. Esto es lo que rompe el
techo de partición: el volumen de requests deja de escalar con el número
de filas y pasa a escalar con el número de flushes.

**4. Manifest** (`{root}/MANIFEST.json`, CAS) — lista de SSTables
vigentes con su rango `(min_key, max_key)` y nivel de compactación.
Fuente única de verdad de qué existe; se actualiza con `put_cas` igual
que hoy — single-writer por manifest, mismo principio ya aceptado (sin
consenso multi-writer, ver sección final). Es un solo objeto, así que no
puede pasar de 256 KiB (`MAX_OBJECT_BYTES`): más de mil SSTables con keys
cortas, unas pocas con keys de decenas de KiB (cada entrada guarda la menor
y la mayor). Compactando cuando `should_compact` lo pide solo se llega con
keys así de largas; si se llega, el flush falla con un error que lo explica antes de
subir nada, las filas siguen en el WAL local, y compactar hace lugar.

**5. Compactor — implementado, tiered completo, no leveled.** Cada
llamada mergea *todas* las SSTables de la tabla en una sola (o en cero, si
todo terminó tombstoned), nunca un subconjunto — eso es lo que permite
purgar tombstones sin ventana de retención: si el merge cubre todo el
manifest no queda nada más viejo sin mergear que un tombstone todavía
necesite tapar. Reemplaza `gc.rs`/`maintenance.rs` para tablas LSM.
`should_compact`/`compact` en `crates/s3db/src/lsm/compactor.rs`, invocado
explícitamente por quien llame (mismo patrón que `MaintenanceScanner`), no
un task en background dentro del crate.

**6. Lectura.**
- *Point lookup*: bloom filter por SSTable descarta las que no contienen
  la key sin abrirlas; binary search en `block_index`; **un `GET` con
  `Range` header** trae solo el bloque relevante, no el objeto entero.
  El filtro persistido lleva una marca de formato que fija su hash
  (`crates/s3db/src/lsm/bloom.rs`); los escritos antes de esa marca usaban
  el hasher de `std`, que puede cambiar entre versiones de Rust, así que se
  ignoran: esas SSTables se siguen leyendo, con un `GET` de bloque de más
  por lookup hasta que una compactación las reescriba. Una versión anterior
  a la marca rechaza las SSTables nuevas con un error.
- *Range scan*: merge-iterator sobre los SSTables cuyo rango se solapa
  con la query — ya están ordenados por construcción, es un scan
  contiguo real, no N gets.

> **Implementado** (fase 5) en `crates/s3db/src/lsm/table.rs`
> (`Table::scan`/`scan_typed`) y `crates/s3db/src/lsm/secondary_index.rs`
> (`SecondaryLsmIndex`). `Table::scan(start, end)` mergea el memtable con
> cada SSTable cuyo `[min_key, max_key]` (del manifest) se solapa con el
> rango pedido, y dentro de cada SSTable solo trae (`get_range`) los
> bloques cuyo propio `min_key`/`max_key` (del `block_index`) también se
> solapan — nunca el objeto entero, mismo criterio que ya usaba el point
> lookup de fase 2. `SecondaryLsmIndex` es un segundo `Table` ordinario
> cuya key es `secondary || 0x00 || primary` (sin guardar valor: un hit
> solo necesita el `primary` para ir a buscarlo a la tabla real).
> `lookup(secondary)` (igualdad exacta) usa como límite superior
> `prefix_successor(secondary || 0x00)` — el separador tiene que estar
> incluido en el prefijo antes de calcular el sucesor, si no una
> `secondary` más larga que por casualidad empieza con los mismos bytes
> (`"abc"` buscando `"ab"`) se colaría en el rango. `scan(start, end)`
> (rango genuino sobre el campo secundario) en cambio compara los bounds
> tal cual, sin separador — misma prueba que `SecondaryIndex::segment_prefix`
> (`crates/s3db/src/index.rs`) ya usa: extender un string nunca lo hace
> ordenar antes que el string que extiende.
>
> Desde v0.8.0, una `secondary` que contiene `0x00` se guarda escapada:
> `escape(secondary) || 0x01 0x01 || escape(primary)`, con `0x00` como
> `0x01 0x02` y `0x01` como `0x01 0x03`. Esas keys no contienen ningún
> `0x00` y todas las anteriores sí, así que no se confunden y no hay nada
> que migrar. `scan` lee entonces dos rangos, uno por forma, cuando los
> bounds contienen `0x00` o `0x01`.

**Cambio de trait necesario — implementado.** `Backend::get_range(key,
offset, len) -> Result<Vec<u8>>` ya está en todos los drivers (`Range` header
en S3/R2, `seek`+`read_exact` en `Files`, slice en memoria en `Redb`) más
cada decorator (`Cached`/`Spooled`/`Metered`/`Retry`/`Throttled`/
`RequestCache`).

**Corrección de diseño encontrada al implementar fase 2**: este documento
no decía cómo cifrado y lectura parcial conviven, y la respuesta obvia
("sellar el objeto entero, como todo lo demás") es criptográficamente
incompatible con `get_range` — un AEAD no se puede descifrar/autenticar
por partes, hace falta el ciphertext completo para verificar el tag. La
solución: cada bloque y el footer se sellan por separado
(`Cipher::seal`/`open` con su propio nonce+tag), AAD =
`{sstable_key}#block{idx}` / `{sstable_key}#footer` — así un
`get_range` trae una unidad AEAD completa y autoverificable, nunca un
fragmento de una más grande. Documentado en `crates/s3db/src/lsm/sstable.rs`.

## Tipos de dato — resueltos por el formato de bloque, no por un enum ad-hoc

> **Implementado** en `crates/s3db/src/lsm/{value,typed_block}.rs`. Un
> `Table` sin `TableConfig::schema` sigue con bytes opacos
> (`put`/`get`, formato de fase 1-3 sin cambios); uno con schema usa
> `put_typed`/`get_typed` y cada bloque que flushea es struct-of-arrays
> (un `Vec<Option<T>>` por columna) en vez de `Vec<(key, value)>`
> row-oriented — eso es lo que permite calcular min/max por columna en un
> solo pase homogéneo. `Array<T>` no columnariza sus elementos (serían
> repeated fields reales, tipo Parquet — fuera de alcance de la "versión
> mínima"); se guarda como blob por fila.

Cada `Block` tiene columnas tipadas (mismo principio que Arrow/Parquet,
versión mínima): `Int64`, `Float64`, `Text`, `Bytes`, `Timestamp`,
`Bool`, `Array<T>`, y `Json` como escape hatch para schema no declarado.
Min/max por bloque (`BlockIndexEntry::column_stats`, uno por columna,
`None` para tipos no ordenables o un bloque enteramente tombstoned)
habilita poda real de I/O: `WHERE age > 30` podría saltar bloques
enteros sin leerlos, no solo evitar deserializar filas que no matchean
— el `Table::scan` de fase 5 poda por `min_key`/`max_key` de key
primaria, no por predicado de columna; consumir `column_stats` para
podar por `WHERE columna > X` es lo que hace `Table::scan_typed_where`
(fase 8, ver más abajo).

## Multi-sitio — routing a nivel de manifest, no de objeto individual

Cada tabla es un manifest + su propio conjunto de SSTables, en un backend
elegido explícitamente:

```rust
pub struct TableLocation {
    backend_id: String,         // clave en un BackendRegistry, default "primary"
    root: String,               // prefijo/bucket lógico de esa tabla
}
```

Más natural que en el diseño anterior porque el manifest ya es la unidad
que responde "quién es dueño de qué" — routear ahí es routear en el
mismo lugar donde ya vive la fuente de verdad, no una capa nueva
paralela.

> **Implementado** (fase 6) en `crates/s3db/src/lsm/location.rs`.
> `BackendRegistry` es un `HashMap<String, Arc<dyn Backend>>`
> construido una vez al levantar el proceso; `resolve`/`table_config`
> traducen un `TableLocation` al `Arc<dyn Backend>` real y al
> `TableConfig` que `Table::open`/`SecondaryLsmIndex::open` ya esperaban,
> sin que ningún caller tenga que conocer el resto de los campos de
> `TableConfig` solo para rutear una tabla. `TableLocation::new` asume
> `DEFAULT_BACKEND_ID = "primary"` — el deployment de un solo backend
> (el caso común) nunca tiene que pensar en esto. Dos `TableLocation`
> con el mismo `root` pero distinto `backend_id` no colisionan: son
> backends `Arc<dyn Backend>` genuinamente distintos, no un prefijo
> compartido dentro de uno solo.

## Query builder mínimo — poda de bloques por predicado

> **Implementado** (fase 8) en `crates/s3db/src/lsm/query.rs`
> (`Predicate`) y `Table::scan_typed_where`
> (`crates/s3db/src/lsm/table.rs`). Deliberadamente chico: un `Predicate`
> es una sola comparación `columna <op> valor` (`Eq`/`Lt`/`Lte`/`Gt`/`Gte`
> por posición de columna, no por nombre — mismo motivo que `Schema` ya
> documentaba), sin joins ni agregación — no hay uso real todavía que
> pida más, y "sin abstracciones especulativas" sigue aplicando.
>
> `Predicate::cannot_match(stats)` es la mitad que justifica esta fase:
> compara el predicado contra el `ColumnStats` (min/max) de un bloque
> *antes* de pedirlo, y solo devuelve `true` cuando puede probar que
> ninguna fila del bloque podría matchear (p. ej. `Gt(v)` no puede
> matchear un bloque cuyo `max <= v`). Cualquier caso no decidible —
> tipos que no coinciden, columna no orderable, bloque sin stats (todo
> tombstoned, o tabla sin schema) — devuelve `false`: nunca poda de más,
> como mucho deja de podar. `Table::scan_typed_where` usa eso para saltar
> bloques enteros sin `get_range` sobre ellos — salvo que el rango de keys
> del bloque cubra alguna fila ya leída de una SSTable más vieja: ahí el
> bloque puede traer la versión nueva (o el tombstone) de esa fila, y
> saltarlo devolvería el valor reemplazado — y aun así vuelve a aplicar
> el predicado real (`Predicate::matches`) fila por fila sobre lo que sí
> se trajo — la poda nunca es la fuente de verdad de qué matchea, solo
> decide qué I/O hace falta para averiguarlo.

## Cifrado: opcional (on por defecto), algoritmo elegible y expansible

> **Implementado.** Esta sección se conserva como el diseño acordado; lo
> que aterrizó difiere en dos detalles que el diseño no había fijado, y
> ambos están documentados en `crates/s3db-crypto/src/`: el byte de header
> se reparte en nibbles (algoritmo arriba, compresión abajo) en vez de ser
> dos bytes, y el campo de nonce queda fijo en 24 bytes para que el header
> conserve su offset. Además `open` rechaza cruzar los modos (un `Cipher`
> con cifrado activo no acepta un objeto marcado "sin cifrar", ni al
> revés) — sin eso, `Disabled` sería un downgrade attack contra cualquier
> deployment cifrado.

`s3db-crypto::Cipher` era un único algoritmo fijo — `struct
Cipher(XChaCha20Poly1305)`, sin variantes, cifrado obligatorio sin
opt-out (herencia de gitquarry, ver disclaimer arriba). Dos cambios sobre
esa base, reusando el mecanismo que el propio
`Cipher::seal` ya tiene para esto exacto: el **header byte bound-into-AAD**
que solo describía compresión (`compression_header`) se generaliza a
describir también el algoritmo:

```rust
pub enum CipherAlgorithm {
    XChaCha20Poly1305, // = 0x00, default, comportamiento actual sin cambios
    Aes256Gcm,          // = 0x02 (0x01 hasta v0.7.1, solo lectura: no autenticaba todo el campo de nonce)
    // variantes nuevas se agregan al final, nunca se renumeran ni se borran
}

pub enum EncryptionMode {
    Enabled { algorithm: CipherAlgorithm }, // default: XChaCha20Poly1305
    Disabled,                                // opt-out explícito, no default
}
```

`seal` escribe el byte de algoritmo (o un byte reservado "sin cifrar" si
`Disabled`) junto al de compresión, ambos bound-into-AAD igual que hoy —
mismo argumento que ya está escrito para compresión: "sin esto, un
storage provider malicioso podría flipear el header sin que `open` lo
note". `open` lee el byte y despacha al algoritmo correcto — un bucket
puede tener objetos sellados con distintos algoritmos a la vez (mismo
principio que `CompressionStrategy` ya permite hoy por objeto), lo que
habilita **rotar el algoritmo default sin tener que re-sellar todo el
bucket de una vez** — mismo patrón gradual que `KeyRotationWorker` ya
usa para rotar passphrases.

**Expansible de verdad**: agregar `CipherAlgorithm::Nuevo` es un campo de
enum más + un brazo de `match` en `seal`/`open` — ningún objeto viejo se
rompe (su byte de header sigue apuntando a su algoritmo original), y
ningún caller que no pida el nuevo algoritmo lo ve nunca.

**Opcional, on por defecto**: `EncryptionMode::Enabled` es el default —
un caller tiene que pasar `Disabled`
explícitamente (mismo espíritu que "config explícita, no inferencia" del
resto del crate) para apagarlo. Con `Disabled`, `seal`/`open` se vuelven
passthrough (header marca "sin cifrar" para que un lector no adivine),
sin AEAD, sin Argon2id, sin passphrase requerida.

**Qué NO cambia**: el bootstrap de encryption (`bootstrap.rs`, verificador
temprano de passphrase) sigue igual cuando `Enabled` — nada de esto
debilita el caso por-defecto, solo agrega la puerta de salida explícita
que gitquarry mismo nunca quiso tener.

## Qué se mantiene fuera de alcance (declarado, no prometido de más)

- **Sin transacciones multi-tabla ACID cross-manifest.** Cada manifest
  su propio CAS, sin 2PC entre manifests distintos.
- **Sin multi-writer concurrente por tabla.** Single-writer por manifest
  — mismo motivo que siempre: replicación/consenso real necesita
  coordinación que S3 no da, y agregar un daemon de consenso viola la
  restricción de este documento (un binario, sin proceso extra).
- **El cómputo de queries (joins, agregación) sigue del lado del
  proceso que lee**, no un motor distribuido. La diferencia con el
  documento anterior es que ahora el I/O de base es real (scan contiguo,
  poda por min/max, bloom filter) — el cuello de botella deja de ser "un
  request por fila" y pasa a ser cómputo local, que es barato y sí escala
  con más CPU/RAM del proceso.

## Migración: no reemplaza `Collection<T: Entity>` para todo

Las colecciones actuales (usuarios, grupos, peers, configs — miles de
entidades, no millones, acceso por key exacta) siguen con el modelo
documento-suelto: no tienen el problema que este rediseño resuelve, y
migrarlas sería reescritura sin beneficio (contra "no speculative
abstractions"). El motor LSM es un **modo de storage nuevo, opt-in por
tabla** — se usa para lo que sí necesita volumen + rango + tipo (logs de
auditoría, métricas, futuros issues/PRs a escala del roadmap de forge).
`Collection`/`SecondaryIndex` actuales no se tocan.

## Fases de implementación

| Fase | Qué construye | Reemplaza |
|---|---|---|
| 1 ✅ | WAL + memtable + flush a SSTable (sin compactar) | Bootstrap del motor, nada existente |
| 2 ✅ | Manifest CAS + lectura (bloom + block index + `get_range`) | — |
| 3 ✅ | Compactor (merge + purga de tombstones) | `gc.rs`/`maintenance.rs`, para tablas LSM |
| 4 ✅ | Formato de bloque columnar tipado + schema declarado | — |
| 5 ✅ | Range scan + índice secundario (segundo LSM ordenado por otra key) | — |
| 6 ✅ | `TableLocation`/`BackendRegistry` (routing multi-backend) | — |
| 7 ✅ | `CipherAlgorithm`/`EncryptionMode` (header de algoritmo, opt-out) | `s3db-crypto::Cipher` gana enum, sin romper objetos ya sellados |
| 8 ✅ | Query builder mínimo sobre 1-5 | — |

**Fase 1 implementada** en `crates/s3db/src/lsm/` (`Wal`, `Memtable`,
`sstable::build`, `Table::{open,put,delete,flush}`). Solo escritura, como
dice la tabla — `Table` no tiene todavía forma de leer una fila ya
flusheada (`get_unflushed` deliberadamente no se llama `get`: solo ve lo
que sigue en memtable). El formato de objeto SSTable (bloques +
block_index + bloom + footer) ya quedó completo desde esta fase porque
separarlo de fase 2 hubiera significado rehacerlo; lo que fase 2 agrega es
`Backend::get_range` en los drivers, el manifest, y el camino de lectura
que usa bloom+block_index para no traer el objeto entero.

**Orden real:** 1 → 2 son bloque mínimo funcional (sin esto no hay motor).
3 puede esperar (SSTables sin compactar funcionan, solo degradan lectura
con el tiempo). 4 y 5 son el valor central del pedido original (tipo +
rango) y dependen de 1-2. 6 es independiente, se puede hacer en paralelo
a 3-5. 7 es independiente de todo lo anterior (toca `s3db-crypto`, no el
motor LSM) — se puede hacer en cualquier momento, incluso primero. 8 al
final, condicionado a uso real.

---

# Parte 2: alcance ampliado

> **Estado: propuesta, sin implementar.** Escrita el 2026-12-26 sobre el árbol de `develop` en `4becd818` (v0.8.0).
> Es un documento para decidir: nada de lo que sigue está construido ni medido. Donde hay un número, se dice de dónde
> sale; los que son estimación lo dicen. Las decisiones del dueño, tomadas y abiertas, están en la
> [sección 15](#15-decisiones-del-dueño).
>
> El protocolo de las secciones 5 y 7 tiene ya su [especificación](s3db-commit-log.md), comprobada con un modelo (fase
> F1). Donde las dos difieren vale la especificación, que recoge
> [qué corrige de aquí](s3db-commit-log.md#14-qué-corrige-del-roadmap).

## 1. Qué se pide ahora

Tres requisitos, que sustituyen al «fuera de alcance» de la parte 1:

1. `s3db` tiene que servir como base de datos para cualquier tipo de trabajo, con una sola condición: que el backend
   sea S3, R2 o local (`files`, `redb`). Sigue sin haber servicio de coordinación ni proceso aparte. (El 2026-12-29 se
   decidió que el motor nuevo no admite `files`: quien lo use pasa a `redb` antes de que se retire la API de hoy. Donde
   esta parte habla de `files` como backend del motor nuevo, ya no vale.)
2. Sea cual sea la velocidad de lectura y de escritura, no se pierde ningún dato. Lo que se pide escribir queda
   escrito, o quien lo pidió recibe un error. Nada desaparece por el camino sin avisar.
3. Los datos no se desordenan. El orden lo da la posición en el registro de commits, nunca un reloj. Un lector ve un
   prefijo de ese orden. Las escrituras de un mismo escritor conservan su orden. Un reintento o una recuperación
   nunca ponen algo viejo encima de algo nuevo.

El escritor único por tabla y la falta de transacciones entre tablas quedan, por tanto, abiertos a revisión.

## 2. Las garantías, dichas con precisión

**G1. Durabilidad antes de confirmar.** `commit` devuelve `Ok` solo cuando el registro del commit está almacenado en
el backend de forma duradera. En S3 y R2 eso es la respuesta `200` a un `PUT` condicional; en `files`, el `fsync` del
fichero y de su directorio; en `redb`, su transacción con durabilidad inmediata. Ningún componente confirma desde un
búfer en memoria ni desde un fichero local cuando el backend es remoto.

**G2. Tres resultados, ninguno silencioso.** Toda petición de escritura acaba en uno de estos:

| Resultado | Qué significa | Qué hace quien llama |
|---|---|---|
| `Ok(posición)` | Está en el registro, en esa posición, y lo verá todo lector cuyo prefijo la alcance | Nada |
| `Err` definitivo (`Conflict`, `Overloaded`, `Unavailable`, `InvalidInput`…) | No se escribió y no se escribirá nunca | Decide si lo repite |
| `Err(Unknown)` | El backend no contestó a tiempo. Puede haberse escrito o no | Lo repite con la misma clave de idempotencia, o pregunta por ella |

El tercer caso no se puede eliminar: si el almacén no contesta, nadie sabe qué pasó con la petición. Lo que sí hace el
diseño es acotarlo (sección 5.4): se resuelve solo en cuanto el almacén vuelve a contestar, y una petición con
resultado desconocido nunca se aplica dos veces ni aparece más tarde en otra posición.

**G3. Orden total sin relojes.** Cada commit tiene una posición (LSN, un entero que crece de uno en uno). Dentro de un
commit, cada operación tiene su índice. El orden de todo dato es `(LSN, índice)`. Ningún reloj de pared participa en
decidir qué es más nuevo, quién puede escribir o qué es válido.

**G4. Los lectores ven un prefijo.** Una lectura se hace sobre una instantánea `n`: ve exactamente los commits con
LSN ≤ `n`, todos y completos. Un mismo manejador nunca retrocede. Si lo que necesita para leer esa instantánea ya no
existe, recibe un error (`SnapshotTooOld`), nunca un resultado mezclado.

**G5. Orden por escritor.** Dos escrituras enviadas en orden por el mismo escritor reciben posiciones en ese orden.
Si la primera falla dentro de una sesión ordenada, las que ya estaban enviadas detrás fallan también.

**G6. Lo viejo no pisa lo nuevo.** No hay ningún camino que escriba datos sin pasar por la cola del registro: ni un
reintento, ni una recuperación tras caída, ni un proceso que estuvo parado. Un proceso con una vista antigua no puede
escribir hasta ponerse al día, y eso lo impone el almacén, no su reloj.

### 2.1 Lo que no cubren

- La pérdida del propio almacén. En local, un solo disco no tiene redundancia: G1 vale mientras el disco conserve lo
  que confirmó con `fsync`. En S3, la documentación dice «If a PUT request is successful, your data is safely stored»
  ([modelo de consistencia](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel)).
- Quien puede escribir en el bucket por fuera de `s3db`. Con cifrado activo, un objeto falsificado no abre (AEAD) y
  se detecta; borrar objetos se detecta como hueco, pero no se puede impedir. Con cifrado desactivado no hay
  integridad frente a esa persona.
- La cola local opcional (sección 9.4) da una garantía distinta, más débil, y por eso tiene otro nombre en la API.

### 2.2 Qué da cada backend

Leído el 2026-12-26 en la documentación oficial. Las páginas de R2 las leí a través de un extracto automático:
conviene abrir el enlace antes de fijar un número en código.

| Propiedad | S3 (bucket de uso general) | R2 | `files` / `redb` |
|---|---|---|---|
| Crear solo si no existe | `If-None-Match: *` en `PutObject`, `CompleteMultipartUpload`, `CopyObject`; `412` si existe; ante peticiones simultáneas «the first write operation to finish succeeds» [1] | `If-None-Match` implementado en `PutObject` y `CompleteMultipartUpload`; las cabeceras condicionales «are evaluated atomically against the committed bucket state» [6] | `flock` por clave en `files` (`local/files.rs:1085-1124`); transacción en `redb` |
| Sustituir solo si no cambió | `If-Match: <etag>`; `412` si no coincide, `409` con peticiones simultáneas, `404` si se borró entre medias [1] | `If-Match` implementado en `PutObject` [6] | Igual que arriba |
| Borrado condicional | `If-Match` en `DeleteObject` y `DeleteObjects` [2] | No figura en la tabla de `DeleteObject` [6]; el código ya lo sondea (`s3.rs:662-690`) | Sí |
| Consistencia | Lectura tras escritura fuerte para `PUT` y `DELETE`, también en los listados; «Updates to a single key are atomic» [3] | Lectura tras escritura, borrados y listados fuertemente consistentes por la API S3; no por un dominio con caché [5] | La del sistema de ficheros local |
| Atomicidad entre claves | No hay: «There is no way to make atomic updates across keys» [3] | No documentada | `redb` sí; `files` no |
| Ritmo de escritura | Al menos 3 500 `PUT/COPY/POST/DELETE` por segundo y prefijo particionado; `503 Slow Down` mientras escala [4] | **Una escritura por segundo sobre la misma clave**; más devuelve `429` [7]. No encontré un límite por prefijo | Lo que dé el disco |
| Ritmo de lectura | Al menos 11 000 `GET/HEAD` por segundo y prefijo según la página hoy [4] (este repositorio cita 5 500 en `docs/s3db.md`; la página ha cambiado o la cifra era otra) | No encontré cifra | — |
| Latencia | «roughly 100–200 milliseconds» para objetos pequeños, como algo alcanzable, no como compromiso [4]; recomienda tiempos de espera cortos y reintentos [8] | No encontré cifra documentada | Un `fsync` |

[1] <https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html>
[2] <https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-deletes.html>
[3] <https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel>
[4] <https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html>
[5] <https://developers.cloudflare.com/r2/reference/consistency/>
[6] <https://developers.cloudflare.com/r2/api/s3/api/>
[7] <https://developers.cloudflare.com/r2/platform/limits/>
[8] <https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-guidelines.html>

Tres consecuencias que condicionan todo el diseño:

- **No hay atomicidad entre claves.** Un commit que toque varias tablas solo puede ser atómico si es *un* objeto.
- **En R2 una clave no admite más de una escritura por segundo.** Un diseño cuyo punto de commit sea reescribir
  siempre el mismo objeto (como hoy `MANIFEST.json`) no pasa de un commit por segundo en R2. El punto de commit tiene
  que ser *crear una clave nueva cada vez*.
- **Un commit duradero cuesta al menos un `PUT`.** En S3 eso son del orden de 100–200 ms según su propia
  documentación. Ningún diseño sobre S3 o R2 sin otro servicio baja de ahí.

## 3. Lo que hoy no cumple

Cada punto cita el código de `develop`. Casi todos están documentados como límites conocidos; con los requisitos
nuevos pasan a ser incumplimientos. Es una foto de cuando se escribió: lo que se ha arreglado desde entonces lo dice la
[sección 14](#14-lo-que-no-debería-esperar).

### 3.1 Contra G1 y G2 (no perder, no callar)

| # | Qué pasa hoy | Dónde |
|---|---|---|
| 1 | `Table::put` confirma cuando el registro **local** está en disco. La fila llega al bucket en el siguiente `flush`. Si se pierde la máquina, se pierden filas confirmadas | `lsm/table.rs:612-655`, `lsm/wal.rs:1-16` |
| 2 | Filas confirmadas por un escritor al que otro sustituyó se rechazan al publicar y al reabrir. Quedan solo en el fichero local, y recuperarlas es manual (`Table::read_log`) | `lsm/table.rs:1088-1094`, `1233-1275` |
| 3 | El registro local no distingue la pérdida de su último registro si además se fue la luz, ni un fichero vaciado o sustituido por una copia vieja. `accept_lost_records` abre aunque falten | `lsm/wal.rs:35-39`, `lsm/table.rs:81-88` |
| 4 | `WriteCoalescer::write` vuelve antes de almacenar. El valor se pierde con el proceso | `coalescer.rs:19-23` |
| 5 | Con el spool, un `put_cas` puede devolver `Err` y la escritura quedar encolada y aplicarse más tarde. Un error no significa «no se escribió», y quien reintenta por su cuenta puede verla aplicada dos veces. La entrega depende de que la aplicación llame a `recover_pending` | `spool.rs:15-17`, `169-175`, `959-1001` |
| 6 | En almacenes sin borrado condicional (R2), deshacer un `txn::run` lee la clave y luego la borra. Lo que se haya escrito entre medias, por ejemplo el reintento del mismo lote, se borra | `txn.rs:66`, `663-690`, `docs/wiki/transactions.md:65-68` |
| 7 | Las tablas LSM no entran en las copias de seguridad | `docs/wiki/lsm-tables.md:13` |
| 8 | No hay contrapresión. La memtable crece sin límite si los `flush` fallan, y no encontré tope al número de escrituras encoladas en el spool | `lsm/table.rs:953-957`, `lsm/maintenance.rs` |

### 3.2 Contra G3 a G6 (orden)

| # | Qué pasa hoy | Dónde |
|---|---|---|
| 9 | Las filas no llevan número de secuencia. La edad de una fila es el orden en que su SSTable entró en el manifest. Con dos escritores, el valor viejo puede ganar para siempre | `lsm/lease.rs:8-20`, `lsm/manifest.rs:95-97` |
| 10 | El arrendamiento del escritor caduca según el reloj de cada máquina y las generaciones siguen al reloj de pared. No es una barrera: entre que caduca y que su dueño se entera, este sigue escribiendo | `lsm/lease.rs:44-54`, `73-82`, `153-161` |
| 11 | Un escritor `SingleProcess` sustituido cuyo `flush` llega antes que el primero del nuevo no se detecta | `lsm/lease.rs:67-71` |
| 12 | El spool puede volver a crear una clave que otro proceso borró: la creación de resultado desconocido se repite y encuentra la clave libre. Ni la lápida lo resuelve, porque su hora es del reloj de quien borró | `spool.rs:136-160` |
| 13 | `run_update` no está aislado de las escrituras sueltas, y un proceso parado puede volver a crear una clave ya borrada. Su seguridad depende de que `max_age` supere la pausa más larga de un proceso vivo: una suposición de tiempo | `txn_update.rs:39-46`, `61-67` |
| 14 | Historial, lápidas e instantáneas de `Collection` se ordenan por `now_ms()` de quien escribió. `ReadSnapshot` no es MVCC y no es atómico entre entidades | `collection.rs:704`, `963`, `1486`; `snapshot.rs:1-9` |
| 15 | `SecondaryLsmIndex` es otra tabla, con su propio registro y su propio escritor. No se mantiene sola, y una caída entre las dos escrituras deja índice y tabla distintos | `lsm/secondary_index.rs:1-12`, `docs/wiki/lsm-tables.md:87-88` |
| 16 | Un `scan` es coherente dentro de una llamada. Entre dos llamadas no hay instantánea que fijar | `lsm/table.rs:789-790` |
| 17 | `WriteCoalescer` es «el último gana» también sobre lo que almacenaron otros procesos | `coalescer.rs:27-28` |

### 3.3 Escala

| # | Qué pasa hoy | Dónde |
|---|---|---|
| 18 | La compactación lee todas las SSTables enteras a memoria y las funde en un `BTreeMap`. Cada pasada reescribe la tabla completa | `lsm/compactor.rs:162-195` |
| 19 | El manifest es un objeto de 256 KiB como mucho: unas mil SSTables con claves cortas, quince con claves de 4 KiB | `lsm/manifest.rs:9-15` |
| 20 | `scan` devuelve un `Vec` con todo el resultado | `lsm/table.rs:785`, `896-931` |
| 21 | Cada `get` vuelve a leer el manifest y el pie de cada SSTable candidata | `lsm/table.rs:720-725`, `1306-1310` |
| 22 | Cada `put` hace su `fsync` con el cerrojo de estado cogido. No hay commit en grupo | `lsm/table.rs:648-655`, `lsm/wal.rs:719-740` |
| 23 | `MANIFEST.json` y `WRITER-LEASE.json` se reescriben siempre en la misma clave. En R2 eso limita a una publicación por segundo, y `flush_even_if_small` con un temporizador corto recibiría `429` | `lsm/manifest.rs:109-111`, `lsm/lease.rs:98-100` |

Lo que sí está bien resuelto y se conserva: los bloques sellados por separado, el filtro de Bloom con formato fijo,
las estadísticas por columna, la capa de reintentos que confirma su propia escritura comparando el cuerpo
(`resilience.rs:593-624`), y la batería de fallos de almacenamiento en `tests/storage_faults/`.

## 4. La idea central

Una **base de datos** es un prefijo del bucket con **un único registro de commits**. Todas sus tablas, colecciones e
índices comparten ese registro.

- Un commit es **un objeto** que se crea con `If-None-Match: *` en la clave `log/<LSN>`. Como es un solo objeto, es
  atómico aunque toque muchas tablas. Como la clave es nueva cada vez, el límite de R2 por clave no aplica.
- La posición en el registro es el orden. No hay otra fuente de orden.
- Quien quiere escribir tiene que crear exactamente la clave siguiente a la última. Si ya existe, recibe `412`: otro
  llegó antes, y tiene que leerlo antes de volver a intentarlo. Eso es la barrera, y la comprueba el almacén en cada
  commit.
- Todo lo demás (SSTables, puntos de control, índices) se deriva del registro y se puede reconstruir desde él.

Es el patrón de Delta Lake y de los WAL sobre almacén de objetos, adaptado a que aquí no puede haber otro servicio.
SlateDB resuelve un problema parecido con manifests numerados y un WAL en el bucket, pero su diseño declara como
objetivo «a single writer, multiple readers, and a single compactor»
(<https://slatedb.io/rfcs/0001-manifest/>), y devuelve la escritura antes de que sea duradera salvo que se espere a
`await_durable` (<https://slatedb.io/docs/design/writes/>).

## 5. El registro de commits

> La [especificación](s3db-commit-log.md) sustituye a esta sección en los detalles: claves, recorte, resultado
> desconocido, caducidad de las claves de idempotencia y apertura.

### 5.1 Qué hay en el bucket

```
<raíz>/FORMAT          se crea una vez: versión de formato, identificador aleatorio de la base, opciones fijas
<raíz>/log/<LSN>       un registro de commit por posición (LSN: 20 dígitos con ceros a la izquierda)
<raíz>/ckpt/<LSN>      punto de control: el estado del catálogo tras aplicar los commits hasta ese LSN
<raíz>/sst/<id>.sst    datos ordenados e inmutables; <id> aleatorio
<raíz>/blob/<id>       partes de valores grandes
```

Un registro de commit va sellado con la clave como AAD, igual que hoy, y contiene: versión de formato, identificador
de la base, su LSN, el resumen criptográfico del registro anterior, y una lista de transacciones. Cada transacción
lleva un identificador aleatorio y sus operaciones: `put`, `delete`, cambios de catálogo (crear tabla o índice),
ediciones de versión (una compactación cambia unas SSTables por otras) y marcas de recogida de basura.

Los datos de un commit pequeño van **dentro** del registro: un commit es un `PUT`. Por encima de un umbral (64 KiB es
el valor de partida, a ajustar con medidas), los datos se suben antes como un objeto aparte y el registro solo lo
nombra: así, si se pierde la carrera por la posición, repetir el intento cuesta un objeto pequeño.

### 5.2 Escribir: commit en grupo

Cada proceso tiene **un** confirmador. Las transacciones listas entran en su cola. El confirmador:

1. Espera a lo sumo unos milisegundos (el *linger*, configurable; 5–20 ms de partida) o hasta llenar un lote.
2. Valida cada transacción contra lo que el registro ha recibido desde su instantánea (sección 6).
3. Sella un registro con todo el lote, en el orden de la cola.
4. Lo crea en `log/<última+1>` con `If-None-Match: *`.
5. Con `200`: confirma a todos los que esperan, cada uno con su posición.
6. Con `412`: otro proceso ganó esa posición. Lee su registro, vuelve a validar el lote contra él, da `Conflict` a las
   transacciones que chocan y repite desde 3 con las demás, **antes** que cualquier transacción llegada después.

Solo hay un `PUT` de registro en vuelo por proceso, porque la posición siguiente depende de que la anterior exista.
El rendimiento sale de que cada registro lleva muchas transacciones, no de enviar muchos registros.

### 5.3 Varios escritores

Cualquier número de procesos puede escribir en la misma base. No hay líder ni arrendamiento: la exclusión la da el
almacén al rechazar la segunda creación de una clave. Un proceso que estuvo parado (una pausa de la máquina virtual,
la red cortada) y vuelve con una vista antigua intenta crear una clave que ya existe y recibe `412`. No puede escribir
en ningún otro sitio. Esto no depende de ningún reloj.

El coste: con `W` procesos escribiendo a la vez, cada ronda la gana uno y los demás repiten. El registro avanza a un
commit por ida y vuelta al almacén, sea cual sea `W`, y la latencia de cada proceso crece con `W`. Es adecuado para
unos pocos procesos escritores. Para muchos, la respuesta es repartir en varias bases o concentrar la escritura.

### 5.4 El resultado desconocido

Si el `PUT` del paso 4 no recibe respuesta, el confirmador **repite el mismo `PUT`, con los mismos bytes, en la misma
clave**. Solo puede pasar una de dos cosas:

- `200`: se creó ahora. Si el primer envío llega después, recibe `412` y no hace nada.
- `412`: lee la clave. Si el registro es el suyo (mismo identificador), el primer envío había llegado: confirma. Si
  es de otro, perdió la carrera: sigue por el paso 6.

Mientras no sepa cuál de las dos, no avanza a otra posición. Por eso una transacción nunca queda aplicada dos veces y
nunca aparece más tarde en una posición distinta. Si se agota el plazo de quien llama, este recibe `Err(Unknown)`, y
el confirmador sigue resolviendo esa posición antes de aceptar nada más. Las transacciones que aún estaban en cola
reciben `Unavailable`, que es definitivo: no se enviaron.

Si el proceso muere con un `PUT` en vuelo, ese registro puede llegar a crearse o no. Si se crea, es un commit válido, en
su posición, que nadie confirmó a quien lo pidió. Para ese caso está la **clave de idempotencia**: quien llama puede dar
una a su transacción, que se guarda en el mismo registro y se recuerda en el estado de la base. Repetir la transacción
con la misma clave devuelve «ya se aplicó, en la posición tal» en vez de aplicarla otra vez. Las claves caducan por
distancia en el registro, no por tiempo. También se aceptan las que traiga un cliente de la aplicación, con una garantía
más débil: repetida demasiado tarde, se puede aplicar dos veces ([especificación,
6.3](s3db-commit-log.md#63-claves-de-idempotencia)). Si una de estas llega con otra petición mientras se recuerda, es un
error: junto a ella se guarda una huella de la petición ([6.4](s3db-commit-log.md#64-la-huella-de-una-petición-ajena)).

### 5.5 Recortar el registro sin abrir un hueco

Los datos de un registro acaban compactados en SSTables, y entonces el registro sobra. Pero **borrar una clave la
vuelve a dejar libre**: un proceso muy atrasado podría crearla, recibir `200`, confirmar a su cliente, y nadie leería
nunca ese registro. Sería una pérdida silenciosa, justo lo que G2 prohíbe.

Por eso un registro compactado no se borra: se **sustituye por un resto** de unas decenas de bytes, con `PUT` e
`If-Match` sobre su etag. La clave sigue ocupada para siempre y el proceso atrasado sigue recibiendo `412`. La
sustitución la hace el mantenimiento, fuera del camino del commit, mucho después de la creación (no choca con el
límite de R2).

El coste es un objeto pequeño permanente por registro de commit y un `PUT` más por registro, en segundo plano. A un
commit por segundo sostenido son unos 31 millones de objetos al año. Los lectores no listan `log/`, así que el número
no afecta a las lecturas. La alternativa (comprobar después de cada commit que la posición no estaba recortada) añade
una ida y vuelta a cada commit; ver la decisión D8.

Al revisar variantes de este paso a mano encontré tres que parecían correctas y no lo eran. Es el motivo principal
para proponer verificación por modelo (fase F1).

### 5.6 Puntos de control

Un punto de control es el catálogo completo tras el LSN `n`: tablas, esquemas, índices, la lista de SSTables de cada
una y las claves de idempotencia vivas. Es función pura del prefijo del registro, así que dos procesos que lo
calculen escriben lo mismo, y se crea con `If-None-Match: *`: el segundo no hace nada. No es un punto de commit;
perderlo solo obliga a releer más registro.

No tiene el tope de 256 KiB del manifest de hoy. Con SSTables de 64 MiB y unos 200 bytes por entrada, 1 TiB son unas
16 000 entradas y unos 3 MiB (cálculo, no medida). Más allá hará falta partirlo por tabla.

### 5.7 Leer

Un proceso abre la base listando `ckpt/` (los listados son consistentes en S3 y en R2), carga el punto de control más
nuevo y lee los registros posteriores, hasta la primera posición que no existe. A partir de ahí sigue la cola del
registro en segundo plano.

Cada lectura se hace sobre una instantánea. Hay dos maneras de elegirla:

- **Al día**: antes de leer, comprueba que no hay posición nueva (una petición). La lectura ve todo commit
  confirmado antes de empezar. Es lo que hace falta para leer lo que otro proceso acaba de escribir.
- **Seguida**: usa la última posición que el seguimiento en segundo plano ha visto. No cuesta ninguna petición. Puede
  ir por detrás de otros procesos, pero es siempre un prefijo y nunca retrocede.

Un proceso siempre ve sus propios commits: su instantánea avanza al confirmar.

Los registros aún no compactados hacen de nivel 0: se guardan en memoria, ordenados, y sustituyen a la memtable y al
WAL local de hoy. Su número está acotado (sección 9.1).

De aquí sale gratis un **flujo de cambios**: `subscribe(desde_LSN)` entrega los commits en orden, sin huecos, y
sustituye al `ChangePublisher` de hoy, que entrega sin garantía.

## 6. Transacciones y aislamiento

Una transacción lee de su instantánea y acumula escrituras en memoria. Al hacer `commit` entra en la cola del
confirmador. Puede tocar cualquier tabla, colección e índice de la base: todo va en un registro, que es un objeto.

**Alcance.** Atómico dentro de una base: una raíz, un backend. Entre bases distintas, o entre backends, no hay
transacción. `BackendRegistry` sigue sirviendo para colocar bases enteras en backends distintos, no tablas sueltas de
una misma base.

**Validación.** El confirmador conoce todos los registros entre la instantánea de la transacción y la posición que
va a ocupar, porque tiene que haberlos leído para llegar a ella. Con eso comprueba:

- *Escritura contra escritura*: otra transacción posterior a la instantánea escribió una clave que esta también
  escribe con condición (crear si no existe, o sustituir una versión concreta). → `Conflict`.
- *Lectura contra escritura* (solo en serializable): otra escribió una clave o un rango que esta leyó. → `Conflict`.

Una escritura a ciegas (un `put` sin lectura ni condición) no choca nunca: gana la de posición mayor.

**Nivel.** Con solo la primera comprobación el nivel es aislamiento por instantánea, que permite la anomalía de
escritura sesgada: dos transacciones leen lo mismo, cada una escribe una clave distinta, y juntas rompen una regla
que cada una respetaba. Con las dos es serializable. La propuesta es **serializable por defecto** e instantánea como
opción: un `Conflict` explícito encaja con «nunca en silencio»; una escritura sesgada no avisa. Ver D3.

**Límites del control optimista.** No hay cerrojos, así que una transacción larga sobre claves muy disputadas puede
abortar una y otra vez. La biblioteca ofrece el bucle de reintento (como hoy `Collection::update`), pero no evita la
inanición. Es un límite real de este diseño.

**Sesiones ordenadas (G5).** Quien envía varias transacciones sin esperar a cada una puede hacerlo en una sesión: si
una falla, las posteriores ya enviadas fallan con `Aborted`.

## 7. Compactación que escala

- **Filas con secuencia.** Cada fila de una SSTable lleva su `(LSN, índice)`. Es lo que permite fusionar en cualquier
  orden, guardar varias versiones y leer una instantánea.
- **Fusión en flujo.** Una mezcla de `k` entradas, bloque a bloque, con memoria acotada. Nunca la tabla entera en un
  mapa.
- **Niveles.** El nivel 0 son los registros de commit. Del 1 en adelante, SSTables de tamaño fijo (64 MiB de partida)
  que no se solapan dentro del nivel. Cada pasada toca un rango, no la tabla. Las lápidas se conservan hasta el
  último nivel.
- **Un cambio de versión es un commit.** «Quito estas SSTables, pongo estas» va al registro como cualquier otra
  operación. Quien lo aplica comprueba que las de entrada siguen vivas; si no, la operación no hace nada. Así dos
  compactadores que compitan nunca corrompen nada: uno trabaja en balde.
- **Cualquier proceso puede compactar.** Sigue siendo una llamada que alguien dispara (`maintenance::tick`), no una
  tarea que el crate lance por su cuenta.
- **Borrar sin relojes.** Hay dos casos:
  - *SSTables sustituidas*: se borran cuando quedan más de `K` commits por detrás de la cola. Un lector con una
    instantánea más vieja recibe `SnapshotTooOld` y vuelve a empezar. Nunca lee mal, porque los objetos son
    inmutables y su instantánea los nombra uno a uno.
  - *Objetos que ningún estado nombra* (subidos por un commit que no llegó a entrar): el mantenimiento confirma en el
    registro una lista de candidatos y solo entonces los borra. Un commit posterior que nombre un candidato es
    inválido, y su autor lo ve al leer el registro antes de su posición y vuelve a subir el objeto con otro nombre.
    Sustituye a la espera de una hora por reloj de hoy (`lsm/compactor.rs:46-51`).
- **Historial.** Se conservan las versiones de los últimos `K` commits (o de un tamaño dado). Eso da lecturas en un
  punto pasado, coherentes entre tablas, que es lo que `ReadSnapshot` no puede dar hoy.

## 8. Índices, recorridos y consultas

### 8.1 Índices secundarios coherentes con su tabla

Un índice se declara en el catálogo. Sus entradas van **en la misma transacción** que la fila, así que tabla e índice
cambian a la vez o no cambian: en cualquier instantánea, el índice dice exactamente lo que hay en la tabla.

Mantenerlo exige conocer el valor anterior de la fila para retirar su entrada vieja: una lectura antes de cada
escritura. Esa lectura entra en la validación, así que dos escritores sobre la misma fila no dejan entradas
huérfanas. Para tablas con muchísima escritura habrá una variante sin lectura previa, que deja entradas viejas y las
descarta al leer; es una opción, no el comportamiento por defecto.

Crear un índice sobre una tabla con datos: un commit lo declara «en construcción», desde ese punto todo escritor lo
mantiene, un proceso rellena lo anterior desde una instantánea, y otro commit lo declara listo. Habrá una función que
compruebe índice contra tabla en una instantánea, para las pruebas y para operar.

### 8.2 Recorridos en flujo

`scan` devuelve un cursor, no un `Vec`: memoria acotada, lectura anticipada de bloques, límite, orden inverso,
prefijo, y un testigo de paginación `(clave, instantánea)` para continuar más tarde sobre los mismos datos.

### 8.3 Consultas

Lo que se propone construir: filtro por predicados con poda por estadísticas (ya existe), proyección de columnas,
recorrido por índice secundario, lectura de muchas claves en una llamada y agregados simples en flujo (`count`,
`sum`, `min`, `max`). Las uniones y el SQL no: quedan del lado de quien usa la biblioteca, o de una integración
opcional con un motor existente (D7).

## 9. Bajo carga y con el almacén caído

### 9.1 Contrapresión

Hay dos límites, y los dos se manifiestan igual: `commit` espera hasta el plazo de quien llama y, si no hay sitio,
devuelve `Overloaded`. Es un error definitivo: no se escribió nada.

- La cola del confirmador, en bytes y en número de transacciones.
- El número de registros sin compactar. Si la compactación no da abasto, las escrituras frenan en vez de dejar crecer
  la memoria y el coste de cada lectura.

Ante `503 Slow Down` o `429`, el confirmador espera con retardo creciente y aleatorio, y alarga el *linger* para
enviar menos registros y más grandes.

### 9.2 Qué significa cada error

| Error | ¿Se escribió? | ¿Puede escribirse después? |
|---|---|---|
| `Conflict`, `InvalidInput`, `Overloaded`, `Unavailable`, `Aborted` | No | No |
| `Unknown` | No se sabe | Solo en la posición que estaba intentando; se resuelve en cuanto el almacén contesta |
| `SnapshotTooOld` (lectura) | — | Se repite la lectura sobre una instantánea nueva |

La diferencia con el spool de hoy es que ningún error deja una escritura pendiente de aplicarse «cuando se pueda».

### 9.3 Almacén caído

- Las escrituras fallan con `Unavailable`, salvo el lote que estaba en vuelo, que puede dar `Unknown`.
- Las lecturas seguidas se sirven de lo que el proceso tiene en memoria y en su caché local. Las lecturas al día
  fallan.
- Al volver el almacén, el confirmador resuelve primero la posición pendiente.

### 9.4 La cola local duradera, opcional

Para quien necesite aceptar escrituras con el almacén caído. Es otra operación, con otro nombre (`enqueue`), porque
da otra garantía:

- Devuelve cuando la escritura está en un fichero local con `fsync`. Eso es **aceptada**, no **confirmada**. Si se
  pierde ese disco antes de vaciar la cola, se pierde.
- Se vacía en orden, cada entrada con su clave de idempotencia, así que una entrada no se aplica dos veces aunque el
  proceso muera a medias o se restaure el disco desde una copia.
- Una entrada entra en el orden de la base **cuando llega al registro**, no cuando se aceptó. Si otro proceso
  escribió la misma clave entre medias, la entrada de la cola queda encima. Quien no quiera eso le pone una condición
  (crear si no existe, o sustituir tal versión); si la condición falla, la entrada va a una lista de rechazadas que
  hay que atender, no desaparece.
- Tiene tamaño máximo. Llena, `enqueue` devuelve `Overloaded`.

Sustituye al WAL local de las tablas LSM y al spool. Es lo último que se construiría (D6).

### 9.5 Cosas que hoy dependen del reloj

- **Caducidad (TTL)**: pasa a ser una tarea de mantenimiento que confirma los borrados en el registro. El reloj
  decide *cuándo se pide* borrar; el resultado tiene su posición como cualquier otra escritura, y todos los lectores
  ven lo mismo.
- **Frescura** de las lecturas seguidas y **ritmo** de los reintentos: usan el reloj monótono local. No afectan al
  orden ni a la validez.

## 10. Formato y migración desde 0.8.0

Es un formato nuevo en el bucket, luego un cambio incompatible: `0.9.0`.

**Formato.** El de la sección 5.1. De las SSTables se conserva el sellado por bloque, el pie con índice de bloques,
el filtro de Bloom y las estadísticas por columna; se añade la secuencia por fila y un nombre sin marca de tiempo.
Cada registro lleva la versión mínima que hace falta para entenderlo: un proceso con una versión anterior lo ve al
ponerse al día y se niega a escribir.

**Rotación de claves.** Hoy vuelve a sellar los objetos en su sitio. En el formato nuevo los datos se vuelven a
sellar al compactar (una compactación forzada rota todo), y los restos del registro no llevan datos. Queda por
detallar en su fase.

**Convivencia.** El motor nuevo va en un módulo nuevo y con otro prefijo. La API de hoy (`Collection`, `lsm::Table`,
`txn`, spool) sigue funcionando sobre su formato durante al menos una versión, marcada como obsoleta.

**Quien use `files`** pasa a `redb` antes de que se retire esa API, porque el motor nuevo no admite `files` y no se
mantiene una segunda implementación de `Collection` para él. Son dos pasos, y el primero ya existe:

1. `s3db-local-migrate <directorio>` copia cada clave a un `s3db.redb`, la relee para comprobarla y deja los ficheros
   como estaban. Exige parar a quien escribe y cambiar después `engine` a `redb`. Guarda dos copias del bucket en
   memoria, así que uno grande necesita antes un arreglo.
2. La migración de abajo, ya sobre `redb`. Esa herramienta no necesita leer `files`.

Las dos cosas tienen que poder hacerse con la misma versión de `s3db`, la última que lleve la API de hoy. Las notas de
las versiones anteriores a esa tienen que avisar.

**Migración**, con una herramienta que no destruye nada:

1. Tablas LSM: exige que estén vaciadas a bucket (`flush`) y sin escritor; lee manifest y SSTables y las carga por
   lotes en la base nueva. El orden entre filas es el del manifest.
2. Colecciones: lista y lee cada entrada y la carga por lotes. El historial viejo se importa como versiones, con el
   orden que tenía, que es por reloj: se conserva como dato, sin garantía sobre él.
3. Índices: se reconstruyen desde las filas.
4. Verificación: recuento y resumen criptográfico por tabla, comparados entre origen y destino.
5. El origen no se toca. Borrarlo es un paso aparte que pide confirmación.

Se puede repetir desde el principio. No hay migración en caliente con escritores en marcha: hace falta una parada.

## 11. Para qué sirve y para qué no

Estimaciones, no medidas. La base es la latencia que documenta S3 para objetos pequeños (100–200 ms) y un registro
por ida y vuelta. Para R2 no hay cifra documentada. La fase F0 las sustituye por medidas.

| Carga | ¿Sirve? | Con qué números y por qué |
|---|---|---|
| Base de una aplicación (usuarios, configuración, sesiones, metadatos), uno o pocos procesos | Sí | Latencia de commit: una ida y vuelta al almacén más el *linger*. Del orden de 100–250 ms en S3, milisegundos en local. Miles de transacciones por segundo si llegan a la vez, porque comparten registro |
| Ingesta por lotes (auditoría, eventos, métricas) | Sí | 5–10 registros por segundo en S3; cada uno lleva lo que quepa. Con filas de 1 KiB y lotes de varios MiB, decenas de miles de filas por segundo. El tope real es el ancho de banda de subida |
| Colas y consumo en orden | Sí | El registro ya es una cola ordenada (`subscribe`) |
| Recorridos analíticos sobre tablas con esquema | Sí, hasta del orden de 1 TiB por base | Poda por estadísticas y recorrido en flujo. El límite lo pone el tamaño del punto de control |
| Muchos lectores en otros procesos | Sí | Leen objetos inmutables. Seguir la cola cuesta una petición por intervalo y proceso |
| Varios procesos escribiendo | Sí, pocos | La latencia de cada uno crece con el número de escritores simultáneos. Razonable hasta unos 10 |
| Commit duradero en menos de 10 ms sobre S3 o R2 | No | Un commit es un `PUT` |
| Muchos commits pequeños e independientes por segundo desde muchos procesos | No | El registro avanza a un registro por ida y vuelta, compartido entre todos |
| Transacciones largas con mucha disputa sobre las mismas claves | Mal | Control optimista: abortan y reintentan |
| Atomicidad entre bases o entre buckets | No | No hay atomicidad entre claves; haría falta un protocolo de dos fases |
| SQL, uniones, búsqueda de texto o vectorial | No en el núcleo | Ver D7 |
| Varias regiones escribiendo a la vez | No | El registro vive en un bucket |
| Valores grandes en fila | No | Para eso sigue `Blob`, con su manifiesto confirmado en el registro |

## 12. Alternativas consideradas

| Alternativa | A favor | Por qué no |
|---|---|---|
| A. Mantener el escritor único y reforzarlo: `flush` antes de confirmar y generación comprobada en el CAS del manifest | Poco trabajo; arregla 1, 2, 10 y 11 de la sección 3 | Sin varios escritores, sin transacciones entre tablas, sin instantáneas. No cumple el requisito 1. Es la salida si se recorta el alcance |
| B. Un objeto «cabeza» que se reescribe con `If-Match` como punto de commit (el patrón de hoy) | Menos objetos; no hay restos permanentes | Una escritura por segundo y clave en R2. En S3, `409` con peticiones simultáneas |
| C. Un servicio externo para la cola del registro (DynamoDB, etcd, Postgres) | Commits rápidos y muchos escritores | Rompe la condición: solo S3, R2 o local, sin otro servicio |
| D. CAS por clave sin registro (las `Collection` de hoy) | Ya existe; escala en claves independientes | No hay orden entre claves ni prefijo que leer. No puede dar G3 ni G4 |
| E. Un registro por tabla y dos fases entre tablas | Más commits por segundo en total | Dos fases sobre S3 es la complejidad de `txn_update` con sus supuestos de tiempo. El orden entre tablas queda sin definir |
| F. Adoptar SlateDB como motor | LSM sobre almacén de objetos ya hecho, con barrera de escritor | Escritor único por diseño según su RFC. Otro formato, otro cifrado, y no cubre `files` ni `redb`. No lo he evaluado más allá de su documentación |
| G. Líder por arrendamiento y commits encadenados, como optimización | Más registros por segundo | Solo como mejora posterior, y sin que la seguridad dependa del arrendamiento |
| H. Añadir a objetos (S3 Express One Zone) | Menos latencia | Solo existe en un tipo de bucket de S3; R2 no lo tiene |

## 13. Fases

El tamaño es relativo (P, M, G, XG) y es una estimación. Cada fase entra en `develop` por pasos pequeños y se valida
en `rtx`.

| Fase | Qué construye | Depende de | Tamaño |
|---|---|---|---|
| F0 | Medidas en S3 y R2 reales (latencias de `PUT`, `GET`, creación condicional; comportamiento de R2 cuando varios compiten por una clave). Arreglos que no esperan (sección 14) | — | P |
| F1 ✅ | [Especificación](s3db-commit-log.md) del protocolo y modelo verificable: commit, carrera, resultado desconocido, recorte con restos, candidatos a borrar, puntos de control, lector | F0 | M |
| F2 | Núcleo ([plan](s3db-f2-plan.md)): formato, confirmador con commit en grupo, seguimiento de la cola, puntos de control, recorte del registro, lecturas por instantánea, tablas clave-valor con secuencia por fila. Durabilidad antes de confirmar | F1 | G |
| F3 | Transacciones entre tablas, validación, niveles de aislamiento, claves de idempotencia, sesiones ordenadas | F2 | M |
| F4 | Compactación por niveles en flujo, borrado sin relojes, retención de historial, contrapresión | F2 | G |
| F5 | Índices secundarios en la misma transacción, creación en línea, comprobador | F3 | M |
| F6 | Recorridos en flujo, paginación, proyección, agregados, `subscribe` | F2 (F4 para rendimiento) | M |
| F7 | Colecciones, historial, TTL, blobs, copias de seguridad y rotación de claves sobre el motor nuevo. Herramienta de migración desde 0.8.0, sobre `s3`, `r2` y `redb`; de `files` se pasa antes a `redb` (sección 10) | F3, F4, F5 | XG |
| F8 | Cola local duradera (opcional) | F3 | P–M |
| F9 | Auditoría de seguridad, pruebas largas en `rtx`, wiki, notas de versión, `0.9.0` | todas | M |

F5 y F6 pueden ir en paralelo con F4. F7 es la más grande porque toca toda la API pública de hoy.

### 13.1 Las pruebas que demuestran cada garantía

| Garantía | Prueba |
|---|---|
| G1, G2 | **Muerte en cada paso.** Puntos de fallo en cada paso del confirmador, de la compactación, del recorte y de los puntos de control. Para cada uno: matar el proceso, reabrir y comprobar que todo lo confirmado está y que nada a medias es visible |
| G2 | **Inyección de fallos** sobre el backend de pruebas (ampliando `tests/storage_faults/`): respuesta perdida con la escritura hecha, petición que llega tarde tras su reintento, `412`, `409`, `429`, `503`, lectura que falla tras escribir. Toda petición acaba en uno de los tres resultados, y `Unknown` se resuelve |
| G3 | **Relojes torcidos.** La batería entera con el reloj de pared de cada proceso desplazado días adelante y atrás, y saltando durante la prueba. Además, una comprobación en la compilación de pruebas de que el motor no llama al reloj de pared |
| G4 | **Comprobador de historias.** Procesos concurrentes registran qué pidieron y qué vieron; un comprobador verifica que cada lectura corresponde a un prefijo y que ningún manejador retrocede |
| G5 | Un escritor envía una secuencia numerada sin esperar, con fallos inyectados; el registro final es una subsecuencia inicial, sin inversiones |
| G6 | **Escritor depuesto.** Un proceso se detiene con un commit en vuelo; otro escribe, compacta y recorta; el primero se reanuda. Su escritura es rechazada o está en su posición legítima, nunca sobre datos más nuevos |
| Aislamiento | Transferencias entre cuentas con la suma invariante; la prueba de escritura sesgada da `Conflict` en serializable y pasa en instantánea |
| Índices | Tras cualquier secuencia con muertes, el comprobador da índice igual a tabla en toda instantánea |
| Escala | Compactación y recorrido de una tabla mayor que la memoria, con un tope de memoria afirmado en la prueba (en `rtx`) |
| Migración | Bucket 0.8.0 de muestra migrado, y otro de `files` que pasa antes por `redb`; recuentos y resúmenes iguales; la herramienta repetida a medias da lo mismo |

**Verificación por modelo: sí, en F1.** El protocolo tiene pocos estados por proceso y muchas intercalaciones, que es
donde las pruebas dejan huecos y un modelo no. La parte delicada es la interacción entre commit, recorte y borrado
(sección 5.5). El modelo cubre dos o tres escritores, un compactador, un lector, muertes y mensajes retrasados, y
comprueba G1 a G6 como invariantes. La herramienta es la decisión D9.

## 14. Lo que no debería esperar

Incumplían los requisitos nuevos en el código publicado al escribir esto, y se podían tratar sin el rediseño. Los cuatro
están hechos:

1. **`txn::run` en R2 podía borrar una escritura confirmada** (punto 6 de la sección 3.1). Hecho: sin borrado
   condicional, la clave se sustituye por una marca con `PUT` e `If-Match`, y la marca se queda.
2. **`Table::put` confirmaba antes de que la fila estuviera en el bucket** (puntos 1 y 2). Hecho en la 0.8.0: al abrir la
   tabla hay que elegir, sin valor por defecto. Con `Acknowledge::InBucket`, `put`, `put_typed` y `delete` no vuelven
   hasta que el manifest del bucket nombra la fila, y las escrituras simultáneas comparten el `flush`. Es la forma de
   escribir cuando la fila no se puede perder, y la [wiki](wiki/lsm-tables.md#where-a-write-is-acknowledged) lo dice. Con
   `InLocalLog` sigue como estaba.
3. **El spool puede resucitar una clave borrada y aplicar más tarde lo que devolvió como error** (puntos 5 y 12).
   Hecho en la 0.9.0: una escritura normal nunca se aplica más tarde, y encolar es otra operación,
   `SpooledBackend::enqueue`, con tamaño máximo. Una creación encolada a propósito aún puede resucitar una clave borrada
   desde otra máquina; eso lo arreglaría la cola de la sección 9.4.
4. **`WriteCoalescer` confirmaba antes de almacenar** (puntos 4 y 17). Hecho en la 0.8.0: `write_confirmed` es la única
   escritura, vuelve cuando el valor está almacenado y no pisa el de otro proceso (`Cas::Conflict`).

## 15. Decisiones del dueño

Tomadas:

| # | Decisión |
|---|---|
| D1 | Una escritura está «escrita» solo cuando es duradera en el backend de su driver: en `s3` y `r2`, confirmada por el servidor; en `files` y `redb`, sincronizada a disco |
| D2 | (a) Registro común con creación condicional, sin líder |
| D3 | (a) Serializable por defecto; instantánea, como opción de cada transacción |
| D4 | (a) Una base: una raíz, un backend |
| D5 | (a) `Collection` se reimplementa sobre el motor nuevo. Es la única implementación que queda: la de hoy se retira con su API |
| D8 | (a) Restos permanentes, pequeños, al recortar el registro |
| D9 | (a) Un modelo en Rust dentro del repositorio, que corre en CI |
| D10 | (a) Módulo nuevo en la 0.9.0; la API de hoy, obsoleta y retirada en la 0.10.0 |

Y el 2026-12-29, sobre preguntas de la especificación:

- Restos en todos los drivers en la primera versión (D8); antes de plantear otro mecanismo de recorte para `redb`, se
  mide.
- El motor nuevo no admite `files`. Quien lo use migra a `redb` antes de que se retire la API de hoy; no se mantiene
  una segunda implementación de `Collection` (sección 10).
- Se aceptan claves de idempotencia de los clientes de la aplicación, con garantía más débil. Repetir una con otro
  contenido, mientras se recuerda, es un error y no se pasa por alto.

D11: 1 000 commits por defecto, y configurable al crear la base. D12: los cuatro están hechos (sección 14).

Siguen abiertas D6 y D7, y las
[preguntas de la especificación](s3db-commit-log.md#15-preguntas-para-el-dueño). La tabla conserva las opciones que
había en cada una:

| # | Decisión | Opciones y coste | Recomendación |
|---|---|---|---|
| D1 | Qué significa «escrito» | (a) Duradero en el backend antes de confirmar, siempre: cada commit cuesta una ida y vuelta. (b) Permitir confirmar en disco local por configuración: rápido, y se pierde con la máquina | (a). Lo local, solo como operación aparte (D6) |
| D2 | Varios escritores | (a) Registro común con creación condicional, sin líder. (b) Escritor único con barrera real (alternativa A): la cuarta parte del trabajo, sin transacciones entre tablas | (a) |
| D3 | Aislamiento por defecto | (a) Serializable: más `Conflict` en transacciones que leen mucho. (b) Instantánea: menos abortos, permite escritura sesgada | (a), con (b) como opción por transacción |
| D4 | Alcance de una transacción | (a) Una base: una raíz, un backend. (b) Entre bases, con dos fases: complejo y con supuestos de tiempo | (a) |
| D5 | Qué pasa con `Collection` | (a) Reimplementarla sobre el motor y migrar: es F7, la fase más grande. (b) Dejar los dos modelos para siempre: las colecciones no cumplen G3–G6. (c) Solo tablas; quien use colecciones migra a mano | (a) |
| D6 | Cola local duradera | (a) Opcional, con otro nombre, al final. (b) No hacerla: sin escrituras con el almacén caído. (c) Por defecto: contradice D1 | (a) |
| D7 | Consultas | (a) Recorridos, filtros, proyección y agregados simples. (b) Además, un crate opcional que exponga las tablas a un motor SQL existente: una dependencia grande, fuera del núcleo. (c) SQL propio | (a) ahora; (b) si aparece un uso real |
| D8 | Recorte del registro | (a) Restos permanentes: un objeto pequeño por commit para siempre y un `PUT` más en segundo plano. (b) Comprobación tras cada commit: una ida y vuelta más de latencia en cada uno | (a), a confirmar con el modelo de F1 |
| D9 | Verificación por modelo | (a) Un modelo en Rust dentro del repositorio, que corre en CI: una dependencia de desarrollo nueva. (b) Una especificación TLA+ aparte: sin dependencia, fuera de la compilación. (c) Ninguna | (a) |
| D10 | Cómo se publica | (a) Módulo nuevo en `0.9.0`, la API de hoy obsoleta y retirada en `0.10.0`. (b) Sustitución de golpe | (a) |
| D11 | Retención de historial por defecto | Cuántos commits (o bytes) de versiones anteriores se conservan. Más retención: más almacenamiento, lecturas en el pasado más lejanas | Empezar con poco (del orden de mil commits) y configurable |
| D12 | Los cuatro arreglos de la sección 14 | Hacerlos ya como `fix` sobre 0.8.x, o dejarlos para el motor nuevo | Hacer ya el 1 y el 2; decidir 3 y 4 según quién los use hoy |

## 16. Lo que no se ha comprobado

- Las cifras de S3 de este documento son de su documentación, no medidas; para R2 no hay cifras de latencia.
- Cómo cuenta R2 los intentos fallidos de crear una clave frente a su límite de una escritura por segundo. Si
  contaran, varios escritores compitiendo recibirían `429`. Es lo primero que mide F0.
- Con qué frecuencia devuelve S3 `409` en creaciones condicionales simultáneas.
- Cuánto puede tardar en aplicarse una petición que el cliente ya dio por perdida. El diseño no depende de una cota,
  pero conviene medirlo.
- El protocolo de las secciones 5 y 7 está comprobado por un modelo en escenarios pequeños, no demostrado. La
  especificación dice [qué no cubre](s3db-commit-log.md#13-el-modelo).
- No he revisado los motores locales con el mismo detalle que el LSM, en particular qué deja `files` si el proceso
  muere entre escribir el cuerpo y su contador (`local/files.rs:1120-1121`).
- No he ejecutado ninguna prueba ni compilado nada para este documento.

Medido el 2026-12-29 en un solo servidor compatible, MEGA S4 ([measurements-s3.md](measurements-s3.md)): latencias
orientativas de `PUT`, `GET`, creación y sustitución condicionales, unas 3 escrituras por segundo sobre una clave sin
limitación, y lectura y listado al día tras escribir. Y que **sus condiciones no son atómicas**: con escrituras
simultáneas acepta varias creaciones de la misma clave, o varias sustituciones con el mismo `etag`, así que el
registro de commits de la sección 5 no es seguro en él, ni lo era el `put_cas` de la 0.8.1; ahora el
driver lo detecta y no escribe en él. No se ha medido AWS (ni se va a
medir) ni R2: de ellos sigue sin comprobarse todo lo anterior.
