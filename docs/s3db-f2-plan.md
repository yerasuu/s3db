# Plan de F2: el núcleo del motor nuevo

> **Estado: en marcha; ✅ marca los pasos hechos.** Pasos para construir la fase F2 del [roadmap](s3db-fulldb-roadmap.md#13-fases). Qué
> tiene que hacer cada pieza lo dice la [especificación](s3db-commit-log.md); los números de sección sin más son de
> ella. Aquí está en qué orden, en qué ficheros y con qué pruebas. Si los dos se contradicen, vale la especificación.

## 1. Orden

```
S0 → S1 → S2 → S3 → S4 → S5 → S6 → S7 ┐
      │                   └───→ S8 ───┴→ S9
      └→ G
```

| Paso | Qué | Tamaño | Depende de |
|---|---|---|---|
| S0 ✅ | Especificación implementable | P | — |
| S1 ✅ | Crear y abrir una base | P–M | S0 |
| S2 ✅ | Commits de una transacción, lectura del registro, instantáneas | M–G | S1 |
| S3 ✅ | Los tres resultados | M | S2 |
| S4 ✅ | Commit en grupo y condiciones | M | S3 |
| S5 ✅ | Vaciar a SST y leer mezclando | G | S4 |
| S6 ✅ | Puntos de control | M | S5 |
| S7 ✅ | Recorte y el escritor que se queda atrás | M | S6 |
| S8 ✅ | Transacciones grandes en un objeto aparte | M | S5 |
| G ✅ | `reencrypt` se niega ante el motor nuevo | P | S1 |
| S9 | Batería de aceptación | M | S7 y S8 |

- S2 a S5 tocan todos el confirmador y el estado: uno detrás de otro.
- S8 puede ir a la vez que S6 y S7, en otra rama. El segundo de S7 y S8 en integrarse añade lo que falta entre los dos:
  olvidar los objetos `data` subidos al quedarse atrás (sección 5.3, punto 3), con su prueba.
- G puede ir en cualquier momento tras S1, y **tiene que estar antes de publicar nada que cree una base**.
- El tamaño es relativo (P, M, G) y es una estimación.

## 2. Lo que vale para todos los pasos

**Sitio.** `crates/s3db/src/db/`, publicado como `pub mod db`. Pruebas en `crates/s3db/tests/db/` (`main.rs` y un
fichero por tema), solo contra la superficie pública.

**Se reutiliza:**

| Pieza | Nota |
|---|---|
| `lsm/bloom.rs` | Hoy es `mod bloom` privado de `lsm`: basta `pub(crate) mod`. Cuando `lsm` se retire en la 0.10.0 habrá que moverlo |
| `msgpack::from_slice` | Rechaza bytes de más, **no** campos desconocidos: cada estructura lleva `deny_unknown_fields` |
| `resilience::full_jitter_backoff` | Con las esperas de la sección 5.7. `cas_backoff` no: su techo es de 1,3 s |
| `backend::is_permanent`, `Cipher`, `redact`, las macros `check!` y `fail!`, `sha2`, `getrandom` | Tal cual |
| Las marcas `task_local` de `backend.rs` (`before_creating`) | El modelo para las tres marcas nuevas: `files`, «no se envió» y crear sin buscar marcas de borrado |

**No se reutiliza** `lsm/sstable.rs`: está atado a `LsmKey` y `MemValue`, sus filas no llevan versión ni tabla, y sus
nombres salen del reloj. Se copia su encuadre de bloques y pie (sección 4.7), no el módulo.

**Reglas del código:**

- `FORMAT`, `log/` y `ckpt/` se leen con `get_uncached`. Una clave ausente es `etag` a `None`, no un cuerpo vacío.
- Nada borra bajo `log/`. Ningún paso de F2 borra bajo `sst/`.
- Todo `Cas::Conflict` se resuelve leyendo la posición.
- `src/db` no llama al reloj de pared. Para plazos y esperas, el reloj monótono de `tokio`.
- Los bytes van como `bin` de MessagePack. `serde_bytes` es solo dependencia de desarrollo; un tipo propio pequeño en
  `db/format.rs` evita añadirla.
- Ni claves de fila ni valores en errores, `Debug` o el log.

**Cómo se prueba, sin ganchos en el código:**

- *Formato*: abrir los bytes guardados con el `Cipher` público y descodificarlos en estructuras de la propia prueba.
- *Fallos*: un `Backend` que envuelve a otro, como `tests/storage_faults/faulty.rs`. Le faltan dos cosas: un `409`,
  `429` o `503`, que para el motor son un error sin marca, y retener una petición y soltarla más tarde.
- *Muerte en cada paso*: el mismo envoltorio falla todo desde la petición `N`, aplicándola o sin aplicarla; se suelta el
  manejador, se abre otro sobre el almacén de debajo y se comprueba. Se repite con `N` creciente hasta que el escenario
  acaba sin tocarlo.
- *Varios procesos en `redb`*: como `tests/redb_processes.rs`.

**Superficie pública.** Lo marcado con `[PUB]` está pendiente del dueño
([sección 15](s3db-commit-log.md#15-preguntas-para-el-dueño), P1 a P16). Se puede empezar sin la respuesta; conviene
tenerla antes de integrar S1 y S2.

## 3. Los pasos

### S0. Especificación implementable ✅

Hecho: secciones 4.6 a 4.8, 5.6 y 5.7 nuevas, y precisiones en las demás. D10, decidida.

### S1. Crear y abrir una base ✅

- **Qué**: `FORMAT`, la raíz y las claves. Secciones 2, 2.1, 3 (`files`) y 4.1.
- **Ficheros**: `src/lib.rs`, `src/db/{mod,keys,format}.rs`, `src/backend.rs` (marca), `src/local/files.rs`,
  `tests/db/{main,open}.rs`, `CHANGELOG.md`.
- **Público**:
  - `[PUB] Database`, barato de clonar.
  - `[PUB] NewDatabase::new(key_window)`, con `with_retention`: lo que se guarda en la base. `#[non_exhaustive]`, sin
    `Default`.
  - `[PUB] Options`: lo que es del proceso. `#[non_exhaustive]`, con `Default`. Nace vacío; S4 le da la cola y la
    espera.
  - `[PUB] Database::open_or_create(Arc<dyn Backend>, Arc<Cipher>, root, NewDatabase, Options)`.
  - `[PUB] Database::open(Arc<dyn Backend>, Arc<Cipher>, root, Options)`: `NotFound` si no hay base.
- **Reglas**: si la base ya existe, `NewDatabase` no se aplica, y la documentación lo dice. Un prefijo de la raíz que es
  un objeto da `Refused`. Falta `FORMAT` y hay algo en `log/` o en `ckpt/`: `Corrupt`, tras
  volver a leerlo. `format` mayor: `Config`.
- **Pruebas**: crear y reabrir; dos procesos creando a la vez acaban con el mismo identificador; raíces no válidas;
  prefijo que es un objeto; `FORMAT` perdido; otra clave de cifrado; formato más nuevo con campos desconocidos da
  `Config` y no `Corrupt`; `files` rechazado, desnudo y bajo cada decorador de la biblioteca; respuesta perdida al
  crear, y muerte antes y después.

### S2. Commits de una transacción, lectura del registro, instantáneas ✅

- **Qué**: duradero antes de confirmar, para escrituras a ciegas y con varios escritores. Secciones 4.2, 4.4 a 4.6, 5.1,
  7.1 (sin punto de control), 7.2 y 7.3.
- **Ficheros**: `src/db/{record,state,committer,batch,snapshot}.rs`, `src/db/log.rs` (leer el registro),
  `src/db/patience.rs` (las esperas de 5.7), `src/db/bin.rs` (los `bin` de MessagePack), `src/backend.rs` y `src/s3.rs`
  (crear en `log/` sin el `HEAD`), `tests/db/{commit,commit_faults,commit_processes,read,format_bytes,log}.rs`,
  `tests/s3_requests.rs`.
- **Alcance**:
  - El formato entero del registro, con `key`, `data` y todos los cambios, para no tocarlo después. Lo que este paso no
    sabe aplicar (`data`, `Tables` con SST) es un error, nunca se pasa por alto.
  - Aplicar un registro incluye `keys` y `keys_since`: el punto de control es función del prefijo.
  - El ciclo con una transacción por registro, siempre dentro del registro hasta S8, sea del tamaño que sea.
  - `CreateTable`, y resolver nombres de tabla.
  - Los límites de la sección 4.8, salvo los de la cola.
  - Abrir leyendo desde el LSN 1, con los pasos 5 y 6 de la sección 7.1. El 6 es
    `list_page("<raíz>/log/", Some(clave(n+1)), 1)`, y si hay algo, leer otra vez la posición.
- **Público**:
  - `[PUB] create_table(name)`.
  - `[PUB] Batch`: `put(table, key, value)`, `delete(table, key)`. La última escritura de una clave gana.
  - `[PUB] commit(Batch) -> Version`; `Version` con `lsn()`, `index()` y `Ord`.
  - `[PUB] snapshot()`, sin peticiones; `[PUB] latest()`, que sigue la cola.
  - `[PUB] Snapshot::lsn()`, `Snapshot::get(table, key) -> Option<Row>`; `[PUB] Row { value, version }`.
- **Pruebas**: escribir, borrar y leer, también al reabrir; valor vacío distinto de borrado; una instantánea no cambia
  mientras otros escriben; dos manejadores alternando no dejan huecos y la cadena cuadra; tabla creada por otro proceso;
  registro copiado de otra posición, hueco, registro dañado, fila de una tabla que no existe: `Corrupt`; respuesta
  perdida, conflicto con uno mismo y errores pasajeros en `log/<n>`: aplicado una vez; lo mismo con `RetryBackend` y
  `CachedBackend` encima; muerte antes y después de cada petición; varios procesos en `redb`, matando al que escribe, y
  lo confirmado sigue ahí (R5); perder una creación en S3 no envía un `HEAD`.
- Hasta S6 encontrar un resto era `Config`; hasta S7, `Unconfirmed` para un commit que quería esa posición.

### S3. Los tres resultados ✅

- **Qué**: secciones 5.2 y 5.4 a 5.7, y la 10.
- **Ficheros**: `src/db/{committer,error}.rs`, `src/db/ticket.rs` (lo que comparten quien llama y la tarea),
  `src/db/{patience,log,record,bin}.rs`, `src/error.rs`, `src/resilience.rs`, `src/backend.rs`, `src/rest.rs`
  (`Unavailable` es un `503`), `tests/db/outcomes.rs`, `docs/wiki/errors.md`.
- **Público**:
  - Plazo obligatorio: `[PUB] commit(Batch, timeout)` y `create_table(name, timeout)`.
  - `[PUB] ErrorKind::Unavailable`.
  - `[PUB] Unknown`: `lsn()`, `record() -> [u8; 16]`, `digest() -> [u8; 32]` y `Unknown::new(lsn, record, digest)`, para
    preguntar desde otro proceso.
    `ErrorKind::of` da `Unconfirmed`.
  - `[PUB] Database::settle(&Unknown, timeout) -> bool`.
- **Reglas**:
  - El confirmador corre en su tarea: soltar un `commit` no deja nada a medias.
  - `ThrottledBackend` marca su error como «no se envió». **`RetryBackend` quita la marca si un intento anterior de la
    misma llamada falló sin saberse.**
  - Las paradas de la sección 5.6: ni bucle sin fin ni error pegado al manejador.
  - La cola no tiene límite hasta S4: la acotan los plazos de quienes esperan.
  - Un resto en la posición de un `Unknown` lo dejaba en `Unknown` hasta S7, también si se podía abrir.
- **Pruebas**: cada fila de las tablas de 5.2 y 5.6; una petición que llega tarde, tras `Unknown`, ganando y perdiendo
  la posición; `settle` en los tres casos, desde otro manejador y con el error reconstruido; soltar el futuro en la cola
  y en vuelo; almacén que cae y vuelve; credencial revocada con un `PUT` sin respuesta: `Unknown`, el siguiente
  `Refused`, y al volver se resuelve; cortacircuitos abierto tras un `PUT` que sí llegó, con `build_resilient_backend`:
  nunca un error definitivo; apagar el ejecutor.

### S4. Commit en grupo y condiciones ✅

- **Qué**: un registro lleva muchas transacciones. Secciones 4.2 (cuánto cabe), 4.8 (cola), 5.1 y 6.1.
- **Ficheros**: `src/db/{committer,batch,state,ticket,error,mod}.rs`, `src/db/queue.rs` (el orden, el sitio y la espera),
  `tests/db/group_commit.rs`.
- **Público**: `[PUB] Batch::require_absent(table, key)` y `require_version(table, key, Version)`; `[PUB] Options` gana
  la espera del lote y los límites de la cola: `with_batch_wait`, `with_max_queued_bytes` y `with_max_queued_commits`.
- **Reglas**: cola estricta, un registro en vuelo; validar contra el estado y contra las anteriores del lote; al perder,
  revalidar todo y volver delante; condición rota, `Conflict`, pero solo tras seguir la cola (sección 6.1), y si la rompe
  otra del lote, cuando el registro esté escrito (sección 5.1); cola llena, esperar sitio hasta el plazo y `Overloaded`.
- **Pruebas**: `N` commits a la vez dan menos de `N` registros; lo que no cabe en 1 MiB pasa al siguiente en orden; dos
  «crear si no existe» en un lote: gana uno; un contador leído y escrito por 2 o 3 manejadores con fallos no pierde
  incrementos; se conserva el orden de quien envía; plazo agotado para parte de un lote en vuelo; cola llena; muerte en
  cada paso con un lote.

### S5. Vaciar a SST y leer mezclando ✅

- **Qué**: secciones 4.7, 6 (leer SST para validar), 7.3 y 8.1. Sin compactación.
- **Ficheros**: `src/db/{sst,flush,state,snapshot,committer}.rs`, `src/db/rows.rs` (las filas en memoria),
  `src/db/lookup.rs` (buscar en las SST), `src/lsm/mod.rs` (visibilidad), `tests/db/{flush,flush_faults,sst}.rs`,
  `tests/db/format_bytes.rs`.
- **Público**: `[PUB] Database::flush(timeout) -> bool`: `false` si no había nada que vaciar o se adelantó otro. Puede
  dar `Unknown`, como todo lo que confirma.
- **Reglas**:
  - La subida se confirma con `Ok` antes de que un registro la nombre. Sin respuesta, otro nombre.
  - Comprobar condiciones sobre filas vaciadas **tiene que ir en este mismo paso**: si no, las de S4 empiezan a fallar
    en silencio con el primer vaciado.
  - Un objeto que falta es `Corrupt` si el estado al día aún lo nombra (sección 7.3). Que el registro haya avanzado no
    lo convierte en `SnapshotTooOld`.
- **Pruebas**: mismas lecturas antes y después, y al reabrir; un borrado tapa la fila vaciada; condiciones sobre filas
  vaciadas y borradas; dos vaciados a la vez: vale uno y no se pierde nada; SST que falta, con el registro parado y
  avanzando; SST dañada en el pie, en un bloque y cambiada por otra, con cifrado y sin él; filas mayores que un bloque;
  lectura de SST que falla al validar; muerte en la subida, en el registro y después.

### S6. Puntos de control ✅

- **Qué**: secciones 4.5, 7.1, 7.2 y 8.2.
- **Ficheros**: `src/db/{checkpoint,state,log,rows,mod}.rs`, `tests/db/{checkpoint,checkpoint_faults}.rs`.
- **Público**: `[PUB] Database::checkpoint() -> u64`, el LSN guardado.
- **Reglas**: contenido canónico (sección 4.6); almacenado es un `Ok` o un `get` con el mismo contenido; al abrir, el
  más nuevo que no esté dañado, los registros desde `flushed` y la cola; ante un resto, volver a un punto de control mayor, y nunca atrás.
  Salta quien abre, quien lee al día y quien sigue la cola antes de enviar; un commit ya enviado a una posición con un
  resto, desde S7.
- **Con S8**: `State::restore_rows` aplica las filas de los registros entre `flushed` y el punto de control, y pone en
  el estado los `data` que nombran, sin leerlos y con las mismas comprobaciones que al aplicar.
- **Pruebas**: abrir desde un punto de control da lo mismo que leer todo; un listado que esconde el más nuevo da error o
  una lectura más larga, nunca una base vacía; un resto que nada cubre: `Corrupt` tras 8 vueltas; dos procesos guardan
  el mismo `n`; contenido distinto en el mismo `n`: `Corrupt`; `requires` mayor: `Config`; muerte en cada paso. Los
  restos se fabrican en la prueba según la sección 4.3, porque aún no hay recorte.

### S7. Recorte y el escritor que se queda atrás ✅

- **Qué**: secciones 4.3, 5.3 y 8.3. En el roadmap era de F4: sin él, la prueba de G6 y la sección 5.3 no se pueden
  hacer de verdad. Si el dueño prefiere dejarlo allí (P13), S9 pierde esa prueba y nada más depende de él.
- **Ficheros**: `src/db/{trim,committer,checkpoint,log,mod}.rs`, `src/key_rotation/stored.rs` (abrir un resto),
  `tests/db/{trim,trim_faults,trim_large,rotation}.rs`, `tests/inspect_cli.rs`.
- **Público**: `[PUB] Database::trim() -> u64`, cuántos registros recortó.
- **Reglas**: solo con un punto de control almacenado que este manejador creó, comparó o cargó, y hasta el `flushed` del
  anterior a él; con las SST que nombra en su sitio; por tandas de 16; después borra los puntos de control anteriores a
  esos dos. Quien encuentra un resto ajeno
  recarga, olvida lo subido sin nombrar y revalida. Un resto que no abre deja en `Unknown` lo que estaba en vuelo.
- **Con S8**: `State::jump` olvida lo subido y no nombrado, y las transacciones que vuelven a la cola suben otra vez su
  objeto `data`, con otro nombre. Las pruebas de las dos cosas juntas, en `tests/db/trim_large.rs`.
- **Pruebas**: G6, retener un `PUT` mientras otro escribe, vacía, guarda y recorta, y soltarlo: rechazado, o en su
  posición legítima; un `PUT` propio que llegó y ya se recortó se reconoce por el `id`; recortar dos veces y a la vez;
  una petición de recorte que llega tarde; muerte entre dos peticiones; lector atrasado que se recupera; `settle` sobre
  un resto.

### S8. Transacciones grandes en un objeto aparte ✅

- **Qué**: por encima de 64 KiB, las filas se suben antes y el registro nombra el objeto. Secciones 4.2, 4.7 y 9 (regla
  N).
- **Ficheros**: `src/db/{committer,batch,sst,state,flush,lookup,rows,snapshot,record}.rs`, `src/db/upload.rs` (subir antes
  de nombrar), `src/db/merge.rs` (memoria y `data` en orden, para vaciar), `tests/db/{large,rotation}.rs`.
- **Público**: nada. Cambia que `Snapshot::get` puede pedir al almacén una fila sin vaciar.
- **Reglas**:
  - Una fila en memoria no es la última si un `data` posterior la abarca: vale al leer, al validar, al vaciar y al
    comprobar que un `Tables` no pierde nada.
  - Los objetos `data` van en `sst/`. `blob/` sigue reservado para las partes de un valor grande, que F2 no escribe.
- **Pruebas**: justo por debajo y por encima del umbral, leer antes y después de vaciar; perder la posición no vuelve a
  subir; respuesta perdida en la subida: ese nombre no aparece nunca en un registro; un nombre que sale en un
  `Candidates` fabricado se sube con otro; pie que no cuadra con `digest`, y LSN distinto de 0 dentro: `Corrupt`; otra
  transacción con una condición sobre una fila de ese objeto.

### G. `reencrypt` se niega ante el motor nuevo ✅

- **Por qué**: recorre el bucket entero (`key_rotation/reencrypt.rs`, `go_over`) y vuelve a sellar en su sitio.
  Cambiaría los bytes de los registros y rompería la cadena `previous`. Sección 11.
- **Ficheros**: `src/key_rotation/reencrypt.rs`, `src/db/keys.rs` (reconocer la forma de una clave de `log/`),
  `tests/db/rotation.rs`, `docs/wiki/encryption-and-key-rotation.md`, `CHANGELOG.md`.
- **Reglas**: la comprobación va en `go_over`, justo tras el listado y antes de cualquier escritura o borrado. Cubre así
  `reencrypt` y `reseal_older_formats`, que usa `compat`. Es `Refused` y nombra la raíz. `forget_key` no cambia: ya se
  niega por lo que siga sellado con la clave o no pueda leer.
- **Público**: ninguna firma; sí el comportamiento (P12).
- **Pruebas**: con una base en el bucket, los dos se niegan y ningún objeto cambia; `forget_key` se niega con un
  registro bajo la clave retirada, y con un resto; sin base, todo igual que antes.

### S9. Batería de aceptación

Escrita. Falta pasarla en `rtx` con el reloj desplazado y contra un servidor S3 real, y la auditoría.

- **Ficheros**: `tests/db/{history,death_matrix,clock}.rs`, y lo que comparten, `tests/db/{bucket,checker}.rs` (un almacén
  en memoria, un testigo de lo que recibe, la conexión de cada proceso y el comprobador); una prueba `#[ignore]` en
  `tests/real_s3.rs`; `docs/wiki/databases.md`, `CHANGELOG.md`.
- **Contenido**:
  - G4: comprobador de historias con manejadores a la vez, fallos y mantenimiento. La verdad es el registro que recibió el
    almacén. Escribe la semilla de cada historia, y `history::one_again` la repite.
  - G1 y G2: matriz de muertes en commit, vaciado, punto de control y recorte, combinados. El que se para vuelve después
    de que otros sigan, y lo que había enviado llega antes, entre medias o al final (G6).
  - Largas, con `#[ignore]`: `history::many_histories` y `death_matrix::two_processes_die_one_after_another`.
  - G3: una prueba que busca llamadas al reloj de pared en `src/db`, y la batería en `rtx` con el reloj desplazado
    (`faketime`; hay que instalarlo, no está en los guiones de hoy).
  - Contra un servidor S3 real cuyas condiciones sean atómicas. MEGA S4 no vale: el driver no escribe en él.
- Auditoría de seguridad de lo construido, con entradas y objetos hostiles.

## 4. Lo que queda para después

| Fase | Qué |
|---|---|
| F3 | Transacciones que leen, serializable, claves de idempotencia, sesiones (G5), escritura sesgada |
| F4 | Compactación, borrado de objetos y `Candidates`, historial. La contrapresión por filas sin vaciar ya está hecha |
| F6 | Recorridos y `subscribe`. F2 solo lee por clave |
| F7 | Rotación de claves sobre el motor nuevo |

Hasta F4, los objetos abandonados se quedan. Una base que nadie vacía deja de admitir commits al llegar a su límite de
memoria ([especificación, 5.8](s3db-commit-log.md#58-cuando-no-caben-más-filas-sin-vaciar)).

## 5. Decisiones que no bloquean F2

D6 (F8), D7 (F6) y D12. `key_window` tampoco: es un argumento obligatorio de `NewDatabase`, pero hace falta un valor
recomendado antes de publicar. La retención (D11) está decidida: 1 000 commits si no se dice otra cosa.
