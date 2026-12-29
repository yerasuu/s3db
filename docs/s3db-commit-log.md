# El registro de commits: especificación

> **Estado: especificación de la fase F1, sin implementar.** Dice qué tiene que hacer el motor de la 0.9.0 en el
> bucket y en qué orden. El porqué del diseño y las garantías G1 a G6 están en la
> [parte 2 del roadmap](s3db-fulldb-roadmap.md#parte-2-alcance-ampliado); donde este documento dice otra cosa, vale
> este, y la [sección 14](#14-qué-corrige-del-roadmap) lo recoge.
>
> Un modelo en Rust comprueba el protocolo: `crates/s3db/tests/commit_log_model/`. Qué cubre y qué no, en la
> [sección 13](#13-el-modelo).

«Tiene que» marca una regla de la que depende alguna garantía. Lo que es solo rendimiento lo dice.

## 1. Qué se da por decidido

| Decisión | Aquí significa |
|---|---|
| D1 | `Ok` solo cuando el registro es duradero en el backend de ese driver (sección 3, requisito R4) |
| D2 | Un registro común, creación condicional, sin líder |
| D3 | Serializable por defecto; instantánea, si la transacción la pide |
| D4 | Una base es una raíz en un backend. Nada de este documento cruza bases |
| D5 | `Collection` irá sobre este motor (F7). Aquí no cambia nada |
| D8 | Los registros recortados dejan un resto permanente |
| D9 | El protocolo lo comprueba un modelo en Rust que corre con `cargo test` |

Y el 2026-12-29:

- **Restos en todos los drivers** en la primera versión, también en `redb`. Antes de plantear otro mecanismo de recorte
  para `redb`, se mide.
- **El motor nuevo no admite `files`.** Quien use ese driver pasa a `redb` antes de que se retire la API de hoy. No se
  mantiene una segunda implementación de `Collection` para él.
- **Se aceptan claves de idempotencia de los clientes de la aplicación**, con una garantía más débil
  ([sección 6.3](#63-claves-de-idempotencia)). Repetir una con otro contenido, dentro de la ventana, es un error
  ([sección 6.4](#64-la-huella-de-una-petición-ajena)).

D6, D7, D10, D11 y D12 siguen abiertas. Donde una de ellas haría falta, el texto deja un parámetro sin valor.

## 2. Claves

```
<raíz>/FORMAT                         se crea una vez y no se reescribe
<raíz>/log/<16 dígitos>/<4 dígitos>   un registro, o su resto, por posición
<raíz>/ckpt/<20 dígitos>              punto de control tras esa posición
<raíz>/sst/<20 dígitos>-<32 hex>.sst  filas ordenadas, inmutables
<raíz>/blob/<20 dígitos>-<32 hex>     parte de un valor grande, inmutable
```

- **LSN**: entero de 64 bits. El primero es 1; 0 es «antes de todo». Se escribe con 20 dígitos y ceros a la izquierda.
  En `log/`, los 16 primeros son un directorio y los 4 últimos el nombre: LSN 123456 es `log/0000000000000012/3456`.
  El orden de las claves sigue siendo el de los LSN.
- **Por qué `log/` va partido.** Los restos no se borran nunca, y MinIO guarda cada objeto como un directorio: uno
  solo acabaría con millones de entradas. Así cada uno tiene 10 000 claves como mucho.
- **`sst/` y `blob/`**: los 20 dígitos son el LSN que conocía el proceso al subir el objeto, y los 32 hex son 128 bits
  aleatorios. Un nombre no se usa dos veces. El LSN solo sirve para no tomar por abandonado lo que se acaba de subir
  (sección 9); no ordena nada.

### 2.1 Ninguna clave queda debajo de otra

MinIO guarda `a/b` aunque exista `a`, y deja una de las dos fuera de los listados
(`Backend::hides_nested_keys`). El esquema lo evita por construcción: cada clave tiene
una profundidad fija, los directorios (`log`, `log/<16 dígitos>`, `ckpt`, `sst`, `blob`) nunca son el nombre de un
objeto, y ningún nombre de objeto se continúa con `/`. No hay texto de quien llama en ninguna clave: los nombres de
tabla y las claves de fila van dentro de los objetos.

Queda lo que haya por encima de la raíz, que es de la aplicación:

- La raíz se valida al abrir: de 1 a 8 partes separadas por `/`, cada una de 1 a 64 caracteres `[A-Za-z0-9_-]`. Sin
  puntos no puede ser la clave de una entrada (`….json`).
- Al crear la base se leen la raíz y cada prefijo suyo. Si alguno es un objeto, `Refused`.
- Alguien puede escribir ese objeto después. Por eso **ningún listado decide nada por sí solo** (regla L).

**Regla L.** Un listado solo propone. Que un punto de control sea el más nuevo lo confirma el registro (sección 7.1),
y que un objeto sobre lo confirma un commit (sección 9). Un listado vacío o incompleto puede costar tiempo o acabar en
un error; no puede hacer que una base con datos parezca vacía.

## 3. Qué tiene que dar cada driver

El motor nuevo **no admite `files`**: ese driver solo sirve a la API de hoy, y sus datos pasan a `redb` antes de que
esta se retire ([roadmap, 10](s3db-fulldb-roadmap.md#10-formato-y-migración-desde-080)). Además de estar obsoleto, no
cumple R5 sin trabajo añadido y gasta tres ficheros por cada resto. Abrir o crear una base sobre él tiene que fallar, y
el error tiene que nombrar la herramienta que pasa los datos a `redb`.

| # | Requisito | S3, R2, MinIO | `redb` |
|---|---|---|---|
| R1 | Crear solo si no existe, atómico entre procesos: de dos creaciones simultáneas, una falla | `If-None-Match: *`, también entre escrituras **simultáneas**. Se sondea en la primera escritura, con cuatro escritores a la vez (`s3/conditional_put.rs`), y si gana más de uno no se escribe | Transacción |
| R2 | Sustituir solo si no cambió | `If-Match` en `PUT`, sondeado igual. Solo lo usa el recorte | Transacción |
| R3 | Tras un `Ok`, y tras un «ya existe», cualquier `get` de cualquier proceso ve el objeto entero | Consistencia fuerte de S3 y de R2 por la API S3; nunca a través de un dominio con caché | Sí |
| R4 | `Ok` solo si es duradero | El `200` | Commit con durabilidad inmediata, que es la de por defecto |
| R5 | Lo que devuelve un `get` es duradero | Sí | Por comprobar en F2 |
| R6 | Borrar sin condición una clave | Sí | Sí |
| R7 | Distinguir «no se escribió» de «no se sabe» | Tabla de la sección 5.2 | Sí |
| R8 | `get` de una clave ausente lo dice, sin confundirla con un fallo | Hace falta `s3:ListBucket`: sin él, S3 contesta `403` | Sí |

**R1 y R2 tienen que cumplirse entre escrituras que se solapan.** No basta con que el servidor rechace una condición
que rompió una escritura ya terminada: MEGA S4 hace eso y, aun así, contesta `Ok` a todas las que llegan a la vez y
guarda una ([medidas](measurements-s3.md)). Ahí dos commits recibirían la misma posición y uno se perdería sin aviso,
así que ese servidor no puede llevar un registro y el driver rechaza las escrituras (`Refused`). El sondeo no lo
demuestra: solo descarta los servidores que fallan casi siempre. Uno que falle de vez en cuando puede pasarlo. Un
driver propio tiene que dar la misma garantía, y nadie la sondea por él.

**No hace falta borrado condicional.** Lo único que se borra son objetos `sst/`, `blob/` y `ckpt/`, y un borrado que
llega tarde nunca hace daño: los dos primeros no repiten nombre, y un punto de control solo se borra cuando hay otro
más nuevo (sección 8.3). `log/` y `FORMAT` no se borran nunca.

Consecuencias para el código que ya existe:

- **Nada de `log/` se puede borrar con `delete_object_cas`** ni con los borrados que dejan la marca de
  `s3/marker.rs`: `put_cas(…, None)` crea encima de una marca, y la posición volvería a quedar libre.
- **Lecturas con `get_uncached`.** Una caché que recuerde «no existe» para `log/<siguiente>` dejaría al lector parado
  en una base que avanza.
- **El `PUT` de un registro no pasa por `RetryBackend`.** Para reconocer su escritura compara el cuerpo guardado con el
  enviado, y un registro ya recortado no se parece. El confirmador hace sus propios reintentos (sección 5.2).
- Tampoco pasa por `SpooledBackend` ni `WriteCoalescer`.
- Un `put_cas(…, None)` que pierde hace hoy un `HEAD` de más en S3, por si hay una marca. Con varios escritores, F2
  debería tener una creación que no lo haga (rendimiento).

**El bucket** no puede tener reglas de ciclo de vida que borren objetos, ni otra herramienta que limpie por
antigüedad: borrar un resto vuelve a abrir su posición.

## 4. Qué hay dentro

Todo objeto se sella con `Cipher`, con su propia clave como dato autenticado. Los que no son SST ni `blob` llevan
dentro un mapa MessagePack con nombres de campo, descodificado con `msgpack.rs` (rechaza lo que sobra). Un campo
desconocido es un error salvo que esta tabla diga lo contrario: quien no entiende un registro no puede aplicarlo.

### 4.1 `FORMAT`

| Campo | Tipo | |
|---|---|---|
| `format` | u32 | 1 |
| `database` | 16 bytes | aleatorio; lo repite todo lo demás |
| `key_window` | u64 | valor inicial: durante cuántas posiciones se recuerda una clave de idempotencia (sección 6.3) |
| `retention` | u64 | valor inicial de `K`: durante cuántas posiciones se guarda lo sustituido (sección 9) |

Crear una base:

1. `get FORMAT`. Si está, usarlo.
2. Si no está, y existe `log/<1>` o hay algo en `ckpt/`: `Corrupt`. Se ha perdido `FORMAT`; crear otro escondería los
   datos.
3. Crearlo si no existe. Si ya existe, o no se sabe, volver a 1.

Las opciones que cambian el estado que resulta del registro, como estas dos, tienen que estar aquí, y sus cambios en el
registro (`Options`, sección 4.4), nunca en la configuración del proceso: dos procesos con valores distintos tendrían
bases distintas.

### 4.2 Registro

| Campo | Tipo | |
|---|---|---|
| `requires` | u32 | versión de formato mínima para entenderlo. Quien no llega deja de escribir y de leer, con `Config` |
| `database`, `lsn` | 16 bytes, u64 | los de su sitio. Si no coinciden, `Corrupt` |
| `id` | 16 bytes | aleatorio, **nuevo en cada posición que se intenta** |
| `previous` | 32 bytes | SHA-256 de los bytes guardados del registro anterior; ceros en LSN 1 |
| `txns` | lista | en el orden de la cola |
| `edits` | lista | cambios de catálogo y de mantenimiento, sección 4.4 |

Cada transacción:

| Campo | Tipo | |
|---|---|---|
| `key` | opcional | clave de idempotencia: 16 bytes y, si la creó `s3db`, el LSN en que se creó; una ajena lleva en su lugar la huella de la petición, 16 bytes (sección 6.4) |
| `writes` | lista | tabla (u32), clave, y valor o borrado. **Una vez por clave**: la última escritura de la transacción |
| `data` | opcional | si no cabe: nombre de un objeto en formato SST, longitud, SHA-256, y por cada tabla la clave menor, la mayor y el número de filas |

El **orden** de un dato es `(LSN, índice de su transacción en el registro)`. No hace falta un índice por operación,
porque una transacción escribe cada clave una vez. Esa pareja es también la **versión** de la fila.

Con `data`, los datos se suben antes que el registro, con respuesta `Ok`, y el registro los nombra. El resumen de
claves menor y mayor existe porque los demás escritores necesitan saber qué tocó la transacción para validar las suyas:
si el rango no se cruza con lo que leyeron, siguen; si se cruza, leen el objeto o dan `Conflict`.

El umbral es un parámetro (partida: 64 KiB por transacción, 1 MiB por registro). Un registro no está sujeto a
`MAX_OBJECT_BYTES`.

### 4.3 Resto

Los 16 bytes en claro `s3db remnant 1\n\0`, y detrás, sellado: `database`, `lsn` e `id` del registro al que
sustituye.

- **El `id` es imprescindible.** Un escritor cuyo `PUT` se quedó sin respuesta puede encontrarse ya el resto. Sin el
  `id` no sabe si era suyo, y tanto repetir la transacción como darla por fallida puede estar mal.
- **La cabecera va en claro** porque un resto es para siempre y las claves de cifrado se rotan y se olvidan. Quien no
  puede abrir un resto sabe al menos que la posición está ocupada y recortada. Lo que no puede saber es de quién era:
  si tenía una transacción pendiente ahí, la respuesta es `Unknown`, nunca un fallo.
- La cabecera se puede falsificar. Quien ve un resto tiene que encontrar un punto de control que cubra esa posición
  (sección 7.2); si no lo hay, `Corrupt`.

### 4.4 Cambios de mantenimiento

| Cambio | Campos | Vale si | Efecto |
|---|---|---|---|
| `Tables` | `from`, `to`, `remove`, `add` | `from` es el `flushed` actual, `from ≤ to <` su propia posición, y todo `remove` está vivo | Las SST `add` entran. Las `remove`, y los objetos `data` de los registros `from+1` a `to`, pasan a retirados en esta posición. `flushed = to`. Una compactación tiene `from = to` |
| `Candidates` | nombres | siempre | De cada nombre **que nada nombra en esta posición**, nadie lo podrá nombrar después |
| `Options` | `key_window`, `retention` | siempre | Los valores nuevos rigen desde esta posición |
| `Noop` | — | siempre | Ninguno. Ocupa la posición (sección 5.4) |

Los cambios de catálogo (crear tabla o índice) se definen en F2 con la misma forma.

El **autor** comprueba que su cambio vale justo antes de cada intento, contra el estado hasta la posición anterior. Si
ya no vale, no lo envía. Como leyó todo lo anterior, en un registro correcto no hay cambios que no valgan; quien
aplica uno así lo pasa por alto, igual en todos los procesos, y avisa en el log.

### 4.5 Estado y punto de control

El **estado** tras el LSN `n` es el resultado de aplicar los registros 1 a `n`. Un punto de control `ckpt/<n>` lo
guarda, sin las filas que aún están solo en el registro:

| Campo | |
|---|---|
| `requires`, `database`, `applied` | `applied = n` |
| `flushed` | `F`: las filas de los registros 1 a `F` están en SST; las de `F+1` en adelante, solo en `log/` |
| `digest` | SHA-256 de los bytes del registro `n`, para seguir la cadena `previous` |
| `tables`, `sst` | catálogo; SST vivas con su nivel, tamaño, rango de claves y rango de versiones |
| `retired` | SST y objetos `data` que ya no hacen falta, con la posición en que dejaron de hacerla |
| `options` | `key_window` y `retention` vigentes |
| `keys`, `keys_since` | claves de idempotencia recordadas, con la posición y el índice de su transacción y, si son ajenas, su huella; y la posición desde la que están todas |

**`F` y `n` son distintos, y los dos importan.** Un punto de control en `n` no permite recortar hasta `n`, sino hasta
`F`; y quien lo carga tiene que leer además los registros `F+1` a `n`. El propio registro del `Tables` que fija `F` va
después de `F`, así que siempre hay alguno.

Es función del prefijo del registro y de nada más: dos procesos que calculen el de `n` obtienen el mismo contenido
(los bytes sellados difieren por el nonce).

## 5. Escribir

Cada proceso tiene un confirmador por base, con el estado hasta `n`, el último registro que conoce, y **a lo sumo un
registro en vuelo**, siempre para `n+1`.

### 5.1 El ciclo

```
con las transacciones de la cola, hasta llenar un lote o agotar la espera:
  1. validar cada una contra el estado en n Y contra las anteriores del mismo lote  (sección 6)
  2. registro R = {id nuevo, lsn n+1, previous, transacciones que valen}; sellarlo y guardar esos bytes
  3. crear log/<n+1> con esos bytes, si no existe
       Ok                  → 6
       ya existe / no se sabe → 4
  4. get log/<n+1>
       no está             → esperar y volver a 3, con LOS MISMOS bytes
       error               → esperar y repetir 4
       registro con id de R, o resto con id de R → 6
       registro de otro    → 5
       resto de otro       → sección 5.3
  5. aplicar el registro ajeno (n pasa a n+1); retirar del lote lo que diga la sección 5.4;
     volver a 1 con el resto, por delante de lo que llegó después
  6. aplicar R; contestar Ok(n+1, índice) a cada transacción
```

- **Todo «ya existe» pasa por el paso 4**, también el del primer intento: un proxy o el propio cliente HTTP pueden
  haber repetido la petición, y el conflicto ser con uno mismo.
- **El `get` es tan concluyente como el `PUT`.** Una vez hay algo en `n+1`, eso no cambia salvo para convertirse en su
  resto. Tras un `429` o un `409` conviene preguntar con `get` antes de repetir el `PUT`: en R2 el límite de una
  escritura por segundo y clave no afecta a las lecturas.
- **El lote se valida contra sí mismo.** Dos transacciones del mismo registro que leyeron la misma fila y la
  escriben chocan igual que si fueran de procesos distintos.
- Al perder se revalida **todo** lo que lee o tiene condición.

### 5.2 Qué significa cada respuesta a la creación

| Respuesta | Este intento | Se hace |
|---|---|---|
| `200` | Escrito | Paso 6 |
| `412` | No escrito, pero otro intento pudo serlo | Paso 4 |
| `409`, `429`, `408`, `5xx`, sin respuesta, conexión cortada | No se sabe | Paso 4 y repetir con retardo creciente |
| Otro `4xx`, `501` | No escrito | Si **ningún** intento anterior de estos bytes quedó sin saberse: error definitivo a todo el lote. Si alguno quedó, paso 4 |
| No se llegó a enviar (cortacircuitos, driver que lo rechaza) | No escrito | Como la anterior |

Un `503 Slow Down` se trata como «no se sabe», aunque S3 no suela aplicar lo que rechaza así: cuesta un `get`.

### 5.3 Quedarse atrás del recorte

El confirmador encuentra en `n+1` el resto de otro. Los registros que se saltó ya no existen.

1. `R` no se escribió ni se escribirá: la posición está ocupada.
2. Carga el punto de control más nuevo (sección 7.1), que está en `n+1` o después.
3. **Olvida todo objeto que hubiera subido y no nombrado.** Pudo ser candidato en un registro que ya no puede leer. Los
   vuelve a subir con otro nombre.
4. Las transacciones con clave de idempotencia se buscan en `keys`.
5. Las que solo escriben a ciegas siguen. Las que leyeron o tienen condición: si leyeron claves sueltas, vale comparar
   la versión que vieron con la de ahora; si leyeron un rango, `Conflict`.

### 5.4 Cuando quien llama no espera más

Al agotarse su plazo:

- Si su transacción estaba en la cola: `Unavailable`, definitivo. Se retira.
- Si va en el registro en vuelo: `Unknown { lsn, record }`, con el LSN `n+1` y el `id`. El confirmador sigue con el
  ciclo. Si pierde `n+1`, **esa transacción no pasa a la posición siguiente**: se retira del lote.

Sin esa retirada, a alguien a quien se dijo «puede estar en 7 o en ningún sitio» le aparecería la escritura en la 9, y
ya podría haberla repetido.

`Unknown` se puede aclarar después, desde cualquier proceso, leyendo `log/<lsn>`: si tiene ese `id` (registro o
resto), se escribió; si tiene otro, no se escribió ni se escribirá; si no hay nada, aún puede llegar. Quien necesite
cerrarlo confirma un `Noop`: al ocupar la posición, la pregunta queda contestada.

### 5.5 Muerte del proceso

No hay nada que recuperar. Un `PUT` en vuelo llega o no; si llega, es un commit válido en su posición. El proceso nuevo
abre la base (sección 7.1) y sigue. Los objetos subidos y no nombrados los recoge la sección 9.

## 6. Validar

El estado conoce, para cada clave, la versión de su última escritura.

### 6.1 Conflictos

Para una transacción con instantánea `s` que iría en la posición `p`:

- **Condición** (crear si no existe, sustituir la versión `v`): se comprueba contra el estado justo antes de ella.
- **Serializable**: ninguna clave ni rango que leyó lo escribió nadie en `(s, p)`, incluidas las anteriores del lote.
  Leer una clave ausente cuenta como leerla. Un recorrido cuenta como el rango pedido, no como las filas que dio.
- **Instantánea**: ninguna clave **que escribe habiéndola leído** la escribió nadie en `(s, p)`.
- Una escritura a ciegas no choca nunca.

Una transacción que solo lee no va al registro. Es serializable, en la posición de su instantánea; para que además vea
lo último, tiene que empezar con una lectura al día (sección 7.3).

### 6.2 Sesiones ordenadas

Dentro de una sesión, las transacciones se validan y se envían en orden. Si una falla, las siguientes reciben
`Aborted`. Si una queda en `Unknown`, las siguientes esperan: siguen si resulta escrita, `Aborted` si no.

### 6.3 Claves de idempotencia

Hay dos clases de clave, con garantías distintas: la **propia**, que crea `s3db`, y la **ajena**, que trae un cliente
de la aplicación (una cabecera HTTP, por ejemplo). Son espacios separados: una ajena nunca coincide con una propia
aunque tengan los mismos 16 bytes. Las dos se recuerdan en `keys` durante el mismo número de posiciones.

La clave propia lleva **el LSN en que se creó**, `c`, además de sus 16 bytes. Quien llama la guarda antes del primer
intento y la repite entera.

Al validar, con el estado hasta `n`:

1. Si está en `keys`: ya se aplicó. `Ok` con aquella posición, sin escribir nada. Si es ajena y su huella no es la
   guardada, `KeyReused`: es otra petición.
2. Si es propia y `c + 1 < keys_since`: `KeyTooOld`. No se escribe, y no se puede saber si un intento anterior lo hizo.
3. Si no: se escribe, con la clave. Con una propia, es seguro que nunca se había aplicado; con una ajena, solo que no
   se ha aplicado desde `keys_since`.

Al aplicar cada posición `n`, `keys_since` pasa a ser el mayor entre el que había y `n − key_window + 1`, y se olvidan
las claves de posiciones anteriores. Un intento previo solo pudo escribirse en una posición mayor que `c`, así que el
paso 2 rechaza justo cuando pudo haberse olvidado, también si `key_window` creció entre medias. Sin él, un reintento
que llega tarde se aplicaría por segunda vez en silencio.

**Clave ajena.** No lleva `c`, porque el cliente la elige sin conocer el registro, así que el paso 2 no se le puede
aplicar: una clave olvidada y una nueva se ven igual. Sea `m` la posición en que se aplicó el primer intento y `w` el
menor `key_window` que haya regido desde `m`. Quien llama puede contar con esto:

- Un intento que vaya a una posición `p ≤ m + w` no se aplica: recibe `Ok` con la posición `m`, o `KeyReused` si pide
  otra cosa. Vale también para
  intentos simultáneos desde varios procesos: compiten por la posición, y el que pierde revalida (sección 5.1) y
  encuentra la clave.
- Más allá, el intento **puede aplicarse otra vez, sin error y sin aviso**: recibe `Ok` con una posición nueva, como si
  fuera la primera vez. Pasa con `p > m + w` si `key_window` no ha cambiado.
- La distancia son **commits de la base, no tiempo**, y los cuentan todos los que escriben. La biblioteca no promete
  ningún plazo en segundos.
- «Muy tardío» es cualquier intento que se valide tarde, no solo una petición que el cliente repite tarde: también uno
  que esperó en la cola de un proceso parado y que, al volver, salta a un punto de control (sección 5.3).
- Un `Unknown` sigue significando lo mismo para **aquel intento** (sección 5.4): solo puede estar en su `lsn`. Lo que
  no está garantizado es que la repetición no lo aplique de nuevo, si llega fuera de la ventana.

Quien no pueda aceptar un segundo efecto no puede fiarse solo de una clave ajena: usa una propia (la crea antes del
primer intento y la guarda junto a la del cliente) o pone en la misma transacción una condición que no caduca, como
crear si no existe una fila con la clave del cliente (sección 6.1). Esa fila la conserva la aplicación.

**Repetida dentro del mismo lote.** Si la clave de una transacción coincide con la de otra que va delante en el mismo
registro, todavía no hay respuesta que dar, ni `Ok` ni `KeyReused`: aquella puede perder la posición y acabar en
`Conflict`. La segunda espera en la cola y se valida otra vez cuando se resuelva el registro.

**La misma clave con otro contenido.** Una clave propia identifica la transacción y nada más: la crea `s3db` y repetirla
con otra cosa es un error de quien llama, que no se detecta. Con una ajena sí, porque la elige alguien de fuera: si
está en `keys` con otra huella, la respuesta es `KeyReused { lsn }`, con la posición de la primera. No se escribe nada,
es definitivo y termina la sesión como cualquier otro fallo (sección 6.2). Se comprueba en el paso 1, antes que los
conflictos. Vale mientras se recuerde la clave: más allá de la ventana, la petición distinta se aplica como nueva.

### 6.4 La huella de una petición ajena

**Qué se resume: la petición, no lo que se escribe.** La aplicación entrega, junto a la clave, los bytes que definen lo
que pidió su cliente. `s3db` no puede sacarlos de la transacción: lo que se escribe puede salir de lo que se leyó, de un
reloj o de un identificador aleatorio, y al repetir la petición sería distinto. Un cliente que repite «resta 10» porque
no le llegó la respuesta recibiría un error en vez del `Ok` que le corresponde. Por lo mismo, la aplicación:

- Incluye la operación, sus parámetros y quién la pide (en HTTP: método, ruta, cuerpo y usuario).
- Deja fuera lo que cambia de un intento a otro: fecha, identificador de traza, firma, número de intento.
- Los da iguales byte a byte cada vez. Si su cliente puede reordenar los campos, los normaliza ella.

El parámetro es obligatorio con una clave ajena, y vacío es `InvalidInput`: sin él, dos peticiones distintas volverían
a parecer la misma sin que nadie lo supiera.

```
huella = primeros 16 bytes de SHA-256(
    "s3db client request v1\0" ‖ longitud de la clave (u64, big endian) ‖ clave del cliente ‖ petición )
```

- **La clave entra entera**, como la dio el cliente y ya validada, no reducida a 16 bytes. Si dos claves distintas se
  redujeran a los mismos, saldría un error y no un `Ok` ajeno. Y dos peticiones iguales con claves distintas no tienen
  la misma huella, así que no se pueden emparejar.
- **La longitud delante** evita que parte de la clave se tome por petición.
- **16 bytes** bastan: solo se compara con la huella guardada bajo esa misma clave, y que dos distintas coincidan por
  azar tiene una probabilidad de 2⁻¹²⁸. Fabricar dos peticiones que coincidan cuesta unas 2⁶⁴ pruebas, y solo sirve
  para que la segunda no se escriba.

**Dónde se guarda.** En el registro, junto a la clave de la transacción (sección 4.2), y en `keys` del estado y del
punto de control (sección 4.5), y se olvida a la vez que la clave. El resto no la lleva: quien se queda atrás del
recorte la encuentra en el punto de control.

**Qué cuesta.** Ninguna petición más al almacén. Un SHA-256 de la petición, una vez por llamada. Unos 30 bytes, con el
nombre del campo, por transacción con clave ajena en el registro, y otros tantos por clave recordada en cada punto de
control: con `key_window` de 10 000 y una clave por commit, unos 300 KB (cálculo, no medida). No se comprimen.

**Qué deja ver.**

- **Con cifrado, nada.** La huella solo existe dentro de objetos sellados. Mide siempre lo mismo y no se comprime, así
  que el tamaño del objeto no dice nada de la petición; que hay una clave ajena sí puede notarse en él.
- **Sin cifrado**, quien lea el bucket ve la huella. No puede invertirla, pero sí **confirmar una suposición** si conoce
  la clave del cliente y la petición tiene pocas posibilidades. Importa cuando la petición lleva algo que no se escribe
  en la base, como una contraseña. La aplicación tiene que dejarlo fuera, o entregar un HMAC hecho con un secreto suyo
  que no esté en el bucket.
- **No lleva ninguna clave derivada de la de cifrado.** Al rotarla, las huellas guardadas dejarían de coincidir y cada
  repetición legítima daría `KeyReused`. Y un secreto guardado en `FORMAT` no protegería de nadie: quien puede leer la
  huella puede leer también el secreto.
- **Ni la huella, ni la petición, ni la clave salen** en errores, en el log ni en `Debug`. `KeyReused` lleva solo la
  posición.
- `KeyReused` y un `Ok` repetido revelan que la clave ya se usó. Si dos clientes pudieran usar la misma, uno sabría del
  otro: que una clave no se repita entre clientes es cosa de la aplicación, por ejemplo poniendo delante quién la manda.

Cómo se valida el texto del cliente y se reduce a 16 bytes se fija en F3.

## 7. Leer

### 7.1 Abrir

1. Leer `FORMAT`.
2. Listar `ckpt/` y tomar el mayor, `C`. Si no hay, `C = 0`, con el estado vacío.
3. `get ckpt/<C>`. Si ya no está, volver a 2.
4. Leer los registros `flushed+1` a `C`, en paralelo. Un resto entre ellos dice que hay otro punto de control más nuevo:
   volver a 2. Un hueco: `Corrupt`. Comprobar la cadena `previous` hasta `digest`.
5. Desde `C+1`, leer y aplicar hasta la primera posición que no está. Un resto: volver a 2.
6. Listar una clave de `log/` detrás de esa posición. Si hay alguna y la posición sigue vacía, falta un registro:
   `Corrupt`.

Volver a 2 tiene que dar un punto de control mayor que el anterior. Si no lo da (repetido con espera unas cuantas
veces), `Corrupt`: hay un resto que nada cubre, o el listado esconde claves. Así, una base cuyo listado no enseña nada
acaba en un error y no en una base vacía, porque `log/<1>` es un resto.

### 7.2 Seguir la cola

Con el estado en `n`, `get log/<n+1>`:

- No está: `n` es el final.
- Registro: comprobar `database`, `lsn`, `requires` y `previous`; aplicarlo.
- Resto: el proceso se quedó atrás. Pasos 2 a 6 de abrir. El estado nuevo tiene que quedar en `n+1` o después: un
  manejador no retrocede.

**Un resto no es un registro vacío**, y un hueco no es un resto: el primero obliga a volver a un punto de control.

### 7.3 Instantáneas

- **Seguida**: el estado que el proceso tenga. Sin peticiones.
- **Al día**: seguir la cola hasta encontrar una posición vacía, con al menos un `get` que haya empezado después de la
  petición. Contiene todo commit confirmado antes de empezar.

Una instantánea es una copia del estado: nombra sus SST y tiene en memoria las filas de los registros `flushed+1` a
`n`. Se lee mezclando las dos cosas, y de cada clave vale la versión mayor.

**Un objeto que falta es `SnapshotTooOld`**, nunca una SST vacía. Solo puede faltar porque un registro posterior lo
retiró, así que al leer la cola siempre hay algo después de `n`. Si no lo hay, el objeto se perdió: `Corrupt`.

## 8. Vaciar, guardar puntos de control y recortar

Lo hace cualquier proceso, en una llamada explícita de mantenimiento. Varios a la vez no se estorban: a lo sumo
trabajan en balde.

### 8.1 Vaciar

Con el estado en `n`: subir como SST las filas de los registros `flushed+1` a `to ≤ n`, cada una con su versión, y
confirmar `Tables { from: flushed, to, … }` por el ciclo de la sección 5. Si al perder una posición `flushed` cambió, o
el objeto subido es candidato (sección 9), se abandona.

### 8.2 Punto de control

Con el estado en `n`: crear `ckpt/<n>` si no existe. Es **almacenado** cuando la respuesta es `200`, o cuando un `get`
lo devuelve y su contenido es igual al propio. Si es distinto, `Corrupt`, y no se recorta nada.

Uno que llega tarde, cuando ya se borró, no hace daño: quien lo cargue encuentra detrás un resto y busca otro.

### 8.3 Recortar

Solo con un punto de control **almacenado** `C`, y en este orden:

1. Para cada LSN `m ≤ flushed(C)` que aún sea un registro: sustituirlo por su resto con `If-Match` del etag leído. Si
   no coincide, otro lo recortó.
2. Borrar los puntos de control anteriores a `C`. **El más nuevo no se borra nunca.**

El orden entre los `m` da igual para la corrección. De menor a mayor, y anotando hasta dónde se llegó, el siguiente
proceso encuentra dónde seguir con una búsqueda por bisección. Dejar los últimos registros sin recortar evita que los
procesos lentos tengan que volver a un punto de control (rendimiento).

Los restos se dejan en todos los drivers, también en `redb`, donde una transacción permitiría borrar sin dejar nada.
Ese segundo mecanismo de recorte solo se plantea después de medir lo que cuestan los restos.

Las tres condiciones son «una vez cierto, siempre cierto»: que haya un punto de control más nuevo, que `flushed` pase
de `m`, que la posición sea un registro. Por eso no importa cuánto se retrase una petición de recorte o de borrado.

## 9. Borrar objetos

**Regla N.** Un registro solo puede nombrar un objeto que esté vivo en el estado anterior, o que subió su propio autor,
no nombró nunca, y no ha salido en ningún `Candidates` desde que lo subió, habiendo leído el autor todos los registros
desde entonces.

- **Retirados.** Un objeto entra en `retired` en la posición `m` en que deja de hacer falta. Sale de la lista al
  aplicar la posición `m + K`, siendo `K` la retención (D11, abierta), y quien aplica ese registro haciendo
  mantenimiento lo borra. Por la regla N, nadie puede volver a nombrarlo. Si el borrado se pierde, lo recoge el punto
  siguiente.
- **Abandonados.** Listar `sst/` y `blob/` hasta los nombres con LSN menor que `n − K`. Los que ni están vivos ni en
  `retired` se confirman en un `Candidates`. **Solo después de ver ese registro en el registro común**, en la posición
  `p`, se borran los que tampoco nombra el estado en `p`: entre el listado y `p` pudo nombrarlos alguien. Si el
  resultado del commit no se sabe, no se borra nada.

Solo se tocan nombres con la forma exacta de la sección 2. Así, una base cuya raíz esté dentro de otra
(`x` y `x/sst`) no pierde nada.

El margen de `K` posiciones no es lo que hace esto correcto: evita que la limpieza obligue una y otra vez a repetir una
subida larga. En una base parada no avanza, y lo abandonado espera.

## 10. Errores

| Error | ¿Se escribió? | ¿Puede escribirse después? | `ErrorKind` de hoy |
|---|---|---|---|
| `Conflict`, `Aborted` | No | No | `Conflict` |
| `InvalidInput` | No | No | `InvalidInput` |
| `Overloaded` | No | No | `Overloaded` |
| `Unavailable` | No | No | falta: `Unconfirmed` abarca también lo que no se sabe |
| `KeyTooOld` | Este intento, no. Uno anterior, no se sabe | No | falta |
| `KeyReused { lsn }` | Este intento, no. En `lsn` está otra petición con la misma clave | No | falta: `InvalidInput` y `Conflict` no lo distinguen |
| `Unknown { lsn, record }` | No se sabe | Solo en `lsn` | `Unconfirmed` |
| `SnapshotTooOld` | — | — | `Conflict` |
| `Corrupt` | No | No | `Corrupt` |

## 11. Lo que detecta y lo que no

- **Un registro borrado desde fuera** en medio se detecta: por la comprobación del paso 6 al abrir, o por la cadena
  `previous` en el primer registro que quede detrás.
- **El último registro borrado desde fuera no se detecta.** La base parece terminar antes, y el siguiente commit ocupa
  su sitio. Tampoco se detecta devolver el bucket entero a una copia anterior. Quien restaure una copia tiene que
  crear una base nueva con otro `database`, o un proceso que siguiera abierto escribiría detrás de un estado que ya no
  existe.
- **Un objeto cambiado** no abre, con cifrado. Sin cifrado, `previous` detecta un registro cambiado si hay otro detrás.

## 12. Coste

| Operación | Peticiones |
|---|---|
| Commit sin disputa | 1 `PUT` |
| Commit que pierde `k` veces | `k+1` `PUT` y `k` `GET` |
| Lectura al día | 1 `GET` que contesta «no está» |
| Abrir | 3 `GET`, 2 listados y un `GET` por registro desde `flushed` |
| Recorte | 1 `GET` y 1 `PUT` por registro, en segundo plano |

Un resto pesa del orden de 100 a 200 bytes con su sello, más lo que cueste su clave (cálculo, no medida).

## 13. El modelo

`crates/s3db/tests/commit_log_model/` describe los procesos, el almacén y la red como una máquina de estados y recorre
**todas** las intercalaciones de escenarios pequeños. No ejecuta código del motor, que aún no existe: comprueba este
protocolo. `cargo test -p s3db --test commit_log_model`.

Usa [`stateright`](https://crates.io/crates/stateright) 0.31 (MIT), dependencia solo de desarrollo. Una búsqueda en
anchura propia serían unas cien líneas, pero habría que darle paralelismo, la reconstrucción de los pasos hasta el
fallo y sus propias pruebas, y es la pieza en la que hay que confiar. `loom` y `shuttle` prueban hilos sobre memoria
compartida, no procesos que mueren y mensajes que se pierden. Añade 26 paquetes a `Cargo.lock` y ninguno a quien use la
biblioteca.

**Cómo se representa la red.** Una petición enviada se queda en camino para siempre: puede llegar en cualquier paso
posterior, también muerto quien la envió, repetirse o no llegar. Una respuesta perdida o tardía es un proceso que no
mira. Todos los borrados y recortes se envían en cuanto se permite, con retención cero, que es el caso peor.

**Escenarios.** Cada uno mira una parte, porque juntas dan demasiados estados.

| Escenario | Procesos | Qué puede pasar | Estados |
|---|---|---|---|
| Carrera | 3 escritores, 1 lector | 1 muerte, 1 plazo agotado | 104 342 |
| Lotes | 2 escritores con 2 transacciones por registro, 1 lector | Igual | 1 227 |
| Recorte | 2 escritores, 1 de mantenimiento, 1 lector | Igual, más vaciado, punto de control y recorte | 531 648 |
| Sustitución | 1 escritor, 1 de mantenimiento, 1 lector | 1 muerte, 2 vaciados, 2 puntos de control | 101 830 |
| Limpieza | 2 escritores, 1 de mantenimiento | 1 muerte, vaciado, recorte, 1 limpieza de abandonados | 45 065 |
| Dos compactadores | 1 escritor, 2 de mantenimiento | 2 vaciados, 1 punto de control, 1 limpieza | 80 243 |
| Claves olvidadas | 2 escritores, 1 de mantenimiento | 1 muerte, 1 plazo agotado, `key_window` de 1 | 64 832 |
| Claves ajenas | 3 escritores: la misma petición en 2, y otra con la misma clave | 1 muerte, 1 plazo agotado, `key_window` de 1 | 4 210 |
| Claves ajenas en lotes | 3 escritores, uno con la petición repetida en su cola | 1 muerte, 1 plazo agotado | 2 822 |
| Claves ajenas y recorte | Los de «Claves ajenas», 1 de mantenimiento | 1 muerte, vaciado, punto de control y recorte, `key_window` de 2 | 91 174 |
| Todo a la vez | 2 escritores, 1 de mantenimiento, 1 lector | 1 de cada cosa | 1 863 481 |

Todo el conjunto, con las variantes rotas, tarda unos 25 s limitado a 4 núcleos, sin optimizar. CI lo ejecuta dos
veces, una por trabajo de `s3db`. Hay además un escenario largo, `everything_together_with_a_longer_session`, marcado
con `#[ignore]`: 18 244 345 estados, 169 s y más de 5 GB de memoria. Pasa, y es para `rtx`.

Los escenarios exigen también que ciertas situaciones ocurran de verdad (enterarse solo por el resto, que limpien un
objeto antes de nombrarlo, una instantánea demasiado vieja, una clave ajena que se aplica dos veces fuera de la
ventana…): si dejaran de alcanzarse, la prueba falla.

**Qué comprueba en cada estado:**

| Garantía | Invariante |
|---|---|
| G1 | Quien abre la base ahora encuentra todo lo confirmado, en la posición que se dijo; con una clave ajena, esa misma petición, la llevara quien la llevara |
| G2 | Lo que se dio por fallido no está ni llega a estar; lo desconocido, solo en su posición; nada, dos veces, salvo una clave ajena a más de `key_window` posiciones; `KeyReused`, solo si en esa posición hay otra petición con la misma clave |
| G3 | Lo que se lee al abrir es la lista de registros, en orden de posición |
| G4 | Cada proceso lee un prefijo entero o un error que se resuelve avanzando; nadie retrocede; quien está al final lo ve todo |
| G5 | Lo escrito de cada sesión es un principio de ella, en orden; una petición ajena puede haberla escrito otro antes |
| G6 | Ninguna posición cambia de registro |
| Aislamiento | Una transacción que leyó va justo detrás de la versión que leyó |
| 4.5 | Dos puntos de control de la misma posición son iguales |

**Variantes rotas.** Cada una quita una regla, y su prueba exige que el modelo encuentre el fallo:

| Sin esta regla | Falla |
|---|---|
| Creación condicional (R1) | G6 |
| Un plazo agotado no es un fallo (5.2) | G2 |
| Lo desconocido no cambia de posición (5.4) | G2 |
| Revalidar al perder (5.1) | Aislamiento |
| Validar el lote contra sí mismo (5.1) | Aislamiento |
| Un fallo termina la sesión (6.2) | G5 |
| Rechazar claves de idempotencia viejas (6.3) | G2 |
| Buscar otra vez la clave ajena al perder (5.1) | G2 |
| Recordar una clave ajena durante toda la ventana (6.3) | G2 |
| Buscar la clave ajena también en el lote (5.1) | G2 |
| No contestar por una del mismo lote antes de que se escriba (6.3) | G1 |
| Otra petición con la misma clave es un error (6.3) | G1 |
| La huella es de la petición, no de lo que se escribe (6.4) | G2 |
| El punto de control guarda las claves ajenas (4.5) | G2 |
| Dejar un resto en vez de borrar (D8) | G1 y G4 |
| El resto guarda el `id` (4.3) | G2 |
| Recortar solo con el punto de control almacenado (8.3) | G1 |
| Recortar solo hasta `flushed` (8.3) | G1 |
| Un resto no es un registro vacío (7.2) | G4 |
| Un objeto que falta es un error (7.3) | G4 |
| Confirmar los candidatos antes de borrar (9) | G1 |
| No borrar lo que se nombró entre el listado y el commit (9) | G1 |
| Olvidar lo subido al quedarse atrás (5.3) | G1 |
| Un vaciado sustituye aquello de lo que partió (4.4) | G1 |

**Lo que no cubre.** El modelo prueba estos escenarios, no todos: no hay demostración para cualquier número de
procesos o de commits. Además:

- Hay una sola fila, que todas las transacciones escriben. Los rangos, varias tablas y el nivel de instantánea quedan
  para las pruebas de F3.
- No comprueba que se avance: solo que no pase nada malo.
- Un almacén que incumpla R3 a R5, un objeto dañado o borrado desde fuera, y la cadena `previous`.
- La retención `K` mayor que cero y la lista `retired`: con cero, un objeto se puede borrar en cuanto deja de hacer
  falta.
- El resto que no se puede abrir (4.3), `Noop` y la compactación entre niveles.
- Cambiar `key_window` con la base en marcha, y que coincidan las huellas de dos peticiones distintas (6.4).
- Que una clave propia la repita un proceso distinto del que la creó. Las ajenas sí llegan a varios.
- Las subidas de objetos son un solo paso. Una que llega tarde solo deja un objeto que nadie nombra.

## 14. Qué corrige del roadmap

1. **5.5, el resto.** «Unas decenas de bytes» sin más no basta: tiene que guardar el `id` del registro. El caso de
   5.4 «lee la clave» no contaba con encontrarse un resto.
2. **5.4 y 9.2 contra 5.2.** El paso 6 de 5.2 lleva a la posición siguiente todo el lote que perdió, también lo que ya
   se contestó con `Unknown`; 9.2 promete que solo puede estar en su posición. Vale 9.2, y hace falta retirarlo.
3. **5.4, la caducidad de las claves de idempotencia.** «Caducan por distancia en el registro» deja que un reintento
   tardío se aplique dos veces. La clave tiene que llevar el LSN en que se creó, y una vieja se rechaza.
4. **5.5 y 5.6, hasta dónde se recorta.** Un punto de control en `n` no guarda las filas que siguen solo en el
   registro. El límite es `flushed`, y abrir exige leer también los registros entre `flushed` y `n`.
5. **5.7, abrir.** «Hasta la primera posición que no existe» no dice qué hacer ante un resto, ni ante un listado
   incompleto como los de MinIO.
6. **5.2, paso 2.** Validar «contra lo que el registro ha recibido» deja fuera las otras transacciones del lote.
7. **5.1, datos aparte.** Un registro que «solo nombra» sus datos impide validar a los demás sin descargarlos. Lleva
   además el rango de claves por tabla.
8. **7, candidatos.** «Su autor lo ve al leer el registro» falla si esos registros ya se recortaron: quien salta a un
   punto de control tiene que dar por perdido lo que subió.
9. **5.1, claves.** `log/<LSN>` en un solo directorio no aguanta restos permanentes en MinIO; y un nombre solo
   aleatorio en `sst/` no deja distinguir lo abandonado de lo que se está subiendo.
10. **5.6, «función pura del prefijo».** Solo si ninguna opción que afecte al estado vive en la configuración del
    proceso.
11. **2.1, borrados desde fuera.** «Se detecta como hueco» no vale para el último registro.
12. **10, rotación.** Los restos no llevan datos, pero van sellados y son permanentes: al olvidar una clave dejan de
    poder abrirse. De ahí la cabecera en claro de 4.3.
13. **D8, un argumento más a favor de los restos.** La alternativa de comprobar tras cada commit solo protegía al
    escritor. Un lector atrasado también confunde una posición borrada con el final, y se queda ahí sin saberlo.
14. **D8, su coste en local.** La cuenta de 31 millones al año es a un commit por segundo. Con `redb` un
    commit tarda milisegundos, y puede haber cien veces más.
15. **2.2, `files`.** Que `put_cas` sincronice antes de contestar no basta: otro proceso puede leer lo que aún no es
    duradero (R5). Es uno de los motivos por los que el motor nuevo no lo admite.
16. **G3, un índice por operación.** Sobra: con cada clave una vez por transacción, basta el de la transacción.
17. **5.4, dónde se guardan las claves de idempotencia.** «Como fila de una tabla de sistema, creada con la condición de
    no existir» no sirve para olvidarlas por distancia, ni para distinguir una repetición (`Ok`) de otra petición con
    la misma clave (`KeyReused`): las dos serían la misma condición rota. Van en el estado, en `keys`.

## 15. Preguntas para el dueño

1. **`key_window`.** ¿Qué valor inicial? Cuanto mayor, más tarde se puede repetir una transacción y más grande es el
   punto de control. Es también toda la protección de una clave de idempotencia ajena. Se puede cambiar después.
   Conviene decidirlo con la retención (D11).
2. **La petición, como parámetro obligatorio.** Para dar error cuando una clave ajena llega con otro contenido, la
   aplicación tiene que entregar también los bytes de la petición (sección 6.4). ¿Vale esa interfaz? La alternativa,
   resumir lo que se escribe, no le pide nada, pero da un error falso al repetir cualquier petición cuyo resultado
   dependa de lo que se leyó.

Contestadas el 2026-12-29 (sección 1): restos en todos los drivers, `files` fuera del motor nuevo y migrado a `redb`,
claves ajenas admitidas, y error si se repiten con otro contenido.

## 16. Lo que no se ha comprobado

- F0 no ha terminado al escribir esto. El protocolo no depende de sus medidas, pero sí su rendimiento: si R2 cuenta los
  intentos fallidos contra su límite por clave, los que pierden una posición recibirán `429` en vez de `412`. Es
  correcto, y lento.
- R5 en `redb` con varios procesos.
- Los tamaños y costes de la sección 12.
