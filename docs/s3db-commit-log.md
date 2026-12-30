# El registro de commits: especificación

> **Estado: especificación de la fase F1, completada para implementar F2.** El código está en `crates/s3db/src/db/`, y lo
> hecho y lo que falta, en el [plan de F2](s3db-f2-plan.md). Dice qué tiene que hacer el motor de la 0.9.0 en el bucket y en qué orden. Lo elegido
> sin preguntar al dueño está en la [sección 15](#15-preguntas-para-el-dueño). El porqué del diseño y las garantías G1 a
> G6 están en la [parte 2 del roadmap](s3db-fulldb-roadmap.md#parte-2-alcance-ampliado); donde este documento dice otra
> cosa, vale este, y la [sección 14](#14-qué-corrige-del-roadmap) lo recoge.  Un modelo en Rust comprueba el protocolo:
> `crates/s3db/tests/commit_log_model/`. Qué cubre y qué no, en la [sección 13](#13-el-modelo).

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
| D10 | El motor va en un módulo nuevo en la 0.9.0. La API de hoy queda obsoleta y se retira en la 0.10.0 |

Y el 2026-12-29:

- **Restos en todos los drivers** en la primera versión, también en `redb`. Antes de plantear otro mecanismo de recorte
  para `redb`, se mide.
- **El motor nuevo no admite `files`.** Quien use ese driver pasa a `redb` antes de que se retire la API de hoy. No se
  mantiene una segunda implementación de `Collection` para él.
- **Se aceptan claves de idempotencia de los clientes de la aplicación**, con una garantía más débil
  ([sección 6.3](#63-claves-de-idempotencia)). Repetir una con otro contenido, dentro de la ventana, es un error
  ([sección 6.4](#64-la-huella-de-una-petición-ajena)).

D11: 1 000 commits de retención si no se dice otra cosa al crear la base (sección 9). D6 y D7 siguen abiertas. Donde
una de ellas haría falta, el texto deja un parámetro sin valor.

## 2. Claves

```
<raíz>/FORMAT                         se crea una vez; solo se reescribe al borrar la base (sección 9.1) o al acabar de hacerla de una copia (9.2)
<raíz>/log/<16 dígitos>/<4 dígitos>   un registro, o su resto, por posición
<raíz>/ckpt/<20 dígitos>              punto de control tras esa posición
<raíz>/sst/<20 dígitos>-<32 hex>.sst  filas ordenadas, inmutables: las SST y los datos de una transacción grande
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
- **Dentro de los objetos los nombres van sin raíz ni directorio** (`<20 dígitos>-<32 hex>.sst`, con el hex en
  minúsculas). Al descodificar se comprueba que tienen esa forma exacta antes de componer una clave con ellos; si no,
  `Corrupt`. Los de `Candidates` pueden ser además de `blob/`, que no llevan `.sst`: por eso se distinguen.

### 2.1 Ninguna clave queda debajo de otra

MinIO guarda `a/b` aunque exista `a`, y deja una de las dos fuera de los listados
(`Backend::hides_nested_keys`). El esquema lo evita por construcción: cada clave tiene
una profundidad fija, los directorios (`log`, `log/<16 dígitos>`, `ckpt`, `sst`, `blob`) nunca son el nombre de un
objeto, y ningún nombre de objeto se continúa con `/`. No hay texto de quien llama en ninguna clave: los nombres de
tabla y las claves de fila van dentro de los objetos.

Queda lo que haya por encima de la raíz, que es de la aplicación:

- La raíz se valida al abrir: de 1 a 8 partes separadas por `/`, cada una de 1 a 64 caracteres `[A-Za-z0-9_-]`. Sin
  puntos no puede ser la clave de una entrada (`….json`). De la segunda parte en adelante, ninguna puede ser `FORMAT`,
  `log`, `ckpt`, `sst` ni `blob`: con `a/log` por raíz, los objetos de esa base caerían entre los registros de la que
  hubiera en `a`, y el paso 6 de abrir (sección 7.1) la daría por dañada. Una base en `a` y otra en `a/b` sí pueden
  convivir.
- Al crear la base se leen la raíz y cada prefijo suyo. Si alguno es un objeto, `Refused`. No se miran al abrir una que
  ya existe.
- Alguien puede escribir ese objeto después. Por eso **ningún listado decide nada por sí solo** (regla L).

**Regla L.** Un listado solo propone. Que un punto de control sea el más nuevo lo confirma el registro (sección 7.1),
y que un objeto sobre lo confirma un commit (sección 9). Un listado vacío o incompleto puede costar tiempo o acabar en
un error; no puede hacer que una base con datos parezca vacía.

## 3. Qué tiene que dar cada driver

El motor nuevo **no admite `files`**: ese driver solo sirve a la API de hoy, y sus datos pasan a `redb` antes de que
esta se retire ([roadmap, 10](s3db-fulldb-roadmap.md#10-formato-y-migración-desde-080)). Además de estar obsoleto, no
cumple R5 sin trabajo añadido y gasta tres ficheros por cada resto. Abrir o crear una base sobre él tiene que fallar con
`Config`, y el error tiene que nombrar `s3db-local-migrate`, que pasa los datos a `redb`.

Mirar el tipo del backend no basta: `as_any` de un decorador devuelve el decorador. El `get` de `FORMAT` con el que
empiezan abrir y crear lleva una marca local a la tarea, como `before_creating` en `backend.rs`, y `FilesBackend` la
rechaza al verla. No la ve si un decorador ajeno pasa la llamada a otra tarea, y un driver ajeno que incumpla la tabla
no se detecta: el motor no lo puede saber.

| # | Requisito | S3, R2, MinIO | `redb` |
|---|---|---|---|
| R1 | Crear solo si no existe, atómico entre procesos: de dos creaciones simultáneas, una falla | `If-None-Match: *`, también entre escrituras **simultáneas**. Se sondea en la primera escritura, con cuatro escritores a la vez (`s3/conditional_put.rs`), y si gana más de uno no se escribe | Transacción |
| R2 | Sustituir solo si no cambió | `If-Match` en `PUT`, sondeado igual. Solo lo usa el recorte | Transacción |
| R3 | Tras un `Ok`, y tras un «ya existe», cualquier `get` de cualquier proceso ve el objeto entero | Consistencia fuerte de S3 y de R2 por la API S3; nunca a través de un dominio con caché | Sí |
| R4 | `Ok` solo si es duradero | El `200` | Commit con durabilidad inmediata, que es la de por defecto |
| R5 | Lo que devuelve un `get` es duradero | Sí | Sí, leído en `redb` 5.0.1: mientras un commit no está sincronizado, los demás procesos ven el anterior. F2 lo prueba con varios procesos |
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
más nuevo (sección 8.3). `log/` y `FORMAT` no se borran nunca mientras la base existe. Al borrarla entera, `FORMAT` sí
se borra con condición (sección 9.1).

Consecuencias para el código que ya existe:

- **Nada de `log/` se puede borrar con `delete_object_cas`** ni con los borrados que dejan la marca de
  `s3/marker.rs`: `put_cas(…, None)` crea encima de una marca, y la posición volvería a quedar libre.
- **Lecturas con `get_uncached`.** Una caché que recuerde «no existe» para `log/<siguiente>` dejaría al lector parado
  en una base que avanza.
- **El motor no se fía de un `Conflict`, venga de donde venga**: siempre lee la posición (sección 5.1). Recibe un
  `Arc<dyn Backend>` y no puede saber qué decoradores trae. `RetryBackend` reconoce su escritura comparando el cuerpo
  guardado con el enviado, y un registro ya recortado no se parece: contesta `Conflict` a quien sí escribió. Con la
  lectura es correcto, y por eso se admite, aunque no hace falta: el confirmador ya reintenta (sección 5.2).
- **«No se envió» necesita una marca interna.** El error del cortacircuitos es `Unconfirmed`, igual que «no se sabe».
  `ThrottledBackend` lo marca, y **`RetryBackend` tiene que quitar la marca si un intento anterior de la misma llamada
  quedó sin saberse**: hoy devuelve el error del último intento, y ese puede ser el cortacircuitos abierto después de
  un `PUT` que sí llegó. Sin la marca, el motor lo trata como «no se sabe», que es lo seguro. Al revés también: un
  intento que el cortacircuitos no dejó salir no cuenta como uno sin saberse, y el rechazo que venga después es
  definitivo. La marca solo vale en `put_cas`. Un decorador ajeno que repita la llamada por encima de
  `ThrottledBackend` tiene que hacer lo mismo que `RetryBackend`, con ella y con `is_permanent`: devolver el error del
  último intento sin más daría por no escrito lo que sí llegó.
- **Crear en `log/` no busca marcas de borrado.** Un `put_cas(…, None)` que pierde hace hoy un `HEAD` de más en S3. En
  `log/` no las hay nunca. Además, si ese `HEAD` falla con un `4xx`, el `412` que lo provocó se pierde y el error parece
  un rechazo definitivo. F2 lo evita con otra marca local a la tarea; un driver que no la vea sigue siendo correcto,
  salvo por ese error, y más lento.

**El bucket** no puede tener reglas de ciclo de vida que borren objetos, ni otra herramienta que limpie por
antigüedad: borrar un resto vuelve a abrir su posición.

## 4. Qué hay dentro

Todo objeto se sella con `Cipher`, con su propia clave como dato autenticado. Los que no son SST ni `blob` llevan
dentro un mapa MessagePack con nombres de campo, descodificado con `msgpack.rs`, que rechaza los bytes que sobran
detrás. Un campo desconocido es un error (`deny_unknown_fields`: `msgpack.rs` no lo comprueba): quien no entiende un
registro no puede aplicarlo. La codificación exacta está en la [sección 4.6](#46-codificación).

### 4.1 `FORMAT`

| Campo | Tipo | |
|---|---|---|
| `format` | u32 | 1 |
| `database` | 16 bytes | aleatorio; lo repite todo lo demás |
| `root` | texto | la raíz en que se creó |
| `key_window` | u64 | valor inicial: durante cuántas transacciones se recuerda una clave de idempotencia (sección 6.3) |
| `retention` | u64 | valor inicial de `K`: durante cuántas transacciones, como mínimo, se guarda lo sustituido (sección 9) |
| `origin` | opcional | solo en una base hecha de una copia (sección 9.2): el `database` de la copiada, su último LSN y el digest de ese registro |

`key_window` y `retention` son 1 como mínimo.

**`root` tiene que ser la raíz en que se lee**, también en una base borrada; si no, `Corrupt`, y el error dice de cuál es.
Con cifrado una copia en otra raíz no abre, porque la clave del objeto va en el sello. Sin cifrado abría como si fuera
la original: dos registros distintos con el mismo `database`, y un `Unknown` de uno aclarado contra el otro. Solo lo
lleva `FORMAT`, que se lee siempre antes que lo demás. **Lo que impide es usar la copia ahí, no restaurar**: devuelta a
su raíz, en el mismo bucket o en otro, abre como siempre. Para seguir con ella en otra raíz hay
que hacer una base nueva, con otro `database` (sección 9.2).

Con `format` 2 dice otra cosa: que la base se está borrando o se borró (sección 9.1). Con `format` 3 lleva los mismos
campos que con 1, `origin` siempre, y dice que la base se está haciendo de una copia y le falta algo: abrirla da `Refused`.

Crear una base:

1. `get FORMAT`. Si está, usarlo.
2. Si no está, y existe `log/<1>`, hay algo en `ckpt/` o en `log/`, o hay un objeto en `sst/`, **leer `FORMAT` otra vez**: entre las dos
   lecturas, otro proceso pudo crear la base y escribir en ella. Si ahora está, usarlo. Si no, `Corrupt`: como va
   siempre antes que todo lo demás, se ha perdido, y crear otro escondería los datos.
   `log/` se lista (una clave) porque una regla de ciclo de vida por antigüedad o una restauración a medias pueden
   llevarse `FORMAT` y `log/<1>` y dejar registros posteriores; `log/<1>` se sigue pidiendo por su nombre porque un
   almacén puede esconder claves en los listados.
   En `sst/` solo cuentan los nombres con la forma exacta de la sección 2, porque las tablas de `s3db::lsm` pueden estar
   bajo la misma raíz. Uno así no lo deja una creación a medias: se sube para una tabla, y crear la tabla fue un
   registro. Si alguien borra una base a mano, tiene que borrar también `sst/` antes de crear otra en su sitio.
3. Mirar los prefijos de la raíz (sección 2.1) y crearlo si no existe. Si ya existe, o no se sabe, volver a 1, con las
   esperas de la sección 5.7.

Un error pasajero en cualquiera de las lecturas también vuelve a 1. Tras 8 vueltas, `Unconfirmed`. Un error definitivo
del almacén termina en cuanto llega, tal cual, salvo que una creación anterior quedara sin saberse: entonces es
`Unconfirmed`, porque `Refused` diría que no se escribió nada (sección 10), y aún puede llegar. Volver a llamar siempre
vale: o encuentra esa base o crea una.

Abrir sin crear sigue los pasos 1 y 2, con las mismas vueltas, y da `NotFound` si tampoco hay registro, punto de
control ni objeto en `sst/`. Quien espera encontrar una base tiene que usar esa: con la raíz mal escrita, la otra crea
una vacía.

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
| `data` | opcional | si no cabe: nombre de un objeto en formato SST, longitud, longitud y SHA-256 de su pie sellado, y por cada tabla la clave menor, la mayor y el número de filas. Entonces `writes` va vacía |

El **orden** de un dato es `(LSN, índice de su transacción en el registro)`. No hace falta un índice por operación,
porque una transacción escribe cada clave una vez. Esa pareja es también la **versión** de la fila.

Con `data`, los datos se suben antes que el registro, con respuesta `Ok`, y el registro los nombra. El resumen de
claves menor y mayor existe porque los demás escritores necesitan saber qué tocó la transacción para validar las suyas:
si el rango no se cruza con lo que leyeron, siguen; si se cruza, leen el objeto o dan `Conflict`.

Tras aplicar el registro, sus filas no están en memoria: el estado guarda lo que el registro dice del objeto, y quien
las necesita lo lee, como una SST más (sección 7.3).

**Un objeto es de una sola transacción.** Si el nombre ya está vivo, en `retired` o en otra transacción del mismo
registro, el registro es `Corrupt`: no se puede pasar por alto como un cambio, porque sería perder la transacción.

**El SHA-256 es el del pie, no el del objeto.** Una lectura por rangos no puede comprobar un resumen del objeto entero.
El pie lleva el de cada bloque (sección 4.7), así que el registro responde de todo sin descargarlo.

**Cuánto cabe.** Una transacción cuyos `writes` pasan de 64 KiB, contados como se dice abajo, va en `data`. Un registro
se cierra al llegar a 1 MiB o a 1 000 transacciones: la que no cabe, y las que van detrás, esperan al siguiente, sin
adelantarse. La primera entra siempre. Tampoco se mezclan con un cambio (sección 4.4), que también cierra el registro.
El tamaño se cuenta por arriba: claves y valores, 16 bytes por escritura y 16 por transacción. De una con `data` cuenta
el resumen: las dos claves de cada tabla y 32 bytes más, y 256 por el resto. Son parámetros de quien escribe, no del
formato: quien lee admite cualquiera. Un registro no está sujeto a `MAX_OBJECT_BYTES`.

Las escrituras de una tabla que no existe hacen el registro `Corrupt`: pasarlas por alto sería perderlas en silencio.
También una clave de idempotencia que ya está en `keys`, o dos veces en el registro: quien valida (sección 6.3) nunca la
escribe otra vez, y aplicarla sería repetir la transacción.

### 4.3 Resto

Los 16 bytes en claro `s3db remnant 1\n\0`; detrás, sellado: `database`, `lsn` e `id` del registro al que
sustituye, y `digest`, el SHA-256 de los bytes que tenía guardados; y al final, el digest de todo eso (sección 4.6).

- **El `id` es imprescindible.** Un escritor cuyo `PUT` se quedó sin respuesta puede encontrarse ya el resto. Sin el
  `id` no sabe si era suyo, y tanto repetir la transacción como darla por fallida puede estar mal.
- **El `digest` también.** Sin cifrado, un registro cambiado conserva su `id`, y el resto diría que se escribió lo que
  se pidió. Con el `id` propio y otro `digest`, la respuesta es `Unknown` (sección 5.1).
- **La cabecera va en claro** porque un resto es para siempre y las claves de cifrado se rotan y se olvidan. Quien no
  puede abrir un resto sabe al menos que la posición está ocupada y recortada. Lo que no puede saber es de quién era:
  si tenía una transacción pendiente ahí, la respuesta es `Unknown`, nunca un fallo.
- La cabecera se puede falsificar. Quien ve un resto tiene que encontrar un punto de control que cubra esa posición
  (sección 7.2); si no lo hay, `Corrupt`. La excepción es quien encuentra ahí su propio `id`: solo necesita saber que se
  escribió, y sigue con su registro.
- Uno que abre y dice otra `database` u otro `lsn` vale lo mismo que uno que no abre: no se sabe de quién era.

### 4.4 Cambios de mantenimiento

| Cambio | Campos | Vale si | Efecto |
|---|---|---|---|
| `Tables` | `from`, `to`, `remove`, `add` | `from` es el `flushed` actual, `from ≤ to <` su propia posición, todo `remove` es una SST viva y ningún `add` está vivo, tampoco como `data`, ni en `retired` | Las SST `add` entran. Las `remove`, y los objetos `data` de los registros `from+1` a `to`, pasan a retirados en esta posición. `flushed = to`. Una compactación tiene `from = to` |
| `Candidates` | nombres | siempre | De cada nombre **que nada nombra en esta posición**, nadie lo podrá nombrar después |
| `CreateTable` | `name` | el nombre está libre | La tabla recibe el identificador `next_table`, que sube en uno |
| `Options` | `key_window`, `retention` | los dos son 1 o más | Los valores nuevos rigen desde esta posición |
| `Noop` | — | siempre | Ninguno. Ocupa la posición (sección 5.4) |

**Orden dentro de un registro**: primero `edits`, en su orden, y después `txns`. Una transacción puede escribir en una
tabla creada en el mismo registro. F2 no mezcla: cada registro que escribe lleva transacciones o un solo cambio. Quien
aplica admite las dos cosas.

**Tablas.** Una fila las nombra por su identificador, un u32 que empieza en 1 y no se usa dos veces. Quien llama usa el
nombre; si el manejador no lo conoce, sigue la cola una vez, porque pudo crearla otro proceso, y si tampoco está da
`NotFound` antes de poner nada en la cola. Crear una que ya existe es `Ok`, también si otro proceso ganó la carrera. En
F2 no se pueden borrar ni renombrar. Los índices llegan en F5, con su propio cambio. La forma del nombre y el máximo de
tablas los comprueba el autor (sección 4.8), nunca quien aplica: dos versiones con límites distintos tendrían estados
distintos.

El **autor** comprueba que su cambio vale justo antes de cada intento, contra el estado hasta la posición anterior. Si
ya no vale, no lo envía. Como leyó todo lo anterior, en un registro correcto no hay cambios que no valgan; quien
aplica uno así lo pasa por alto, igual en todos los procesos, y avisa en el log.

**Un `Tables` que perdería filas es `Corrupt`**, no uno que no vale. Pasa si la última versión de una fila, con valor,
es de un registro entre `from+1` y `to`, y ninguna SST de `add` la abarca con su rango de claves y su rango de versiones.
Aplicarlo la sacaría de la memoria sin que nada más la nombre. Solo se mira la última versión que hay antes de esa
posición: una sustituida la conservan unos procesos y otros no, y todos tienen que decidir lo mismo. Una fila borrada no
cuenta, porque puede no quedar nada que tapar. Tampoco una que un `data` posterior abarca: pudo escribirla otra vez, y
entonces el vaciado solo tiene la nueva.

**De un `data` se miran los dos extremos de cada tabla**, que son las únicas filas suyas que se conocen sin leerlo. Si
un registro entre `from+1` y `to` lo nombra, cada extremo tiene que estar abarcado, con su versión, por alguna SST de
`add`, salvo que haya una versión posterior en memoria o que otro `data` posterior lo abarque. Sin leerlo no se sabe si
el extremo es un borrado, así que un vaciado tiene que copiar también los borrados.

### 4.5 Estado y punto de control

El **estado** tras el LSN `n` es el resultado de aplicar los registros 1 a `n`. Un punto de control `ckpt/<n>` lo
guarda, sin las filas que aún están solo en el registro:

| Campo | |
|---|---|
| `requires`, `database`, `applied` | `applied = n` |
| `flushed` | `F`: las filas de los registros 1 a `F` están en SST; las de `F+1` en adelante, solo en `log/` |
| `digest` | SHA-256 de los bytes del registro `n`, para seguir la cadena `previous` |
| `next_table`, `tables` | siguiente identificador de tabla; las que hay, con el suyo |
| `sst` | SST vivas con su nivel, tamaño, pie, filas, rango de claves y rango de versiones |
| `retired` | SST y objetos `data` que ya no hacen falta, con la posición en que dejaron de hacerla y el `committed` de esa posición |
| `options` | `key_window` y `retention` vigentes |
| `committed` | cuántas transacciones hay en los registros 1 a `n`, con clave o sin ella |
| `keys`, `keys_since` | claves de idempotencia recordadas, con la posición, el índice y el número (`number`) de su transacción y, si son ajenas, su huella; y la posición desde la que están todas (sección 6.3) |

**`F` y `n` son distintos, y los dos importan.** Un punto de control en `n` no permite recortar hasta `n`, sino hasta
`F`; y quien lo carga tiene que leer además los registros `F+1` a `n`. El propio registro del `Tables` que fija `F` va
después de `F`, así que siempre hay alguno: `F < n`. Vaciar mueve `F`
también cuando no hay filas (sección 8.1): si no, un registro que solo crea tablas no se podría recortar nunca, y abrir
lo leería entero.

No hay punto de control en 0: una base sin registros no tiene nada que guardar.

Es función del prefijo del registro y de nada más: dos procesos que calculen el de `n` obtienen el mismo contenido
(los bytes sellados difieren por el nonce).

Un punto de control dañado se distingue de los demás que no valen por el digest con que acaba (sección 4.6).

### 4.6 Codificación

Estructuras: mapa con los campos en el orden de esta tabla. `bin` es el tipo binario de MessagePack, no una lista de
números (que es lo que hace `serde` con un `Vec<u8>`), y se rechaza la lista. Los de 16 y 32 bytes tienen esa longitud
exacta. Un campo opcional ausente se omite. `[a, b]` es una lista de longitud fija.

| Objeto | Campos |
|---|---|
| `FORMAT` | `format` u32 (1, o 3 mientras se hace de una copia), `database` bin 16, `root` texto, `key_window` u64, `retention` u64, `origin` opcional: `{database bin 16, lsn u64, digest bin 32}` |
| `FORMAT` de una base borrada | `format` u32 (2), `database` bin 16, `root` texto, `end` u64 |
| Cierre del registro | `requires` u32 (2), `database` bin 16, `lsn` u64, `id` bin 16, `previous` bin 32, todo ceros |
| Registro | `requires` u32, `database` bin 16, `lsn` u64, `id` bin 16, `previous` bin 32, `txns`, `edits` |
| Transacción | `key` opcional, `writes`: lista de `[tabla u32, clave bin, valor bin o nil]`, `data` opcional |
| Clave de idempotencia | `{own: {id bin 16, created u64}}` o `{client: {id bin 16, request bin 16}}` |
| `data` | `name` texto, `bytes` u64, `footer` u32, `digest` bin 32, `tables`: lista de `[tabla, menor, mayor, filas u64]` |
| SST | `name` texto, `level` u8, `bytes` u64, `footer` u32, `digest` bin 32, `rows` u64, `min` y `max` `[tabla, clave]`, `oldest` y `newest` `[LSN, índice u32]` |
| Cambio | `{tables: {from, to, remove: [nombre], add: [SST]}}`, `{candidates: {names}}`, `{create_table: {name}}`, `{options: {key_window, retention}}` o el texto `noop` |
| Punto de control | `requires`, `database`, `applied`, `flushed`, `digest` bin 32, `next_table` u32, `tables`: lista de `{id, name}`, `sst`: lista de SST, `retired`: lista de `{name, at u64, committed u64}`, `options: {key_window, retention}`, `committed` u64, `keys_since` u64, `keys`: lista de `{at: [LSN, índice], number u64, key}` |
| Resto, parte sellada | `database` bin 16, `lsn` u64, `id` bin 16, `digest` bin 32 |

**Todo objeto que se sella entero acaba con el SHA-256 de lo que va delante, en claro**: `FORMAT`, también el de una base
borrada, registro, cierre, resto (con su cabecera) y punto de control son `… ‖ sellado ‖ digest`, 32 bytes. Si no
coincide, el objeto está dañado, y se sabe antes de abrirlo: `Corrupt`. Las SST y los `data` tienen otro final (sección
4.7). Hace falta por dos cosas:

- **Sin cifrado nada más lo dice.** A un registro lo comprueba el `previous` del siguiente, pero el último no lo tiene, y a
  `FORMAT`, a un resto y a un punto de control no los nombra nadie. Un byte cambiado en `key_window`, en el nombre de una
  tabla o en el `id` de un resto dejaría un objeto que cumple todas las reglas.
- **Con cifrado, que no abra no prueba nada**: puede estar sellado con una clave que este proceso no tiene. El digest no
  depende de la clave, así que distingue eso de un daño (sección 8.2).

No protege de quien escribe en el bucket a propósito y calcula otro digest. Sin cifrado nada lo hace: también podría
rehacer el registro entero con su cadena. «Los bytes guardados» de un registro, de los que hablan `previous` y los demás
`digest`, son los del objeto entero, con el suyo.

Es fijo: ninguna versión futura lo puede cambiar, porque se mira antes que `requires` y `format`. Las bases que
escribieron versiones de desarrollo de la 0.9 anteriores a esto no lo llevan, y no se abren: `Corrupt`.

- **Orden de las listas**, estricto y sin repetidos: `writes` y `data.tables` por tabla y clave; `tables` por
  identificador; `sst` y `add` por nivel y nombre; `retired` por posición y nombre; `keys` por `at`; `remove` y `names`
  por nombre. Las claves se comparan byte a byte. Quien lee da `Corrupt` si no se cumple.
- **Lo que se dice de una SST** cumple `rows ≥ 1`, `min ≤ max`, `oldest ≤ newest`, el LSN de `oldest` no es 0 y el de
  `newest` no pasa del `to` que la añade. Si no, `Corrupt`: las lecturas descartan una SST por esos rangos sin abrirla, y
  uno mal puesto haría parecer que la fila no existe. En un punto de control, el `to` es su `flushed`.
- **Un punto de control** cumple además lo que da siempre aplicar registros, y si no, `Corrupt`: `applied` es el LSN de su
  clave; `flushed < applied`; las tablas van de 1 a `next_table − 1`, sin huecos ni nombres repetidos; las opciones son 1 o
  más; cada `retired` entró en `applied` o antes, con un `committed` que no pasa del actual, no baja de uno a otro y es el
  mismo en la misma posición, y todavía no le toca salir (sección 9); `keys_since` está entre 1 y `applied + 1`; las
  claves son de posiciones de `keys_since − 1` a `applied`, sin repetir, y sus números, mayores que `committed −
  key_window`, no pasan de `committed`, crecen y cuadran con el índice de cada una. Quien lo escribe lo comprueba antes de
  guardarlo: con él se recortan los registros de los que salió.
- **La última posición que existe es 2⁶⁴ − 2**: siempre hay que poder pedir la siguiente. Un registro o un punto de control
  más allá es `Corrupt`. Solo se llega con uno falsificado.
- **Lo que se dice de un `data`** cumple que hay alguna tabla, que todas existen, y en cada una `filas ≥ 1` y
  `menor ≤ mayor`; la suma de filas cabe en un u64. Si no, `Corrupt`, por lo mismo.
- **«El mismo contenido»** de dos puntos de control (sección 8.2) es que lo que hay dentro del sello, una vez abierto,
  sea igual byte a byte. Por eso importan el orden y que los enteros vayan en su forma más corta, como los escribe
  `rmp-serde`.
- **Qué va en el dato autenticado**: la clave del objeto; en un resto, la clave y `#remnant`; en las SST, sección 4.7.
- **Compresión**: `CompressionStrategy::None` en `FORMAT`, registros y restos; `auto(4096)` en puntos de control y SST.
  La cabecera del sello dice cuál se usó, así que se puede cambiar sin tocar el formato.

**Un formato más nuevo se reconoce antes de descodificar.** Primero se leen solo `requires`, `database`, `lsn`, `id` y
`previous` de un registro (`requires` y `database` de un punto de control, `format` y `database` de `FORMAT`), pasando
por alto lo demás; ninguna versión futura puede cambiarlos de nombre ni de tipo. Si `requires` es mayor que la versión
conocida, `Config`. Solo después se descodifica entero y en estricto. Al revés, un campo nuevo parecería daño. Añadir un
campo obliga a subir `requires`; F2 escribe 1. **El 2 está gastado**, en `requires` y en `format`: solo significa que la
base se borró (sección 9.1), así que el siguiente formato será el 3.

### 4.7 Formato SST

Es el encuadre de `lsm/sstable.rs`, con otras filas. Lo usan las SST y los objetos `data`.

```
bloque i   longitud del sellado (u32, little endian) ‖ sellado(clave#block<i>, filas)
…
pie        sellado(clave#footer, longitud del filtro (u32, little endian) ‖ filtro ‖ índice)
final      longitud del pie sellado (u64, little endian), 8 bytes
           ‖ SHA-256 del pie sellado y de esa longitud, 32 bytes
```

- **El final es para comprobar el objeto por sí solo**, como hace `s3db-inspect verify`: sin cifrado, un filtro cambiado
  diría que no está una fila que sí está. Quien lee una fila no lo mira, porque el registro o el punto de control que
  nombra el objeto le da la longitud del pie y su `digest`, y el pie, los de los bloques.

- **Filas** de un bloque: lista MessagePack de `[tabla u32, clave bin, LSN u64, índice u32, valor bin o nil]`. `nil` es
  un borrado; un valor vacío no lo es.
- **Orden**: por tabla, clave y versión, la versión de mayor a menor. El formato admite varias versiones de una clave,
  que F4 necesita para el historial; F2 escribe una sola, la última hasta `to`. Un lector se queda con la mayor que no
  pase de su instantánea.
- **Índice**: mapa con `format` u32 (1), `database` bin 16, `rows` u64 y `blocks`, lista de `{first: [tabla, clave],
  last: [tabla, clave], offset u64, len u32, digest bin 32}`. `offset` y `len` son los del sellado, sin su longitud
  delante; `digest` es el SHA-256 de esos bytes. Los numera `i` desde 0. Las versiones de una clave pueden seguir en el
  bloque siguiente.
- **Filtro**: el Bloom de `lsm/bloom.rs`, con su marca, sobre la tabla en 4 bytes big endian y la clave detrás. Aquí un
  filtro sin marca es `Corrupt`: ninguna SST de este motor es anterior a ella.
- **Tamaños**, parámetros de quien escribe: un bloque se cierra antes de pasar de 64 KiB, y una fila mayor va sola; una
  SST, antes de pasar de 64 MiB, siempre entre dos claves. Se cuentan claves, valores y 32 bytes por fila: sin ellos,
  muchas filas pequeñas darían un filtro y un objeto muy por encima del límite. Un vaciado puede dar varias. Una SST no
  puede estar vacía.
- **Lo que un lector admite**: un pie de hasta 256 MiB y un bloque de hasta 64 MiB, ya sellados. Más es `Corrupt`, sin
  pedirlo: se leen enteros en memoria, y sin cifrado esos números los puede poner cualquiera.
- **Leer una clave**: `get_range` del pie con `bytes` y `footer`, que da el estado; comprobar su `digest`; mirar el
  filtro; `get_range` del bloque y comprobar el suyo. Los últimos pies y bloques
  se guardan en memoria (sección 7.4). Todo lo que no cuadre, `Corrupt`:
  - En el pie: `database`; `rows`, `min` y `max` iguales a los del registro; los bloques, uno detrás de otro desde el
    principio hasta el pie, y en orden. Un `format` mayor es `Config`, y se mira antes de descodificar el resto.
  - En el bloque: el orden, que empiece y acabe donde dice el índice, y versiones entre `oldest` y `newest`.
  - Un rango que se sale del objeto (`InvalidInput` de `get_range`) también es `Corrupt`: el objeto está cortado.
- **Qué objetos se miran**: los `data` de los registros sin vaciar y las SST que abarcan la clave, de mayor a menor
  `newest`, que en un `data` es la versión de su transacción. Si la fila está también en memoria, solo los más nuevos.
  Se para al encontrar una versión que no sea menor que el `newest` de la siguiente. No importa el nivel.
- Los ocho bytes del final no los usa nadie que lea a partir de un registro, y no se comprueban.
- **Objetos `data`**: el objeto se sube antes de saber su posición, así que LSN e índice van a 0 en todas sus filas, y
  valen los de la transacción que lo nombra. Una SST con un LSN 0 es `Corrupt`, y un `data` con otro que 0, también. No
  entra entero en memoria: se lee como una SST más, y el vaciado copia sus filas ya con su versión. Se comprueba lo mismo
  que en una SST, con estas diferencias:
  - `rows`, `min` y `max` son la suma de filas, la menor de la primera tabla y la mayor de la última.
  - Ninguna clave se repite, tampoco de un bloque al siguiente, y todas están en el rango de su tabla.
  - El vaciado cuenta las filas que lee. Si no son las que dice el registro, `Corrupt`: las que faltan se perderían al
    retirar el objeto.
- **Niveles**: un vaciado añade en el 0, donde los rangos se pueden solapar. Los demás son de F4.

### 4.8 Límites

Se comprueban **al aceptar** una operación, y dan `InvalidInput` sin escribir nada. No se comprueban al leer: así se
pueden subir después sin que una versión anterior tome por daño lo que escribe otra.

| Qué | Límite |
|---|---|
| Nombre de tabla | de 1 a 64 caracteres `[A-Za-z0-9_-]`; distingue mayúsculas |
| Tablas de una base | 4 096 |
| Clave de una fila | de 1 a 1 024 bytes cualesquiera |
| Valor | de 0 bytes a 1 MiB |
| Transacción | 16 MiB sumando claves y valores, con las claves de las condiciones, y 10 000 escrituras y condiciones |
| Transacción sin escrituras | no se admite en F2 |
| Cola de un manejador | 64 MiB y 10 000 transacciones, contando la que está en vuelo. Configurable, no por debajo de 16 MiB |
| Filas sin vaciar | 256 MiB de memoria. Configurable, no por debajo de 16 MiB (sección 5.8) |

Llena la cola, quien llama espera sitio hasta su plazo y entonces recibe `Overloaded`. El sitio se da por orden de
llegada, y lo que está en vuelo ocupa el suyo hasta que se resuelve, aunque quien lo pidió se haya ido. Crear una tabla
cuenta como una transacción. La cola y la espera para llenar
un lote son opciones del proceso, no de la base: no cambian el estado que resulta del registro (sección 4.1).

## 5. Escribir

Cada proceso tiene un confirmador por base, con el estado hasta `n`, el último registro que conoce, y **a lo sumo un
registro en vuelo**, siempre para `n+1`.

### 5.1 El ciclo

```
con las transacciones de la cola, hasta llenar un lote o agotar la espera (5 ms, configurable, desde que llegó la primera):
  1. validar cada una contra el estado en n Y contra las anteriores del mismo lote  (sección 6)
  2. registro R = {id nuevo, lsn n+1, previous, transacciones que valen}; sellarlo y guardar esos bytes
  3. crear log/<n+1> con esos bytes, si no existe
       Ok                  → 6
       ya existe / no se sabe → 4
  4. get log/<n+1>
       no está             → esperar y volver a 3, con LOS MISMOS bytes
       error               → esperar y repetir 4
       los bytes enviados, o resto con id y digest de R → 6
       registro con id de R y otros bytes → aplicar lo guardado; Unknown a cada transacción
       resto con id de R y otro digest → Unknown a cada transacción; sección 5.3
       registro de otro    → 5
       resto de otro       → sección 5.3
  5. aplicar el registro ajeno (n pasa a n+1); retirar del lote lo que diga la sección 5.4;
     volver a 1 con el resto, por delante de lo que llegó después
  6. aplicar R; contestar Ok(n+1, índice) a cada transacción, y Conflict a las que chocaron con otra del lote
```

- **Todo «ya existe» pasa por el paso 4**, también el del primer intento: un proxy o el propio cliente HTTP pueden
  haber repetido la petición, y el conflicto ser con uno mismo.
- **El `get` es tan concluyente como el `PUT`.** Una vez hay algo en `n+1`, eso no cambia salvo para convertirse en su
  resto. Tras un `429` o un `409` conviene preguntar con `get` antes de repetir el `PUT`: en R2 el límite de una
  escritura por segundo y clave no afecta a las lecturas.
- **El `id` de R con otros bytes no es un `Ok`.** Alguien cambió lo guardado y calculó otra vez su digest (sin eso está
  dañado, y no se aplica), y el valor puede no ser el que se pidió; sin cifrado, nada más lo delata. La posición queda resuelta y el siguiente encadena con los bytes guardados. No se
  mira si dice lo mismo. `Unknown` lleva por eso el SHA-256 de los bytes enviados, y `settle` lo compara: con el mismo
  `id` y otros bytes tampoco contesta `true`, ni `false`, porque ninguna de las dos sería cierta.
- **Las filas de un `data` se suben entre el paso 1 y el 2.** La primera transacción que aún no las tiene subidas detiene
  el lote, como la que espera una lectura: las que van delante se envían antes, y las de detrás esperan con ella. Las
  subidas de las que esperan van a la vez, hasta 16, y siguen mientras se envían otros registros. Sus bloques se sellan de
  uno en uno entre todas, dejando paso después de cada uno: si no, serían 16 seguidos. Si una falla, solo falla
  su transacción. Quien se va cancela la suya. Al perder una posición no se repite: vale mientras no salga en un
  `Candidates` (sección 9) ni haya que saltar a un punto de control (sección 5.3), y se comprueba antes de cada intento.
- **El lote se valida contra sí mismo.** Dos transacciones del mismo registro que leyeron la misma fila y la
  escriben chocan igual que si fueran de procesos distintos.
- **A la que choca solo con otra del lote no se le contesta hasta que R está escrito.** La otra puede acabar rechazada, o
  perder la posición cuando quien la pidió ya no espera: el `Conflict` hablaría de una fila que nunca existió. Es la
  misma regla que para las claves repetidas en un lote (sección 6.3). Si R no se escribe, vuelve a la cola, a su sitio.
- **El último registro conocido se fija antes de validar.** Una lectura al día puede avanzar el estado a mitad: validar
  contra uno más nuevo solo lleva a una posición ocupada, y a validar otra vez; al revés se saltaría un commit.
- Al perder se revalida **todo** lo que lee o tiene condición.
- **Validar deja paso a las demás tareas del ejecutor**, cada 4 096 condiciones o filas más o menos: un registro lleva
  hasta mil transacciones con diez mil cada una. Por eso va en dos pasos:
  1. Se decide qué cumple cada una **sin meter a ninguna en R**. Mientras tanto quien llama puede irse, y se le dice con
     razón que no se escribió nada. También puede avanzar el estado, que está previsto en el punto anterior, y puede
     desaparecer el ejecutor: las transacciones siguen al alcance de otro (sección 5.5).
  2. De una vez, sin esperar a nada hasta que `R` sale, se mete en él a las que valen y siguen esperando. **Si una se fue
     entre medias, la primera de detrás que tenga condiciones no tiene ya decisión**, ni las que la siguen: pudo juzgarse
     por lo que aquella iba a escribir. Van en el registro siguiente.
- Lo que ya tiene su respuesta se libera también por partes, y al acabar, o si quien espera se va, en un hilo aparte.
- **La cola es estricta**: nada adelanta a lo que llegó antes, salvo un cambio a los commits que no caben en memoria
  (sección 5.8). El turno se toma antes de buscar las tablas (sección
  4.4): si no, un commit pedido después podría pasar por delante de uno que sigue la cola para encontrar la suya. Si la
  primera transacción espera una lectura (sección 6), las demás esperan con ella, y las que perdieron una posición
  vuelven delante, en su orden.

### 5.2 Qué significa cada respuesta a la creación

| Respuesta | Este intento | Se hace |
|---|---|---|
| `200` | Escrito | Paso 6 |
| `412` | No escrito, pero otro intento pudo serlo | Paso 4 |
| `409`, `429`, `408`, `5xx`, sin respuesta, conexión cortada | No se sabe | Paso 4 y repetir con retardo creciente |
| Otro `4xx`, `501` (`backend::is_permanent`) | No escrito | Si **ningún** intento anterior de estos bytes quedó sin saberse: `Refused`, definitivo, a todo el lote. Si alguno quedó, paso 4 |
| No se llegó a enviar, con la marca de la sección 3 | No escrito | Como la anterior, con `Unavailable` |

Un `503 Slow Down` se trata como «no se sabe», aunque S3 no suela aplicar lo que rechaza así: cuesta un `get`.
Todo error que no lleve una de las dos marcas es «no se sabe».

### 5.3 Quedarse atrás del recorte

El confirmador encuentra en `n+1` el resto de otro, o uno que no abre. Los registros que se saltó ya no existen.

Las transacciones de `R` vuelven a la cola antes de leer nada: ya no hay nada suyo en camino, y si su plazo se acaba
mientras tanto es `Unavailable`, no `Unknown`. Las de un resto que no abre reciben `Unknown` y no vuelven (sección 5.6).
Después se sigue la cola del registro, como para buscar una tabla (sección 4.4), y hasta entonces no se envía nada. Si
el almacén no contesta en 8 intentos, la primera de la cola recibe `Unavailable` y se prueba con la siguiente. Un error
definitivo (`Corrupt` si ningún punto de control cubre el resto) es para todas las que esperan.

1. `R` no se escribió ni se escribirá: la posición está ocupada.
2. Carga el punto de control más nuevo (sección 7.1), que está en `n+1` o después.
3. **Olvida todo objeto que hubiera subido y no nombrado.** Pudo ser candidato en un registro que ya no puede leer. Los
   vuelve a subir con otro nombre.
   Un vaciado no se repite: el punto de control cubre `n+1`, así que su `from` ya no vale (sección 8.1).
4. Las transacciones con clave de idempotencia se buscan en `keys`.
5. Las que solo escriben a ciegas siguen. Las que leyeron o tienen condición: si leyeron claves sueltas, vale comparar
   la versión que vieron con la de ahora; si leyeron un rango, `Conflict`.

### 5.4 Cuando quien llama no espera más

Al agotarse su plazo:

- Si su transacción estaba en la cola: `Unavailable`, definitivo. Se retira. También si estuvo en un registro que perdió
  su posición y espera al siguiente: aquel ya no puede escribirse. Está en vuelo desde que se envía el primer `PUT`.
- Si va en el registro en vuelo: `Unknown { lsn, record, digest }`, con el LSN `n+1`, el `id` y el SHA-256 de los bytes
  enviados. Si aún se está sellando, no hay `digest`: espera a que lo haya, que es cosa de CPU y no del almacén. El
  confirmador sigue con el ciclo. Si pierde `n+1`, **esa transacción no pasa a la posición siguiente**: se retira del
  lote.

Sin esa retirada, a alguien a quien se dijo «puede estar en 7 o en ningún sitio» le aparecería la escritura en la 9, y
ya podría haberla repetido.

`Unknown` se puede aclarar después, desde cualquier proceso, leyendo `log/<lsn>`: si tiene ese `id` y ese `digest`
(registro o resto), se escribió; si tiene el `id` y otro `digest`, alguien lo cambió, y sigue en `Unknown` para siempre;
si tiene otro `id`, no se escribió ni se escribirá; si no hay nada, aún puede llegar. Quien necesite
cerrarlo confirma un `Noop`: al ocupar la posición, la pregunta queda contestada.

Eso es `settle`: `true` o `false`, para siempre. Para ocupar la posición, el proceso que pregunta tiene que haber
llegado a `lsn − 1`. Si la cola termina antes, `Corrupt`: quien lo
intentó había leído hasta ahí. No es ese caso que el confirmador del propio manejador ocupe `lsn` mientras se pregunta:
entonces se vuelve a mirar. Un resto que no se puede abrir deja la respuesta en `Unknown`. `lsn`, `record` y `digest`
tienen que poder guardarse y volver a construirse, o no se podría preguntar desde otro proceso.

**Todo lo demás que impida contestar es otra vez el mismo `Unknown`**, con la causa en el texto: el plazo, un almacén que
falla o que rechaza la lectura, un objeto dañado, un registro de una versión más nueva por delante, un registro que se tenía y ya no está. `Refused` o
`Unavailable` serían de la pregunta, y quien los recibiera los leería como «no se escribió» (sección 10). De quién es el
registro de `lsn` se puede decir aunque no se pueda aplicar: basta con abrirlo. Tampoco si falta uno anterior: se vuelve
a seguir la cola solo mientras avance, y si no avanza se contesta con el `id`.

**Si pregunta el manejador que lo envió**, y la posición sigue en duda, no la ocupa con un `Noop`: vuelve a mandar los
mismos bytes (sección 5.6). El commit acaba escrito, salvo que otro llegue antes, y la respuesta es `true`.

**Soltar el futuro de un commit** es dejar de esperar sin leer la respuesta: en la cola, se retira; en vuelo, sigue su
curso y no pasa a otra posición. El confirmador corre en su propia tarea, así que nadie se lo lleva por delante.

### 5.5 Muerte del proceso

No hay nada que recuperar. Un `PUT` en vuelo llega o no; si llega, es un commit válido en su posición. El proceso nuevo
abre la base (sección 7.1) y sigue. Los objetos subidos y no nombrados los recoge la sección 9.

Soltar el último manejador es lo mismo: ya nadie espera, así que el confirmador acaba la petición que tenga en marcha y
para. La tarea solo existe mientras alguien espera, en el ejecutor de quien la hizo falta.

**Si ese ejecutor se apaga, sigue otro.** La tarea se destruye, y con ella sus peticiones y sus subidas. Las transacciones
que no iban en ningún registro vuelven a la cola, a su sitio, y el registro en vuelo queda en duda con quienes esperan por
él. Se avisa a todas las llamadas que esperan, y la primera de un ejecutor que siga vivo arranca otra tarea, que empieza
por el paso 4. Solo fallan las del propio ejecutor apagado, que ya no pueden esperar, y a ninguna se le dice «no se
escribió» de algo guardado. Si no espera nadie, la siguiente llamada arranca la tarea, y lo que retenían los que se fueron
se suelta sin esperar a ella.

**Las filas de quien se va se sueltan en el momento**, aunque nadie vuelva a mover el ejecutor de la tarea: son hasta 16 MiB
por transacción. Al irse la última llamada se destruye el trabajo de la tarea, con sus subidas, si no lo está ejecutando
nadie. Con un registro en camino no, porque esa petición sigue su curso; pero mientras lo está, las filas de un objeto
aparte solo harían falta para otro intento, y sin quien espere no lo hay: la llamada que se va se las lleva.

Si la tarea muere por un pánico, nadie la repite, porque volvería a pasar: quien espera recibe `Unknown` si su transacción
estaba en vuelo, con `lsn`, `record` y `digest`, y `Unavailable` si no. El manejador sigue valiendo: la siguiente llamada arranca otra
tarea, y la posición que quedó en duda sigue en duda.

**Un ejecutor vivo también puede dejar de avanzar**: uno de un solo hilo, en cuanto vuelve su `block_on`. Su tarea ni
termina ni falla, y retendría los commits de los demás. Por eso cada llamada que espera vigila la tarea si es de otro
ejecutor: la despierta, y si en 250 ms no se ha ejecutado, la **releva**. Quien releva:

1. Le quita el trabajo con la cola bloqueada, y solo si nadie lo está ejecutando en ese momento. Así nunca hay dos
   tareas enviando. El trabajo se destruye, y con él sus esperas y sus peticiones, que son del otro ejecutor.
2. Devuelve a la cola, en su orden, las transacciones que no iban en ningún registro. Las subidas de objetos sin acabar
   se vuelven a empezar, con otro nombre. Las que acabaron valen, aunque la tarea no llegara a enterarse.
3. Arranca otra tarea en su propio ejecutor. Si había un registro en vuelo, queda en duda **con quienes esperan por
   él**, y la tarea empieza por el paso 4 con los mismos bytes: a cada uno se le dice lo que pasó de verdad.

La petición del otro ejecutor aún puede llegar. Es el mismo caso que una sin respuesta: lleva los mismos bytes a la misma
posición. Relevar por error a un ejecutor que solo estaba ocupado cuesta repetir peticiones, y nada más. Que
se haya despertado a la tarea vale para todas las llamadas, así que las de plazo corto también acaban relevándola.

**La paciencia se dobla con cada relevo**, de 250 ms a 2 s, y vuelve a 250 ms en cuanto se decide una posición. Con una
fija, dos ejecutores que se retrasan por turnos se quitarían la tarea sin fin, y cada uno empezaría de nuevo lo que el otro
tenía a medias, subidas grandes incluidas. A una tarea que aún no se ha ejecutado ni una vez se le da el doble: no tiene
nada hecho, y quien la releva empieza igual que ella.

**La tarea se va de su ejecutor en cuanto nadie espera en él** y sí en otro. Con un `block_on` por llamada, ese ejecutor
se para justo al recibir la respuesta, y los demás tardarían medio segundo en notarlo con cada commit. La tarea lo mira
entre un registro y otro, y antes de enviar uno si acaba de contestar a alguien: devuelve a la cola lo que tenga, deja el
puesto libre y avisa, como al apagarse un ejecutor. No se va con una subida en marcha, porque habría que empezarla de
nuevo; si resulta que el ejecutor se para, queda el relevo. Tampoco si nunca esperó nadie en él: la arrancó una llamada que
cambió de ejecutor, y la volvería a arrancar sin haber avanzado.

**Ninguna llamada entra en pánico por su ejecutor.** Las que lo necesitan lo comprueban al empezar, y fuera de uno
devuelven `InvalidInput` sin haber hecho nada, igual que en uno sin temporizadores. Tokio no dice si un
ejecutor se apagó: mirar un temporizador de uno apagado es un pánico, y eso puede pasar con un `block_on` de otro hilo. Por eso cada llamada tiene en su ejecutor una tarea que no
acaba nunca, y mira si se la han destruido: tokio destruye las tareas antes de parar los temporizadores. Lo apagado a
mitad de una consulta sí llega a ser un pánico, que se recoge, y solo cuenta como apagado si esa tarea ya no está;
cualquier otro sigue su curso. Se devuelve `Unconfirmed`, o `Unavailable` en un commit que no se envió. Si un ejecutor
tiene temporizadores solo se sabe creando uno: el pánico se recoge, y se prueba una vez por hilo y ejecutor.

**Lo que deja en memoria quien se va no depende de su ejecutor.** Con un registro en vuelo, las filas y las condiciones de
cada commit quedan al alcance de quien lo pidió, que las libera al irse. Sin registro en vuelo, el último en irse
destruye lo que la tarea tenía a medias. Si quedan otros esperando y la tarea aún tiene algo de quien se fue, un hilo lo
mira cada 250 ms, y si nadie conduce la tarea la destruye: lo de los demás vuelve a la cola, y sigue en cuanto alguno se
ejecute.

No se usa un hilo propio del manejador: con él, los plazos, las esperas y las peticiones de una llamada irían por otro
reloj y otro ejecutor que los de quien llama.

Por lo mismo, nadie espera sin límite a otra llamada. La lectura de un pie se comparte, y si la de turno no ha acabado en
250 ms, **una** de las que esperan lo lee también, y las demás pasan a esperarla a ella. Con un almacén lento son cuatro
lecturas por segundo como mucho, no una por cada una que espera.

### 5.6 Cuándo deja de insistir el confirmador

El ciclo no puede ser infinito, y tampoco puede dar por fallido lo que no sabe. Con `R` enviado y sin resolver, la
posición está **en duda**.

| Qué encuentra en el paso 4 | Las del lote en vuelo | Las de la cola | Después |
|---|---|---|---|
| Un error pasajero | Esperan a su plazo | Esperan a su plazo | Repite, sección 5.7 |
| Un error definitivo (credencial revocada) | `Unknown`, ya | `Refused`: no se enviaron | En duda |
| Nada, y el `PUT` que llevó aquí se rechazó con un error definitivo, tras otro sin saberse | `Unknown`, ya: repetirlo daría lo mismo | `Refused` | En duda |
| Un registro con el `id` de `R` y otros bytes | `Unknown`, ya: puede no decir lo que se pidió (sección 5.1) | Siguen | Resuelto |
| Un objeto dañado o que no abre, y no son los bytes enviados | `Unknown`, ya | `Corrupt` | En duda |
| Un registro de otro `id` con `requires` más nuevo | `Config`, definitivo: la posición es de otro | `Config` | Resuelto, pero no puede seguir |
| Un registro de otro `id`, dañado o que rompe la cadena | `Corrupt`, definitivo, por lo mismo | `Corrupt` | Igual |
| Un resto dañado o que no abre, o con el `id` de `R` y otro `digest` | `Unknown`, ya | Siguen por la sección 5.3 | Resuelto |

«Un error definitivo» es también el que dice que no hay permiso, venga con la clase que venga: a las de la cola les
llega como `Refused`, o `Config` o `Corrupt` si es eso. El `previous` del siguiente es siempre el resumen de los bytes
**guardados**, también si no son los enviados.

Seguir la cola para encontrar una tabla (sección 4.4) ocurre antes de enviar nada: si el almacén no contesta en los 8
intentos de la sección 5.7, es `Unavailable`, nunca `Unknown`. Quien espera por ello retiene la cola, y si se va, deja de
retenerla.

- **En duda, sin nadie esperando, se para.** No sigue pidiendo al almacén por su cuenta. La siguiente llamada que
  necesite el registro (`commit`, vaciado, aclarar un `Unknown`) empieza por el paso 4, con los mismos bytes. Una lectura
  al día solo mira la posición, que es el final si está vacía: no envía nada. Nunca se propone otro registro para una posición en duda: habría que reconocer dos `id`.
- **Los errores no se quedan pegados al manejador.** Cada llamada vuelve a leer, y si el almacén ya contesta, sigue. Las
  lecturas sobre la instantánea que ya se tiene funcionan mientras tanto.
- Una transacción a la que se contestó `Unknown` no pasa a otra posición, sea cual sea el motivo (sección 5.4).

### 5.7 Esperas

Retardo aleatorio entre 0 y un máximo que empieza en 50 ms y se dobla hasta 3,2 s (`full_jitter_backoff`, con el
exponente limitado a 6; `cas_backoff` se queda en 1,3 s, poco para un almacén que limita el ritmo). Se aplica a:

- **El confirmador**, entre intentos sobre la misma posición. El primer `get` tras un `PUT` sin respuesta va sin espera.
  No hay número máximo: lo acota el plazo de quien espera. Al ganar o perder la posición, vuelve a empezar.
- **Leer una posición o listar `log/`**, al abrir y al seguir la cola: 8 intentos, y `Unconfirmed`.
- **Leer o crear `FORMAT`** (sección 4.1): 8 vueltas, como mucho.
- **Volver al paso 2 al abrir** (sección 7.1): 8 listados seguidos sin un punto de control mayor. Con uno mayor no se
  espera y la cuenta vuelve a empezar: quien recorta más deprisa de lo que otro abre no ha dañado nada.
- **Guardar un punto de control** (sección 8.2) **o recortar un registro** (sección 8.3): 8 intentos, y `Unconfirmed`.
- **Subir una SST o un objeto `data`**: 5 intentos, cada uno **con otro nombre**. Uno sin respuesta puede llegar tarde;
  no lo nombra nadie y es un abandonado más (sección 9). Agotados, `Unavailable`.

Perder una posición no espera: algún otro ha avanzado.

**Una petición tiene un límite**: 5 minutos, más lo que tarde su cuerpo a 16 KiB/s. Pasado, es una sin respuesta. Los
drivers de la biblioteca acaban antes por su cuenta; es para uno que no conteste nunca, que retendría para siempre los
commits siguientes del manejador. No es el plazo de quien llama: cortar la subida en cada plazo la empezaría de nuevo
cada vez, y en una red lenta no acabaría.

### 5.8 Cuando no caben más filas sin vaciar

Las filas que solo están en el registro ocupan memoria en todos los manejadores (sección 7.3), y nadie vacía por su
cuenta. Sin un límite, quien escribe más deprisa de lo que alguien vacía acaba con la memoria de todos los procesos.

**Un registro solo se envía si sus filas caben**, con las que ya hay sin vaciar, en el límite del proceso. Se mira al
llenar cada lote, con el final del registro ya fijado, y otra vez tras perder una posición. De ahí sale la cota: quien
ocupa `n+1` conocía todo hasta `n`, así que lo que hay en el registro sin vaciar no pasa nunca del mayor de los límites
de quienes escriben, por muchos que sean. Una reserva al entrar en la cola no lo daría: cada proceso sumaría la suya.

**Lo que se cuenta** es lo que el manejador tiene en memoria, no lo que dice el registro:

- De cada versión de una fila, clave, valor y 232 bytes, que es lo medido con filas pequeñas. También las que solo están
  por una instantánea y las que el vaciado aún no ha soltado: ocupan lo mismo. Al soltar una instantánea mientras queda otra
  anterior al último vaciado no se busca qué filas sobran, porque obliga a recorrerlas todas: se hace si alguien espera
  sitio.
- De cada `data`, 1 MiB, su pie, las claves de su resumen y 128 bytes por tabla. Antes de subirlo no se sabe lo que ocupará
  el pie, y se cuenta lo más que puede ser: así la cota vale también con ellos. Sus filas no están en memoria, pero el vaciado necesita un
  bloque de cada uno a la vez (sección 8.1), que puede ser un valor de 1 MiB. Su tamaño guardado no sirve: va comprimido.
- Una transacción cuenta como 16 MiB como mucho, el menor límite que se admite. Así cualquiera cabe tras un vaciado, y
  ninguna se queda esperando algo imposible.

Si la primera de la cola no cabe:

- Espera, y las de detrás con ella, también las que cabrían: si no, una grande podría no entrar nunca. En su plazo recibe
  `Overloaded`, definitivo: no se ha enviado nada.
- **Los cambios de la sección 4.4 la adelantan**, también si la cola está llena: vaciar, crear una tabla y el `Noop` que
  aclara un `Unknown`. Vaciar es lo que ella espera, y los otros no añaden filas. Solo entonces: el resto del tiempo
  guardan su turno.
- **El confirmador sigue la cola del registro**, al momento y luego con las esperas de la sección 5.7, mientras alguien
  espere. Pudo vaciar otro proceso, y un manejador que solo confirma no se enteraría nunca. Los cambios que la adelantan
  no lo interrumpen, y va a la vez que ellos: si empezara de nuevo con cada uno, podría no acabar. Un error definitivo al
  leerla es para todas las que esperan. Si el vaciado es del propio manejador, o se suelta una instantánea, sigue sin
  esperar a eso.

**Lo que escribieron otros se aplica siempre**, aunque pase del límite propio: no se puede rechazar lo que está en el
registro, y dejar de leer sería no ver commits confirmados. Un proceso que solo lee no espera a nada, y lo acota el límite
de quienes escriben. Si ellos tienen uno mayor, uno con uno menor no confirma hasta que alguien vacíe. Por eso conviene que
todos tengan el mismo.

**No se vacía solo.** Lo haría cada proceso a la vez, cuando menos memoria queda, y todos menos uno en balde; y dejaría
SST que aún nada junta (F4). Una base que nadie mantiene deja de admitir escrituras, sin perder nada, y el error lo dice.

## 6. Validar

El estado conoce, para cada clave, la versión de su última escritura. **Tras un vaciado eso no está en memoria**: hay
que leerlo de las SST, y la lectura puede tardar y fallar.

- Se hace antes de construir `R`, nunca con `R` en vuelo. La cola es estricta, así que las de detrás esperan.
- Lo leído vale para `n`; al aplicar cada registro posterior se corrige con sus escrituras. Revalidar no lee otra vez,
  **salvo si `flushed` ha cambiado**: las filas de los registros que se vaciaron entre medias ya no están en memoria, y
  lo leído antes no las tenía. Darlo por bueno pasaría por alto un commit confirmado. **También si desde entonces se ha
  aplicado un `data` que abarca la clave**: puede haberla escrito, y sus filas no están en memoria. Una compactación no
  obliga a leer.
- Las que van delante de la primera que tiene que leer se envían antes, como en la sección 6.1. Se lee para todas las
  que esperan en el lote, en tandas de transacciones enteras con hasta 10 000 condiciones, y en cada tanda cada bloque una
  sola vez. Con más a la vez, lo que se busca no tendría límite en memoria ni dejaría paso a otras tareas. Si algo falla,
  solo se insiste con lo que necesita la primera: el error de otra le llegará cuando sea su turno.
- Una SST que falta porque la limpieza la borró (sección 7.3) no es un error: el estado ya ha avanzado, y se valida
  contra él.
- Un error pasajero se repite (sección 5.7) hasta el plazo: `Unavailable`. Uno definitivo es `Refused`, y una SST dañada
  o que falta, `Corrupt`. Los tres son definitivos, porque la transacción no se ha enviado, y solo afectan a ella.
- Una condición sobre un objeto `data` de otra transacción aún sin vaciar se comprueba igual, leyéndolo.

### 6.1 Conflictos

Para una transacción con instantánea `s` que iría en la posición `p`:

- **Condición** (crear si no existe, sustituir la versión `v`): se comprueba contra el estado justo antes de ella. Una
  fila borrada no existe: crear vale, y sustituir la versión del borrado es `Conflict`. Se puede poner sobre una clave
  que la transacción no escribe. Sus propias escrituras no cuentan, y si pone varias, tienen que cumplirse todas.
  **Antes de dar una por rota se sigue la cola una vez**, como para una tabla que no se conoce (sección 4.4): el
  manejador no la sigue por su cuenta, y quien espera a que otro proceso borre una fila recibiría `Conflict` siempre.
  Cuesta un `GET`, que vale para todas las que ya esperaban. Si no se puede leer, el error es el de la lectura. Las que
  van detrás esperan con ella; las que van delante se envían antes.
- **Serializable**: ninguna clave ni rango que leyó lo escribió nadie en `(s, p)`, incluidas las anteriores del lote.
  Leer una clave ausente cuenta como leerla. Un recorrido cuenta como el rango pedido, no como las filas que dio.
- **Instantánea**: ninguna clave **que escribe habiéndola leído** la escribió nadie en `(s, p)`.
- Una escritura a ciegas no choca nunca.

Una transacción que solo lee no va al registro. Es serializable, en la posición de su instantánea; para que además vea
lo último, tiene que empezar con una lectura al día (sección 7.3).

**Para F3 y F4.** Comprobar qué se escribió en `(s, p)` exige que esas versiones sigan ahí. Una transacción cuya
instantánea `s` queda fuera de la retención (sección 9) recibe `SnapshotTooOld` al confirmar, y la compactación no
puede quitar un borrado ni una versión sustituida en una posición que siga dentro. Quien compacta y no sabe cuántas
transacciones hubo hasta esa posición la cuenta como dentro. En F2 no hay ni lo uno ni lo otro.

### 6.2 Sesiones ordenadas

Dentro de una sesión, las transacciones se validan y se envían en orden. Si una falla, las siguientes reciben
`Aborted`. Si una queda en `Unknown`, las siguientes esperan: siguen si resulta escrita, `Aborted` si no.

### 6.3 Claves de idempotencia

Hay dos clases de clave, con garantías distintas: la **propia**, que crea `s3db`, y la **ajena**, que trae un cliente
de la aplicación (una cabecera HTTP, por ejemplo). Son espacios separados: una ajena nunca coincide con una propia
aunque tengan los mismos 16 bytes. Las dos se recuerdan en `keys` durante el mismo número de transacciones.

La clave propia lleva **el LSN en que se creó**, `c`, además de sus 16 bytes. Quien llama la guarda antes del primer
intento y la repite entera.

Al validar, con el estado hasta `n`:

1. Si está en `keys`: ya se aplicó. `Ok` con aquella posición, sin escribir nada. Si es ajena y su huella no es la
   guardada, `KeyReused`: es otra petición.
2. Si es propia y `c + 1 < keys_since`: `KeyTooOld`. No se escribe, y no se puede saber si un intento anterior lo hizo.
3. Si no: se escribe, con la clave. Con una propia, es seguro que nunca se había aplicado; con una ajena, solo que no
   se ha aplicado desde `keys_since`.

**La ventana se cuenta en transacciones.** `committed` empieza en 0 y suma las de cada registro, tengan clave o no; el
número de una transacción es el que da `committed` al contarla a ella. Tras aplicar un registro se olvidan las claves con
número `≤ committed − key_window`, y `keys_since`, que empieza en 1, pasa a ser la posición siguiente a la de la última
olvidada. Dos consecuencias:

- **Nunca se recuerdan más de `key_window` claves**, ni en memoria ni en un punto de control. Contando posiciones, con
  hasta 1 000 transacciones por registro, podían ser mil veces más de las que pidió quien creó la base.
- **Los registros sin transacciones no gastan ventana**: ni vaciar, ni crear tablas, ni un `Noop` hacen olvidar nada.

La cuenta sale solo del registro, así que todos los procesos olvidan lo mismo en la misma posición, también quien parte
de un punto de control.

Un intento previo solo pudo escribirse en una posición mayor que `c`, así que el paso 2 rechaza siempre que pudo haberse
olvidado, también si `key_window` creció entre medias. Sin él, un reintento que llega tarde se aplicaría por segunda vez
en silencio. De la posición `keys_since − 1` puede quedar alguna clave, la de una transacción posterior del mismo
registro: el paso 1 va antes y la encuentra.

**Clave ajena.** No lleva `c`, porque el cliente la elige sin conocer el registro, así que el paso 2 no se le puede
aplicar: una clave olvidada y una nueva se ven igual. Sea `m` la posición en que se aplicó el primer intento, `w` el
menor `key_window` que haya regido desde `m`, y `t` cuántas transacciones hay entre los dos intentos. Quien llama puede
contar con esto:

- Un intento con `t < w` no se aplica: recibe `Ok` con la posición `m`, o `KeyReused` si pide
  otra cosa. Vale también para
  intentos simultáneos desde varios procesos: compiten por la posición, y el que pierde revalida (sección 5.1) y
  encuentra la clave.
- Más allá, el intento **puede aplicarse otra vez, sin error y sin aviso**: recibe `Ok` con una posición nueva, como si
  fuera la primera vez. Pasa con `t ≥ w` si `key_window` no ha cambiado.
- La distancia son **transacciones de la base, no tiempo ni registros**, y cuentan las de todos los que escriben. La biblioteca no promete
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
control: con `key_window` de 10 000, unos 300 KB como mucho (cálculo, no medida). No se comprimen.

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
2. Listar `ckpt/` y tomar el mayor, `C`. Si no hay, `C = 0`, con el estado vacío. Lo que no tenga la forma exacta de la
   sección 2 no es un punto de control.
3. `get ckpt/<C>`. Si ya no está, volver a 2. Si está dañado (no coincide su digest, no abre, no es válido, o es de otra base o de otra posición),
   se avisa con un `warn` de `tracing` y se sigue con el anterior, y si no hay ninguno, con `C = 0`. No se pierde nada: se
   recorta solo hasta lo que cubre el penúltimo (sección 8.3), y si faltara algo, lo dice un resto. Uno de un formato más
   nuevo no está dañado: `Config`, sin probar otro.
4. Leer los registros `flushed+1` a `C`, en paralelo. Un resto entre ellos dice que hay otro punto de control más nuevo:
   volver a 2. Un hueco: `Corrupt`. Comprobar la cadena `previous` hasta `digest`. Hasta 16 lecturas a la vez.
   Los `data` que nombran entran en el estado sin leerlos, con las mismas comprobaciones que al aplicar (sección 4.2).
5. Desde `C+1`, leer y aplicar hasta la primera posición que no está, o hasta donde baste si otros no paran de escribir
   (sección 7.2). Un resto: volver a 2.
6. Listar `log/` detrás de lo aplicado, de 16 en 16 claves, hasta dar con alguna de la forma exacta de la sección 2. Si
   la hay, seguir leyendo hasta la última de esas 16: existía al listar, así que si se encuentra una posición vacía
   antes, falta un registro: `Corrupt`. Se hace una vez, y basta: lo que se escriba después no es de quien abre. Lo que
   no tenga esa forma no cuenta: quien va a borrar la base deja ahí un momento un objeto para comprobar el listado
   (sección 9.1), y puede morirse antes de quitarlo. **Si se pasó por alto un punto de control dañado, el final no puede quedar antes que él**: su
   clave dice que ahí hubo un registro. Si queda antes, `Corrupt`.

7. Si se acaba en 0, sin punto de control ni registros, listar `sst/`. Si hay algún objeto con la forma exacta de la
   sección 2, repetir los pasos 2 a 6: alguien pudo escribir entre tanto. Si se vuelve a acabar en 0, `Corrupt`: se
   subió para una tabla, y crearla fue un registro, así que el registro entero se ha perdido.
8. **Leer `FORMAT` otra vez, siempre**, también si lo anterior acabó en `Corrupt`. Si dice que la base se borra, ya no
   está, o es de otra base, la borraron entre tanto (sección 9.1), y es `Refused`: lo que faltaba no era el final del
   registro ni un daño. Vale porque `FORMAT` lo dice antes de que se borre nada, y es lo último en irse.

Volver a 2 tiene que dar un punto de control que no se haya probado ya, mayor que el que dio con un resto, y **si se vuelve por un resto en `m`, con
`flushed ≥ m`**: los que no llegan se descartan sin leer sus registros. Si no lo da en 8 vueltas (sección 5.7),
`Corrupt`: hay un resto que nada cubre, el listado esconde claves, o los que lo cubrían están dañados. El estado no cambia hasta tenerlo todo leído y
comprobado. Si un `C` que ya no está no era necesario para ningún resto, y no hay otro mayor, se sigue desde `C = 0`: si
faltara algo, lo diría un resto. Así, una base cuyo listado no enseña nada acaba en un error y
no en una base vacía, porque `log/<1>` es un resto.

Quien acaba de crear la base, con un `Ok` a su `FORMAT`, no lee nada: nadie pudo escribir antes. Si su creación quedó
sin saberse y luego se la encontró, un error definitivo al leer el registro es `Unconfirmed`, como en la sección 4.1.

### 7.2 Seguir la cola

Con el estado en `n`, `get log/<n+1>`:

- No está: `n` es el final.
- Registro: comprobar `database`, `lsn`, `requires` y `previous`; aplicarlo.
- Resto: el proceso se quedó atrás. Pasos 2 a 6 de abrir. El estado nuevo tiene que quedar en `n+1` o después: un
  manejador no retrocede. Se busca solo entre los puntos de control posteriores a `n`. Las instantáneas que ya se tienen
  no cambian: sus filas siguen en memoria. Si mientras tanto otra llamada del mismo manejador ha llegado más allá de
  `flushed`, lo leído se descarta y se sigue desde donde esté. Y si ya ha pasado de `n+1`, no se busca ningún punto de
  control: puede no haber otro posterior, y no hace falta. **Lo subido y no nombrado se olvida aquí**, no solo en
  la sección 5.3: también salta quien lee al día o vacía.

**Se leen varios registros a la vez, y se aplican de uno en uno y en orden.** Se empieza con una lectura, porque lo normal
es que no haya nada nuevo, y cada vez que estaban todos se pide el doble, hasta 16. Son también los que hay como mucho en
memoria sin aplicar, de poco más de 1 MiB cada uno: las llamadas simultáneas de un manejador se reparten los 15 de más, y
la que no consigue ninguno sigue de uno en uno, sin esperar. Lo que conteste una posición solo cuenta cuando le toca: lo que haya
detrás de una vacía, o el error al leerlo, no existe para quien lee. **Mientras se aplican no queda ninguna petición en
curso**: nadie la haría avanzar mientras se espera a otra cosa del almacén, y podría tener el último permiso que esa
necesita. Tras saltar a un punto de control, o tras un listado (sección 7.1, paso 6), lo leído antes se descarta y se pide
otra vez.

**No se sigue a quien no para de escribir.** Si otros confirman más deprisa de lo que se lee, la posición vacía no llega
nunca, y abrir, leer al día, vaciar o guardar un punto de control no acabarían. Tras 16 registros se busca una posición
vacía por delante, pidiéndola por su nombre: cada vez el doble de lejos, desde 64, hasta que una no está, y después por
bisección hasta que quedan 64 entre la última ocupada y la primera vacía. Las posiciones se ocupan en orden, así que en
ese momento, posterior al principio de la llamada, no había nada detrás: quien lee hasta ella tiene todo lo confirmado
antes de la llamada. Ahí se para, o antes si encuentra otra vacía. Lee 64 registros de más como mucho, sin contar los
que se escriban mientras se busca.

Un listado al empezar diría hasta dónde en una petición, pero solo propone (regla L): si el almacén esconde claves, la
lectura se quedaría corta y no enseñaría un commit confirmado, sin que nadie se enterase. Una posición vacía sí lo prueba
(R3), y cuesta unas `2·log2` de lo que falta, entre 64.

**Un resto no es un registro vacío**, y un hueco no es un resto: el primero obliga a volver a un punto de control.

**En F2 nadie sigue la cola en segundo plano.** El estado de un manejador avanza cuando confirma, cuando lee al día, y
con el mantenimiento o al aclarar un `Unknown`. Un seguimiento continuo llegará con `subscribe` (F6).

### 7.3 Instantáneas

- **Seguida**: el estado que el proceso tenga. Sin peticiones.
- **Al día**: seguir la cola hasta una posición que se vio vacía con un `get` que empezó después de la petición. Contiene
  todo commit confirmado antes de empezar, y acaba aunque otros no paren de escribir (sección 7.2).

Una instantánea es una copia del estado: nombra sus SST y los `data` de los registros `flushed+1` a `n`, y tiene en
memoria las demás filas de esos registros. Se lee mezclándolo todo, y de cada clave vale la versión mayor: una fila en
memoria no basta si un `data` posterior la abarca.

**Un objeto que falta es un error**, nunca una SST vacía. Para saber cuál, se sigue la cola **después** de ver que
falta, y se mira el estado nuevo:

- Ya no está entre los vivos ni en `retired`: lo borró la limpieza. `SnapshotTooOld`.
- Sigue ahí: nadie podía borrarlo. `Corrupt`.

No basta con que el registro haya avanzado: una base con escrituras avanza siempre, y un objeto perdido parecería una
lectura atrasada que conviene repetir. En F2 no se borra ningún objeto, así que siempre es `Corrupt`. «Falta» es
`NotFound` de `get_range`; cualquier otro error es de la lectura.

### 7.4 Bloques en memoria

Un manejador guarda en memoria los últimos bloques que leyó al buscar filas, para `get` y para las condiciones, y los pies
de sus objetos, hasta 32 MiB entre todos si `Options::with_max_block_cache_bytes` no dice otra cosa; con 0 no guarda ninguno. Es
una opción del proceso, porque no cambia lo que se lee. Al llenarse sale el que lleva más tiempo sin usarse. Se cuenta lo que ocupan ya
descodificados. Cada manejador tiene los suyos, y sus clones los comparten.

- **Solo entra un bloque ya comprobado** (sección 4.7), y se busca por el nombre del objeto, el `digest` de su pie, la
  versión que se da a sus filas si es un `data`, su `oldest` y su `newest`, y su número. Esos dos no los dice el objeto:
  si un punto de control le da otros, el bloque se vuelve a comprobar. Un objeto no cambia bajo su nombre, así que un
  bloque guardado no caduca. Lo que falla no se guarda: se vuelve a pedir cada vez.
- **Los pies cuentan en el mismo límite.** Hay uno por SST, con unos 10 a 20 bits de filtro por fila y una entrada por
  bloque: sin límite crecen con la base. Se usan antes que cualquier bloque suyo, así que salen los últimos. Si los que
  hacen falta una y otra vez no caben, cada lectura los vuelve a pedir: es el momento de subir el límite. Uno que no cabe, o con límite 0,
  lo comparten los que lo esperan a la vez, y un vaciado lo conserva mientras copia su objeto.
- **Una lectura pide los pies de 16 en 16, y hasta 16 MiB cada vez**, empezando por los objetos más nuevos, y solo pasa a
  los siguientes si aún le falta alguna fila. Más pies a la vez serían memoria sin límite.
- **Qué filas valen lo sigue diciendo el estado**, que decide en qué objetos se mira. Un bloque de un objeto que el estado
  ya no nombra solo lo puede leer una instantánea que aún lo nombra.
- **Una lectura puede acertar aunque el objeto ya no esté, o esté dañado.** Se admite: lo que da es lo que el registro
  nombra, comprobado cuando se leyó, y nunca una fila de menos. Lo mismo vale para una condición: la decisión es la
  correcta, porque depende de la versión de la fila y no de que el objeto siga ahí. A cambio, el daño se descubre más
  tarde, al leer un bloque que no está en memoria o desde otro manejador. Leer filas nunca fue una forma de comprobar el
  almacén: una fila en memoria no pide nada. Igual con una instantánea atrasada: puede acertar
  donde sin esto sería `SnapshotTooOld`.
- **Vaciar no los usa ni los llena.** Copia un `data` entero y lo retira, así que lo lee siempre del almacén: si falta o
  está dañado tiene que decirlo antes. Guardar un punto de control, recortar y aclarar un `Unknown` no leen filas.
- Dos lecturas a la vez del mismo bloque que no está lo piden las dos.

## 8. Vaciar, guardar puntos de control y recortar

Lo hace cualquier proceso, en una llamada explícita de mantenimiento. Varios a la vez no se estorban: a lo sumo
trabajan en balde.

### 8.1 Vaciar

Primero se sigue la cola: un proceso que solo vacía no se enteraría nunca de lo que escriben los demás. Con el estado
en `n`: subir como SST las filas de los registros `flushed+1` a `to ≤ n`, cada una con su versión, y
confirmar `Tables { from: flushed, to, … }` por el ciclo de la sección 5. Si al perder una posición `flushed` cambió, o
el objeto subido es candidato (sección 9), se abandona.

Se sube fuera del confirmador, que solo recibe el cambio ya preparado y comprueba si vale antes de cada intento.

**Sin filas que vaciar también se confirma**, con `add` vacío y sin subir nada, si algún registro posterior a `flushed`
es de otra clase que `Tables`: así `flushed` pasa de él y se puede recortar. Si solo hay `Tables`, no se escribe: cada
vaciado deja el suyo por detrás de `to`, y contarlo haría que un mantenimiento periódico escribiera un registro cada vez
en una base parada.

De cada fila sube la última versión hasta `to`, borrados incluidos: pueden tapar una fila de otra SST.

Las filas en memoria y las de los `data` se recorren a la vez, en orden, y de cada clave vale la versión mayor. De cada
`data` se tiene en memoria un bloque como poco, y más mientras entre todos no pasen de 64 MiB. Si falta uno que el estado
al día ya no nombra, otro proceso lo vació hace mucho: se abandona, como cuando `flushed` cambió.

El nombre se apunta **antes** de enviar la subida, para no perderse un `Candidates` que se aplique mientras tanto. El
plazo de quien llama cubre las dos cosas, subir y confirmar. Mientras nadie vacíe, las filas de los registros se acumulan
en memoria, hasta el límite de la sección 5.8, y abrir los lee todos.

### 8.2 Punto de control

Primero se sigue la cola, como al vaciar. Con el estado en `n`: crear `ckpt/<n>` si no existe. Es **almacenado** cuando la
respuesta es `200`, o cuando un `get` lo devuelve y su contenido es igual al propio. Si es distinto, `Corrupt`, y no se
recorta nada; `Config` si su `requires` es mayor. Con `n = 0` no se guarda nada.

Ante cualquier otra respuesta se pregunta con `get`, y si no está se repite con los mismos bytes (sección 5.7). No lleva
plazo: no confirma nada, y se puede soltar a medias. Ningún error suyo dice si quedó almacenado, ni importa.

Uno que llega tarde, cuando ya se borró, no hace daño: quien lo cargue encuentra detrás un resto y busca otro.

**Si el de `n` está dañado, se sustituye**, con `If-Match` del etag leído. En una base parada no hay otra posición donde
guardar uno, y mientras tanto solo quedaría el penúltimo. Dañado es solo que su digest no coincida (sección 4.6): eso lo
prueba sin abrirlo, y nadie pierde nada, porque nadie puede leerlo. Todo lo demás se deja como está:

- Uno entero que no abre: puede estar sellado con otra clave. `Corrupt`.
- Uno entero que dice otra cosa, o que es de otra base o de otra posición: o miente él o miente el registro, y es lo único
  que queda para averiguarlo. `Corrupt`. Con otro registro más, el siguiente se guarda en su posición.
- Uno de un formato más nuevo: `Config`.
- Uno dañado, si `FORMAT` ya no es el de esta base: puede ser de la que se creó después. `Corrupt`, o `Refused` si se borró.

Una sustitución que llega tarde encuentra otro etag y no escribe nada.

**Con el registro recortado tiene que haber dos** desde los que se pueda abrir (sección 8.3), y de una posición solo
puede haber uno. Si nadie escribe y el otro está dañado o se perdió, no habría forma de recuperar el segundo. Por eso, si
el de `n` ya estaba, o se acaba de sustituir, y `log/<1>` es un resto:

1. Buscar, de los listados antes de `n` y del último al primero, uno que abra y cuyo registro `flushed+1` no sea un resto.
   Uno de un formato más nuevo vale: quien lo entienda puede abrir con él.
2. Si hay alguno, no hay nada que hacer: mantener una base parada no escribe nada.
3. Si no, confirmar un `Noop` en `n+1`, salvo que la posición ya esté ocupada, y guardar un punto de control otra vez, una
   sola. El que no valía no se toca: lo borra el siguiente recorte.

Si el de `n` es nuevo no se mira: la base no está parada, y el siguiente ya da el segundo. Varios procesos a la vez
piden la misma posición, así que añaden un registro entre todos.

### 8.3 Recortar

**Se conservan dos puntos de control, y se recorta solo hasta lo que cubre el más viejo.** Así uno dañado o perdido no
deja la base sin abrir: el otro y el registro lo tienen todo. A cambio, los registros de un vaciado no se recortan hasta
que hay otro punto de control detrás del primero que lo cubre; en un mantenimiento periódico, en la vuelta siguiente.

Solo con un punto de control **almacenado** `C`, y en este orden. En la práctica, el último que este manejador creó,
comparó con el suyo o cargó, al abrir o al quedarse atrás; sin ninguno, o si su `flushed` es 0, no se hace nada.

**`C` se vuelve a leer antes de empezar**, y tiene que decir lo mismo que entonces: va a ser lo único que tenga lo que
dicen los registros, y el manejador pudo verlo hace semanas. Si es otro, `Corrupt`. Si ya no está, alguien guardó uno
posterior: se busca y se carga ese, como en la sección 7.1, y se recorta con él. Si no lo hay, `Corrupt`, y no se toca
ningún registro.

**Después se busca `P`, el anterior a `C`**, en el listado: el mayor antes de `C` desde el que se pueda abrir la base. Uno
dañado no cuenta y se sigue con el anterior a él. `P` tiene que ser del registro que hay en su posición, según su
`digest`, y no puede tener más vaciado que `C`; si no, `Corrupt`. Sin `P`, o si su registro es ya un resto, porque otro
recortó más allá con otros más nuevos, no se hace nada.

**Antes de destruir nada se miran las SST que nombra `C`**, si queda algún registro por recortar. Es lo último que tiene
sus filas además del registro, y nada impide que alguien las borre desde fuera, por ejemplo una regla de ciclo de vida
del bucket. Si alguna falta o está dañada, `Corrupt` con su clave, y no se toca nada:

- **Las que tienen filas de los registros que se van a recortar** (`oldest` no pasa del último y `newest` llega al
  primero): se lee el pie del almacén, no el que esté en memoria, y se comprueba como al leer una fila, con su `digest`,
  que da el registro. Después se leen **todos sus bloques**, tampoco de la memoria (sección 7.4), y se comprueba el `digest`
  de cada uno. Un bloque dañado con el pie intacto son filas que después no estarían en ningún otro sitio. No se abren ni
  se descodifican: los bytes son los que subió quien tenía las filas. Van en partes de 4 MiB, o de un bloque si es mayor,
  y de 4 SST a la vez, así que la memoria no depende de su tamaño.
- **Las demás**, cuyos registros ya no existen, solo tienen que estar, según un listado de `sst/`; la que no salga se
  comprueba por su nombre, porque algunos almacenes esconden claves. Recortar no empeora lo que les pase, pero si una se
  ha borrado, lo que la borró puede ir a por las otras, y entonces el registro es lo que salva sus filas.

Así cada SST se lee entera una vez, cuando se recortan sus registros, que también hay que leer enteros para sustituirlos. El
coste no crece con la base, salvo un listado por cada 1 000 objetos, y no hace falta recordar qué se comprobó. Para no
repetirlo con las de la vez anterior, antes se busca el primer registro que no es ya un resto: la bisección de abajo
puede dar una posición de hasta 16 antes.
Las reglas de ciclo de vida no se pueden consultar: `Backend` no las da.

1. Para cada LSN `m ≤ flushed(P)` que aún sea un registro: sustituirlo por su resto con `If-Match` del etag leído. Si
   no coincide, se vuelve a leer: tiene que ser ya un resto. Si es un registro o no hay nada, `Corrupt`, y se para.
   Antes de sustituirlo hay que abrirlo, para sacar su `id`: uno que no abre, o que es de otro sitio, también para.
   Sin respuesta, se lee: si sigue la misma versión se repite con los mismos bytes (sección 5.7), y si es otra,
   `Corrupt`. Un «no coincide» con la misma versión delante es también una sin respuesta: S3 contesta así (`409
   ConditionalRequestConflict`) a dos peticiones que se solapan, de dos que recortan o de una repetida.
2. Borrar los puntos de control anteriores a `P`. **Los dos más nuevos que se pueden leer no se borran nunca.**

El orden entre los `m` da igual para la corrección. Se recorta de menor a mayor, en tandas de 16 a la vez, sin empezar
una hasta que la anterior son todo restos. Un manejador recuerda hasta dónde sabe que todo son restos. El siguiente
proceso encuentra dónde seguir con una búsqueda por bisección y retrocede 16, porque la última tanda pudo quedar a
medias. Una petición muy atrasada puede dejar un resto suelto más allá; en el peor caso queda algún registro sin
recortar, que solo ocupa sitio. Recortar no lleva plazo y se puede soltar a medias: no confirma nada, y ningún error suyo
dice cuántos quedaron recortados. Dejar los últimos registros sin recortar evita que los procesos lentos tengan que
volver a un punto de control (rendimiento); F2 no los deja.

**Los objetos `data` no los toca el recorte.** Los de los registros recortados están en `retired` desde el vaciado. Los
de los registros `flushed+1` en adelante los nombran solo esos registros, que por eso no se recortan: el punto de control
no los lleva.

Los restos se dejan en todos los drivers, también en `redb`, donde una transacción permitiría borrar sin dejar nada.
Ese segundo mecanismo de recorte solo se plantea después de medir lo que cuestan los restos.

Las tres condiciones son «una vez cierto, siempre cierto»: que haya dos puntos de control más nuevos, que `flushed` pase
de `m` en los dos, que la posición sea un registro. Por eso no importa cuánto se retrase una petición de recorte o de borrado.

## 9. Borrar objetos

**Regla N.** Un registro solo puede nombrar un objeto que esté vivo en el estado anterior, o que subió su propio autor,
no nombró nunca, y no ha salido en ningún `Candidates` desde que lo subió, habiendo leído el autor todos los registros
desde entonces.

El estado no guarda los candidatos. Los apunta cada escritor mientras lee registros, y solo si tiene subidas sin
nombrar; quien salta a un punto de control no los ha visto, y por eso las olvida (sección 5.3). **F2 aplica `Candidates`
y cumple la regla N, pero no escribe ninguno ni borra objetos**: eso es F4.

**La retención `K` se cuenta en transacciones y en posiciones, y tienen que pasar las dos.** Tras aplicar la posición `n`,
una posición `m` está fuera si `n − m ≥ K` y `committed(n) − committed(m) ≥ K`; si no, dentro. Quien pide mil commits los
tiene siempre: vaciar, crear tablas y un `Noop` ocupan posición y no son commits, así que contar solo posiciones
guardaba menos. Contar solo transacciones tampoco basta: un registro lleva hasta 1 000, y uno solo dejaría sin tiempo a
quien está leyendo. A cambio, con registros llenos se conserva más de lo pedido, hasta `K` posiciones.

- **Retirados.** Un objeto entra en `retired` en la posición `m` en que deja de hacer falta. Sale de la lista al
  aplicar la primera posición para la que `m` queda fuera de la retención, y quien aplica ese registro haciendo
  mantenimiento lo borra. Por la regla N, nadie puede volver a nombrarlo. Si el borrado se pierde, lo recoge el punto
  siguiente.
- **Abandonados.** Listar `sst/` y `blob/` hasta los nombres con LSN menor que `n − K`. Los que ni están vivos ni en
  `retired` se confirman en un `Candidates`. **Solo después de ver ese registro en el registro común**, en la posición
  `p`, se borran los que tampoco nombra el estado en `p`: entre el listado y `p` pudo nombrarlos alguien. Si el
  resultado del commit no se sabe, no se borra nada. Que un objeto esté abandonado no quiere decir que la base esté
  vacía: solo se sube con la tabla ya en el registro, y por eso crear y abrir lo toman por señal de que hubo uno
  (secciones 4.1 y 7.1).

Quien abre desde el más viejo de los dos puntos de control que se conservan (sección 8.3) pasa por estados que nombran
objetos ya borrados, pero no los lee: aplicar los registros que siguen llega al estado del final, que no los nombra.

Solo se tocan nombres con la forma exacta de la sección 2. Así, una base cuya raíz esté dentro de otra
(`x` y `x/sst`) no pierde nada.

El margen de `K` posiciones no es lo que hace esto correcto: evita que la limpieza obligue una y otra vez a repetir una
subida larga. En una base parada no avanza, y lo abandonado espera.

### 9.1 Borrar una base entera

`Database::destroy(backend, cipher, raíz, id)` cierra el registro para siempre, y `destroy_leaving_nothing`, con los
mismos parámetros, no deja nada. Son las únicas llamadas que borran una base. El `id` es el campo `database` de `FORMAT`
y tiene que darlo quien llama: así ni una raíz mal escrita ni otra base que esté ahora en ese sitio se toman por la que
se quería borrar. Si no coincide, `InvalidInput`, sin tocar nada y sin decir cuál es el bueno.

**El orden es lo que da las garantías.** Nada se borra hasta el paso 4.

1. **Leer `FORMAT`.** Si ya dice que la base se borra, seguir en el 4. Si no está, lo que confirma el `id` es el
   registro: se leen todos los objetos de `log/` con nombre de registro (registros, restos y cierres) y los puntos de
   control. Todos tienen que abrir en su sitio y decir ese mismo `database`; con uno que no, `Corrupt` sin tocar nada
   (`NotFound` si no hay nada en absoluto). Con `log/` vacío lo dicen los puntos de control y las SST, que llevan el
   mismo campo, estas en su pie: entonces tienen que abrir y coincidir **todos**, porque pueden ser restos de dos bases que
   estuvieron ahí una tras otra. Un objeto de `blob/` no lo dice, así que ahí es `Corrupt`. `id_at` responde igual.
2. **Cerrar el registro.** Poner un cierre en la primera posición libre, con creación condicional, como cualquier
   commit. A partir de ahí nadie que conozca el registro hasta esa posición puede confirmar nada: pierde la posición,
   lee el cierre y recibe `Refused`. Lo confirmado antes va delante del cierre, y se borra con lo demás.
3. **Marcar `FORMAT`**, con `If-Match`: `format` 2, `database`, `root` y `end`, la posición del cierre. Nadie abre ya la base ni
   crea otra ahí (`Refused`). Si no estaba, se crea así, con `If-None-Match`: lo que queda no deja de tener dueño en
   ningún momento.
4. **Borrar** lo que haya en `ckpt/`, `sst/` y `blob/`, solo los nombres con la forma exacta de la sección 2.
5. Según la llamada:
   - `destroy`: poner un cierre en cada posición que esté libre hasta `end`, sustituir cada registro por su resto, como
     en la sección 8.3, y volver a mirar que no falte ninguna antes de contestar `Ok`. Los cierres y `FORMAT` se quedan
     para siempre.
   - `destroy_leaving_nothing`: borrar el registro de menor a mayor, **por su nombre** y no por un listado;
     volver a listar los cuatro directorios por si algo llegó tarde; y borrar `FORMAT`, lo último, con condición.

**El cierre** es un objeto de `log/` con los campos comunes a todo registro y ninguno más, y `requires` 2. Una versión
que no lo conozca se para en él con `Config`, así que tampoco escribe detrás. Su `previous` es siempre ceros y no se
comprueba: leer antes el registro anterior haría que quien escribe sin parar ganara siempre la carrera.

**Al perder la posición no se prueba la siguiente**: se salta 1, 2, 4… posiciones por delante, y luego se ponen cierres
hacia atrás en las que sigan libres, hasta dar con un registro. Quien escribe llega como mucho hasta el primer cierre.
Si se muere entre medias queda un hueco delante de un cierre: abrir da `Corrupt` (paso 6 de la sección 7.1), y otra
llamada lo cierra. No importa que haya varios cierres, ni que dos llamadas pongan el suyo.

**Dónde acaba el registro** lo dicen los registros y restos que abren como suyos en su posición: primero por su nombre,
y luego el listado de lo que haya detrás. Un cierre no cuenta, porque nadie sigue desde él. Un objeto con nombre de
registro que no abre puede ser uno dañado con otros perdidos delante, o algo ajeno en cualquier posición, y no se
distinguen. A 1 000 posiciones o menos del último cuenta como registro, y se cierran también los huecos que tenga
delante. Más lejos no, para no poner un cierre en cada posición hasta él, pero se pone uno justo detrás: si era un
registro, quien lo leyó tampoco sigue. `destroy_leaving_nothing` lo borra con lo demás; `destroy` lo deja. Un punto de
control posterior cuenta igual: en su posición hubo un registro, y puede ser lo único que quede para saberlo. También
una SST, por la posición de su nombre: quien la subió había leído hasta ahí. Si se perdieron registros posteriores a todo lo
que queda, nada dice que los hubo, y un manejador que los leyó no encuentra el cierre.

**Qué ve quien mira a medias.** Hasta el paso 3, la base entera, o un error. Desde el 3, siempre `Refused`. Nunca una
base vacía ni con menos filas: `FORMAT` es lo último en irse. Repetir la llamada con el mismo `id` sigue donde se quedó,
también si la anterior fue de otro proceso. Varias a la vez no se estorban: la que ha puesto cierres y encuentra que
`FORMAT` ya no es el de la base, porque otra acabó antes, los quita, también si iba a terminar con un error. Si no,
quedarían en una raíz sin `FORMAT`.

**Quien tiene la base abierta.**

| | `destroy` | `destroy_leaving_nothing` |
|---|---|---|
| Conoce el registro hasta el final | `Refused` siempre | `Refused` hasta que se borra el cierre, el último registro en irse |
| Se quedó atrás | `Refused`: encuentra un registro, un resto o un cierre en cualquier posición | **Puede recibir `Ok` en una posición ya borrada, y ese commit se pierde** |
| `Unknown` pendiente | `settle` contesta bien: su posición tiene su resto, o el de otro, o un cierre | Puede no saberse |

Por eso `destroy_leaving_nothing` es solo para cuando ningún proceso tiene ya la base abierta, y no se puede crear otra
en esa raíz hasta que haya terminado: un `Ok` atrasado de la vieja dejaría en el registro de la nueva algo que no es
suyo, y la dañaría. No hay forma de evitarlo sin dejar ocupadas las posiciones (D8) o sin una petición más en cada
commit. Antes de poner cada cierre y de cada tanda de 1 000 borrados, **también cada vez que se repite la petición**, se
comprueba que `FORMAT` siga siendo el de la base borrada, para que una llamada que se quedó atrás no toque una nueva;
entre esa lectura y la petición queda un margen.

- **Un resto sin punto de control** no siempre es daño: tras no encontrar ninguno la primera vez se lee `FORMAT`, y si
  está marcado es `Refused` y no `Corrupt`.
- **Lo que se estaba subiendo** puede llegar después del paso 4: una SST o un punto de control que nadie nombra. Con
  `destroy`, repetir la llamada lo borra.
- **Una base dañada** se puede borrar: no se aplica ningún registro. Pero dejar un resto exige abrir el registro para
  sacar su `id`, así que con uno dañado `destroy` acaba en `Corrupt`, con la base ya cerrada, y solo
  `destroy_leaving_nothing` termina.
- **Una posición libre** en medio (un registro perdido, un resto borrado desde fuera, o una llamada con
  `destroy_leaving_nothing` que empezó a borrar el registro) recibe un cierre con `destroy`. Las libres se ven en un
  listado de `log/`, y cada una se comprueba por su nombre al ocuparla. Si la que falta es la del cierre, el registro se
  vuelve a cerrar igual que al principio. No basta con mirar algunas, como hace el recorte para saber por dónde seguir.
  Un registro que alguien atrasado escribió ahí después de terminar una llamada puede quedarse sin recortar en la
  siguiente; `destroy_leaving_nothing` lo borra siempre.
- **Lo que el almacén no lista** (MinIO, un objeto en `<raíz>/sst`, o la marca de uno borrado). Antes del paso 2, y en
  cada listado, se pone un objeto al final del directorio y se mira que salga. Si no sale, `Refused`, nombrando lo que
  lo tapa.
- **Sin borrado condicional** (R2, MinIO), en el lugar de `FORMAT` queda la marca de 20 bytes de `s3/marker.rs`, que se
  lee como ausente. Ahí no hace daño: no impide crear otra base. En `log/` nunca se deja una.
- En un bucket con versiones, las antiguas siguen hasta que el almacén las quite.

### 9.2 Hacer una base de una copia

`Database::adopt(backend, cipher, raíz, copia, copiada_de)` hace en `raíz` una base nueva, con otro `database`, con todo lo
que tiene la copia que hay en `copia`, sacada en su día de la base de `copiada_de`. Devuelve su `id`.

**La copia solo se lee, y la base nueva se escribe en otra raíz.** No se le cambia el `id` donde está: cada objeto va
sellado con su clave y lleva el `database`, así que habría que reescribirlos todos, y a medias no sería ni una ni otra. Y no
hay forma de saber si lo que se señala es la copia o la original. Así da igual: a la original no le pasa nada.

**Tres raíces distintas de dos en dos, salvo que la copia esté en la suya**, en otro bucket. `raíz` no puede ser la de la
copia ni `copiada_de`, y si lo es, `InvalidInput`. Un proceso con la original aún abierta escribe en `copiada_de/log/`: si la
nueva estuviera ahí, ocuparía una posición libre de su registro, con un `Ok`, y la dejaría con un hueco. Con otra raíz no
comparten ninguna clave, y los que tuvieran abierta la copia tampoco escriben en la nueva.

Las claves de la copia se leen como si estuvieran en `copiada_de`, que es lo que dicen sus objetos y, con cifrado, lo único
con lo que abren. Si no es de ahí, `Corrupt`.

1. **Leer la copia** como al abrirla (sección 7.1). Queda fijado `n`, el último registro, y `F`, hasta donde está vaciada.
2. **Leer `<raíz>/FORMAT`.** `origin` es `{database, n, digest de n}` de la copia, que son los mismos solo si es la misma base
   hasta el último byte.
   - No está: seguir en el 3.
   - `format` 3 con ese `origin`: lo dejó a medias otra llamada, o lo está haciendo. Seguir en el 5 con su `database`.
   - `format` 1 con ese `origin`: está hecha. Contestar su `id`, que es lo que se pierde con la respuesta.
   - Otra cosa: `Refused`. También si alguien ha escrito en la copia desde que se empezó: la nueva tendría algo de antes y
     algo de después.
3. **Ver que la copia está entera**, antes de escribir nada: que haya algo en cada posición de 1 a `F` (las demás ya se han
   leído) y que se pueda leer el pie de cada SST y cada `data` que nombra. Si no, `Corrupt`.
4. **Crear `FORMAT`** con `format` 3 y un `database` nuevo, si en la raíz se puede crear una base (sección 4.1).
5. **Los objetos con filas**, dos a la vez. Se comprueba el digest de cada bloque y se sella para su sitio nuevo. El nombre
   conserva los 20 dígitos y sus 32 hex son la mitad del SHA-256 del `database` nuevo y el nombre viejo: quien sigue lo
   encuentra, y una petición de otro intento que llegue tarde no cae encima. Si ya está, se comprueba su pie y se sigue con él.
6. **Un resto en cada posición de 1 a `F`**, con el `id` y el digest que tenía el registro, esté recortado en la copia o no.
   Van de 32 en 32, y no se empieza una tanda sin acabar la anterior: quien sigue busca por bisección la última ocupada y
   retrocede 32.
7. **Los registros de `F+1` a `n`**, uno detrás de otro: el mismo `id` y las mismas transacciones, con el `database` nuevo,
   `previous` del registro nuevo y el nombre nuevo de cada `data`. Un `tables` o un `candidates` pasa a `noop`: nombra
   objetos de la copia, y nadie lo aplica otra vez, porque se abre desde un punto de control posterior.
8. Si `F` es mayor que 0, **dos puntos de control**, en `n` y en `n+1`, donde va un registro sin cambios. Son el estado de
   la copia con los nombres nuevos y sin `retired`: lo sustituido no se copia. Con uno solo, perderlo sería perder la base.
9. **Abrirla entera** desde lo que se ha escrito, y entonces reescribir `FORMAT` con `format` 1, con `If-Match`.

- **Todo se crea, nada se reemplaza**, salvo `FORMAT` al final. Al encontrar algo se compara por dentro con lo que se iba a
  escribir y se sigue con lo que hay, que con cifrado tiene otros bytes: su digest es el que vale para lo que va detrás. Así
  varias llamadas a la vez acaban en la misma base, y una petición que llega tarde no cambia nada.
- **Muerte en cualquier petición.** Hasta el paso 9 no la abre nadie. La siguiente llamada con la misma copia sigue. Para
  desistir, `destroy` con el `id` de la mitad que hay (`id_at` lo dice), que vale igual que para una entera.
- **Una llamada que se queda atrás** de otra que acabó puede encontrar la base ya en uso, con registros recortados. Si algo
  no es lo que esperaba, vuelve a mirar `FORMAT`, y si está hecha contesta su `id`. Como mucho deja un punto de control
  viejo, que se borra en el siguiente recorte.
- **`Unknown` de la original.** Contra la nueva, `settle` contesta los de las posiciones hasta `F`, porque el resto lleva el
  mismo `id` y el mismo digest. En las demás el registro tiene ese `id` y otros bytes: sigue sin saberse, y nunca es un `false`.
- **La copia se queda como está**, y sigue siendo la base que era. Se borra con `destroy` si está en su raíz, y si no, con
  las herramientas del almacén.
- **Si a la copia le faltan los últimos registros** no se nota, como al abrir (sección 11).

## 10. Errores

| Error | ¿Se escribió? | ¿Puede escribirse después? | `ErrorKind` de hoy |
|---|---|---|---|
| `Conflict`, `Aborted` | No | No | `Conflict` |
| `InvalidInput` | No | No | `InvalidInput` |
| `Overloaded` | No | No | `Overloaded` |
| `Unavailable` | No | No | `Unavailable`. Solo lo da el motor nuevo: fuera de él, el cortacircuitos abierto sigue siendo `Unconfirmed` |
| `Refused`: el almacén lo rechaza y lo volverá a rechazar, o la base se borró (sección 9.1) | No | No | `Refused` |
| `Config`: base de un formato más nuevo, o sobre `files` | No | No | `Config` |
| `NotFound`: no hay esa base o esa tabla | No | No | `NotFound` |
| `KeyTooOld` | Este intento, no. Uno anterior, no se sabe | No | falta |
| `KeyReused { lsn }` | Este intento, no. En `lsn` está otra petición con la misma clave | No | falta: `InvalidInput` y `Conflict` no lo distinguen |
| `Unknown { lsn, record, digest }` | No se sabe | Solo en `lsn` | `Unconfirmed` |
| `SnapshotTooOld` | — | — | `Conflict` |
| `Corrupt` | No | No | `Corrupt` |

Son `anyhow::Error`, como en el resto de la biblioteca, y se distinguen con `ErrorKind::of`. `Unknown` es además un tipo
que se saca con `downcast_ref`, porque hacen falta sus tres datos; no puede quedar debajo de `ErrorKind::tag`, que lo
taparía. Ningún error lleva claves de fila ni valores.

`flush` es también algo que confirma: un error que no sea `Unknown` dice que ninguna fila se ha movido, aunque queden
objetos subidos que nadie nombra. La tabla es de lo que confirma. En `settle` ningún error dice que no se escribiera:
es `Unknown`, `Corrupt` si el registro no llega hasta esa posición, o `InvalidInput` si es la 0. Leer al día, guardar
un punto de control y abrir dan `Unconfirmed` cuando el almacén no contesta, sin `Unknown` dentro: ahí no hay nada
escrito que aclarar. Lo mismo si su ejecutor se apaga a mitad; fuera de un ejecutor, toda llamada que lo necesita da
`InvalidInput` (sección 5.5).

## 11. Lo que detecta y lo que no

- **Un registro borrado desde fuera** en medio se detecta: por la comprobación del paso 6 al abrir, o por la cadena
  `previous` en el primer registro que quede detrás.
- **El registro entero borrado desde fuera**, con los puntos de control o sin ellos, se detecta si queda algún objeto en
  `sst/` (paso 7 al abrir) o algún punto de control, que necesita registros suyos (paso 4). Sin unos ni otros, la base se
  abre vacía. `s3db-inspect verify` lo cuenta como un hueco, y como `FORMAT` perdido si falta también. `blob/` no se
  mira: aún no se escribe nada ahí.
- **El último registro borrado desde fuera no se detecta**, salvo que un punto de control llegue hasta él: entonces
  abrir da `Corrupt` (paso 4) y `s3db-inspect verify` lo cuenta como un hueco. Sin él, la base parece terminar antes, y
  el siguiente commit ocupa su sitio. Tampoco se detecta devolver el bucket entero a una copia anterior. Un proceso
  que siguiera abierto escribiría detrás de un estado que ya no existe: quien restaure una copia y no sepa que se han
  cerrado todos tiene que hacer una base nueva de ella, con otro `database` y otra raíz (sección 9.2).
- **Una copia en otra raíz del mismo bucket o de otro** se detecta por `FORMAT` (sección 4.1), con cifrado y sin él: no
  se puede abrir, ni borrar con `destroy`, y sí hacer otra base de ella (sección 9.2). `s3db-inspect verify` la cuenta como un fallo de su `FORMAT`. Una copia en la
  misma raíz de otro bucket no se distingue de la original.
- **Un punto de control dañado o borrado desde fuera** no impide abrir mientras quede el otro de los dos que se conservan
  (secciones 7.1 y 8.3), o el registro esté entero. `s3db-inspect verify` cuenta uno dañado
  y, si el registro está recortado, también que solo quede uno desde el que se pueda abrir, o ninguno, aunque el otro lo
  borrara alguien: que cubra lo recortado lo dice el registro `flushed+1`, que no puede ser un resto. Con los
  dos perdidos y el registro recortado, abrir da `Corrupt`.
- **Una SST borrada desde fuera** se detecta al leer una fila que podría tener, y al recortar (sección 8.3), que se niega
  mientras falte. Si sus registros ya se recortaron, sus filas se han perdido: solo están en una copia de seguridad.
  `s3db-inspect verify` lo cuenta sin esperar a eso: busca por su nombre las SST del último punto de control que se puede
  leer y las que nombran los registros de `flushed+1` en adelante, también los objetos `data`. Las retiradas no cuentan.
- **Un objeto cambiado** no abre, con cifrado. Sin cifrado lo delata el digest con que acaba (secciones 4.6 y 4.7), salvo
  que quien lo cambió lo haya calculado otra vez. Aun así, `previous` detecta un registro cambiado si hay otro detrás, y
  los `digest`, una SST o un `data`, mientras el registro o el punto de control que los nombra sea de fiar.

**La rotación de claves de hoy no sirve aquí.** `key_rotation::reencrypt` recorre el bucket entero y vuelve a sellar
cada objeto en su sitio. Eso cambia los bytes de los registros y rompe la cadena `previous`: la base no se podría abrir.
Hasta que F7 rote de otra forma, `reencrypt`, y la reescritura a un formato actual que comparte su recorrido, se niegan
(`Refused`) **antes de escribir nada** si el listado tiene alguna clave con la forma exacta de las de `log/`, `ckpt/`,
`sst/` o `blob/` bajo una raíz válida, o un `<raíz>/FORMAT` que no sea con certeza otra cosa: una colección sin sufijo
puede tener una entrada con ese nombre, y solo se descarta si abre y no lleva el campo `format`. Donde el almacén puede
esconder claves, `FORMAT` y `log/<1>` se piden además por su nombre bajo cada objeto que podría ser una raíz.
`forget_key` se niega si algo sigue sellado con la clave o no se puede leer. Lo que hay detrás de la cabecera de un resto
se abre con su propio dato autenticado (sección 4.6), así que cuenta como cualquier otro objeto; si contara siempre como
ilegible, un bucket con una base recortada no podría olvidar ninguna clave, tampoco una que la base no usó nunca. El error
nombra la base y dice que se conserve la contraseña retirada, porque `reencrypt` no es una salida. Donde el almacén
esconde claves se niega siempre, y remite a `scan_key_usage`: este busca por su nombre las bases cuya raíz es la clave de
un objeto listado, y mira todos sus objetos con listados que empiezan en `log/`, `ckpt/`, `sst/` y `blob/`, que MinIO sí
da. **Una base en `app/main` con un objeto en `app` no se puede encontrar sin saber su raíz**: solo sale al dar
`app/main/` como prefijo. Un objeto en un directorio de la base (`<raíz>/log`, `<raíz>/log/<16 dígitos>`, `ckpt`, `sst`,
`blob`) esconde lo que hay dentro, y ese directorio cuenta como ilegible. En `log/` se pide además por su nombre el primer
registro de cada directorio, porque lo que deja un borrado condicional esconde igual y se lee como ausente; en los otros
tres eso no se detecta. `s3db-inspect rebind` se niega con un objeto de una base, por la misma razón que `reencrypt`.

**Una colección puede tomar los objetos de una base por entradas suyas** si su sufijo es vacío, o puede ser el final de
una de esas claves, y la base está bajo su prefijo. `backup_collection`, `restore_collection` y `migrate_entries` se
niegan entonces con la misma detección, antes de escribir nada: sellar otra vez un registro, aquí o al restaurarlo, rompe
la cadena. La restauración mira el destino y también los nombres que trae la copia, que pudo hacer una versión anterior.
Lo que el almacén esconde no se busca por su nombre: estas operaciones van por el mismo listado y no lo tocan.

**Borrar por prefijo tampoco distingue una base.** Sin `log/` ni `sst/`, y con `FORMAT`, se abriría vacía y sin error.
`delete_prefix` y `MultiIndex::clear` se niegan si hay algún objeto de una base bajo el prefijo, y miran el listado
entero antes de borrar nada. No tienen clave para abrir un `FORMAT` cifrado, así que lo toman siempre por el de una
base. Vuelven a mirar cada página antes de borrarla, porque al borrar un objeto aparece lo que el almacén escondía debajo.
`s3db-inspect rm` se niega con un objeto de una base. Una base entera solo la borra `Database::destroy`, y
`s3db-inspect destroy-database`, que la llama (sección 9.1). Lo que deja `destroy` cuenta como una base para todo lo
anterior.

## 12. Coste

| Operación | Peticiones |
|---|---|
| Commit sin disputa | 1 `PUT` |
| Commit de más de 64 KiB | 1 `PUT` más, antes, que no se repite al perder, salvo al quedarse atrás del recorte |
| Commit que pierde `k` veces | `k+1` `PUT` y `k` `GET` |
| Commit con una condición rota | 1 `GET` que contesta «no está», salvo que choque con otra de su registro |
| Lectura al día | 1 `GET` que contesta «no está», y 1 por registro que falte, con hasta 15 más que contestan «no está» por leer varios a la vez. A partir de 16, unos `2·log2` de los que falten, entre 64, para saber dónde parar |
| Leer una fila vaciada, o de un commit de más de 64 KiB | 1 `GET` del bloque por cada objeto cuyo filtro no la descarta, hasta dar con la última versión; ninguno si el bloque sigue en memoria (sección 7.4). Además, 1 `GET` del pie de cada uno que abarca la clave si no está en memoria |
| Commit con condiciones sobre filas vaciadas | Lo mismo que leerlas, y cada bloque una vez por cada 10 000 condiciones, si no sigue en memoria |
| Vaciar | 1 `GET` que contesta «no está», 1 `PUT` por SST y 1 `PUT`; solo el `GET` si no hay nada que hacer. Por cada `data`, además, 1 `GET` del pie y los de sus bloques, varios por petición |
| Punto de control | 1 `GET` que contesta «no está» y 1 `PUT`; si ya estaba, 1 `GET` más; y si estaba dañado, en total 3 `GET` y 2 `PUT`. Si no era nuevo, 1 `GET` más, y con el registro recortado, 1 listado y otros 2 `GET`, y 2 más por cada uno anterior que no valga |
| Abrir | 4 `GET`, 2 listados y un `GET` por registro desde `flushed`, y los que se piden de más como en la lectura al día. Por cada punto de control dañado, 1 `GET` y 1 listado más. Sin ningún registro, 1 listado más |
| Recorte | 1 `GET` y 1 `PUT` por registro. Además, 1 `GET` de cada uno de los dos puntos de control, 1 del registro del más viejo, 1 listado, 1 borrado si hay anteriores, y como mucho unos 20 `GET` para encontrar dónde seguir y 32 de restos. Si hay algo que recortar, hasta 33 `GET` más para encontrar el primer registro, 1 listado de `sst/` por cada 1 000 objetos y, de cada SST con filas de esos registros, 1 `GET` del pie y 1 por cada 4 MiB: se descarga entera |
| Borrar la base | Unos `2·log2(n)` `GET` para encontrar el final, 2 `GET` y 2 `PUT` para el cierre y `FORMAT`, y, por directorio listado, 1 `PUT` y 1 borrado de más. Con `destroy`, 1 `GET` y 1 `PUT` por registro sin recortar, y dos listados de `log/`. Con `destroy_leaving_nothing`, 1 `GET` y 1 borrado por cada 1 000 posiciones |
| Hacer una base de una copia | Lo de abrir la copia y luego la nueva. Por posición hasta `F`, 1 `GET` y 1 `PUT`; por registro posterior, 1 `GET` y 1 `PUT`, uno tras otro. Por objeto con filas, 2 `GET` del pie, 1 por cada 4 MiB, 1 listado y 1 `PUT`. Además, 1 listado por cada 1 000 registros y unos 10 más |

Un resto pesa del orden de 150 a 250 bytes con su sello, más lo que cueste su clave (cálculo, no medida).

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
| Claves olvidadas | 2 escritores, 1 de mantenimiento | 1 muerte, 1 plazo agotado, `key_window` de 1 | 130 755 |
| Claves ajenas | 3 escritores: la misma petición en 2, y otra con la misma clave | 1 muerte, 1 plazo agotado, `key_window` de 1 | 4 210 |
| Claves ajenas en lotes | 3 escritores, uno con la petición repetida en su cola | 1 muerte, 1 plazo agotado | 2 822 |
| Claves ajenas y recorte | Los de «Claves ajenas», 1 de mantenimiento | 1 muerte, vaciado, punto de control y recorte, `key_window` de 1 | 118 450 |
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
| G2 | Lo que se dio por fallido no está ni llega a estar; lo desconocido, solo en su posición; nada, dos veces, salvo una clave ajena con `key_window` transacciones o más entre medias; `KeyReused`, solo si en esa posición hay otra petición con la misma clave |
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
- Los dos puntos de control que se conservan (8.3). El modelo guarda uno y recorta hasta su `flushed`: recorta más que el
  motor, así que lo que demuestra vale para él. Que uno dañado se pase por alto lo comprueban `tests/db/checkpoint.rs` y
  `tests/db/trim.rs`.
- El resto que no se puede abrir (4.3), `Noop` y la compactación entre niveles.
- Las tablas y sus identificadores, y las paradas de la sección 5.6: que el confirmador espere en duda y siga después.
- Cambiar `key_window` con la base en marcha, y que coincidan las huellas de dos peticiones distintas (6.4).
- Que una clave propia la repita un proceso distinto del que la creó. Las ajenas sí llegan a varios.
- Borrar la base entera (9.1). Lo comprueban las pruebas de `tests/db/destroy_faults.rs`, muriendo en cada petición.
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
18. **5.7, seguir la cola «en segundo plano».** En F2 no hay ninguna tarea que lo haga (sección 7.2).
19. **13, el reparto entre F2 y F4.** El recorte del registro pasa a F2: sin él no se puede probar de verdad al escritor
    que se queda atrás (G6 y sección 5.3). La compactación y el borrado de objetos siguen en F4. La contrapresión por
    filas sin vaciar también se adelanta (sección 5.8).

## 15. Preguntas para el dueño

### Pendiente de confirmar por el dueño

Son las elecciones hechas para poder implementar F2 que se ven desde fuera. Cada una es la opción más fácil de cambiar
después, y todas se pueden cambiar sin coste hasta publicar la 0.9.0. Conviene contestarlas antes de integrar los pasos
S1 y S2 del [plan](s3db-f2-plan.md).

| # | Elección | Por qué, y qué otra cosa se podría hacer |
|---|---|---|
| P1 | El módulo se llama `s3db::db`, y el tipo principal, `Database`. No se reexportan en la raíz | `lsm::Table` sigue existiendo en la 0.9.0 |
| P2 | Claves y valores son bytes, sin capa de tipos | Una capa con `serde` se puede poner encima; quitarla, no |
| P3 | El plazo es un argumento obligatorio de lo que confirma: `commit`, `create_table`, `flush` y `settle` | Un valor por defecto en el manejador esconde cuándo sale `Unknown` |
| P4 | Se añade `ErrorKind::Unavailable`, y `Unknown` se saca con `downcast_ref`. Se puede reconstruir a partir de sus tres datos | Un `enum` propio de resultados sería más explícito, y distinto del resto de la biblioteca |
| P5 | El mantenimiento son tres llamadas: `flush`, `checkpoint` y `trim` | Una sola, `maintain`, se puede añadir encima |
| P6 | Se abre con `Arc<dyn Backend>`, con los decoradores que traiga. Con `files` debajo, `Config` | Exigir el driver desnudo quitaría la caché y las métricas |
| P7 | Los límites de la [sección 4.8](#48-límites): clave de 1 KiB, valor de 1 MiB, transacción de 16 MiB y 10 000 operaciones, 4 096 tablas | Subirlos no rompe a nadie; bajarlos, sí |
| P8 | La cola (64 MiB, 10 000 transacciones) y la espera del lote (5 ms) son opciones del proceso, con esos valores por defecto | Dependen del almacén y del tráfico, y no afectan al formato |
| P9 | `create_table` de una que ya existe es `Ok` | Repetirlo tras un `Unknown` no da un error falso |
| P10 | Una condición «no existe» se cumple sobre una fila borrada | Es lo que hace la API de hoy con una entrada borrada |
| P11 | Al crear una base hay que dar `key_window`; no hay valor por defecto. **La retención, decidida por el dueño: 1 000 commits si no se da otra**, con `NewDatabase::with_retention` | Ver la pregunta siguiente |
| P12 | `reencrypt` se niega en un bucket con una base del motor nuevo, hasta F7 | Saltarse sus objetos dejaría creer que la rotación terminó |
| P13 | El recorte del registro se adelanta de F4 a F2 | Dejarlo en F4 deja sin probar la parte más delicada |
| P14 | `flush` devuelve `bool`: `false` si no había nada que hacer o se adelantó otro. Sin filas, pero con otros registros que dejar listos para el recorte, es `true` | Un informe con filas y bytes sería otro tipo público |
| P15 | `checkpoint` no lleva plazo y devuelve el LSN, 0 si no hay registros | Un `Option` distinguiría el 0; un plazo lo pone quien llama con `tokio::time::timeout`, sin dejar nada en duda |
| P16 | `trim` no lleva plazo y devuelve cuántos registros recortó esta llamada | Devolver hasta dónde está recortado diría más, y no si hizo algo |
| P17 | Los bloques leídos y los pies se guardan en memoria, hasta 32 MiB por manejador (sección 7.4). **Decidido por el dueño: con una opción, `Options::with_max_block_cache_bytes`, y ese valor por defecto** | La mitad de lo que admite la cola por defecto, y unos 500 bloques. Quien abra muchas bases en un proceso lo querrá menor |
| P18 | Borrar una base (sección 9.1): `Database::destroy` es una función sin manejador, pide el `id`, y deja siempre ocupado el registro. No dejar nada es otra función, `Database::destroy_leaving_nothing`. **Decidido por el dueño: lo más seguro, sin parámetro** | Elegir en cada llamada, como al principio, pone lo peligroso a la misma altura que lo seguro |
| P19 | Al llegar al límite de filas sin vaciar, 256 MiB por defecto, `commit` espera y da `Overloaded`; nada se vacía solo (sección 5.8) | Que el manejador vacíe por su cuenta evitaría que una base sin mantener deje de escribir, a cambio de memoria y trabajo repetido en cada proceso. Se puede añadir con F4 |

### Pregunta abierta

**`key_window`.** ¿Qué valor inicial? Cuenta transacciones. Cuanto mayor `key_window`, más tarde se puede repetir una
transacción y más grande es el punto de control. Es también toda la protección de una clave de idempotencia ajena. Se
puede cambiar después. No bloquea F2 (P11); hace falta antes de publicar.

### Contestadas

**Leer con escritores que no paran.** `latest` y abrir acaban siempre, sin plazo ni cambios en sus parámetros: se paran
donde llegaba el registro al llamar. Se averigua pidiendo posiciones por su nombre y no con un listado, que podría
esconder un commit confirmado (sección 7.2).

El 2026-12-29 (sección 1): restos en todos los drivers, `files` fuera del motor nuevo y migrado a `redb`, claves ajenas
admitidas, error si se repiten con otro contenido, la petición como parámetro obligatorio con una clave ajena
(sección 6.4), y D10, módulo nuevo.

## 16. Lo que no se ha comprobado

- F0 no ha terminado al escribir esto. El protocolo no depende de sus medidas, pero sí su rendimiento: si R2 cuenta los
  intentos fallidos contra su límite por clave, los que pierden una posición recibirán `429` en vez de `412`. Es
  correcto, y lento.
- R5 en `redb` con varios procesos: leído en su código, sin probar.
- Los tamaños de bloque, de SST, de lote y del total de los bloques en memoria, y las esperas: son puntos de partida, sin medir.
- Los tamaños y costes de la sección 12.
