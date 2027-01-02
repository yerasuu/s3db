# Medidas de un servidor S3 real

Fecha: 2026-12-29. Servidor: **MEGA S4** (compatible con S3; no es AWS ni R2), con un bucket de pruebas desechable.
Cliente: el driver `s3` de `s3db` (`crates/s3db/tests/real_s3_measure.rs`), desde una conexión doméstica.

**Las latencias son solo orientativas.** No dependen únicamente del proveedor: también de dónde estamos y con qué
conexión, de dónde está alojado el servidor y del camino entre ambos, entre otras cosas. Desde otro sitio, con otra
red o contra otra región saldrán otras cifras.

## Resultado principal: las condiciones no se cumplen entre escrituras simultáneas

MEGA S4 rechaza `If-None-Match: *` e `If-Match` cuando la escritura anterior **ya ha terminado**, pero **acepta las
dos (o las 64) si se solapan**. Ni la creación ni la sustitución condicional son atómicas. Se repitió en dos pasadas
completas.

Consecuencias:

- El registro de commits de la 0.9 (crear `log/<LSN>` solo si no existe) **no es seguro en este servidor**: dos
  escritores recibirían `Ok` por la misma posición y uno de los dos commits se perdería sin aviso.
- El `s3db` de hoy tiene el mismo problema aquí: `put_cas` devuelve `Cas::Ok` a varios escritores y queda un solo
  cuerpo.
- La comprobación que hacía entonces el driver (`s3/conditional_put.rs`) **no lo detectaba**: preguntaba en secuencia, y
  en secuencia el servidor cumple. Desde #550 pregunta también con cuatro escritores a la vez y rechaza escribir aquí:
  ver [la comprobación nueva](#la-comprobación-nueva).

### Carreras por crear una clave nueva (cuerpos de 1 KiB)

Cada ronda: `N` escrituras a la vez desde un proceso. Debía haber exactamente un ganador por ronda.

| Pasada | N | Rondas | Rondas con un solo ganador | Ganadores por ronda (ganadores: rondas) | `Conflict` (`412`) |
|---|---|---|---|---|---|
| 1 | 2 | 20 | 0 | 2: 20 | 0 |
| 1 | 4 | 20 | 0 | 2: 1, 4: 19 | 2 |
| 1 | 16 | 10 | 0 | 16: 10 | 0 |
| 1 | 64 | 10 | 0 | 34: 1, 35: 1, 60: 1, 62: 1, 64: 6 | 65 |
| 2 | 2 | 20 | 0 | 2: 20 | 0 |
| 2 | 4 | 20 | 0 | 4: 20 | 0 |
| 2 | 16 | 10 | 0 | 16: 10 | 0 |
| 2 | 64 | 10 | 0 | 39: 1, 58: 1, 62: 1, 64: 7 | 33 |

### Carreras por sustituir con el mismo `etag` (solo pasada 2)

| N | Rondas | Rondas con un solo ganador | Ganadores por ronda (ganadores: rondas) | `Conflict` (`412`) |
|---|---|---|---|---|
| 2 | 20 | 0 | 2: 20 | 0 |
| 4 | 20 | 0 | 4: 20 | 0 |
| 16 | 10 | 0 | 16: 10 | 0 |
| 64 | 10 | 0 | 60: 2, 64: 8 | 8 |

En la pasada 2, en las 120 rondas la clave quedó con el cuerpo de uno de los ganadores, y una escritura con la misma
condición enviada **después** de la ronda fue rechazada en las 120.

Todos los rechazos fueron `412`. No hubo ningún `409`, `429` ni `503` en ninguna de las dos pasadas (ni en
reintentos internos del SDK: se cuentan las respuestas HTTP, no lo que devuelve la API).

## Latencias

Una petición cada vez. Milisegundos; percentiles por rango más cercano. Con 50 muestras el p99 es el máximo, y con
100 es la segunda peor: las colas son poco fiables. Ninguna petición falló. «PUT» es `put_stream` (el único `PUT` sin
condición de la API pública), que hace además un `HEAD` para comprobar el tamaño: son dos idas y vueltas.

| Tamaño | Operación | n | p50 (pasada 1 / 2) | p95 | p99 |
|---|---|---|---|---|---|
| 1 KiB | PUT + HEAD | 100 | 177 / 172 | 391 / 351 | 3063 / 1153 |
| 1 KiB | GET | 100 | 74 / 73 | 77 / 74 | 78 / 80 |
| 1 KiB | Crear si no existe | 100 | 138 / 136 | 329 / 366 | 2957 / 3223 |
| 1 KiB | Sustituir si no cambió | 100 | 165 / 158 | 1121 / 372 | 3120 / 2821 |
| 1 MiB | PUT + HEAD | 50 | 373 / 361 | 1339 / 1192 | 4665 / 3525 |
| 1 MiB | GET | 50 | 80 / 79 | 259 / 331 | 1938 / 1850 |
| 1 MiB | Crear si no existe | 50 | 417 / 406 | 1658 / 1285 | 3155 / 2903 |
| 1 MiB | Sustituir si no cambió | 50 | 422 / 328 | 989 / 1107 | 2951 / 2323 |

Las lecturas son estables; las escrituras tienen una cola de unos 3 s (alrededor de una de cada cien o más). Que el
`GET` de 1 MiB cueste casi lo mismo que el de 1 KiB es raro; no se ha investigado.

En las carreras, la latencia de las escrituras aceptadas crece con `N`: p50 de 0,2 s (N=2), 0,3 s (N=4),
0,9–1,9 s (N=16) y 5–7 s (N=64), con máximos de 22 s. Los rechazos llegaron en 0,16–0,4 s.

## Una sola clave sustituida sin parar durante 60 s

Sustituciones condicionales de 1 KiB, una detrás de otra (el `etag` es el MD5 del cuerpo, así que no hace falta leer
entre medias).

| Pasada | Intentos | Por segundo | `Conflict` | Errores | p50 | p95 | p99 |
|---|---|---|---|---|---|---|---|
| 1 | 190 | 3,2 | 0 | 0 | 196 | 592 | 3116 |
| 2 | 196 | 3,3 | 0 | 0 | 199 | 581 | 3151 |

No apareció ninguna limitación de ritmo a unas 3 escrituras por segundo, que es lo que da la latencia. No se sabe qué
pasa a un ritmo mayor.

## Ver lo que se acaba de escribir

100 rondas por pasada, escribiendo con un cliente y leyendo con otro. 100/100 en todos los casos, en las dos:

| Comprobación | Resultado |
|---|---|
| Ausente antes de crear (`GET`) | 100/100 |
| `GET` y `LIST` justo después de crear | 100/100 |
| `GET` y `LIST` justo después de sustituir | 100/100 |
| `GET` y `LIST` justo después de borrar | 100/100 |

## Tráfico y límites de la medida

- Unas 3 100 peticiones en la pasada 1 y 4 400 en la 2; unos 250 MiB subidos y bajados en cada una. Cada pasada borró
  lo que creó (462 y 522 claves; el listado de su prefijo quedó vacío).
- Los escritores de las carreras comparten proceso y cliente, con conexiones distintas. No se ha probado desde varias
  máquinas, ni con escrituras separadas por un retardo conocido (cuánto dura la ventana), ni con borrado condicional
  simultáneo, ni con subidas por partes. De esto último, y de dos máquinas, hay
  [medidas posteriores](#qué-otras-operaciones-sirven-para-arbitrar).
- No se ha medido AWS S3 (no hay bucket y no se va a medir) ni R2.

## La comprobación nueva

Desde #550, antes de la primera escritura condicional el driver pone a cuatro escritores a crear la misma clave, y
después a cuatro a sustituir otra con el mismo `etag`. Contra este servidor, el mismo día, con backends nuevos:

| Carrera | N | Conexiones | Rondas | Ganadores por ronda |
|---|---|---|---|---|
| Crear | 2 | ya abiertas / sin abrir | 20 / 20 | 2 en todas |
| Crear | 4 | ya abiertas / sin abrir | 20 / 20 | 4 en todas |
| Sustituir (saltándose la de crear) | 2 | ya abiertas / sin abrir | 10 / 10 | 2 en todas |
| Sustituir (saltándose la de crear) | 4 | ya abiertas / sin abrir | 10 / 10 | 4 en todas |

Los 80 backends rechazaron escribir. Bastaban dos escritores y no hacía falta abrir antes las conexiones; el driver usa
cuatro y las abre por si otro servidor es más rápido o más desigual. La sustitución y las variantes de N y conexiones se
midieron con una versión modificada del driver que no está en el repositorio, porque la normal para al fallar la primera
carrera.

## Qué otras operaciones sirven para arbitrar

Fecha: 2026-12-31. Mismo servidor y mismo bucket. Medido con guiones de Python que firman las peticiones a mano, sin el
SDK ni sus reintentos; no están en el repositorio. Donde pone «dos máquinas», son este equipo y otro, casi seguro con la
misma conexión doméstica: distinto sistema y distintas conexiones, pero **no otra red**.

### No sirven: terminar una subida por partes y copiar

Con `If-None-Match: *` y las peticiones a la vez, ganan todas, como con `PutObject`. Cuando la clave ya existe,
`CompleteMultipartUpload` contesta `412`, también como `PutObject`; con la copia eso no se probó.

| Operación | N | Rondas | Ganadores por ronda |
|---|---|---|---|
| `CompleteMultipartUpload` | 2 / 4 / 16 | 20 / 20 / 5 | 2 / 4 / 16 en todas |
| `CopyObject` | 2 / 4 | 20 / 10 | 2 / 4 en todas |

### Sí elige a uno: subir la parte 1 de una misma subida

La segunda subida de una parte se rechaza con `400 InvalidPart`. Que no se puede repetir una parte está en la
[especificación de MEGA](https://github.com/meganz/s4-specs); que sea atómico entre peticiones simultáneas no lo dice, y
es lo que se midió. Cada ronda usa una subida nueva, y `ListParts` enseñó siempre el MD5 del ganador.

| Quién | N | Rondas | Rondas con un solo ganador |
|---|---|---|---|
| Un proceso | 2 / 8 / 32 / 64 | 100 / 60 / 20 / 10 | todas |
| 8 procesos | 8 | 15 | todas |
| Dos máquinas, 4 + 4, solapadas en las 40 rondas | 8 | 40 | todas (36 las ganó este equipo y 4 el otro) |

Lo que pasa alrededor:

| Situación | Resultado |
|---|---|
| Se mandan las cabeceras, y el cuerpo más tarde (64 B, 1 MiB, 6 MiB; 8 veces cada uno) | La parte queda reservada desde las cabeceras: quien llega entre medias recibe `InvalidPart`, y gana el primero |
| El primero en llegar a una subida vacía corta la conexión (0 o 10 de 64 B, 1 000 B de 1 MiB, 5 de 6 MiB) | **La subida entera desaparece**: `404 NoSuchUpload` para todos, todas las veces, también desde la otra máquina |
| El primero se queda conectado y callado | Los demás reciben `InvalidPart` y `ListParts` no enseña nada, a los 70 s todavía; a los 130 s la subida ya no existe |
| La parte ya está ganada y alguien que pierde corta la conexión | El ganador se conserva, también tras 20 seguidos y desde la otra máquina |
| El ganador aún está enviando y otro corta | El ganador se conserva (10 de 10) |
| Subir la parte después de terminar o de abortar la subida | `404 NoSuchUpload` |
| Abortar a la vez que otro sube la parte | La subida desaparece (20 de 20) |
| Subir otra parte cuando hay una de menos de 5 MiB | `400 EntityTooSmall`, **y la subida entera desaparece**. Por eso cada subida sirve para una sola elección |
| Tres subidas sin terminar de una misma clave | Son independientes: cada una tiene su ganador |

Abrir una subida tarda 56 ms (p50; p95 78) y ocupar la parte, 36 ms (p50 y p95), con 100 muestras.

El servidor no tiene reglas de ciclo de vida: pedir las del bucket da `501 NotImplemented`. Su especificación no dice
cuánto dura una subida sin terminar.

### También: escribir una clave propia y después listar

Si dos escritores guardan cada uno un objeto suyo y después listan, al menos uno tiene que ver al otro, siempre que un
listado enseñe todo lo que se confirmó antes de pedirlo. La especificación no promete esa consistencia. Se midió:

| Quién | Rondas | Parejas | Parejas en las que ninguno vio al otro |
|---|---|---|---|
| Un proceso, de 2 a 32 escritores, con y sin desfase | 390 | 9 410 | 0 |
| Dos máquinas, 2 + 2 | 150 | 600 (una de cada máquina) | 0 |
| Dos máquinas, 6 + 6 | 60 | 2 160 (una de cada máquina) | 0 |

En las dos últimas filas todas las parejas de escrituras se solaparon, según los relojes de las dos máquinas, y cada
escritor vio siempre su propio objeto. El `ETag` de un listado es el MD5 del cuerpo, también el de una copia y el de un
objeto vacío. En 60 rondas seguidas, el listado enseñó lo recién escrito y dejó de enseñar lo recién borrado.

Con eso basta para sustituir una clave de forma atómica, sin condiciones y sin subidas por partes: ver el
[diseño](s3db-slot-arbitration.md). Un prototipo de ese protocolo, con cuerpos de 100 B y procesos distintos en este
equipo:

| Escritores sobre una clave | Aceptadas | Dos aceptadas sobre la misma versión | p50 / p95 por escritura aceptada (ms) | Segundos por aceptada, entre todos | Conflictos | Sin saber |
|---|---|---|---|---|---|---|
| 1 | 40 | 0 | 470 / 3444 | sin medir | 0 | 0 |
| 2 (dos pasadas) | 20 + 20 | 0 | 537 / 2266 y 488 / 1518 | 0,8 | 5 + 3 | 1 + 1 |
| 4 (dos pasadas) | 20 + 20 | 0 | 596 / 3821 y 1598 / 6993 | 2,9 | 16 + 21 | 9 + 2 |
| 8 (dos pasadas) | 24 + 24 | 0 | 2413 / 6489 y 1434 / 5982 | 9,1 | 61 + 29 | 11 + 13 |
| 8, sin espera aleatoria al perder y limpiando antes de contestar (dos pasadas) | 32 + 32 | 0 | 14065 / 46324 y 10307 / 28531 | 4,6 | 46 + 41 | 9 + 6 |

La penúltima columna es la duración de la pasada entre las aceptadas, con las lecturas y las pausas (de hasta 0,4 s) que
hace cada escritor tras perder. **Con muchos escritores sobre una misma clave el ritmo se hunde**, y las esperas del
prototipo, que bajan la latencia de quien gana, lo empeoran. No se ha buscado un ajuste mejor.

Las piezas, una petición cada vez y 60 muestras: `PUT` de 100 B, 140 ms (p95 3 058); listado de un prefijo con un
objeto, 37 ms (p95 38); borrado, 96 ms (p95 1 086).

No se ha probado desde otra red ni otra región, ni durante horas, ni con el servidor degradado. Nada de esto demuestra
las propiedades: solo que no se han visto fallar.

### Copiar objetos grandes

Fecha: 2027-01-01. Mismo servidor y mismo bucket, con `a_large_copy_is_seen_whole_or_not_at_all` de
[`real_s3_ballots.rs`](../crates/s3db/tests/real_s3_ballots.rs). Una copia de cada clase por tamaño, listando el destino sin parar
hasta verlo. Se vio siempre con el tamaño y el `ETag` del original, nunca a medias.

| Tamaño | `CopyObject` contestado | Nadie espera la respuesta | Se borra el original a los 100 ms |
|---|---|---|---|
| 64 MiB | 107 ms | Está entera | Está entera |
| 1 GiB | 140 ms | Está entera | Está entera |
| 5 GiB, lo máximo | 121 ms | Está entera | Está entera |

El tiempo no depende del tamaño, así que parece que el servidor no copia los datos. Como tarda tan poco, lo de borrar el
original pudo llegar con la copia ya hecha. El `ETag` de un objeto de 256 MiB subido de una vez y copiado es su MD5.

Otras cosas que se vieron:

- Quien está descargando un objeto de 256 MiB lo recibe entero aunque se borre a mitad.
- Una subida de 256 MiB que se corta a los 2 s no deja nada.
- `UploadPartCopy` de un objeto entero de 64 MiB da `501 NotImplemented`.

### Limpiar con papeletas

Fecha: 2027-01-01. Mismo servidor y mismo bucket, con [`real_s3_ballots.rs`](../crates/s3db/tests/real_s3_ballots.rs).

- Una clave con 1 050 reclamaciones abandonadas por encima de su valor, más de lo que cabe en una página: leerla, 14 a 16 s;
  sustituirla, 23 a 28 s; borrarla, 17 a 28 s. Casi todo es quitar las reclamaciones, y solo pasa la primera vez.
- El borrado no siempre terminaba de limpiar en los 10 s que se daban entonces: en tres pasadas quedaron 56 objetos, vacíos salvo el valor viejo,
  bajo un borrado que solo puede quitar quien lo escribió. La clave se lee como ausente. `sweep` los deja un día.
  Desde #878 el tiempo crece con los objetos: en dos pasadas no quedó ninguno, y borrarla tardó 20 s.
- `forget_key` en un bucket casi vacío: 2,1 s.
- 200 y 299 pasadas de `sweep` mientras otros tres escribían y leían claves distintas no cambiaron ni hicieron fallar nada.

### Lo que se daña por el camino

Fecha: 2027-01-02. Mismo servidor y mismo bucket, con un guion de Python que firma a mano, para mandar mal cada
comprobación por separado. No está en el repositorio. Tras cada `PUT` se pidió y se listó la clave.

| Comprobación, mal | Respuesta | Qué se guarda |
|---|---|---|
| `Content-MD5` (0 B, 100 B, 1 MiB y 6 MiB; 14 veces) | `400 BadDigest` | Nada |
| `Content-MD5` que no es un MD5 (5 veces) | `400 InvalidDigest` | Nada |
| `Content-MD5`, sobre un objeto que ya estaba (1 vez) | `400 BadDigest` | Sigue el que había |
| SHA-256 del cuerpo, en la firma (14 veces) | `403 SignatureDoesNotMatch` | Nada |
| CRC32 en la cabecera `x-amz-checksum-crc32` (14 veces) | **`200`: no lo mira** | El cuerpo, tal como llega |
| CRC32 detrás del cuerpo, `aws-chunked` (9 veces, de 100 B a 6 MiB) | `403 SignatureDoesNotMatch` | Nada |
| El mismo, con un cuerpo vacío (5 veces) | `200` | El objeto vacío |

Con la comprobación bien se aceptaron todas, también `Content-MD5` junto con CRC32. En un cuerpo `aws-chunked`, el
`Content-MD5` es el del objeto, no el de lo que se transmite.

Con todo calculado para un valor y enviando otro del mismo tamaño, de 100 B y de 1 MiB, 4 veces cada uno:

| Lo que lleva la petición | Respuesta |
|---|---|
| SHA-256 firmado y CRC32 en la cabecera: lo que mandaba el modo papeletas con un valor en memoria | `403 SignatureDoesNotMatch` |
| CRC32 detrás del cuerpo: lo que mandaba con un fichero | `403 SignatureDoesNotMatch` |
| Cualquiera de los dos, con `Content-MD5` | `400 BadDigest` |
| Con el CRC32 detrás, 7 bytes menos de los anunciados en `x-amz-decoded-content-length`, sin y con `Content-MD5` | `403` y `400` |

Nunca se guardó nada. Un cuerpo que se queda a la mitad de su `Content-Length` tampoco deja nada, con `Content-MD5` o sin
él: 36 veces cerrando la conexión o solo el envío, y 7 dejándola abierta, que a los 30 s recibe solo el principio de una
respuesta.

Conclusiones:

- **Lo dañado por el camino ya se rechazaba antes de mandar `Content-MD5`**, por la firma. Lo que cambia es la respuesta:
  `BadDigest` solo puede ser eso, y se reenvía. `SignatureDoesNotMatch` es también la de una credencial mala, y la
  escritura fallaba.
- **No dice nada de lo que el servidor dañe después de comprobarlo**, ni de lo que copie mal. Un valor guardado con menos
  bytes de los enviados y contestado con `200` no se explica por el camino.

### Cuántos cambios acepta por segundo

Fecha: 2027-01-02. Mismo servidor y mismo bucket, con un guion de Python que firma a mano y no reintenta. No está en el
repositorio. Objetos vacíos con nombres distintos, de 400 a 800 por fila.

| Petición | A la vez | Por segundo | p50 / p95 (ms) |
|---|---|---|---|
| `PUT` | 1 | 4,4 | 114 / 358 |
| `PUT` | 16 (tres pasadas) | 11 a 28 | 285 a 386 / 3 158 a 3 546 |
| `PUT` | 24 (dos pasadas) | 34 y 36 | 445 a 451 / 1 394 a 3 217 |
| `PUT` | 32 (dos pasadas) | 50 y 51 | 568 a 587 / 827 a 890 |
| `PUT` | 48 (ocho pasadas, una con cuerpos de 100 B y otra con 16 prefijos) | 37 a 53 | 816 a 999 / 1 212 a 3 900 |
| `PUT` | 64 y 128 | 53 y 53 | 1 130 y 2 140 / 1 283 y 2 767 |
| Listado de una clave | 1 | 27 | 35 / 35 |
| Listado de una clave | 16, 32, 64 y 128 | 390, 692, 1 058 y 1 082 | 36 a 71 / 39 a 194 |
| Listado de 1 000 objetos | 1 | 11 | 83 / 259 |
| `DeleteObjects` de 100, 400 y 1 000 objetos | 1 | de 53 a 63 **objetos** | 1 584, 7 460 y 19 027 cada una |
| `DeleteObjects` de 10 a 50 objetos | 4 a 48 | de 49 a 66 **objetos** | |
| `DeleteObject` | 16 y 48 | 24 y 41 | 346 y 957 / 3 289 y 3 113 |
| 600 `PUT` y, a la vez, `DeleteObjects` de otros 600 | 32 y 2 | 24 `PUT`, 49 cambios entre todos | 620 / 6 959 |
| `DeleteObjects` de 100 que ya no están | 1 | 1 880 objetos | 39 / 121 |

Conclusiones:

- **El bucket admite unos 50 cambios por segundo**, y los `PUT` y los borrados comparten ese límite. Cada objeto borrado cuenta
  como uno, vaya en la petición que vaya. No cambia con más conexiones, otros prefijos ni lotes mayores o menores. No se ha
  probado desde otra máquina a la vez, ni si el límite es del bucket o de la cuenta.
- Hacen falta unos 32 `PUT` a la vez para llegar a él: con 16, los que tardan 3 s dejan el servidor a medio usar.
- Los listados van aparte y casi no cuestan.

Borrar 520 claves con un solo `delete_many` y papeletas son 1 040 `PUT` y 2 080 objetos borrados: a 50 por segundo, 62 s como
poco. Con `keys_are_listed_in_order_by_pages_and_deleted_together` de
[`real_s3_ballots.rs`](../crates/s3db/tests/real_s3_ballots.rs), alternando versiones:

| Versión | Segundos, cada pasada | Media |
|---|---|---|
| 16 claves a la vez, y se limpia cada 100 antes de seguir | 79,9 · 95,8 · 79,6 · 84,4 | 84,9 |
| 32 claves a la vez | 72,5 · 76,5 · 85,4 | 78,1 |
| Además, se limpia mientras se borran las 100 siguientes | 66,3 · 73,8 · 63,9 | 68,0 |
| Además, una clave lenta no ocupa el sitio de las que acaban (la que queda) | 72,2 · 69,8 · 69,3 | 70,4 |

Lo último no se nota aquí, porque ya manda el límite del servidor.

## Horas seguidas desde dos máquinas

31 de diciembre de 2026 y 1 de enero de 2027, este equipo y una segunda máquina (probablemente la misma conexión), unas
5 horas en dos tramos. En cada sentido: una máquina crea, sustituye o borra una clave y la otra la pide y la lista en
cuanto hay respuesta; y una máquina escribe 40 claves seguidas y luego las borra mientras la otra lista sin parar.

| Comprobación | Resultado |
|---|---|
| `GET` y `LIST` de la otra máquina, al día tras cada respuesta | 32 880 comprobaciones, 0 fallos |
| Cada página del listado es un instante (sin huecos entre las claves) | 198 640 páginas, 0 fallos |

No prueba otra red, otra región ni un servidor degradado, y MEGA no documenta ninguna de las dos cosas.

## Repetirlo

En un servidor que el driver rechaza, como este, la medida se para en la primera escritura (`Refused`). Las tablas de
arriba se tomaron con `59de021b`, anterior a la comprobación nueva.

Con las variables `S3DB_REAL_S3_*` de [configuration-and-backends](wiki/configuration-and-backends.md):

```sh
cargo test -p s3db --all-features --test real_s3_measure -- --ignored --nocapture
```
