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
  simultáneo, ni con subidas por partes.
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

## Repetirlo

En un servidor que el driver rechaza, como este, la medida se para en la primera escritura (`Refused`). Las tablas de
arriba se tomaron con `59de021b`, anterior a la comprobación nueva.

Con las variables `S3DB_REAL_S3_*` de [configuration-and-backends](wiki/configuration-and-backends.md):

```sh
cargo test -p s3db --all-features --test real_s3_measure -- --ignored --nocapture
```
