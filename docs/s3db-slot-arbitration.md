# Escribir en un servidor sin condiciones atómicas: diseño

> **Estado: a medias.** Están hechos los pasos 1 a 9 de la [sección 14](#14-pasos), con papeletas: leer, escribir, borrar
> y listar claves, también sin tenerlas enteras en memoria. Lo demás se rechaza sin tocar nada. Para servidores como MEGA S4, que aceptan todas las escrituras condicionales que
> llegan a la vez ([medidas](measurements-s3.md)) y en los que hoy el driver `s3` se niega a escribir. Lo que falta por
> decidir está en la [sección 13](#13-decisiones-del-dueño).

## 1. Conclusión

La idea de partida era un modo experimental que arbitra con subidas por partes: quien consigue subir la parte 1 de una
subida gana. **Se puede hacer seguro, pero no compensa.** La propuesta tal cual tiene agujeros que pierden datos
(sección 3.4); con dos reglas más se cierran, y quedan tres problemas que no tienen arreglo con subidas solas:

1. **No sabe crear una clave.** La subida que decide la versión siguiente la nombra la versión anterior. La primera no
   tiene anterior, y ponerse de acuerdo en qué subida usar es el mismo problema que se quería resolver.
2. **Puede dejar una clave sin escritura para siempre.** Basta con que mueran todas sus subidas: por clientes que se
   cortan o porque el servidor caduque las subidas sin terminar, y no dice cuándo lo hace.
3. **Cada clave viva tiene varias subidas sin terminar**, por tiempo indefinido. No se sabe si hay límite ni qué
   cuestan.

Hay otra forma que no usa subidas ni condiciones, solo `PUT`, `GET`, `LIST` y `DELETE` de claves que no se repiten: el
protocolo de **papeletas** de la sección 4, que es Paxos sobre un disco compartido (Disk Paxos, CASPaxos). Crea claves
sin ayuda, un cliente muerto no bloquea a nadie y no quedan subidas abiertas. Solo necesita que lo confirmado se
vea en el listado siguiente, y las subidas necesitan eso también.

| | Subidas | Papeletas |
|---|---|---|
| Lo que tiene que cumplir el servidor | Parte 1 atómica, muerte definitiva, `ListParts` al día **y** lecturas y listados al día | Lecturas y listados al día |
| Documentado por MEGA | Que una parte no se repite. Lo demás, no | No |
| Crear una clave | No, sin otro mecanismo | Sí |
| Un cliente se corta | Gasta una subida; calla y para la clave de 70 a 130 s | No afecta a los demás |
| Clave sin escribir en meses | Depende de cuánto duren las subidas | Sin efecto |
| Varios escritores a la vez | Siempre gana uno a la primera | Se estorban: con 8 sobre una clave, una escritura cada 5 a 9 s |
| Escritura sin disputa | Unas 17 peticiones, unos 0,5 s (cálculo) | 5 peticiones y la limpieza, 0,47 s (p50 medido) |

**Recomendación:** si se hace el modo experimental, con papeletas. Y no presentarlo como apto para datos que no estén
también en otro sitio: la consistencia de la que depende **no está documentada** y solo se ha medido. Si se quiere una
garantía, la respuesta sigue siendo un servidor con condiciones atómicas (AWS S3, R2, MinIO).

El resto del documento especifica las dos, porque comparten casi todo: dónde se guarda, los métodos y las pruebas.

## 2. Qué hay que dar

Lo de [`Backend`](../crates/s3db/src/backend.rs) y los requisitos R1 a R8 del
[registro de commits](s3db-commit-log.md#3-qué-tiene-que-dar-cada-driver). Para una clave, con cualquier número de
procesos y máquinas:

- **G1.** `put_cas` y `delete_cas` son atómicos: cada uno ocurre en un instante entre su petición y su respuesta.
- **G2.** Tras `Ok`, y tras `Conflict`, cualquier lectura posterior ve ese estado o uno más nuevo.
- **G3.** Lo que devuelve una lectura no se puede deshacer: ninguna lectura posterior ve algo anterior.
- **G4.** `Conflict` significa que no se escribió. Lo que no se sabe es `Unconfirmed`, nunca `Conflict`.
- **G5.** Ante algo que no se entiende, error, no una suposición.

### Lo que se supone del servidor

| | Suposición | Subidas | Papeletas | Qué se sabe |
|---|---|---|---|---|
| S1 | Un `PUT` contestado se ve en el `GET` y en el `LIST` que se piden después, desde cualquier máquina. Lo mismo un `DELETE` | Sí | Sí | Medido, 0 fallos en 2 760 parejas entre dos máquinas. No documentado |
| S2 | Una página de un listado es un instante: lo que hay en ella estaba a la vez | No | Sí | Medido, 0 fallos en 198 640 páginas desde dos máquinas. No documentado |
| S3 | Un objeto se ve entero o no se ve | Sí | Sí | Es el contrato de S3. Con papeletas se comprueba en el listado (B10) |
| S4 | De varias subidas de la misma parte gana una | Sí | No | Medido. Que no se repite está documentado |
| S5 | Una subida que contesta `NoSuchUpload` no vuelve | Sí | No | Medido, sin documentar |
| S6 | `ListParts` enseña la parte ganada, y deja de enseñarla cuando la subida muere | Sí | No | Medido, sin documentar |

Si S1 falla, **se pierden datos sin aviso** en los dos protocolos. Las que tienen riesgo real son S1 y S2 con el
servidor degradado o repartido entre regiones: la especificación dice que un bucket se lee por cualquier región, y eso
no se ha probado. Todos los que usen un bucket tienen que ir por el mismo `endpoint_url`.

## 3. El protocolo con subidas

### 3.1 Objetos

Las versiones de una clave se numeran: 1, 2, 3…

| Objeto | Qué es | Quién lo escribe |
|---|---|---|
| `P(n, h)` | Propuesta para la versión `n`: el valor, y los identificadores de las `m` subidas que decidirán la `n+1` | Quien quiere escribir, antes de intentarlo. `h` es el SHA-256 de lo que contiene |
| `U(n, i)` | Subida sin terminar número `i` para decidir la versión `n`. Nombrada en la versión `n−1` | Quien propuso la `n−1` |
| `D(n, i)` | «En `U(n, i)` salió `h`» | Cualquiera que vea la parte ganada |
| `C(n)` | «La versión `n` es `h`», ya firme | Cualquiera que haya confirmado `D(n, i)` |

El cuerpo de una subida sin terminar no se puede leer: `ListParts` solo da el MD5 y el tamaño. Por eso lo que se sube a
la parte 1 son los 32 bytes de `h`, y `P(n, h)` tiene en su nombre el MD5 de esos 32 bytes, para encontrarlo desde
`ListParts`. `P` tiene que estar guardada **antes** de subir la parte, o un ganador que muere deja una elección que
nadie sabe leer.

No se usa `CompleteMultipartUpload`. Haría más cómodo publicar el valor, pero después la subida contesta
`NoSuchUpload`, igual que una muerta, y las dos cosas hay que poder distinguirlas.

### 3.2 Decidir la versión `n`

Con la versión `n−1` en la mano, para `i` de 0 a `m−1`:

1. `ListParts` de `U(n, i)`.
2. **Vacía.** Se sube la parte 1 con el `h` propio, o con el heredado del paso 4. Cualquiera que sea la respuesta, `200`
   incluido, se vuelve al paso 1: quien dice quién ganó es `ListParts`.
3. **Con ganador `h`.** Se escribe `D(n, i) = h` y **se vuelve a pedir `ListParts`**. Si sigue ahí, la versión `n` es
   `h`: se escribe `C(n)` y se contesta. Si la subida ha muerto entre medias, paso 4.
4. **Muerta.** Se lee `D(n, i)`. Si existe, **desde aquí solo se puede proponer ese valor**, no el propio. Se pasa a
   `i+1`.
5. **Ocupada sin ganador** (la parte se rechaza y `ListParts` no enseña nada): alguien está enviando. Se espera y se
   vuelve al paso 1. Puede durar unos dos minutos.
6. No quedan subidas: la clave no se puede escribir. Error, y nada más (sección 3.5).

### 3.3 Por qué es seguro

Es Paxos: cada subida es una ronda, y la muerte de una subida cierra su ronda para siempre (S5).

1. En una ronda gana como mucho un valor (S4).
2. *Confirmar* `h` en la ronda `i` es ver `D(n, i) = h` ya escrita y, **después**, la subida viva con `h`.
3. Quien llega a la ronda `i+1` vio la subida `i` muerta. Como no resucita, lo vio después de toda confirmación en `i`.
   Entonces `D(n, i)` ya estaba (S1), la lee en el paso 4 y propone `h`.
4. Por inducción, si `h` se confirma en la ronda `i`, en todas las posteriores solo se propone `h`. No puede confirmarse
   otro valor.
5. Nadie contesta `Ok`, ni devuelve un valor leído, sin confirmar o sin `C(n)`.

De aquí sale algo que mejora la propuesta: **no hace falta suponer que una parte ganada sobrevive**. Si una regla del
servidor, un administrador o un fallo borra la subida en cualquier momento, se pierde disponibilidad, no datos.

### 3.4 Agujeros de la propuesta inicial

| # | Qué pasa | Arreglo |
|---|---|---|
| A1 | `U0` se gana y se contesta `Ok`; luego `U0` desaparece. Otro escritor la da por muerta, usa el repuesto `U1` y gana. **Dos valores confirmados para la misma versión** | `D(n, i)`, el segundo `ListParts` y la regla de heredar |
| A2 | El ganador muere antes de guardar el valor. Se sabe su MD5 y no qué escribió: **la clave queda parada** | La propuesta se guarda antes |
| A3 | A un escritor se le pierde la respuesta; otro termina su escritura; un tercero borra la clave. El primero ve otra vez el estado que esperaba y **escribe por segunda vez** | Quien ha llegado a proponer en la versión `n` solo puede volver a intentarlo si ve que la `n` es de otro. Si ya va por una posterior, `Unconfirmed` |
| A4 | Al limpiar, un escritor atrasado ve `U0` abortada y, si `D(n, 0)` ya no está, ocupa `U1`, aún viva | Orden de la limpieza, sección 9 |
| A5 | Crear la clave | **Sin arreglo** solo con subidas |
| A6 | Se acaban los repuestos | **Sin arreglo** solo con subidas |
| A7 | Un cliente con credenciales ocupa la parte y calla: de 70 a 130 s parados por repuesto, y la subida muere | Ninguno. Basta uno por repuesto para llegar a A6 |

A1 y A3 no son teóricos: el modelo de la sección 11 los encuentra al quitar cada regla.

### 3.5 Crear y recuperar, si aun así se hiciera

**Crear.** Un registro de nacimientos: `s` claves internas cuyas primeras subidas se preparan una sola vez, a mano, con
el bucket parado. Crear `K` es escribir en la clave interna `hash(K) mod s` una versión nueva que nombra las primeras
subidas de `K`. Cada creación cuesta dos escrituras, y todas las de un mismo grupo van en fila. El registro de commits
crea **una clave por commit**, así que pagaría esto siempre. Y el registro de nacimientos crece con cada clave, o hay
que borrar de él, que es otra escritura.

La alternativa de «cada uno abre una subida y gana la menor de `ListMultipartUploads`» **no es segura**: quien lista
primero ocupa la suya, y después aparece una menor.

**Recuperar.** Elegir subidas nuevas para una clave que se ha quedado sin ellas es ponerse de acuerdo otra vez. Solo es
seguro con todo parado y a mano, o con las papeletas de la sección siguiente. Y si las papeletas saben crear y
recuperar, saben hacerlo todo: las subidas sobran.

## 4. El protocolo con papeletas

### 4.1 Objetos

Una **papeleta** es un par (contador, 128 bits al azar), y se ordenan por contador y luego por el resto. Cada intento de
escribir usa una nueva. Debajo de cada clave solo hay dos clases de objeto:

| Objeto | Qué es |
|---|---|
| `p(b, c)` | «Voy a escribir con la papeleta `b`». Vacío. `c` es la papeleta del valor que consta como firme, o nada |
| `a(b, t, o, r)` | El valor, escrito con la papeleta `b`: el cuerpo tal cual, sin envoltorio. `t` es lo que mide lo enviado, mida lo que mida lo que haya guardado el servidor (B10). `o` identifica la escritura de la que viene, que cambia de papeleta si otro la termina. `r` son los últimos 9 bytes del `o` del valor al que sustituye, borrados incluidos, los del que este había sustituido, y así hasta tres, del último hacia atrás; o nada si no había ninguno. Si llega hasta una clave sin nada y queda sitio, lo ocupan papeletas que el primero de ellos vio allí (regla N). Solo sirve a las reglas O y N; ni `t` ni `r` se escriben en el resto del documento |

Un borrado es un `a` marcado como ausencia, vacío.

Todo está en los nombres, así que **un listado de la clave lo cuenta todo**, con el tamaño y el `ETag` del valor. Este
es el MD5 del cuerpo, el mismo que da hoy `If-Match`.

**Regla V.** Un `a(b)` solo cuenta si en el mismo listado está su `p(b)` y mide lo que dice su nombre. Lo primero es lo que
hace inofensivo un valor que llega tarde, y lo segundo, uno que el servidor ha cortado (B10).

Con un listado, el *último valor* es el `a` válido de mayor papeleta. Es **firme** si:

- no hay ninguna `p` de papeleta mayor, o
- alguna `p` mayor lo nombra en su `c`.

Si no hay ningún `a` válido, la clave está ausente, y eso también es firme.

### 4.2 Sustituir la clave si es la versión `e`

1. **Listar.** Si el último valor es firme y no es `e`, `Conflict`. Es una sola petición.
2. **Escribir `p(b, c)`**, con `b` mayor que todas las `p` vistas y `c` el último valor si es firme. Un solo intento, sin
   los reintentos del SDK. Si no hay respuesta, esa papeleta se abandona y se empieza con otra.
3. **Listar.** Si hay alguna papeleta mayor que `b`, o ya no está `p(b)`, se ha perdido el turno: espera aleatoria y
   paso 1.
   - Si el último valor es `e`: se propone el nuevo.
   - Si no lo es y es firme: `Conflict`.
   - Si no lo es y no es firme: se propone **ese mismo valor**, con su `o`, para dejarlo firme, y al terminar
     `Conflict`.
4. **Escribir `a(b, o)`.** Sin respuesta, se sigue igual: el listado dirá si está.
5. **Listar.** Si `a(b)` y `p(b)` están y no hay papeleta mayor, está hecho: `Ok`. Si no, no se sabe todavía: paso 1,
   con la regla R. Antes, el `ETag` de `a(b)` en ese mismo listado tiene que ser el de lo enviado (B10).
6. **Limpiar**: borrar todo lo de papeleta menor que `b`, y **todo `a` sin su `p` en ese mismo
   listado, o que no mida lo que dice, tenga la papeleta que tenga**. Ese no cuenta ni puede volver a contar, así que borrarlo no quita nada a
   nadie. Si se deja, puede quedarse para siempre (B5). El driver lo hace antes de contestar, con un tope de tiempo de 10 s y 0,1 s más por objeto, y si
   falla solo lo anota: un programa que termina enseguida dejaría siempre en el bucket lo que acaba de borrar.

**Regla R** (contra A3). Quien ya ha enviado algún `a` propio solo puede volver a proponer su cambio si se cumple una de
estas; si no, `Unconfirmed`:

- El último valor tiene su propio `o`: su escritura está ahí. La deja firme y contesta `Ok`.
- El último valor viene de la misma escritura `o` que cuando lo intentó: nadie ha partido del suyo.
- Su `p(b)` sigue ahí y no hay ningún valor por encima. Si al ver su propio valor lo vuelve a
  proponer con otra papeleta, `b` sigue siendo la de antes: con ella pudo contar.
  No basta si ya lo había enviado antes con otra papeleta menor y el último valor es de otra escritura que la que iba a
  sustituir: quien tomó una entre las dos pudo encontrarlo con la primera y sustituirlo. Entonces se vuelve a escribir ese
  último valor con la papeleta nueva, con su `o` y su `r`, y ya por encima de todo lo enviado contesta la regla O. Volver a
  enviar el propio sería hacerlo dos veces, y con su `o` también en `r`, que es un nombre que nadie admite: la clave quedaría
  sin poder leerse.

**Regla O** (contra B6). Cuando la regla R no deja seguir, el último valor puede decir qué fue del propio, y entonces no hay
`Unconfirmed`. Solo si es **firme**; si no lo es, antes se deja firme con los pasos 2 a 5:

Se recorre su `r` del último hacia atrás, hasta dar con el `o` propio o con el del valor que se quería sustituir:

- El `o` propio: la escritura estuvo ahí y ya la han sustituido. `Ok`.
- El `o` al que iba a sustituir la propia: lo ha sustituido otra, así que la propia no ha contado ni contará. Se olvida, y
  se vuelve al paso 1 como si no se hubiera enviado nada, con un `o` nuevo. El orden importa: si la propia estuvo, los dos
  están en `r`, y ella sale antes.
- Cualquier otra cosa: no se sabe, salvo lo que aclara la regla N. Que los dos no sustituyeran a nada no dice nada: una clave
  ausente no es «la misma» que otra ausencia anterior. Que no se sabe también se contesta solo cuando el último valor es firme: hasta entonces el propio
  aún puede acabar contando (sección 8.1).

Antes de tomar una papeleta para eso se vuelve a listar unas pocas veces, como al leer: suele ser alguien a medias.

**Regla N** (también contra B6). De dos que crean la misma clave a la vez, el que pierde no está en el `r` del otro, y tampoco
había nada que sustituir con lo que comparar. Lo que tienen en común son las `p`. Quien escribe sobre una clave sin nada, ni un
borrado, pone en el sitio que queda en `r` hasta tres de las `p` ajenas que ve al tomar el turno: la menor, la mayor y la
siguiente a esta, con los 9 últimos bytes de su azar. Quien escribe después las conserva detrás de los `o` mientras quepan.

El que pierde recuerda las `p` que había cuando envió su valor, la suya incluida, si la clave no tenía valor. Cuando el último
valor es firme, su `r` llega hasta la clave sin nada y el `o` propio no está, no ha contado ni contará si se cumple una de estas:

- Una de esas `p` está en `r`.
- Una de esas `p` sigue en la clave.

Se olvida entonces como en la regla O, y suele acabar en `Conflict`.

`r` no llega más atrás de tres escrituras, y quien pierde el turno espera, a veces segundos. Si ya ha enviado su valor,
mientras espera sigue listando, cada 50 ms o lo que tarde un listado si es menos, y deja de esperar en cuanto el último valor es firme y dice algo. Son solo listados:
no quita el turno a nadie.

Quien vuelve a escribir un valor con otra papeleta, suyo o de otro, conserva su `r` igual que su `o`.

**Leer** es el paso 1. Si el último valor es firme, `GET` de ese objeto. Si no, se vuelve a listar unas pocas veces,
porque suele ser alguien a medias, y después se deja firme con los pasos 2 a 5 proponiendo el mismo valor. Sin permiso
de escritura, error `Unconfirmed`.

### 4.3 Por qué es seguro

Supóngase que en el instante `t` un listado enseña `a(b)`, `p(b)` y ninguna papeleta mayor.

1. Toda papeleta `d > b` escribe su `p(d)` después de `t`, y lista después de escribirla. En ese listado está `a(b)` o
   un valor mayor (S1, S2): lo menor que un valor firme es lo único que se borra.
2. Entonces lo que propone `d` parte de `b`, o de otro mayor que, por inducción, parte de `b`. El valor de `b` no se
   pierde nunca: se sustituye.
3. Los de papeleta menor que `b` que lleguen después no son el último valor.
4. Si `p(d, c)` nombra `c` como firme es porque alguien vio esa situación, así que cualquiera puede fiarse.

De 2 sale la regla O. Los valores que llegan a ser firmes forman una cadena, cada uno partiendo del anterior, y `r` es el
final de esa cadena: quien escribe pone el `o` de lo que sustituye y copia detrás el `r` que tenía. Como un `o` no se
repite, detrás de cada uno va uno solo: si el que va detrás de aquel al que se quería sustituir es otro, el propio no está en
la cadena. De un valor que no es firme no se puede decir nada, porque otro con una papeleta mayor puede haber partido del
propio y llegar después.

De «Borrar del todo», aquí debajo, sale la regla N. Si el valor propio llegó a ser firme y ya no está en la cadena, es que la
clave se ha borrado del todo después. Quien lo hizo listó cuando su borrado ya era firme, y antes de quitarlo quitó todas las
`p` menores: también las que había cuando se envió el valor propio, que no vuelven. Así que si alguien ve una de ellas, la clave
no se ha borrado del todo desde entonces, y si además no ve ningún valor es que el propio no había contado. Lo que esa persona
escribe no lo sustituye, y lo que venga después está en la cadena.

El instante en que ocurre la escritura es el primero en que se cumple la condición de arriba, lo vea o no alguien.

**Borrar del todo.** Quien ha escrito un borrado firme `a(t)` lo puede quitar del bucket: primero todo lo de papeleta
menor, y solo cuando esos borrados están confirmados, `a(t)` y `p(t)`. Si alguno se queda sin respuesta, se repite o el
borrado se deja. Los contadores empiezan entonces otra vez, y podría parecer que una papeleta vieja gana a una nueva. No
puede: para escribir su `a`, el atrasado escribió antes su `p`, que se ha borrado, y por la regla V no cuenta. Una `p`
**mayor** que el último valor firme no se borra nunca, porque puede ser de alguien vivo.

**Regla Q.** Un borrado firme **solo lo quita quien lo escribió**, la misma llamada y con su propia papeleta. Que estén
confirmados los `DELETE` propios no dice nada de los de otro que también esté limpiando: B9. Para todos los demás:

- Quien lee no lo toca: la clave está ausente, y ya está.
- Quien escribe encima deja un valor con una papeleta mayor, y en el paso 6 lo quita como cualquier otro resto: lo que
  tapa ahora es su valor.
- `sweep`, y quien encuentre el de un proceso muerto y lo quiera quitar, escribe antes **su propio borrado encima**, con
  los pasos 2 a 5, y quita ese.

Con ella ningún `DELETE` de una papeleta viva queda suelto. Quien limpia por debajo de `b`, suya o la de un valor firme
de otro, solo nombra lo que había en un listado en el que no contaba nada por encima. Mientras `b` esté, tapa todo eso.
Y `b` solo desaparece de dos formas: la quita su dueño, que ha esperado a sus `DELETE`, o queda por debajo de una `d`
mayor, que listó después y vio todo lo que siguiera ahí. Si `d` es un borrado, su dueño espera también a eso antes de
quitarlo.

A diferencia de las marcas de hoy ([`s3/marker.rs`](../crates/s3db/src/s3/marker.rs)), aquí no queda nada en el sitio de
lo borrado, ni hay que esperar 31 minutos.

### 4.4 Agujeros

| # | Qué pasa | Qué se hace |
|---|---|---|
| B1 | S1 falla una vez: un listado no enseña una `p` o un `a` recientes. **Se pierde una escritura confirmada sin aviso** | Nada lo impide. El sondeo solo lo busca al empezar |
| B2 | Una `p(b)` duplicada por un proxy llega después de que se borre, **y** también llega tarde su `a(b)`, con la clave borrada del todo entre medias. El valor viejo reaparece | Un solo intento por papeleta y no reutilizar ninguna. Queda el duplicado de un tercero |
| B3 | Escritores que se quitan el turno unos a otros sin acabar. Con 8 y sin esperas, de 10 a 14 s por escritura (p50) | Espera aleatoria creciente: con 8, baja a 1,4 y 2,4 s para quien gana, pero **entre todos sale una escritura cada 9 s**, peor que los 4,6 s sin ella. Con 2, una cada 0,8 s; con 4, cada 2,9 s. No hay cota. Vale para claves con uno o dos escritores a la vez; para más hay que ajustar las esperas o turnarse con un cerrojo, que solo sería una ayuda y no la garantía |
| B4 | Más de 1 000 objetos por encima del último valor: no caben en la página que se lee | Orden inverso en los nombres, para que lo mayor salga primero. Si aun así no se llega a un `a` válido y la página está cortada, se pide turno y solo después se leen las páginas siguientes. Abajo |
| B5 | Tras una limpieza que no llegó a hacerse, el contenido anterior o borrado sigue en el bucket | La siguiente escritura lo quita. Si no la hay, `sweep` (sección 9). Un `a` que llega cuando ya se ha borrado su `p` no cuenta, pero si los contadores han vuelto a empezar puede tener una papeleta mayor que las nuevas: por eso los `a` sin su `p` se borran tengan la papeleta que tengan (paso 6). Hasta que alguien limpie, ese contenido sigue ahí |
| B6 | Más respuestas `Unconfirmed` que con un servidor normal: hasta 13 por cada 24 aceptadas con 8 escritores | La regla O aclara las que tienen encima hasta tres escrituras, y quien espera sigue mirando para que no haya más. Con 8 escritores y 200 cambios de un objeto sin historial, en el falso servidor, si tarda 30 ms por petición, quedaban de 14 a 18 dudas; mirando tres, de 4 a 6, y mirando también durante las esperas, ninguna o una, con un 14 % más de listados. Con 100 ms, de unas 20 a ninguna. Si contesta al instante, que es lo peor, de 19 a 34 quedan de 0 a 3. De las que crean la clave, la regla N aclara casi todas: con 2, 4, 8 y 40 a la vez y 50 claves cada vez, en el falso servidor sin espera, de 7 dudas a ninguna; con 30 ms no había ninguna. Siguen sin saberse si ha habido más de tres escrituras encima, si la clave se ha borrado y creado otra vez, o si al crearla había más `p` de las que caben y ninguna en común; y las trata [`doubt.rs`](../crates/s3db/src/doubt.rs), sección 8.1 |
| B7 | Un proceso sin el modo activado, o una versión anterior, escribe en el bucket | Sección 5.2. No se puede impedir a quien tiene credenciales |
| B8 | Leer puede necesitar escribir | Documentarlo. Con solo lectura, error tras unos intentos |
| B9 | Dos procesos limpian detrás de un mismo borrado firme, y uno lo quita mientras queda en camino un `DELETE` del otro. **Se pierde una escritura confirmada, con el servidor perfecto.** Abajo, paso a paso | Regla Q: solo lo quita quien lo escribió (D9) |
| B10 | El servidor corta un valor al guardarlo o al copiarlo, o cambia sus bytes, y contesta que está bien | Lo cortado lo ve cualquiera, porque el nombre dice lo que tiene que medir, y no cuenta. Lo cambiado, solo quien lo envió, en el listado del paso 5. Abajo |

**B10.** El servidor dice que ha guardado un `a` y no lo tiene como se le envió. Se ha visto en subidas normales, así que
S3 no se da por hecha. Hay dos casos.

*No mide lo que dice su nombre.* Lo ve cualquiera en el listado, sin peticiones de más, y por la regla V no cuenta: es
como si ese `PUT` no hubiera llegado, que es un caso de los de siempre.

- Nadie lo lee, tampoco si quien lo escribía muere justo ahí: la clave sigue con lo que tenía, entero, porque nada se
  limpia hasta que hay uno entero encima. Si no tenía nada, sigue ausente.
- Su autor lo vuelve a enviar con otra papeleta y el mismo `o`. Si todo lo que ha enviado se ha visto cortado, sabe que no ha
  contado ni contará: nadie ha podido leerlo ni copiarlo. Si alguien se ha adelantado es `Conflict`, también si los dos
  creaban la clave, y si tras las papeletas de una llamada el servidor sigue cortándolo, `Refused`: no se ha escrito nada, y
  la clave tiene lo de antes. Si algún envío anterior no se vio, ni cortado ni entero, pudo contar, y vale lo de siempre: las
  reglas R y O, y `Unconfirmed` si no se sabe.
- Si era la copia del valor de otro, vale el original, y se copia otra vez. Da igual cuántas páginas de `p` haya en medio: una
  página en la que solo hay una copia cortada es una página sin ningún valor (B4).
- Se borra con lo demás, también por encima del último valor: su `p` puede ser de alguien vivo, pero ese `a` ya no servirá.
- Uno más largo que lo enviado se trata igual.
- **Un valor que ya era firme y pierde bytes después** parece uno que nunca contó. Si una `p` lo nombra en su `c` es que alguien
  lo vio entero, y es `Corrupt`. Si ninguna lo nombra no se distingue, y la clave vuelve a lo anterior o queda ausente, con
  un aviso en el registro. No se ha visto en ningún servidor, y quien puede provocarlo puede también borrar el objeto.

*Mide lo mismo y los bytes son otros.* El nombre no lo dice. El `ETag` del listado es el MD5 de lo guardado, pero solo quien
envió el valor sabe cuál tenía que ser:

- **El propio:** no se limpia, y se vuelve a enviar con otra papeleta. Lo que hay puede ser ya firme, y alguien puede haberlo
  leído y estar escribiendo encima, así que lo bueno es **otra escritura**: lleva un `o` nuevo y su `r` es el de lo que hay.
  Las reglas son las de siempre, como si fuera de otro.
  - Si alguien ha sustituido antes lo que había, `Unconfirmed`, marcado como superado (sección 8.1): el valor no está ni
    estará, pero tampoco es cierto que no se escribiera nada. No se escribe encima.
  - Si tras las papeletas de una llamada sigue igual, `Unconfirmed`. Lo que había debajo sigue en el bucket hasta la
    escritura siguiente, pero la clave tiene el valor cambiado.
  - Hasta que se sustituye, quien lea lo ve: los sellados no se abren. También si el proceso muere justo ahí, hasta la
    escritura siguiente. Y si otro lo sustituye y limpia antes de que su autor liste, este contesta `Ok` por la regla O.
- **El de otro, al terminarlo:** no se limpia y se vuelve a copiar del original, que es el de menor papeleta de los que tienen
  ese `o`, mientras exista. El último valor no es firme hasta que su `ETag` sea el del original. Así lo arregla también
  cualquiera que llegue después, `sweep` incluido, si quien copiaba muere. Solo no lo ve si el original no cabe en la página
  (B4); entonces lo sabe nada más quien hizo la copia.

*Lo que se daña antes de llegar* no es ninguno de los dos. Cada `PUT` lleva un `Content-MD5`, y MEGA contesta `BadDigest` y no
guarda nada ([medido](measurements-s3.md#lo-que-se-daña-por-el-camino)). Su autor sabe entonces que esa papeleta no tiene
valor ni lo tendrá: toma otra, sin la duda de un `PUT` sin respuesta. Con `SignatureDoesNotMatch` tampoco se guarda nada, pero
es también lo que se contesta a una credencial mala: se reenvía una sola vez, con el mismo nombre, y si se repite es un error
permanente. No cubre lo que el servidor cambie después de
comprobarlo, ni una copia.

*Lo que sube `put_stream`* llega a la clave con una copia, así que se comprueba dos veces, y siempre contra el fichero:

- **Lo subido, antes de copiarlo.** El `HEAD` tiene que dar el tamaño del fichero y, si su `ETag` tiene la forma de un MD5,
  el del fichero, que ya se ha calculado para el `Content-MD5`. Si no, no se copia: se sube otra vez con otro nombre, hasta
  cuatro veces en total, y después es `Unconfirmed` sin haber escrito nada. La clave sigue con lo que tenía.
- **La copia,** en el listado del paso 5, como cualquier valor propio: su `ETag` se compara con el MD5 del fichero y no con
  el de lo subido.
- Un `ETag` que falta o que no tiene forma de MD5, como el de un objeto subido por partes, no dice nada y no es un fallo.
  Si es así solo en el `HEAD`, lo dañado se ve después de copiarlo, y se trata como un valor propio con otros bytes. Si
  también lo es en el listado de la copia, no se ve: queda solo el tamaño.
- Todo esto vale lo que valga el `ETag`. Si el servidor guarda otros bytes y da el MD5 de los enviados, solo lo ve quien
  descargue el valor.

Para que lo viera cualquiera haría falta el MD5 en el nombre, entero o una parte: serían al menos 17 bytes más, con 16
cifras, que se quitan de la clave.

**B9, paso a paso, sin la regla Q.** La clave no existe.

1. `W` quiere crearla. Lista, no ve nada y envía `p(1w)`, que tarda en llegar.
2. Otro la crea con la papeleta 1, y `D` la borra con la 2. El borrado `a(2)` es firme. `D` ha listado `p(1)` y `a(1)`,
   los borra y lo ve confirmado.
3. Llega `p(1w)`.
4. `S`, un `sweep` u otro que lista la clave y quiere terminar el borrado, ve el borrado firme y `p(1w)` por debajo.
   Envía el `DELETE` de `p(1w)`, que tarda en llegar.
5. `D` quita `a(2)` y `p(2)`: todo lo que él vio ya no está.
6. `W` lista. No hay valor y su papeleta es la mayor: escribe `a(1w)`, vuelve a listar, están las dos y ninguna mayor.
   Contesta `Ok`.
7. Llega el `DELETE` del paso 4. Sin `p(1w)`, por la regla V el valor de `W` deja de contar. **La clave ha
   desaparecido.**

Volver a listar antes del paso 5 no basta: `p(1w)` y el listado de `S` pueden caer justo después. Lo que falla es que
queda en camino un `DELETE` de una papeleta viva cuando desaparece el borrado que la tapaba.

La regla Q lo cierra: en el paso 4, `S` propone la ausencia con su papeleta, mayor que la 2, y solo después envía el
`DELETE` de `p(1w)`. Hasta que ese `DELETE` esté confirmado, `S` no quita su borrado, y `W` ve en el paso 6 una papeleta
mayor que la suya. Cuesta a `sweep` 2 `PUT` y 2 `LIST` más por cada borrado que encuentre.

**B4, cómo se busca el valor.** Una página sin ningún `a` válido y cortada no dice nada de la clave. Quien sea, también
quien lee o lista, escribe su `p(b)` y vuelve a listar (pasos 2 y 3). Si `b` es la mayor, recorre las páginas siguientes y
las junta hasta dar con un `a` válido o acabar la clave, y propone sobre eso. Las páginas son de instantes distintos, pero
todas posteriores a `p(b)`, y desde entonces nada menor que `b` puede pasar a ser firme. Así que lo que fuera firme
sigue ahí, o lo ha quitado alguien con una papeleta mayor que `b`, que el paso 5 ve. Un `a` y su `p` en dos páginas
también valen: el `a` sale primero, y una `p` que se ha borrado no vuelve. Leer esas páginas **antes** de tener `p(b)`
pierde escrituras (está en el modelo).

Lo encontrado se propone otra vez aunque conste como firme, y si no hay nada, una ausencia con un `o` nuevo, que no es
el de la escritura que se quería hacer: con el mismo, quien la hizo la tomaría por suya. Así queda en la primera página,
y se limpia todo lo de debajo, página a página. Sin permiso de escritura, `Unconfirmed`.

## 5. Disposición en el bucket

### 5.1 Nombres

Con papeletas:

```text
.s3db-ballots/<clave escapada>!<contador invertido, 16 hex>-<azar, 32 hex>.p<papeleta firme, o ->
.s3db-ballots/<clave escapada>!<contador invertido, 16 hex>-<azar, 32 hex>.a<tamaño, 9 hex>-<origen, 32 hex><cuántos sustituidos, o -><sustituidos y papeletas vistas, 12 en base 64 cada uno, o ->
.s3db-ballots/<clave escapada>!<contador invertido, 16 hex>-<azar, 32 hex>.d<origen, 32 hex><lo mismo>
```

- **Contador invertido** (`u64::MAX − n`): lo mayor sale primero, y basta una página. A igual contador gana el menor en
  orden de texto, para que el orden de los nombres sea el de las papeletas.
- **Escapado que conserva el orden.** Los listados tienen que salir por orden de la clave de verdad y `list_page` sigue
  desde una clave. `!` es el separador, así que ningún carácter hasta `"` puede ir tal cual: cada uno se escribe como
  `"` y otro carácter, en el mismo orden. El resto no cambia. Un prefijo escapado es prefijo de las claves escapadas.
- **Tamaño**, siempre con las mismas cifras: si no, la clave que cabe dependería del valor. Con nueve se llega a 64 GiB, y un
  `PUT` o una copia no pasan de 5. Un valor mayor es `Refused` antes de enviar nada.
- **Sustituidos**, de uno a tres, el último primero. De cada `o` van solo los 9 últimos bytes: enteros costarían casi el
  doble de clave. Para confundir dos hace falta que coincidan 72 bits al azar entre las pocas escrituras seguidas que se
  comparan.
- **Papeletas vistas** (regla N), detrás de los sustituidos y con la misma forma. Si hay alguna, el `-` que va delante es el
  número de sustituidos, de 0 a 2. Así no ocupan nada que no estuviera ya reservado, y la clave más larga es la misma.
- **Clave más corta.** El nombre añade hasta 145 bytes, y S4 admite 1 024: quedan 879 para la clave ya escapada.
  Pasarse es `Refused`, como en `ensure_fits`.
- **Una raíz propia.** Quien lea el bucket sin el modo no toma las papeletas por entradas.
- Ningún nombre queda debajo de otro (sección 2.1 del registro de commits), así que `hides_nested_keys` no cambia.

Con subidas, `.s3db-slots/<clave escapada>!<versión invertida>.` y `P`, `D` o `C` con lo que lleven.

### 5.2 Marca del modo

`.conf/s3-arbitration.json`, con el protocolo y su versión. Se escribe con un `PUT` sin condición y siempre los mismos
bytes, así que da igual quién gane.

- **Al escribir por primera vez**, el driver la lee. Si dice otro protocolo o una versión que no conoce, `Refused`.
- Si no está y el bucket tiene cualquier otro objeto que no sea de un sondeo, `Refused`: hay datos que este modo no
  vería.
- Si está y el modo **no** está activado, también las lecturas tienen que fallar. Si no, el bucket parece vacío. Eso
  cuesta un `GET` por backend y afecta a quien no usa el modo, así que solo se hace donde ya se paga un sondeo, antes de
  borrar y al abrir una base. Es una decisión (D4). Un borrado es una escritura: sin esto, confirmaría que ya no está lo
  que sigue en las papeletas. Por lo mismo se comprueba antes de la lectura o el listado del que parte un borrado, y
  al olvidar una clave de datos: ahí «no hay nada» se toma por «ya está hecho».
- Las versiones ya publicadas no la conocen. Leen el bucket como vacío y, hasta la 0.8.1, **escriben en él**.

## 6. Cada método

En los dos protocolos, `L` es el listado de una clave. Lo que hace hoy el driver está en
[`s3.rs`](../crates/s3db/src/s3.rs).

| Método | En este modo |
|---|---|
| `get`, `get_uncached` | `L`, y `GET` del objeto. Si el `GET` da `404`, alguien lo ha sustituido y limpiado: otra vez desde `L`, con un límite. El `etag` es el MD5, entre comillas, como hoy. `max_get_bytes` se comprueba con el tamaño del listado, antes de descargar |
| `get_range` | Igual, con `Range` sobre el objeto, que tiene los mismos desplazamientos porque el cuerpo no lleva envoltorio. Cada bloque de una SST cuesta un `L` más. No se puede recordar el nombre sin más: durante la limpieza se leería una versión sustituida |
| `put_cas` | Sección 4.2 (o 3.2). `None` es «ausente». `expected_etag::ensure_one_version` sigue delante. Los de un ETag igual por tener el mismo cuerpo se comportan como en S3 |
| `delete_cas` | Lo mismo, proponiendo la ausencia, y después quien lo ha escrito lo quita del todo (4.3, regla Q). No usa `marker.rs`, y vale para todos, no solo para `delete_marking` |
| `delete` | Un borrado sin condición: propone la ausencia sobre lo que haya. Sin objetos, no hace nada más. Si solo hay una `p` de alguien, propone igual: así su valor ya no puede aparecer después |
| `delete_many` | `delete` de cada clave, con hasta 32 a la vez, y los borrados físicos de cada 100 claves juntos: un `DeleteObjects` para lo de debajo de todas y, solo con ese confirmado entero, otro para los borrados firmes. Van mientras se borran las 100 siguientes, lo que no cambia nada para ninguna clave: las peticiones de cada una siguen en el mismo orden. **Mucho más caro que hoy**: 5 peticiones por clave en vez de una por cada 1 000. Si de 100 claves no se puede borrar ninguna, el resto no se intenta. Para lo que tiene nombre propio y nunca se reescribe (`sst/`, `blob/`, `ckpt/`, trozos) valdría borrar los objetos listados sin más, con un aviso interno como `never_deleted`. Es una mejora aparte |
| `put_stream` | Se sube a `.s3db-ballots-data/<azar>` con un solo `PutObject`, y con eso hecho se pide turno y se copia con `CopyObject` a `a(b)`: durante una subida de minutos cualquiera quitaría el turno. Sin condición: sustituye a lo que haya. Cada intento de subir va a otro nombre, para que uno que llegue tarde no cambie lo que se está copiando, y antes de pedir turno un `HEAD` comprueba que está entero y que su `ETag`, si es un MD5, es el del fichero (B10). Al acabar se borra todo lo subido, salga bien o mal; una copia sin respuesta que llegue después guarda el valor entero o nada. El tope es el de siempre, 5 GiB, que también es el de `CopyObject`, así que no hay subidas por partes. Lo que tarda una copia antes de darla por perdida crece con el tamaño |
| `get_stream`, `get_stream_to` | `L` y la descarga de hoy del objeto que diga. Con un `404` se empieza otra vez desde `L`, antes de haber escrito nada. Una vez empezada, es de un solo objeto, cuyo nombre no se repite: o acaba entera, aunque la clave ya sea otra, o falla. Tamaño y `ETag` tienen que ser los del listado, y el MD5 se comprueba |
| `list_prefix`, `list_page` | Listado de la raíz más el prefijo escapado, agrupado por clave. Dos objetos por clave, así que el doble de páginas. La regla V necesita un solo listado, así que de la última clave de una página cortada no se lee nada: la página siguiente empieza por ella, o se lista sola si llena la página. Lo que no sea firme se resuelve como al leer. Los borrados no salen. Un nombre que no es de ninguna clave hace fallar el listado entero, con `Corrupt`. `next_after` es la clave de verdad, y el siguiente listado empieza tras todos sus objetos |
| `max_list_bytes` | Sin cambios; cuenta las claves de verdad |
| `hides_nested_keys` | `false` sin sondear |
| `evict`, `as_any`, `as_atomic`, `as_range`, `as_spool` | Sin cambios. No hay transacciones de varias claves |

Las marcas locales a la tarea de `backend.rs`:

| Marca | En este modo |
|---|---|
| `is_before_removing`, `creations_ended`, `is_removing_all` | Si `L` enseña una `p` sin valor, se propone la ausencia. Lo que estuviera en camino deja de contar, venga de la máquina que venga. Hoy eso solo se sabe de esta máquina. Para `creations_ended` hay que recorrer todo el prefijo, en vez de una página |
| `is_noticing_late` | `true` si queda una `p` mayor que el último valor |
| `is_never_deleted` | Sin efecto: no hay marcas que mirar |
| `may_mark_deleted` | Sin efecto |
| `is_before_creating` | `ensure_listable`, y la longitud nueva |
| `is_before_forgetting` | Se cierra toda `p` del bucket que aún pueda dar un valor (sección 8.2) |

### Lo que cambia para el motor de `db`

- `log/<LSN>` se crea con `put_cas(…, None)`, no se borra nunca y se sustituye por su resto: encaja. La regla de no usar
  `delete_object_cas` en `log/` sigue igual.
- [`Committer::decide`](../crates/s3db/src/db/committer.rs) no se fía de un `Conflict` ni de un error: lee la posición y
  compara. Un `Unconfirmed` de más solo cuesta una lectura.
- La regla L («ningún listado decide nada por sí solo») es del motor y se conserva: el listado de una clave es cosa del
  driver, y ahí sí decide.
- **R3 pasa a depender de S1.** Un commit sin disputa pasa de 1 `PUT` a 5 peticiones, 4 si se sabe que la posición está
  libre: de unos 0,14 s a 0,47 s. Preguntar por la posición siguiente es un listado en vez de un `GET`. Con varios
  procesos que confirman a la vez en la misma base, todos van a la misma clave, y se nota B3.

## 7. Peticiones sin respuesta y procesos que mueren

Con papeletas. Un `PUT` sin respuesta puede llegar mucho después o nunca.

| Dónde | Qué queda | Qué pasa después |
|---|---|---|
| Antes de `p(b)` | Nada | |
| `p(b)` sin respuesta, o muerte tras ella | Una `p` sin valor, quizá más tarde | Quien escribe elige una mayor. Los lectores no se enteran si su `c` nombra el último valor; si no, alguien lo deja firme una vez |
| `a(b)` sin respuesta | Quizá el valor, quizá más tarde | El escritor lista. Si está y nadie le supera, `Ok`. Si no, vuelve a intentarlo con otra papeleta: el que llegue tarde tiene una menor, y no cuenta |
| Muerte tras `a(b)` | El valor, puede que ya firme | Lo termina la siguiente lectura o escritura. Quien llamó no recibió respuesta: pudo ocurrir |
| `LIST` sin respuesta | Nada | Se repite: no cambia nada |
| Muerte antes o durante la limpieza | Objetos de papeletas menores | No cuentan. Los quita la siguiente escritura o `sweep`, también un `a` que llegue después de que se borre su `p` |
| Muerte al borrar del todo | Lo menor se borra primero, así que el borrado sigue ahí, y quizá algún `DELETE` en camino | La clave está ausente y nadie termina el borrado de otro (regla Q). Lo quita la siguiente escritura, que queda encima, o `sweep`, con uno suyo |
| Un `DELETE` que llega tarde | Nada | Solo nombra objetos que no se vuelven a escribir. Hoy un `DELETE` tardío se lleva lo que haya |
| Un proceso parado horas entre 3 y 4 | Un `a(b)` viejo | Su `p` se ha borrado o hay papeletas mayores. En los dos casos no cuenta, y al listar lo ve |

Con subidas hay que añadir: propuestas sin elegir, subidas abiertas que ninguna versión nombra (quien murió antes de
proponer), y que **morir enviando la parte gasta un repuesto** y morir en los 32 bytes justos es raro pero posible.

### Lo que contesta el driver

El driver insiste por su cuenta unas pocas veces y con un tiempo total, porque la mayoría de las dudas las aclara un
listado. Si no lo consigue tras haber enviado un `a`, es `Unconfirmed` **y permanente para `RetryBackend`**, que si no
repetiría la llamada entera desde cero, sin la regla R, y traería de vuelta A3. Hoy `resilience::in_doubt` da un error
que
`is_permanent` no reconoce: hace falta una marca nueva, distinta de «no se hizo nada», que es lo que hoy significa
permanente. Si no se ha enviado ningún `a`, el error es de los que se repiten.

Una llamada que gasta todas sus papeletas porque otros le quitan el turno, sin que falle ninguna petición, también da
`Unconfirmed` y se puede repetir, pero no cuenta para el cortacircuitos: el servidor contesta. Lo lleva marcado el error
(`is_contended`, en `backend.rs`), como el de una lectura a la que siempre le cambian el valor. Si no se contestó alguna de
sus escrituras, o se le acabó el tiempo antes que las papeletas, cuenta como cualquier otro fallo.

## 8. Relación con lo que ya hay

### 8.1 Dudas (`doubt.rs`)

`settle` busca la escritura por el MD5 de su cuerpo en el historial, y compara con el `etag` de lo que hay. Los `etag`
de este modo son esos MD5, así que sirve sin cambios. `noticing_doubt` depende de que `RetryBackend` avise: habrá que
avisar también desde el driver cuando es él quien duda.

Hecho. Las dudas de la regla R que no aclara la regla O salen con varios escritores aunque no falle ninguna petición, y
dicen más que las demás: si el cambio no ha contado ya, **no contará nunca**, porque tiene encima el valor **firme** de
otro. El error lo lleva marcado (`is_overtaken`, en `backend.rs`), y está en el modelo como `Overtaken`.

No basta con que haya encima un valor cualquiera, como decía aquí la primera versión. `W` escribe `a(b)`; `E`, que lee,
lo ve sin ser firme y va a terminarlo con `e`, mayor; llega `a(z)` de otro, con `z` entre las dos, y `W` lo ve encima. Si se
da por superado, no encuentra su valor en el historial, porque nadie lo ha sustituido, y entonces llega `a(e)` con él: es el
último valor, `W` repite el cambio y **queda hecho dos veces**, sin que falle ninguna petición. El modelo no lo veía: solo
pedía que la respuesta tuviera explicación, y «ya se había escrito» lo es. Ahora también pide que lo superado no vuelva a
ser nunca el último valor, que es lo que necesita quien lo busca después en el historial. Con eso:

- `put_entry` contesta `Conflict` si ni la clave ni el historial tienen la escritura, y `Collection::update` vuelve a hacer
  el cambio. Si la tienen, `Ok`. Mira primero la clave: lo que se sustituya entre las dos lecturas ya está archivado.
- Quien tras un `Conflict` vuelve a leer y decide por lo que hay usa `or_look_again`: el historial y sus horas, las
  lápidas, los borrados de una colección, `MultiIndex::add`, las liberaciones de índices y el arrendamiento de una
  tabla.
- Quien entrega la respuesta a su llamante, como `put_cas`, sigue dando `Unconfirmed`, salvo lo que aclaran las reglas O y N.
- `claim_once` mira quién tiene el valor: si es para otra cosa, `false`, que es cierto aunque la reclamación propia haya estado
  ahí, porque ya no va a volver. Si no lo tiene nadie, o es para lo mismo, `SecondaryIndex` da `Unconfirmed`; `ShardedIndex` en el
  primer caso lo vuelve a intentar.
- Lo que no tiene historial (`put_for_sure`: `Singleton` y `WriteCoalescer`) mira qué tiene la clave. Si es el propio
  cuerpo, `Ok`; si es otro, o no hay nada, `Unconfirmed`, porque ahí nada dice si llegó a estar. Nunca `Conflict`. Solo
  aclara dudas sin superar, como un listado que falla cuando el valor ya está: uno superado no vuelve a ser el último.

Que unos bytes iguales sean de otro no se puede distinguir, y aun así ese `Ok` es correcto:

- Lo que escriben `Singleton` y las colecciones sale de `Cipher::seal`, que pone delante 24 bytes al azar, también con el
  cifrado desactivado. Dos que escriben el mismo valor guardan cuerpos distintos, así que el propio cuerpo solo está ahí si
  la escritura contó, lo terminara quien lo terminara. Sin eso sería falso: dos que suman uno a la vez guardarían lo mismo, y
  al que no contó se le diría que sí.
- `WriteCoalescer` guarda los bytes que le dan, que sí pueden repetirse. Pero no recibe la versión que espera su llamante:
  lee él la que hay, y lo que promete es que el almacén tiene el valor. Lo tiene, y el resultado es el mismo que si hubiera
  leído justo después del otro y escrito encima lo mismo.

El modelo no cambia: con cuerpos distintos, leer el propio solo se explica si la escritura contó, y que toda lectura tenga
explicación ya lo comprueba.

### 8.2 `unanswered.rs` y `landing.rs`

Existen porque un borrado o una subida sin condición que llega tarde puede deshacer algo. Aquí ninguna escritura tardía
puede, así que **no hay nada que rechazar durante 31 minutos** por ellas, y tampoco importa qué máquina las envió.

Una excepción: `forget_key` tiene que saber que nada sellado con la clave vieja va a aparecer. Un `a(b)` tardío que
cuenta (su `p` está y nadie la ha superado) puede. Se conserva `ensure_nothing_to_store` para lo de esta máquina, y
además se cierra toda `p` sin valor que haya en el bucket, que es un recorrido entero. Se cierra como en `sweep`, con
una ausencia propia encima, también si lo que la tapa es un borrado firme de otro: su dueño puede quitarlo sin haber
visto esa `p` (regla Q).

Hecho, en `close_all` (`s3/ballots/listing.rs`), antes de recorrer los objetos y otra vez después. Se cierran también las
`p` **por encima de un valor**, que `sweep` deja estar: un `a` suyo que llegue tarde sería el último valor. Se cierran
proponiendo el mismo valor encima. Una `p` por debajo de un valor no molesta. Sin permiso para escribir, o con una clave
dañada, no se olvida nada. `ensure_nothing_to_store` no hace falta aquí: el driver no anota nada con papeletas, porque lo
que puede llegar tarde se ve en el bucket. Como sin el modo, un proceso **vivo** que no sepa de la clave nueva puede
seguir escribiendo con la vieja.

### 8.3 Spool

- `enqueue` guarda `(clave, etag, cuerpo)` y entrega con `put_cas`: funciona igual.
- `spool_owner` tiene que ser distinto con el modo y sin él, o lo encolado para una disposición se entregaría en la
  otra. La forma `s3-<16 hex>` no cambia, que es la que comprueba `spool_owner_in`: el protocolo entra en lo que se
  resume.
- Las esperas de `SpooledBackend` por borrados siguen; sobran, y no hacen daño.
- El driver tiene que seguir recogiendo el directorio en `max_list_bytes` (`landing::take`). Por ahí dice también su
  `spool_owner`, que un decorador de fuera oculta con su tipo: sin él, lo encolado con uno y sin el modo se entregaba en
  la otra disposición. Con un decorador que no reenvía `max_list_bytes` sigue sin saberse.
- Una creación encolada puede seguir resucitando una clave borrada, como dice `spool.rs`: es de la cola, no del
  servidor.

Hecho. `spool_owner` ya incluía el modo; solo quedaba quitar el rechazo. Una entrega cortada en cualquier petición la
termina la siguiente, y lo que otro haya escrito encima se queda (`tests/s3_semantics/ballots/queueing.rs`).

### 8.4 Reloj

- Ninguno de los dos protocolos usa la hora: ni para ordenar, ni para caducar, ni para dar a nadie por muerto.
- La hora del servidor se aprende de la cabecera `Date` de cada respuesta (`s3/store_time.rs`), y sigue igual. MEGA no
  está entre los relojes fiables de `is_clock_kept`, y así debe quedar.
- **`with_stored_times` cambia de significado.** `LastModified` es del objeto `a`, y si otro terminó la escritura es la
  hora de quien la terminó. `clock_skew::repair` corrige fechas con eso. Así que solo se puede decir la hora si la
  papeleta de `a` es la de origen; si no, no se dice ninguna, como ya hacen los motores locales. Para saberlo desde el
  nombre, `o` tiene que ser la parte al azar de la papeleta con la que se escribió por primera vez.

Hecho, en `Content::stored_at` (`s3/ballots/objects.rs`). `repair` deja lo que otro terminó como `WhyLeft::NotSaid`, sin
tocarlo. Lo que su propio escritor tuvo que volver a proponer tampoco dice la hora.

### 8.5 Copias, migraciones y otras herramientas

Van por `Backend`, y no notan nada. Copiar el bucket con `rclone` u otra vale si nadie escribe mientras. Entrar o salir
del modo es una copia lógica a otro bucket, nunca un cambio en el sitio.

## 9. Limpieza

**Papeletas.** Tras cada escritura, lo de papeleta menor. Tras un borrado, lo hace quien lo ha escrito: todo, en dos
lotes y con el primero confirmado. Aquí no basta una página: si el listado está cortado, hay que seguir hasta que no
quede nada menor, o al quitar el borrado reaparece un valor viejo. Con un valor también se sigue, por B4. Un `sweep` nuevo, que recorre la raíz, para lo que
dejen los procesos muertos: papeletas menores que un valor firme, `a` sin su `p`, borrados firmes, siempre con uno
propio encima (regla Q), y datos de `put_stream` sin usar. Este último es lo único que necesita edad, porque una subida
lenta puede seguir viva: un día, por la hora del servidor. Una `p` sin valor de una clave ausente se quita proponiendo
la ausencia, nunca borrándola directamente. Un `a` sin su `p`, en cambio, se borra sin más, también si es lo único que
hay. Pero el último nombre de una página cortada no dice nada: su `p` puede ser el primero de la siguiente.

Es [`arbitration::sweep`](../crates/s3db/src/arbitration.rs), y lo hace [`s3/ballots/sweep.rs`](../crates/s3db/src/s3/ballots/sweep.rs),
página a página. Lo que no estaba decidido arriba:

- **Un turno quita el suyo a quien esté escribiendo**, y a este se le puede acabar contestando `Unconfirmed`. No se pierde
  nada, pero no hace falta: una clave que necesita papeleta (borrado, a medias o con `p` de más) también espera un día
  desde su objeto más reciente. Lo que no necesita papeleta se borra sin mirar la edad, como hace cualquier escritura.
- **La edad de una subida** es de un día más lo que puede tardar en llegar al ritmo más lento que el driver aguanta
  (16 KiB/s): hay servidores en los que `LastModified` es el momento en que empezó, y 5 GiB son casi cuatro días. La hora
  es la de `store_clock::listed`: si el servidor no la dice, no dice cuándo se guardó, o los relojes no concuerdan, se
  queda.
- **Si la fuente desaparece bajo una copia viva**, `CopyObject` contesta que no existe y no guarda nada: la escritura falla
  sin haberse hecho. Salvo que otra copia anterior se quedara sin respuesta: entonces no se sabe. Está en el modelo.
- **Con más `p` por encima del valor que objetos en una página**, lo de debajo no sale en ella: se toma una papeleta y se
  propone el mismo valor, como en B4.
- **Una clave dañada** se deja como está y se cuenta, y no impide limpiar las demás.

**Subidas.** Cuando `C(n)` está guardada:

1. Abortar **todas** las `U(n, i)`, y comprobar con `ListParts` que ya no están.
2. Solo entonces, borrar las `D(n, i)`, las propuestas de la versión `n` que perdieron y `C(n−1)`.

Un escritor atrasado, con la versión `n−1` en la mano, encuentra entonces una de estas dos cosas. O la subida muerta y
`D` en su sitio, y propone lo ya decidido, que no cambia nada; o todas muertas, y al listar ve una versión más nueva.
Nunca una subida viva sin la `D` que la precede. Si vuelve a escribir `C(n)` o `D(n, i)` tras la limpieza son basura:
manda la versión mayor. Las subidas que nadie nombra se encuentran con `ListMultipartUploads`, y también necesitan edad:
su dueño puede no haber guardado aún la propuesta.

## 10. Datos dañados u hostiles

Quien tiene credenciales de escritura puede borrar el bucket. No se intenta impedir eso, sino no empeorarlo y no fallar
de formas raras. Todo se comprueba una vez, al leer un listado:

| Qué | Respuesta |
|---|---|
| Un nombre bajo la raíz con otra forma, un escapado que no es el único posible, un contador de más de 2⁴⁸ | `Corrupt` para esa clave. No se ignora: puede ser de una versión futura, y saltárselo sería perder una escritura. El límite del contador evita que se desborde |
| Una `p` inventada con el último contador, 2⁴⁸ justo | La clave se queda sin papeletas mayores: `Corrupt` al escribir o borrar, y también al leer, listar y en `forget_key` si su último valor no es firme. `sweep` la da por fallida. **No tiene arreglo automático**, abajo |
| Dos `a` con la misma papeleta | `Corrupt`: las papeletas no se repiten |
| Un `a` con su propio `o` en `r`, o con más de tres | `Corrupt`: nadie se sustituye a sí mismo, y más serían de otra versión |
| Un `a` que no mide lo que dice su nombre | No cuenta, y se borra (B10). `Corrupt` si es mayor que el último valor y una `p` lo nombra como firme: alguien lo vio entero |
| Dos `a` con el mismo `o` y distinto tamaño en el nombre | `Corrupt`: una copia conserva el nombre |
| Dos `a` con el mismo `o` y distinto `ETag` | Vale el de menor papeleta, del que salen los demás, y se vuelve a copiar encima (B10) |
| Un `r` que no es de ninguna escritura conocida | Normal: se ha limpiado. No aclara nada |
| Una `p` con cuerpo, o un borrado con cuerpo | `Corrupt` |
| `c` que nombra una papeleta que no está | Normal: se ha limpiado. Si es mayor que la suya, `Corrupt` |
| Muchas `p` sin valor por encima | Sección 4.4, B4 |
| Un listado que no avanza, con claves ajenas o demasiado largo | Lo que ya comprueban `listing.rs` y `answer_limit.rs` |
| Un valor viejo copiado con una papeleta mayor | **No se detecta** aquí: es volver atrás, y en S3 normal también se puede. Lo sellado va atado a su clave, y el registro de commits encadena resúmenes |
| Una marca del modo dañada | `Corrupt`, también al leer |

**El último contador.** Ningún límite evita que alguien invente la última papeleta que admite. Una mayor no la hay; darla
por dañada deja la clave igual de parada; y saltársela, o borrarla sin más, solo valdría si nadie de verdad pudiera tenerla,
pero quien escribe toma siempre la siguiente a la mayor que ve: bastaría con inventar la anterior. A igual contador se
puede ganar con un azar menor, y tampoco sirve contra quien pone ceros. Escribiendo no se llega: a mil papeletas por
segundo son casi nueve mil años. Así que esa `p` no es de ningún proceso, y se arregla borrando ese objeto a mano, con
cualquier herramienta de S3: el valor que hubiera sigue ahí. Quien puede inventarla puede también borrar la clave.

Con subidas además: identificadores de subida de un registro dañado, que van en la URL y hay que validar antes; más de
`m` subidas; una propuesta cuyo SHA-256 no es el de su nombre; y una `D` que no coincide con `ListParts`.

Los errores no llevan nombres completos de clave sin pasar por `redact`.

## 11. Comprobación del protocolo

### Lo hecho

Un modelo en Python que ejecuta los dos protocolos sobre un almacén en memoria, con el orden de las peticiones al azar.
Cuatro clientes, tres operaciones cada uno, una clave. Cualquier petición puede perder la respuesta y llegar en
cualquier momento posterior o nunca, cualquier proceso puede morir entre dos peticiones y, en las subidas, cualquier
subida puede desaparecer en cualquier momento. Cada historia se comprueba entera: tiene que existir un orden de las
operaciones que la explique (linealizable).

| Qué | Ejecuciones | Incorrectas |
|---|---|---|
| Papeletas | 250 000 | 0 |
| Subidas | 210 000 | 0 |
| Papeletas sin el listado del paso 5 | 20 000 | 5 687 |
| Papeletas sin la regla V | 40 000 | 18 |
| Papeletas sin la regla R | 20 000 | 18 |
| Subidas sin heredar el valor de una muerta | 20 000 | 579 |
| Subidas sin volver a mirar tras guardar `D` | 60 000 | 12 |
| Subidas sin la regla de A3 | 20 000 | 2 |

A3 lo encontró el modelo: la primera versión de los dos protocolos lo tenía.

Después, el mismo protocolo de papeletas **en Rust**, en
[`tests/arbitration_model`](../crates/s3db/tests/arbitration_model/main.rs). Los casos pequeños se recorren enteros, con
todos los órdenes de llegada, dos procesos con dos papeletas cada uno o tres con una o dos, y una petición sin
respuesta. Los grandes, al azar: de 3 a 5 procesos con cuatro operaciones, una o dos claves, páginas pequeñas,
contenidos que se repiten, borrados sin condición, `sweep` y listados de varias claves. Tras cada petición que llega se
comprueba también lo que leería cualquiera en ese instante. Y cuando todos acaban, que un `sweep` no deja más contenido
que el último valor, ni nada de una clave borrada, aunque lo que siga en camino no llegue nunca. Las pruebas de siempre
recorren los casos más pequeños en medio minuto; los demás están en las que acaban en `for_longer`, con `--ignored`.

- Con todas las reglas no aparece ningún fallo.
- **B9** lo encontró el modelo: la primera versión de este diseño dejaba que cualquiera quitara un borrado firme. Hacen
  falta cuatro procesos, y ninguna respuesta perdida. Al azar es raro: la primera vez salió en la ejecución 245 318.
- Al quitar cualquiera de estas reglas, falla: la V; la R, y cada una de sus condiciones por separado; no reenviar una
  `p`; nombrar en `c` solo lo firme; el listado del paso 3; conservar `o` al terminar lo de otro; el listado del paso 5,
  y mirar en él la propia `p`; limpiar solo tras el paso 5; no borrar las `p` mayores que el último valor; la Q; borrar
  los `a` sin su `p`; esperar a los borrados menores, los de todas las páginas; no tomar por ausente una página cortada y
  sin valor; leer las demás páginas solo después de la propia `p`; dar un `o` nuevo a la ausencia que deja quien no
  encuentra nada; no dar por no hecha una copia cuya fuente ha desaparecido si otra anterior no tuvo respuesta; volver a
  listar una clave partida entre dos páginas; no contar un valor cortado; no dar por enviado uno que se ve con otros bytes, ni
  por no escrito uno así que otro ha sustituido; no dar por no escrito lo que se ve cortado si antes se envió con
  otra papeleta; cerrar también las `p` por encima del valor antes de olvidar una clave de
  datos; en la regla R, mirar también con qué papeletas se envió antes; en la regla O, esperar a que el valor sea firme, también con el turno ya tomado y para contestar que no se sabe, y
  no tomar por la misma dos ausencias, ni dar por no escrito el propio sin buscarlo antes en `r`; en la R, no
  cambiar de papeleta por volver a proponer el valor propio que ya se ve; y S1.
- También si se pierde el `r` de un valor al volver a escribirlo. Con la regla O sola no daba respuestas falsas, solo menos;
  con la N, el que falta parece no haber existido. Y en la N, si se toman por anteriores las `p` que aparecen cuando el valor
  propio ya puede haber contado, o si se toma por completo un `r` sin sitio para más.
- El servidor puede cortar cualquier valor al llegar (B10), también con claves que no caben en una página. Nadie nombra nunca
  como firme uno cortado. Y puede cambiar sus bytes, esto solo con claves que caben en una página.
- También con páginas en las que no cabe la clave, un proceso solo puede usarla siempre y `sweep` la limpia.
- En la regla R, una clave ausente no es «la misma escritura» que otra ausencia anterior.
- La comprobación del paso 3 de que no hay papeleta mayor solo ahorra peticiones: el paso 5 ve lo mismo.
- Crear sin el listado del paso 1 (4 peticiones, sección 6) no añade fallos.

**No es una demostración.** El de Python es al azar y no exhaustivo, con una sola clave, supone S1 a S6 ciertas, y no
modela las propuestas separadas de las subidas, `put_stream`, los listados de varias claves ni el modo de crear de la
sección 3.5. Los guiones no están en el repositorio.

En el servidor de verdad, un prototipo de las papeletas no aceptó nunca dos escrituras sobre la misma versión: en más
de 200 aceptadas con 2 a 8 escritores ([cifras](measurements-s3.md#también-escribir-una-clave-propia-y-después-listar)).

### El sondeo del driver

Antes de la primera escritura, bajo `.conf/s3-delete-probe/`, como hoy `ensure_conditional_put`:

1. **S1, cuatro escritores y tres rondas.** Cada uno abre su conexión, espera a los demás, escribe una clave propia y
   lista. Si dos no se ven mutuamente, o uno no se ve a sí mismo, `Refused`, y se recuerda.
2. Un borrado, y un listado que no lo tiene que enseñar.
3. El `ETag` del listado es el MD5 de lo escrito, también tras `CopyObject`. Sin eso los `etag` no son los de hoy.
4. El orden del listado es el de los bytes, con `!` y `"`, y `start-after` se cumple.
5. Una respuesta que falta no decide nada: falla esa escritura y se vuelve a sondear.

Con subidas, además: cuatro que suben la misma parte y gana uno, `ListParts` lo enseña, otra subida abortada contesta
`NoSuchUpload` a `ListParts` y a la parte, y sigue así al repetir.

**El sondeo no demuestra nada.** Descarta un servidor que falla casi siempre, desde una máquina y en ese momento. El de
hoy tiene la misma limitación, pero sobre algo que AWS y R2 documentan; aquí no hay documento detrás.

Tampoco hay un control posterior que lo sustituya: con lo que queda en los nombres, una carrera normal y una en la que
falló S1 se ven igual.

### Plan de pruebas

Todo contra un falso servidor en la propia máquina, como [`s3_semantics.rs`](../crates/s3db/tests/s3_semantics.rs), y
solo por la API pública.

1. **El modelo, en Rust**, junto al de `commit_log_model`, con `cargo test`: exhaustivo para dos escritores y un
   borrado, y al azar para más. Cada regla se quita con un interruptor, y tiene que fallar.
2. **El falso servidor** necesita: condiciones que se solapan (ya existe, `TakesOverlapping`), `PUT` que llega tarde o
   se contesta y se corta, página de listado pequeña, listados atrasados y `CopyObject`. Con subidas, además, su ciclo
   entero con las muertes medidas.
3. **Corte en cada petición.** Para cada método, se corta en la petición `k` de todas, antes y después de aplicarla, y
   se comprueba lo que ven otro lector y otro escritor.
4. **Atrasados.** Un `p` y un `a` que se sueltan tras otra escritura, tras un borrado y tras borrar del todo.
5. **Listados atrasados**: el sondeo los rechaza. Y otra prueba que deje escrito que, pasado el sondeo, se pierde una
   escritura (B1): documenta el límite.
6. **Cada fila de la sección 10**, y nombres con todos los caracteres hasta `"`.
7. **Las pruebas que ya hay de `Backend`** (`delete_cas`, `transactions`, `spool_*`, `retry_in_doubt`, `unanswered`,
   `lsm_*`, `db/`) con el modo activado sobre el falso servidor.
8. **Servidor real**, `real_s3_measure` con el modo, y una prueba de horas en `rtx` con dos máquinas y, a poder ser,
   desde otra red.

## 12. Coste

Papeletas, sin disputa. «Antes» es lo que hace el driver en un servidor con condiciones.

| Operación | Antes | Papeletas | Subidas (cálculo, `m` = 3) |
|---|---|---|---|
| Leer | 1 `GET` | 1 `LIST` y 1 `GET` | Igual |
| Leer una clave ausente | 1 `GET` | 1 `LIST` | Igual |
| Sustituir | 1 `PUT` | 3 `LIST`, 2 `PUT`, y 1 `DeleteObjects` después | 1 `LIST`, abrir 3, 3 `ListParts`, 1 parte, 3 `PUT`, y después abortar 3, comprobar 3 y 1 borrado |
| Crear | 1 `PUT` | Lo mismo que sustituir | El doble |
| `Conflict` conocido | 1 `PUT` | 1 `LIST` | 1 `LIST` |
| Borrar | 1 `DELETE` | 3 `LIST`, 2 `PUT`, 2 `DeleteObjects` | Como sustituir, y la clave conserva sus subidas |
| Subir un fichero (`put_stream`) | 1 `PUT` y 1 `HEAD`, con lo que se pregunta antes | Lo de crear o sustituir, con una copia en vez del segundo `PUT`, y 1 `PUT`, 1 `HEAD` y 1 `DeleteObjects` más | Sin calcular |
| Borrar 100 claves juntas | 1 `DeleteObjects` | 300 `LIST`, 200 `PUT`, 2 `DeleteObjects` | Como borrarlas una a una |
| Listar 1 000 claves | 1 página | 3 páginas, de 499 claves | 1 página o más |
| En reposo, por clave | 1 objeto | 2 objetos, uno vacío | 2 objetos y 3 subidas sin terminar |

**Lo que limita a MEGA son los cambios, no las peticiones.** Admite unos 50 por segundo en todo el bucket, y cada `PUT` y cada
objeto borrado es uno ([medidas](measurements-s3.md#cuántos-cambios-acepta-por-segundo)). Crear son 2, sustituir 4, y borrar 6: la
papeleta y el borrado, y quitar esos dos y los dos que había. Así que `delete_many` no puede pasar de unas 8 claves por
segundo con este formato, se haga como se haga. Juntar los listados de varias claves quitaría casi todos los `LIST`, pero no
bajaría ese tiempo, y cada clave tendría la papeleta puesta durante más rato.

El `PUT` de MEGA tiene una cola de unos 3 s en alrededor de una de cada veinte, y aquí hay dos seguidos: con un solo
escritor, el p95 medido es de 3,4 s. No se sabe cómo cobra MEGA las peticiones, los objetos vacíos ni las subidas sin
terminar.

## 13. Decisiones del dueño

| # | Decisión | Opciones | Recomendación |
|---|---|---|---|
| D1 | ¿Se hace? | a) No, y se sigue rechazando MEGA S4. b) Papeletas. c) Subidas, como se aceptó | **b)** si se quiere usar MEGA S4 y se acepta que depende de una consistencia sin documentar; si no, **a)**. **No c)**: necesita b) para crear y recuperar claves. Antes de decidir conviene preguntar a MEGA si los listados son consistentes: es barato, y cambia la respuesta |
| D2 | API pública | a) `S3Params::arbitration: Option<Arbitration>`, con `Arbitration` `#[non_exhaustive]`. b) Un driver aparte. c) Una *feature* de Cargo | **a)**, solo en `s3`, con un nombre que avise: `experimental_arbitration = "ballots"`. `S3Params` ya es `#[non_exhaustive]`, así que no rompe. Una versión anterior rechaza la configuración, por `deny_unknown_fields`, que es lo que interesa. Nunca se activa sola |
| D3 | Si el servidor sí cumple las condiciones | a) Usar el modo igualmente. b) Negarse | **a)**. La disposición no puede depender de lo que diga un sondeo ese día |
| D4 | Bucket con la marca y modo sin activar | a) Fallar solo al escribir y al abrir una base. b) También en la primera lectura, un `GET` más por backend para todos | **a)** |
| D5 | Formato | a) Raíz propia y bucket vacío para empezar. b) Convivir con objetos normales | **a)**. Queda fuera de la promesa de compatibilidad mientras sea experimental, con versión en la marca |
| D6 | Alcance | a) Todo `Backend`. b) Solo lo que el motor de `db` necesita | **a)**, pero sin la mejora de `delete_many`, que va aparte. Un `Backend` a medias es una trampa |
| D7 | Versión | a) 0.9.0. b) Después, en una 0.9.z | Decidido por el dueño: **a)**, la 0.9.0 espera a que este modo esté terminado y validado |
| D8 | Qué se promete | a) «Experimental, no lo uses como única copia». b) Lo mismo que en los demás | **a)**, en la documentación y con un aviso en el registro cada vez que se abre |
| D9 | Quién quita un borrado firme (B9) | a) Solo quien lo escribió; `sweep` pone antes el suyo encima. b) Nadie: el borrado se queda para siempre, dos objetos vacíos por clave borrada (sin probar en el modelo). c) Lo del diseño, que pierde datos | **a), aceptada**: es la regla Q |

## 14. Pasos

Cada uno se puede integrar solo, y nada se puede activar hasta el 6.

1. El modelo en Rust, con las reglas V, R y Q y el borrado completo. Hecho: encontró B9, y la regla Q lo cierra.
2. Los nombres: papeletas, escapado y su lectura estricta. Hecho, en `s3/ballots/names.rs` y `objects.rs`.
3. El falso servidor: `PUT` tardíos, listados atrasados y `CopyObject`. Hecho.
4. Decidir sobre una clave: listar, dejar firme, proponer, limpiar. Hecho, en `s3/ballots/deciding.rs`. El valor de otro se
   termina con `CopyObject`.
5. `get`, `get_range`, `put_cas`, `delete_cas` y `delete`, con el error de duda y su paso por `RetryBackend`. Hecho.
6. La opción pública, la marca del modo y el sondeo. Hecho. Con el modo, la marca también se comprueba al leer.
7. `list_page`, `list_prefix` y `delete_many`. Hecho, en `s3/ballots/listing.rs` y `batch.rs`. Con ellos se crea un llavero
   y se abre una base.
8. `put_stream` y las descargas. Hecho, en `s3/ballots/streams.rs`. Lo subido que deja un proceso muerto, o una llamada que
   se abandona cuando ya se ha subido todo, se queda en `.s3db-ballots-data/` hasta que lo quite `sweep`.
9. Spool, `forget_key`, reloj y `sweep`. Hecho.
10. Las pruebas que ya hay, con el modo. Después, el servidor real, en `rtx` y durante horas.
11. Documentación: la guía de configuración, `measurements-s3.md` y las notas de versión.

## 15. Lo que no se ha comprobado

- S1 y S2 desde redes o regiones distintas o con el servidor degradado (horas seguidas desde dos máquinas,
  probablemente con la misma conexión, sí: [medidas](measurements-s3.md#horas-seguidas-desde-dos-máquinas)). **Es de lo
  que depende todo.**
- `CopyObject` desde otra región o con el servidor degradado. En condiciones normales es todo o nada hasta 5 GiB
  ([medidas](measurements-s3.md#copiar-objetos-grandes)).
- Qué esperas dan un ritmo aceptable con más de dos escritores por clave.
- Límites de ritmo: el prototipo no pasó de unas pocas peticiones por segundo y clave.
- Cuánto dura una subida sin terminar, cuántas puede haber y qué cuestan.
- Que MEGA no cambie nada de esto. Que una parte no se repite está escrito; la consistencia, no.
