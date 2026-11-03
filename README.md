# Proyecto 4 · Big Data urbano en Valencia

## Descripción y objetivo

Ingesta batch de datos abiertos de **tráfico, calidad del aire y meteorología** de Valencia (Geoportal del Ayuntamiento, portal CKAN y AEMET OpenData). Como no existe histórico público de tráfico ni de calidad del aire horaria desde 2023, el proyecto construye su propio histórico guardando "fotos" periódicas de cada fuente, y lo completa con el histórico de aire 2016–2022. Ese conjunto será la base del modelo de NO₂ del Bloque 9.

## Arquitectura

```mermaid
flowchart LR
    REC["recolector.py<br/>cron · MacBook Air 2013"]

    REC -->|consulta paginada| GEO["Geoportal<br/>espiras · tramos · estado · aire · meteo"]
    REC -->|api_key · 2 peticiones| AEM["AEMET<br/>estación 8416"]
    REC -->|escribe| PAR[("&lt;fuente&gt;/fecha=AAAA-MM-DD/<br/>*.parquet")]
    REC -->|anota| LOG[("_registro/ejecuciones.csv")]

    PAR -->|pendrive + rsync| DR[("data/raw en el repositorio")]
    LOG -->|se fusiona| DR

    HIS["historico_aire.py<br/>carga única"] -->|datastore_search| CK["CKAN opendata.vlci"]
    HIS --->|escribe| DR

    classDef script fill:#4f6bed,stroke:#2b3fa8,stroke-width:2px,color:#ffffff
    classDef fuente fill:#f5a524,stroke:#b5730a,stroke-width:2px,color:#1f1f1f
    classDef fichero fill:#d7f0dd,stroke:#2f8f4e,stroke-width:2px,color:#1f1f1f
    classDef destino fill:#2f8f4e,stroke:#1d5e32,stroke-width:3px,color:#ffffff

    class REC,HIS script
    class GEO,AEM,CK fuente
    class PAR,LOG fichero
    class DR destino
```

## Estructura del repositorio

La ingesta se reparte en dos carpetas según su tipo (ver el apartado 6 del Bloque 1, *Ingesta puntual vs programada*). Los nombres de carpeta son los que fija el enunciado.

```
# --- Ingesta ---------------------------------------------------------------------------------
recolector/                # ingesta PROGRAMADA (cron): fotos periódicas del Geoportal y AEMET
├── recolector.py          #   autónomo (solo requests + pyarrow), para copiarlo tal cual a un servidor
└── crontab.txt            #   frecuencia de cada fuente
ingesta/                   # ingesta PUNTUAL: se ejecuta una sola vez
└── historico_aire.py      #   histórico horario de calidad del aire 2016–2022 (CKAN)
docker-compose.yml         # Apache NiFi (ampliación: la captura de espiras como flujo)
nifi/                      # definición del flujo NiFi exportada (.json)

# --- Datos y ejecución -----------------------------------------------------------------------
data/raw/                  # datos crudos del pipeline, en Parquet particionado (fuera de Git)
logs/                      # salida de cron y de la carga del histórico (fuera de Git)
.env.example               # variables necesarias; copiar a .env (fuera de Git) y rellenar

# --- Exploración inicial (no forma parte del pipeline) ---------------------------------------
exploracion/               # scripts del mini-ejercicio del apartado 3 (primeras pruebas con las fuentes)
data/exploracion/          # muestras JSON de esa exploración (fuera de Git)

# --- Bloques posteriores ---------------------------------------------------------------------
etl/, dashboard/           # vacías por ahora
```

## Puesta en marcha

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env                       # rellenar AEMET_API_KEY (gratuita en opendata.aemet.es) y la contraseña de NiFi
python recolector/recolector.py espiras tramos estado aire meteo aemet
python ingesta/historico_aire.py           # carga única del histórico de aire
docker compose up -d nifi                  # NiFi en https://localhost:8443/nifi (credenciales del .env)
```

---

## Bitácora de prácticas

### Bloque 1 · Práctica P4: ingesta de datos abiertos urbanos

#### Fuentes de datos

Todas las capas del Geoportal se consultan con `.../OPENDATA/<capa>/query?where=1=1&outFields=*&f=json`. La estructura de cada capa se puede ver con `.../<capa>?f=pjson`.

| Fuente (argumento) | Capa / endpoint | Registros | Campos principales | Actualización en origen | Histórico | Clave |
|---|---|---|---|---|---|---|
| Espiras (`espiras`) | `Trafico/MapServer/208` | ~1.211 puntos | `idpm`, `ih` (vehículos/hora), `fecha_actualizacion` (epoch ms), `angulo` | Cada hora | No | No |
| Tramos (`tramos`) | `Trafico/MapServer/188` | ~394 tramos | `idtramo`, `des_tramo`, `lectura`, `imv`, `estado`, `tipo_vehiculo` | Tiempo real | No | No |
| Estado (`estado`) | `Trafico/MapServer/192` | ~462 tramos | `idtramo`, `denominacion`, `estado` (0 fluido … 4 sin datos) | Cada 3 min | No | No |
| Calidad del aire (`aire`) | `MedioAmbiente/MapServer/156` | 11 estaciones | `nombre`, `no2`, `pm10`, `pm25`, `o3`, `so2`, `co`, `fecha_carg`, `calidad_am` | Horaria | No (solo CKAN 2016–2022) | No |
| Meteo municipal (`meteo`) | `MedioAmbiente/MapServer/157` | 5 estaciones | `nombre`, `temperatur`, `humedad_re`, `presion_ba`, `viento_vel`, `viento_dir`, `precipitac`, `fecha_carg` | Horaria | No | No |
| AEMET (`aemet`) | `opendata.aemet.es/opendata/api/observacion/convencional/datos/estacion/8416` | ~13–24 obs. horarias | `fint`, `ta`, `tamax`, `tamin`, `hr`, `prec`, `vv`, `dv`, `pres` | Horaria (devuelve las últimas ~24 h) | Sí, en otros endpoints de AEMET | **Sí** (`AEMET_API_KEY`) |
| Histórico aire | CKAN `opendata.vlci.valencia.es` · `datastore_search` | ~449.000 + ~201.000 filas | Contaminantes y meteo por estación y hora | Estático | 2016–2022 | No |

Fichas en el portal: [Geoportal de Valencia](https://geoportal.valencia.es/) · [opendata.vlci.valencia.es](https://opendata.vlci.valencia.es/) · [AEMET OpenData](https://opendata.aemet.es/).

#### Recolector

```bash
python recolector/recolector.py espiras tramos estado aire meteo aemet
```

- **Descarga:** una sola función para todas las capas ArcGIS, con paginación (`resultOffset` + `exceededTransferLimit`) y reintentos ante errores de red, 429 y 5xx (esperas de 10 y 20 s). La geometría se conserva como `longitud`/`latitud` en las capas de puntos y como JSON en `geometria` en las de líneas.
- **AEMET en dos pasos:** la primera petición, con la cabecera `api_key`, devuelve una URL en `datos`, y la segunda descarga las observaciones. La clave se lee del entorno o del `.env`. Las capturas se solapan y se deduplicarán en el Bloque 4.
- **Salida:** `data/raw/<ruta>/fecha=AAAA-MM-DD/<fuente>_AAAAMMDDTHHMMSSZ.parquet` (snappy), con la columna `captura_utc`.
- **Registro:** cada fuente de cada ejecución añade una línea a `data/raw/_registro/ejecuciones.csv` (`captura_utc, fuente, ok, filas, error`). Si una fuente falla, se registra el error y se sigue con las demás. El proceso termina con código ≠ 0 si alguna falló.

#### Programación con cron

El crontab está versionado en [`recolector/crontab.txt`](recolector/crontab.txt) y se instala con `crontab recolector/crontab.txt`. El recolector admite varias fuentes por llamada, así que las fuentes con la misma frecuencia van en la misma línea:

| Fuentes | Expresión cron | Frecuencia | Justificación |
|---|---|---|---|
| `estado` | `*/15 * * * *` | Cada 15 min (96/día) | En origen cambia cada ~3 min. Cada 15 min se recoge la evolución del tráfico a lo largo del día (horas punta, incidencias) sin multiplicar el volumen ni las peticiones al Geoportal. |
| `espiras`, `tramos`, `aire`, `meteo` | `5 * * * *` | Cada hora, en el minuto 5 (24/día) | Espiras, aire y meteo se actualizan cada hora en origen, así que capturar más a menudo solo repetiría el mismo dato. Tramos cambia más rápido, pero basta con una foto por hora para cruzarlo con aire y meteo, y así cuadra con las capturas que espera la práctica del Data Lake (Bloque 3). El minuto 5 da margen a que se publique la lectura de la hora. |
| `aemet` | `10 */6 * * *` | Cada 6 h (00:10, 06:10, 12:10, 18:10) | Cada respuesta trae las últimas ~24 h de observaciones horarias. Con 4 capturas al día, si una falla las siguientes cubren el hueco, y se respeta la cuota de la API (evita el 429). Los solapes se deduplican en el Bloque 4. |

```cron
*/15 * * * *  cd /Users/diegoc/bigdata/bigdata-p4-valencia && .venv/bin/python recolector/recolector.py estado >> logs/recolector.log 2>&1
5 * * * *     cd /Users/diegoc/bigdata/bigdata-p4-valencia && .venv/bin/python recolector/recolector.py espiras tramos aire meteo >> logs/recolector.log 2>&1
10 */6 * * *  cd /Users/diegoc/bigdata/bigdata-p4-valencia && .venv/bin/python recolector/recolector.py aemet >> logs/recolector.log 2>&1
```

- **Rutas absolutas:** cron arranca con un `PATH` mínimo y desde `$HOME`. Por eso se hace `cd` al proyecto y se usa el Python del `.venv`. El propio recolector también trabaja con rutas absolutas.
- **Log:** la salida estándar y los errores van a `logs/recolector.log` (`>> … 2>&1`), que queda fuera de Git. El registro estructurado de cada ejecución está en `data/raw/_registro/ejecuciones.csv`.
- **Volumen estimado:** 124 ejecuciones y ~196 líneas de registro al día, unos 18 MB de Parquet diarios (unos 14 MB son de `estado`).
- **Dónde se ejecuta:** no había acceso al servidor del centro, así que la recogida se hace en local, en un Mac con macOS. cron no se ejecuta mientras el equipo está en reposo y no recupera después las ejecuciones perdidas. Durante la recogida, el Mac permanece enchufado, con la tapa abierta y con `caffeinate -s` activo para evitar el reposo. Cualquier hueco que aparezca en `ejecuciones.csv` se debe a esto, y es el motivo por el que el enunciado recomienda un servidor siempre encendido. El crontab funciona igual en Linux: solo habría que cambiar la ruta del proyecto.
- **Cambio a un Mac dedicado (2/11/2026):** para tener un periodo de recogida continuo, el recolector pasó a un **MacBook Air 2013 siempre encendido** (macOS Big Sur 11.7, Python 3.12, pyarrow 15.0.2 + numpy 1.26.4). Está enchufado, con la tapa abierta y con el reposo desactivado mediante `pmset -c sleep 0`. En ese equipo, pyarrow 16 y 17 dan *segmentation fault* al importarse, por eso se fija la 15.0.2. El recolector solo usa funciones disponibles en esa versión, y sus Parquet se leen sin problema con pyarrow 21. El crontab es el mismo, cambiando solo la ruta. El Mac principal hizo su última captura el 2/11 a las 10:30 y el dedicado la primera a las 10:45, así que el relevo no dejó ningún hueco. Los datos de las dos máquinas se juntan copiando las carpetas, que nunca se pisan porque cada Parquet lleva la hora en el nombre, y fusionando `ejecuciones.csv` por `(captura_utc, fuente)`.

**Recogida en el Mac principal** (evidencia, a partir de `data/raw/_registro/ejecuciones.csv`; días en UTC):

| Día | estado | espiras | tramos | aire | meteo | aemet |
|---|---|---|---|---|---|---|
| 29/10 (instalación ~19:29 UTC) | 19 | 5 | 6 | 5 | 11 | 2 |
| 30/10 | **96** | **24** | **24** | **24** | **24** | **4** |
| 31/10 | **96** | 24 (23 ok) | 24 (23 ok) | 24 (23 ok) | 24 (23 ok) | **4** |
| 1/11 | **96** | **24** | **24** | **24** | **24** | **4** |
| 2/11 (hasta 09:30 UTC) | 39 | 10 | 10 | 10 | 10 | 1 |

- Tres días completos (30/10, 31/10 y 1/11), con exactamente las capturas esperadas: 96 de `estado`, 24 de cada fuente horaria y 4 de AEMET.
- El 29/10 tiene capturas extra de las pruebas (`meteo` cada minuto y `tramos` cada 15 min).
- **4 fallos, todos el 31/10 a las 23:05 UTC:** el Geoportal devolvió `400 Failed to execute query` para `espiras`, `tramos`, `aire` y `meteo` en la misma ejecución. Fue un error puntual del servidor, porque la captura de la hora siguiente salió bien. Cada fallo quedó registrado (`ok=0` y el mensaje de error) sin afectar al resto de capturas, y `estado`, que se lanza en otra línea del crontab, siguió funcionando.
- **Ajuste del 29/10:** al principio `tramos` iba cada 15 min. Se pasó a una vez por hora para que cuadrara con las capturas que espera el Bloque 3 (24/día para espiras, tramos, aire y meteo; 96 para estado; 4 para AEMET). Las capturas de `tramos` hechas cada 15 min antes del cambio se han conservado.
- **Prueba:** antes de instalarlo se probó una línea `* * * * *` con `meteo`, que generó una captura por minuto, apuntada en el registro.

#### Carga del histórico de aire 2016–2022

```bash
python ingesta/historico_aire.py            # se salta los orígenes ya descargados
python ingesta/historico_aire.py --forzar   # repite la descarga
```

| Origen | Recurso CKAN | Filas | Columnas | Fechas | Salida |
|---|---|---|---|---|---|
| `2016_2021` | `4be7248b-9597-4017-89af-82a9b6e2382f` (*Datos horarios de calidad del aire desde 2016*) | 449.026 | 28 | 2016-01-01 → 2021-12-31 | `data/raw/calidad_aire/historico/origen=2016_2021/` (7,3 MB) |
| `2021_2022` | `19b5a1a7-5888-4d3e-b69b-3c1436d64e6e` (*Datos por horas calidad aire 2021-2022*) | 201.480 | 31 | 2021-01-01 → 2022-12-31 | `data/raw/calidad_aire/historico/origen=2021_2022/` (5,3 MB) |

- **Descarga:** `datastore_search` paginado de 32.000 en 32.000 filas, ordenado por `_id` para que la paginación sea estable, y con los mismos reintentos que el recolector. Cada página se guarda como un `part-NNNNN.parquet` (snappy). La carga completa tarda menos de un minuto.
- **Valores sin alterar:** todas las columnas se guardan como texto, con un esquema explícito `string`, tal cual las devuelve CKAN. Los nulos se mantienen como nulos. Se comprobó que filas tomadas al azar de los Parquet son idénticas a las de la API y que no hay `_id` repetidos.
- **Nombres de columna:** solo se normalizan (minúsculas, sin tildes ni espacios): `PM2.5` → `pm2_5`, `Velocidad del viento` → `velocidad_del_viento`. Se conserva `_id` (el identificador de fila de CKAN) para que no choque con la columna `Id` del recurso 2021–2022. El script aborta si dos nombres coinciden tras normalizarlos.
- **Idempotente:** si `origen=<origen>/` ya existe, no se descarga de nuevo, salvo con `--forzar`. La descarga se escribe en una carpeta oculta (`.origen=<origen>.tmp`) y solo se renombra al final, si el número de filas coincide con el `total` de CKAN. Así, una descarga cortada nunca deja un origen a medias que se dé por bueno.

Problemas detectados, que se dejan tal cual para el Bloque 4:

- **Formatos de fecha distintos:** `2016-01-01T00:00:00` en un recurso y `2021-01-01` en el otro.
- **Hora en cuatro formatos:** `0:00:00`, `14:00:00`, `6:00` y `15:00`.
- **Día y mes intercambiados** en el recurso 2021–2022. Por ejemplo, `fecha = 2022-10-05` con `dia_del_mes = 10`.
- **Solape:** los dos orígenes contienen el año 2021 completo, así que habrá que deduplicar al juntarlos.
- **Columnas extra:** el recurso 2021–2022 trae `id`, `fecha_creacion` y `fecha_baja`.

#### Incidencias con las fuentes

- **Espiras:** en la captura del 29/10/2026 había 214 de 1.211 puntos con `ih = null` (sin lectura) y 28 con `ih = -1` (centinela "sin dato"). `hora_actualizacion` siempre llega nula y `fecha_actualizacion` viene en epoch ms.
- **Calidad del aire:** no todas las estaciones miden todos los contaminantes. Boulevar Sur y Viveros no dan PM10 ni PM2.5, y 5 de las 11 estaciones no dan `o3` ni `so2`. Las agregaciones tendrán que ignorar los nulos.
- **AEMET:** la codificación puede ser ISO-8859-15 en lugar de UTF-8 (se prueba UTF-8 y, si falla, latin-1), y los errores llegan dentro del JSON (`estado ≠ 200`) aunque el HTTP sea 200.
- **ArcGIS:** también devuelve los errores con HTTP 200 y un campo `error`, así que el recolector lo comprueba de forma explícita.

#### Ampliación: Apache NiFi

La captura de espiras (capa 208) se ha montado también como flujo de NiFi, para compararla con el script. La definición exportada está en [`nifi/P4_espiras.json`](nifi/P4_espiras.json) (Process Group `P4 espiras`) y se importa con *Upload Flow Definition*.

```
InvokeHTTP → EvaluateJsonPath → SplitJson → UpdateAttribute → PutFile
```

| Procesador | Configuración |
|---|---|
| `InvokeHTTP` | `GET` a la misma consulta que el recolector (`.../Trafico/MapServer/208/query?where=1%3D1&outFields=*&outSR=4326&f=json`). Programado con *CRON driven* `0 5 * * * ?` (formato Quartz, con segundos): minuto 5 de cada hora, como el crontab. Los 1.211 puntos llegan en una sola respuesta, sin `exceededTransferLimit`. |
| `EvaluateJsonPath` | `features = $.features`, con destino `flowfile-content`: se queda solo con el array de puntos. |
| `SplitJson` | `$.*`: un flowfile por espira (1.211 por captura). |
| `UpdateAttribute` | `filename = espiras_${now():format("yyyyMMdd'T'HHmmss'Z'", "GMT")}_${fragment.index}.json`. No está en el enunciado, pero `PutFile` no sabe generar por sí solo un nombre con marca de tiempo. |
| `PutFile` | `/opt/nifi/datos/p4_espiras/fecha=${now():format("yyyy-MM-dd", "GMT")}`, con *Create Missing Directories*: misma partición por fecha que el recolector. |

- **Instalación:** [`docker-compose.yml`](docker-compose.yml) con `apache/nifi:2.10.0`, la versión usada en clase, en lugar de la 1.28.1 del enunciado. Interfaz en https://localhost:8443/nifi, con usuario y contraseña leídos del `.env` (`NIFI_USERNAME`, `NIFI_PASSWORD`).
- **Prueba (3/11/2026):** con *Run Once* en `InvokeHTTP` se generaron exactamente **1.211 ficheros** en `fecha=2026-11-03/`, copiados después a `data/raw/nifi/`. Luego se paró el Process Group, porque dejarlo activo generaría ~29.000 ficheros al día que el recolector ya cubre.
- **Problema durante el montaje:** al pegar la URL en `InvokeHTTP` se coló un espacio al principio. El procesador quedó inválido (triángulo amarillo) y no podía arrancar. El motivo solo se veía al pasar el ratón por el aviso de validación: `'HTTP URL' validated against ' https://...' is invalid because Not a valid URL`. Se arregló pegando de nuevo la URL sin el espacio.

**Script + cron frente a NiFi:**

| Aspecto | `recolector.py` + cron | NiFi |
|---|---|---|
| Tiempo de desarrollo | Más código al principio, pero una sola función sirve para las 6 fuentes: añadir una fuente es una línea en el diccionario. | Rápido para una fuente, sin escribir código. Pero cada fuente es un flujo configurado a mano, y detalles como el nombre del fichero obligan a añadir procesadores y a aprender Expression Language. |
| Depurar un fallo | Traza de Python en `logs/recolector.log` y una línea `ok=0` con el mensaje en `ejecuciones.csv`. Se reproduce lanzando el script a mano. | *Data Provenance* muestra el contenido y los atributos de cada flowfile en cada paso, y los *bulletins* marcan el procesador que falla. Muy cómodo para ver *dónde* se rompe un flowfile. Los errores de configuración no llegan a Provenance: aparecen como aviso de validación del procesador (p. ej., el espacio sobrante en la URL se localizó en el aviso de validación de `InvokeHTTP`). |
| Visibilidad en ejecución | Ninguna en vivo: el log y el registro se consultan después. | Contadores In/Out, colas y estado de cada procesador en tiempo real, en el lienzo. |
| Versionado en Git | Texto plano (`.py` y `crontab.txt`): los diffs se leen y se revisan bien. | Se exporta un JSON de ~21 KB con identificadores, posiciones en el lienzo y propiedades por defecto. Se puede versionar, pero sus diffs son difíciles de revisar. |
| Recursos en el servidor | Python ≥ 3.9 con `requests` y `pyarrow`. Funciona incluso en el MacBook Air 2013 dedicado. | Docker y una JVM: imagen de 2,4 GB y ~1,6 GB de RAM con el flujo parado. No cabría en el Mac dedicado. |
| Formato de salida | 1 Parquet por captura (~92 KB para las 1.211 espiras), con esquema y `captura_utc`. | 1.211 JSON por captura (~4,7 MB en disco), sin columna de captura salvo en el nombre. Habría que añadir un procesador de conversión (p. ej. `ConvertRecord`) para llegar a Parquet. |

**Conclusión:** para esta práctica, el script con cron es la opción adecuada: es ligero, cabe en un equipo modesto siempre encendido, se versiona bien y una sola función cubre todas las fuentes. NiFi compensa cuando hay muchos flujos distintos que vigilar en vivo, o cuando lo opera alguien que no programa, y siempre que haya un servidor con recursos para mantenerlo.
