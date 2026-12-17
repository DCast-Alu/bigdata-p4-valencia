# Proyecto 4 · Big Data urbano en Valencia

## Descripción y objetivo

Ingesta batch de datos abiertos de **tráfico, calidad del aire y meteorología** de Valencia (Geoportal del Ayuntamiento, portal CKAN y AEMET OpenData). Como no existe histórico público de tráfico ni de calidad del aire horaria desde 2023, el proyecto construye su propio histórico guardando "fotos" periódicas de cada fuente, y lo completa con el histórico de aire 2016–2022. Ese conjunto será la base del modelo de NO₂ del Bloque 9.

## Arquitectura

```mermaid
flowchart LR
    REC["recolector.py<br/>cron · Mac mini 2014"]

    REC -->|consulta paginada| GEO["Geoportal<br/>espiras · tramos · estado · aire · meteo"]
    REC -->|api_key · 2 peticiones| AEM["AEMET<br/>estación 8416"]
    REC -->|escribe| PAR[("&lt;fuente&gt;/fecha=AAAA-MM-DD/<br/>*.parquet")]
    REC -->|anota| LOG[("_registro/ejecuciones.csv")]

    PAR -->|rsync · actualizar_raw.sh| DR[("data/raw en el repositorio")]
    LOG -->|fusionar_registro.py| DR

    HIS["historico_aire.py<br/>carga única"] -->|datastore_search| CK["CKAN opendata.vlci"]
    HIS --->|escribe| DR

    DR -->|subir_raw.py · incremental| MIN[("MinIO · s3://datalake<br/>raw/urbano/…")]
    MIN -->|medir_huecos.py| HU[("docs/huecos_p4.md / .csv")]
    MIN -->|"etl/ · pandas + pyarrow (Bloque 4)"| TR[("trusted/urbano/…<br/>refined/urbano/…")]

    classDef script fill:#4f6bed,stroke:#2b3fa8,stroke-width:2px,color:#ffffff
    classDef fuente fill:#f5a524,stroke:#b5730a,stroke-width:2px,color:#1f1f1f
    classDef fichero fill:#d7f0dd,stroke:#2f8f4e,stroke-width:2px,color:#1f1f1f
    classDef destino fill:#2f8f4e,stroke:#1d5e32,stroke-width:3px,color:#ffffff

    class REC,HIS script
    class GEO,AEM,CK fuente
    class PAR,LOG,HU fichero
    class DR,MIN,TR destino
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
docker-compose.yml         # NiFi (ampliación del Bloque 1), MinIO y cliente mc (Bloque 3)
nifi/                      # definición del flujo NiFi exportada (.json)

# --- Data Lake (Bloque 3) --------------------------------------------------------------------
datalake/
├── comun.py               #   cliente boto3 de MinIO y comprobaciones comunes
├── verificar_conexion.py  #   práctica 06: lista buckets, escribe y lee raw/test/hola.txt
├── subir_raw.py           #   data/raw/ → s3://datalake/raw/urbano/ (incremental, nunca sobrescribe)
├── fusionar_registro.py   #   fusiona el ejecuciones.csv del servidor con el local
├── actualizar_raw.sh      #   rsync desde el servidor + fusión del registro + subir_raw.py
└── medir_huecos.py        #   capturas correctas frente a esperadas por fuente y día
docs/                      # huecos_p4.md / huecos_p4.csv y capturas (docs/img/)

# --- Datos y ejecución -----------------------------------------------------------------------
data/raw/                  # datos crudos del pipeline, en Parquet particionado (fuera de Git)
logs/                      # salida de cron y de la carga del histórico (fuera de Git)
.env.example               # variables necesarias; copiar a .env (fuera de Git) y rellenar

# --- Exploración inicial (no forma parte del pipeline) ---------------------------------------
exploracion/               # scripts del mini-ejercicio del apartado 3 (primeras pruebas con las fuentes)
data/exploracion/          # muestras JSON de esa exploración (fuera de Git)

# --- ETL (Bloque 4, práctica 15) -------------------------------------------------------------
comun/                     # código compartido por los jobs
├── datalake.py            #   leer / escribir en MinIO con pyarrow (escribir sobrescribe: idempotente)
├── estaciones.py          #   nombres del histórico y fiwareid → código común de estación (A01…, H01…)
├── calidad.py             #   rangos físicos válidos, métricas de calidad y validaciones del resultado
├── ejecucion.py           #   logging, errores con solución, Ctrl+C y código de salida (0/1/130)
└── geo.py                 #   lon/lat WGS84 → x/y en EPSG:25830 (metros), sin dependencias
etl/                       # jobs: python -m etl.<job> desde la raíz
├── limpiar_aire_historico.py
├── limpiar_capturas.py    #   espiras, aire en tiempo real (capa 156) y meteo municipal (capa 157)
├── limpiar_aemet.py
├── indicadores.py         #   indicadores del histórico y cruce tráfico × aire × meteo
└── etl_urbano_pandas_s3.py #  script de la práctica 15: tráfico × aire × meteo diaria
docs/etl_p15/              # salida y tiempos de la ejecución completa, y resumen

# --- Bloques posteriores ---------------------------------------------------------------------
dashboard/                 # vacía por ahora
```

## Puesta en marcha

Requiere **Python 3.10 o superior**, porque el ETL del Bloque 4 lo pide. El equipo de trabajo usa Python 3.12 (desde el 13/12/2026; antes era el 3.9.6 del sistema). El recolector, en cambio, funciona con Python 3.9 o superior.

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env                       # rellenar AEMET_API_KEY (gratuita en opendata.aemet.es) y la contraseña de NiFi
python recolector/recolector.py espiras tramos estado aire meteo aemet
python ingesta/historico_aire.py           # carga única del histórico de aire
docker compose up -d nifi                  # NiFi en https://localhost:8443/nifi (credenciales del .env)

# Data Lake (Bloque 3). MINIO_PASSWORD en .env, la misma que en el P1.
docker compose up -d minio                 # solo si bigdata-minio no está ya arrancado desde el P1
python datalake/verificar_conexion.py
datalake/actualizar_raw.sh                 # rsync (si ORIGEN_RAW_P4 está en .env) + fusión + subida
python datalake/medir_huecos.py            # genera docs/huecos_p4.md y docs/huecos_p4.csv
docker compose run --rm mc tree local/datalake

# ETL (Bloque 4, práctica 15): raw → trusted → refined, en este orden
for job in limpiar_aire_historico limpiar_capturas limpiar_aemet indicadores; do
  python -m etl.$job || break
done
```

---

## Bitácora de prácticas

### Bloque 1 · Práctica P4: ingesta de datos abiertos urbanos

#### Fuentes de datos

Todas las capas del Geoportal se consultan con `.../OPENDATA/<capa>/query?where=1=1&outFields=*&f=json`. La estructura de cada capa se puede ver con `.../<capa>?f=pjson`.

| Fuente (argumento) | Capa / endpoint | Registros | Campos principales | Actualización en origen | Histórico | Clave | Formato de origen | Licencia |
|---|---|---|---|---|---|---| --- | --- |
| Espiras (`espiras`) | `Trafico/MapServer/208` | ~1.211 puntos | `idpm`, `ih` (vehículos/hora), `fecha_actualizacion` (epoch ms), `angulo` | Cada hora | No | No | JSON (ArcGIS REST) | CC BY 4.0 |
| Tramos (`tramos`) | `Trafico/MapServer/188` | ~394 tramos | `idtramo`, `des_tramo`, `lectura`, `imv`, `estado`, `tipo_vehiculo` | Tiempo real | No | No | JSON (ArcGIS REST) | CC BY 4.0 |
| Estado (`estado`) | `Trafico/MapServer/192` | ~462 tramos | `idtramo`, `denominacion`, `estado` (0 fluido … 4 sin datos) | Cada 3 min | No | No | JSON (ArcGIS REST) | CC BY 4.0 |
| Calidad del aire (`aire`) | `MedioAmbiente/MapServer/156` | 11 estaciones | `nombre`, `no2`, `pm10`, `pm25`, `o3`, `so2`, `co`, `fecha_carg`, `calidad_am` | Horaria | No (solo CKAN 2016–2022) | No | JSON (ArcGIS REST) | CC BY 4.0 |
| Meteo municipal (`meteo`) | `MedioAmbiente/MapServer/157` | 5 estaciones | `nombre`, `temperatur`, `humedad_re`, `presion_ba`, `viento_vel`, `viento_dir`, `precipitac`, `fecha_carg` | Horaria | No | No | JSON (ArcGIS REST) | CC BY 4.0 |
| AEMET (`aemet`) | `opendata.aemet.es/opendata/api/observacion/convencional/datos/estacion/8416` | ~13–24 obs. horarias | `fint`, `ta`, `tamax`, `tamin`, `hr`, `prec`, `vv`, `dv`, `pres` | Horaria (devuelve las últimas ~24 h) | Sí, en otros endpoints de AEMET | **Sí** (`AEMET_API_KEY`) | JSON (API en dos pasos) | Reutilización libre citando a AEMET |
| Histórico aire | CKAN `opendata.vlci.valencia.es` · `datastore_search` | ~449.000 + ~201.000 filas | Contaminantes y meteo por estación y hora | Estático | 2016–2022 | No | JSON (`datastore_search`) | CC BY 4.0 |

Todas se guardan en Parquet (snappy). **Atribución:** los datos del Geoportal y del histórico son del Ayuntamiento de Valencia, con licencia [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/deed.es), que es la que figura en las fichas de esos conjuntos en opendata.vlci.valencia.es. Información elaborada utilizando, entre otras, la obtenida de la Agencia Estatal de Meteorología (© AEMET), según su [nota legal](https://www.aemet.es/es/nota_legal).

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
- **Cambio al Mac mini (9/12/2026):** por comodidad, la recogida pasó del MacBook Air a un **Mac mini de finales de 2014** (Intel Core i5 1,4 GHz, 4 GB de RAM, disco duro de ~500 GB). Al ser un sobremesa, no corre el riesgo de entrar en reposo si alguien cierra la tapa, y el cron arranca solo con el equipo. Tiene **macOS Catalina 10.15.7**, con el usuario `adminnuevo` y el proyecto en `/Users/adminnuevo/bigdata/bigdata-p4-valencia`. Usa las mismas versiones que el MacBook Air: **Python 3.12.10** (instalador *universal2* de python.org), **pyarrow 15.0.2**, **numpy 1.26.4** y `requests`, en un `.venv` propio. Las ruedas de pyarrow 15 (`macosx_10_15_x86_64`) piden Catalina como mínimo, y se comprobó que `import pyarrow` y la escritura y lectura de Parquet funcionan. Solo se copiaron `recolector/` y el `.env` (`chmod 600`); `data/raw/` empezó vacío. El reposo está desactivado (`pmset -c sleep 0 disksleep 0`, sin Power Nap ni apagado automático), la zona horaria es `Europe/Madrid` con hora automática, y las actualizaciones automáticas de macOS están desactivadas para que no reinicien el equipo en mitad de una captura. El crontab es el mismo de [`recolector/crontab.txt`](recolector/crontab.txt), con la ruta cambiada a `/Users/adminnuevo/`. La prueba a mano de las 6 fuentes dio `ok=1` en cinco; AEMET devolvió un error 500 de su servidor (es intermitente, no es la clave) y recogió bien unos minutos después. La primera captura automática fue `estado` a las 12:45 UTC (464 filas). Después se quitó el cron del MacBook Air con `crontab -r`.
- **Hueco del relevo del 9/12:** la última captura del MacBook Air fue `estado` a las 12:15 UTC. La de las 12:30 UTC se perdió porque al Mac mini le faltaba la carpeta `logs/` y cron no podía redirigir la salida a `logs/recolector.log` (se creó y quedó resuelto). Hubo una captura manual de `estado` a las 12:38 UTC y la automática empezó a las 12:45 UTC. Las fuentes horarias y AEMET no perdieron ninguna captura.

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

**Recogida en el Mac dedicado (MacBook Air 2013)** (del 2/11/2026 09:45 UTC al 9/12/2026 12:15 UTC; **cerrada**: todos sus datos se sincronizaron el 13/12/2026):

- **7.276 ejecuciones**, 7.252 correctas y **24 fallidas**. No se perdió ninguna ejecución por paradas del equipo: todas las que tocaban según el crontab están en el registro, y los 24 huecos son fallos de la fuente que el recolector registró (`ok=0` y el error) sin cortar al resto.
- Entre el Mac principal y el MacBook Air: 7.992 ejecuciones del 29/10 al 9/12.
- Los datos se traen al equipo de trabajo con `datalake/actualizar_raw.sh` (rsync por SSH o desde una carpeta local, y fusión del registro). Sincronizaciones: 5/12/2026 (hasta el 4/12 14:00 UTC, con pendrive) y 13/12/2026 (del 4/12 al 9/12, con un `.tar` enviado por AirDrop).

**Recogida en el Mac mini** (desde el 9/12/2026 12:38 UTC; sigue en marcha; última sincronización el 13/12/2026, con datos hasta las 13:45 UTC):

- **794 ejecuciones**, 790 correctas y **4 fallidas**, todas el sábado 12/12 a las 23:05 UTC (las 4 capas horarias, por el mantenimiento semanal del Geoportal). Incluye la captura manual de `estado` de las 12:38 UTC y las pruebas a mano del 9/12.
- Se trajo con un `.tar` enviado por AirDrop: 791 ficheros y 68 MB (790 capturas y el registro).
- **En total, entre las tres máquinas: 8.786 ejecuciones** del 29/10 al 13/12 y **35 días completos** de las 6 fuentes (de los 44 días enteros entre el 30/10 y el 12/12). El detalle por día está en [Huecos de la recogida](#huecos-de-la-recogida) (Bloque 3).
- Como el Mac mini sigue recogiendo, sus capturas se traen justo antes de cada uso de los datos (`.tar` por AirDrop o SSH y `actualizar_raw.sh`).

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
- **Geoportal, fallos recurrentes (29/10–13/12):** los sábados 31/10, 7/11, 14/11 y 21/11, a las **23:05 UTC** (00:05 en Valencia), las cuatro capas horarias (`espiras`, `tramos`, `aire` y `meteo`) devolvieron a la vez `400 Failed to execute query`. El sábado 5/12 a la misma hora fallaron solo `espiras` y `tramos`, las dos capas de tráfico, y el sábado 12/12 volvieron a fallar las cuatro. Que se repita a la misma hora cada semana apunta a una tarea de mantenimiento del Geoportal. El domingo 22/11 a las 16:05 UTC se repitió el mismo error, esta vez fuera de ese patrón. La capa `estado` falló 5 veces el 11/11 entre las 09:45 y las 13:45 UTC (tres `500 Error performing query operation` y dos conexiones cerradas por el servidor sin respuesta) y una vez el 25/11 a las 20:45 UTC (no se pudo conectar con `geoportal.valencia.es`). En todos los casos la captura siguiente fue bien. Los errores de conexión se reintentan 3 veces dentro de la misma ejecución (esperando 10 s y 20 s), y aun así fallaron. Los errores de ArcGIS llegan con HTTP 200 y el error dentro del JSON, así que no se reintentan. En los dos casos el hueco queda registrado y se tratará en el Bloque 4.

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
- **Cambio de contenedor (9/12/2026):** la práctica 14 del Bloque 4 (ETL del Proyecto 1) usa el mismo NiFi, pero necesita la red de MinIO y MongoDB y las extensiones de Parquet. Por eso `bigdata-nifi` se crea ahora desde el `docker-compose.yml` del Proyecto 1, con el mismo volumen de configuración: el flujo `P4 espiras` sigue ahí, parado. El contenedor con el que se hizo la prueba anterior se conserva, parado, como `bigdata-nifi-b1`. Es el único de los dos que tiene montada la carpeta `/opt/nifi/datos` en la que escribe `PutFile`, así que para volver a ejecutar el flujo de espiras hay que usar ese: `docker stop bigdata-nifi && docker start bigdata-nifi-b1`. No pueden estar arrancados a la vez, porque comparten el puerto 8443 y la configuración.
- **Problema durante el montaje:** al pegar la URL en `InvokeHTTP` se coló un espacio al principio. El procesador quedó inválido (triángulo amarillo) y no podía arrancar. El motivo solo se veía al pasar el ratón por el aviso de validación: `'HTTP URL' validated against ' https://...' is invalid because Not a valid URL`. Se arregló pegando de nuevo la URL sin el espacio.

**Script + cron frente a NiFi:**

| Aspecto | `recolector.py` + cron | NiFi |
|---|---|---|
| Tiempo de desarrollo | Más código al principio, pero una sola función sirve para las 6 fuentes: añadir una fuente es una línea en el diccionario. | Rápido para una fuente, sin escribir código. Pero cada fuente es un flujo configurado a mano, y detalles como el nombre del fichero obligan a añadir procesadores y a aprender Expression Language. |
| Depurar un fallo | Traza de Python en `logs/recolector.log` y una línea `ok=0` con el mensaje en `ejecuciones.csv`. Se reproduce lanzando el script a mano. | *Data Provenance* muestra el contenido y los atributos de cada flowfile en cada paso, y los *bulletins* marcan el procesador que falla. Muy cómodo para ver *dónde* se rompe un flowfile. Los errores de configuración no llegan a Provenance: aparecen como aviso de validación del procesador (p. ej., el espacio sobrante en la URL se localizó en el aviso de validación de `InvokeHTTP`). |
| Visibilidad en ejecución | Ninguna en vivo: el log y el registro se consultan después. | Contadores In/Out, colas y estado de cada procesador en tiempo real, en el lienzo. |
| Versionado en Git | Texto plano (`.py` y `crontab.txt`): los diffs se leen y se revisan bien. | Se exporta un JSON de ~21 KB con identificadores, posiciones en el lienzo y propiedades por defecto. Se puede versionar, pero sus diffs son difíciles de revisar. |
| Recursos en el servidor | Python ≥ 3.9 con `requests` y `pyarrow`. Funciona incluso en equipos de 2013–2014 (MacBook Air y Mac mini dedicados). | Docker y una JVM: imagen de 2,4 GB y ~1,6 GB de RAM con el flujo parado. No cabría en el Mac dedicado (el Mac mini tiene 4 GB de RAM soldada y disco duro). |
| Formato de salida | 1 Parquet por captura (~92 KB para las 1.211 espiras), con esquema y `captura_utc`. | 1.211 JSON por captura (~4,7 MB en disco), sin columna de captura salvo en el nombre. Habría que añadir un procesador de conversión (p. ej. `ConvertRecord`) para llegar a Parquet. |

**Conclusión:** para esta práctica, el script con cron es la opción adecuada: es ligero, cabe en un equipo modesto siempre encendido, se versiona bien y una sola función cubre todas las fuentes. NiFi compensa cuando hay muchos flujos distintos que vigilar en vivo, o cuando lo opera alguien que no programa, y siempre que haya un servidor con recursos para mantenerlo.

---

### Bloque 3 · Data Lake en MinIO

Prácticas [06 · Despliegue de MinIO](https://luisgarciabonifaz.github.io/BigData/bloque-03-datalakes/06-practica-despliegue-minio/) y [07 · Data Lake de P1 y P4](https://luisgarciabonifaz.github.io/BigData/bloque-03-datalakes/07-practica-datalake-p1-p4/), parte B. Las zonas y el particionado siguen el apartado [05](https://luisgarciabonifaz.github.io/BigData/bloque-03-datalakes/05-zonas-particionado/).

#### Despliegue (práctica 06)

El Data Lake es **uno solo para el P1 y el P4** (y también lo usa el P2): el mismo contenedor `bigdata-minio` y el mismo bucket `datalake`. Cada proyecto escribe en su prefijo: el P1 en `raw/itaca/`, `trusted/itaca/` y `lakehouse/itaca/`; el P2 en `…/itaca-bd/`; el P4 solo en `raw/urbano/`. Los dos `docker-compose.yml` declaran los mismos servicios, con nombres fijos para el contenedor, el volumen (`bigdata-minio-data`) y la red (`bigdata-net`), así que da igual desde qué proyecto se arranque.

| Enunciado | Hecho | Motivo |
|---|---|---|
| `image: minio/minio:latest` | `pgsty/minio:RELEASE.2026-08-04T00-00-00Z` | MinIO retiró `minio/minio` y `minio/mc` de Docker Hub en septiembre de 2026 (por eso el profesor avisó de que `latest` era errónea). Se usa el fork comunitario `pgsty/minio`, con versión fijada, que admite las mismas variables y el mismo `command`. |
| `mc alias set local ...` con `mc` instalado | Servicio `mc` (`pgsty/mc:RELEASE.2026-11-12T00-00-00Z`, perfil `herramientas`): `docker compose run --rm mc <comando>` | El binario oficial ya no se puede descargar. El alias `local` llega por la variable `MC_HOST_local`, así que la contraseña no se guarda en ningún fichero. Para escribir los comandos como en el enunciado: `mc() { docker compose run --rm mc "$@"; }`. |
| `docker compose up -d minio` | Solo si `bigdata-minio` no está ya en marcha | Si ya se arrancó desde el P1, levantarlo desde el P4 da un conflicto de nombre, y no hace falta porque es el mismo contenedor con los mismos datos. Al usar la red y el volumen desde el otro proyecto, Compose avisa con «exists but was not created for project». Es esperado: no se pone `external: true` para que cualquiera de los dos proyectos los pueda crear si arranca primero. |

- **Contraseña:** `MINIO_ROOT_PASSWORD=${MINIO_PASSWORD}` en el compose; el valor solo está en `.env` (fuera de Git). En `.env.example`, la variable va vacía.
- **Persistencia:** volumen `bigdata-minio-data` montado en `/data`.
- **Verificación desde Python** ([`datalake/verificar_conexion.py`](datalake/verificar_conexion.py)): cliente boto3 como en la práctica (`endpoint_url="http://localhost:9000"`, `admin`, `signature_version="s3v4"`, `us-east-1`), creado en [`datalake/comun.py`](datalake/comun.py) para reutilizarlo en el resto de scripts. Resultado del 2/12/2026: lista `['datalake']`, escribe `raw/test/hola.txt` y lo lee de vuelta. Después se borró con `docker compose run --rm mc rm local/datalake/raw/test/hola.txt`.
- **Errores probados:** sin `MINIO_PASSWORD`, con una contraseña incorrecta y con MinIO parado. En los tres casos sale un mensaje con la solución («¿Está arrancado? → docker compose up -d minio», «revisa MINIO_PASSWORD en .env») y código de salida 1. El detalle está en [Validación y tolerancia a errores](#validación-y-tolerancia-a-errores).

**Conexión verificada desde Python** (5/12/2026): lista el bucket, escribe `raw/test/hola.txt` y lo lee de vuelta. Después se borró el objeto de prueba con `mc rm`.

![verificar_conexion.py: conexión verificada](docs/img/b3-verificar-conexion.png)

**Data Lake desplegado.** Consola web en http://localhost:9001 con el bucket `datalake` abierto en `raw/`. Se ven las carpetas de los tres proyectos que comparten el bucket: `urbano` (este), `itaca` (P1) e `itaca-bd` (P2). Los totales de la cabecera son de todo el bucket.

![Consola de MinIO con el bucket datalake](docs/img/b3-minio-bucket.png)

#### Zona raw del P4 (práctica 07, parte B)

El recolector ya deja los datos en Parquet y particionados por fecha, así que la zona raw es una **copia fiel** de `data/raw/`, con la misma ruta bajo `raw/urbano/`:

```
s3://datalake/raw/urbano/
├── _registro/ejecuciones.csv                                  registro de ejecuciones del recolector
├── trafico/espiras/fecha=2026-10-30/espiras_20261030T000500Z.parquet
├── trafico/tramos/fecha=AAAA-MM-DD/tramos_*.parquet
├── trafico/estado/fecha=AAAA-MM-DD/estado_*.parquet
├── calidad_aire/estaciones/fecha=AAAA-MM-DD/aire_*.parquet
├── calidad_aire/historico/origen=2016_2021/part-00000…00014.parquet   carga única
├── calidad_aire/historico/origen=2021_2022/part-00000…00006.parquet   carga única
├── meteo/aemet/fecha=AAAA-MM-DD/aemet_*.parquet
└── meteo/municipal/fecha=AAAA-MM-DD/meteo_*.parquet
```

| Prefijo (`raw/urbano/…`) | Particiones | Objetos | Tamaño |
|---|---|---|---|
| `trafico/estado` | 46 `fecha=` | 4.293 | 579 MiB |
| `trafico/espiras` | 46 `fecha=` | 1.068 | 94 MiB |
| `trafico/tramos` | 46 `fecha=` | 1.069 | 65 MiB |
| `calidad_aire/estaciones` | 46 `fecha=` | 1.069 | 10 MiB |
| `calidad_aire/historico` | 2 `origen=` | 22 | 12 MiB |
| `meteo/municipal` | 46 `fecha=` | 1.075 | 6,2 MiB |
| `meteo/aemet` | 46 `fecha=` | 180 | 1,5 MiB |
| `_registro` | — | 1 | 411 KiB |
| **Total** | | **8.777** | **769 MiB** |

Cifras de `docker compose run --rm mc du --depth 3 local/datalake/raw/urbano` del 13/12/2026. Datos del **29/10/2026 18:49 UTC al 13/12/2026 13:45 UTC**: las capturas del Mac principal (hasta el 2/11), las del MacBook Air dedicado (del 2/11 al 9/12) y las del Mac mini (desde el 9/12), sincronizadas con `actualizar_raw.sh` el 5/12 y el 13/12/2026. `estado` ocupa las tres cuartas partes porque se captura cada 15 min y cada foto tiene los 462 tramos de la red. Al ritmo actual, la zona raw crece unos 18 MB al día. `tramos` tiene 855 objetos, uno más que espiras, por las capturas cada 15 min del 29/10, antes de pasarlo a una por hora.

**Particionado.** Se sigue la regla del apartado 5: se particiona por la columna que más aparece en los filtros.

- **P4 → `fecha=AAAA-MM-DD`.** Las consultas del Bloque 4 y los dashboards filtran por día (o por rangos de días), y Spark descarta las particiones de los demás días sin abrirlas (*partition pruning*). Cada partición tiene 24 capturas al día (96 en `estado`): un nivel más fino (`hora=`) daría una carpeta por fichero y agravaría el problema de los *small files*. Uno más ancho (`anyo=` o `mes=`) obligaría a leer un mes entero para consultar un día.
- **P1 → `anyo`.** Los datos de ITACA son por curso académico y se consultan por curso: no hay una dimensión diaria.
- **Histórico de aire → `origen=`.** Es una carga única, no una serie que crezca por días. Se separa por los dos recursos del portal (`2016_2021` y `2021_2022`), que se solapan en 2021 y tienen formatos de hora distintos (ver el Bloque 1). Así se puede tratar cada uno por separado en el Bloque 4.
- **La fecha está en UTC**, igual que `captura_utc` y que el timestamp del nombre del fichero. Una partición `fecha=` va de 00:00 a 23:59 UTC (de 01:00 a 00:59 en hora de Valencia en invierno). Así no hay días de 23 ni de 25 horas en los cambios de hora, y cada captura cae en una sola partición sin ambigüedad.

**Subida incremental** ([`datalake/subir_raw.py`](datalake/subir_raw.py)). La zona raw es inmutable: solo crece, nunca se sobrescribe ni se borra.

- Al empezar, lista **una vez** (con paginación) lo que ya hay bajo `raw/urbano/` y solo sube lo que falta. Los nombres llevan la hora UTC de la captura, así que la ruta identifica cada captura de forma única.
- Si un objeto ya existe, comprueba que es idéntico (tamaño y MD5 = ETag). Si es distinto, **no lo sobrescribe**: lo registra como error y sale con código 1.
- Histórico de aire: si ya hay objetos en `historico/origen=X/`, ese origen se ignora entero (carga única).
- Solo sube los ficheros que siguen la estructura del recolector (`<ruta>/fecha=…/<fuente>_AAAAMMDDTHHMMSSZ.parquet`, con la fuente que corresponde a la ruta). Cualquier otro fichero se ignora con un aviso.
- Al terminar, valida que todo lo que debía estar está en el bucket y muestra los objetos por prefijo. Tiene `--dry-run`.
- **Decisión sobre `_registro/ejecuciones.csv`:** es la única excepción a «nunca sobrescribir», porque es un log que crece. Se **reemplaza** en el bucket, pero solo si el fichero local contiene **todas** las filas que ya había en el bucket; si no, se para y pide fusionar primero. Así nunca se pierde una ejecución registrada. Se sube el último, cuando ya están los Parquet. No se ha activado el versionado del bucket porque `datalake` es compartido con el P1, y guardaría también todas las versiones de lo que el P1 regenera en `trusted/`.
- **Decisión sobre `data/raw/nifi/`:** los 1.211 JSON de la ampliación NiFi del Bloque 1 **no se suben** por defecto. No forman parte de la estructura del recolector que fija el enunciado y repiten la captura de espiras que ya está en Parquet. Se pueden subir con `--incluir-nifi`.

**Prueba de idempotencia** (2/12/2026). Dos ejecuciones seguidas de `subir_raw.py`:

```
1.ª  Resumen: 735 nuevos ({'captura': 712, 'historico': 22, 'registro': 1}, 77.0 MB), 0 ya existentes, 1211 ignorados, 0 errores
2.ª  Histórico origen=2016_2021 ya está en el Data Lake: se ignora (carga única)
     Histórico origen=2021_2022 ya está en el Data Lake: se ignora (carga única)
     Registro sin cambios (716 ejecuciones)
     Resumen: 0 nuevos (-, 0.0 MB), 713 ya existentes, 1233 ignorados, 0 errores
```

**Subida incremental con los datos del Mac dedicado** (5/12/2026). Con el bucket ya cargado hasta el 2/11, `actualizar_raw.sh` subió solo lo que faltaba. Una segunda ejecución de `subir_raw.py` justo después no subió nada:

```
actualizar_raw.sh  Registro reemplazado (716 → 7023 ejecuciones)
                   Resumen: 6286 nuevos ({'captura': 6285, 'registro': 1}, 572.9 MB), 712 ya existentes, 1233 ignorados, 0 errores
                   Validación: 7020 objetos bajo s3://datalake/raw/urbano/ (649.8 MB)
subir_raw.py       Registro sin cambios (7023 ejecuciones)
                   Resumen: 0 nuevos (-, 0.0 MB), 6998 ya existentes, 1233 ignorados, 0 errores
```

Las 712 capturas que ya estaban no se tocaron. El histórico no se volvió a subir (carga única), y los 1.233 ignorados son los 1.211 JSON de NiFi y los 22 ficheros del histórico. La captura es la de la segunda ejecución, con 0 nuevos y el recuento de objetos por prefijo:

![subir_raw.py repetido: 0 nuevos, 0 errores](docs/img/b3-subir-raw.png)

Además se probó sobre una **copia** de los datos, con un prefijo temporal (`pruebas/p4/`) borrado después: llega una captura nueva → solo sube esa; una captura local modificada → error y no se sobrescribe; un registro local con una ejecución menos que el del bucket → error y no se reemplaza; un registro que crece → se reemplaza (716 → 717); un fichero fuera de la estructura → se ignora. Todos los casos están en [Validación y tolerancia a errores](#validación-y-tolerancia-a-errores).

#### Automatización tras el rsync

[`datalake/actualizar_raw.sh`](datalake/actualizar_raw.sh) encadena los tres pasos. En el Bloque 7 será la **primera tarea del DAG de Airflow**.

1. `rsync -a --ignore-existing --exclude '_registro/'` desde el servidor del recolector a `data/raw/`. Con `--ignore-existing`, el rsync nunca pisa un fichero local.
2. Copia aparte el `ejecuciones.csv` del servidor y lo **fusiona** con el local ([`datalake/fusionar_registro.py`](datalake/fusionar_registro.py)). No se sustituye, porque el registro local tiene ejecuciones que el del servidor no tiene (las del Mac principal, del 29/10 al 2/11). La fusión usa la clave `(captura_utc, fuente)`, es idempotente, avisa si una misma ejecución aparece con contenido distinto y escribe de forma atómica.
3. `subir_raw.py`: sube solo lo nuevo.

- El origen va en `.env`, en `ORIGEN_RAW_P4`: el equipo recolector por SSH (ahora el Mac mini: `adminnuevo@<nombre>.local:bigdata/bigdata-p4-valencia/data/raw`) o una carpeta local, como el pendrive (`/Volumes/PENDRIVE/raw`). Si está vacío, se salta el rsync y solo sube lo que haya en local.
- La salida va a pantalla y a `logs/actualizar_raw.log`. Si falla un paso (por ejemplo, el origen no está accesible), se para con código ≠ 0 sin llegar a subir nada.
- Probado con una copia idéntica de `data/raw` como origen: 0 ficheros traídos, registro sin cambios y 0 subidos.
- **Uso real (5/12/2026):** los datos del Mac dedicado (del 2/11 al 4/12) se trajeron con un pendrive y el registro se fusionó con el local por `(captura_utc, fuente)` (716 → 7.023 ejecuciones, sin duplicados). Después, `actualizar_raw.sh` con `ORIGEN_RAW_P4` vacío hizo la subida incremental (resultado en el apartado anterior). El log queda en `logs/actualizar_raw.log`.
- **Uso real (13/12/2026), Mac mini:** el mismo procedimiento, pero sin filtrar por fecha (todo lo del Mac mini era nuevo): 791 ficheros y 68 MB por AirDrop. Resultado: «7992 locales + 794 del servidor → 8786 ejecuciones (794 nuevas, 0 conflictos)»; 791 objetos subidos (71 MB) con 0 errores, y validación de 8.777 objetos bajo `raw/urbano/`.
- **Uso real (13/12/2026), cierre del MacBook Air:** en el MacBook Air se empaquetó en un `.tar` todo lo posterior al 4/12 14:00 (procedimiento 2 de abajo: 977 ficheros y 84 MB), se envió por AirDrop y se extrajo en una carpeta aparte, que se usó como origen (`ORIGEN_RAW_P4=~/p4_traspaso_viejo datalake/actualizar_raw.sh`). Resultado: 967 ficheros nuevos traídos; registro fusionado «7023 locales + 7276 del servidor → 7992 ejecuciones (969 nuevas, 0 conflictos)»; subida de 968 objetos nuevos (86,5 MB) con 0 errores, y validación de 7.987 objetos bajo `raw/urbano/`.

**Cómo traer los datos del equipo recolector (lección del 5/12).** Copiar `data/raw/` al pendrive carpeta a carpeta tardó **unas 7 horas** para unos 580 MB. El problema no es el volumen, sino el número de ficheros: unos 6.300 Parquet de 5–140 KB. En un pendrive FAT32/exFAT cada fichero obliga a escribir metadatos, y macOS puede añadir un `._fichero` oculto por cada uno. A partir de ahora se usa uno de estos dos procedimientos, por orden de preferencia. El segundo se usó el 13/12 para traer las últimas capturas del MacBook Air, enviando el `.tar` por AirDrop en lugar de por pendrive. Desde el 9/12 el único equipo recolector es el Mac mini:

1. **Por red, con SSH (recomendado).** El equipo de trabajo es un portátil: en casa está en la misma red que el equipo recolector. En él se activa *Preferencias del Sistema → Compartir → Sesión remota* (solo para su usuario y solo en la red de casa, porque ni Big Sur ni Catalina reciben ya parches). Después se pone en `.env` `ORIGEN_RAW_P4=adminnuevo@<nombre-del-mac-mini>.local:bigdata/bigdata-p4-valencia/data/raw` (en el MacBook Air, el usuario es `DiegoC`) y se lanza `datalake/actualizar_raw.sh`. El rsync solo trae lo que falta (`--ignore-existing`): una semana son unos 130 MB. Es el flujo que plantea la práctica («rsync desde el servidor del recolector»).
2. **Pendrive con un solo fichero.** Si no hay red común, en el equipo recolector se empaqueta **solo lo posterior a la última sincronización** (incluido el registro) en un único `.tar`, sin gzip, porque el Parquet ya va comprimido:
   ```bash
   cd ~/bigdata/bigdata-p4-valencia/data/raw
   find . -type f ! -name '.DS_Store' -newermt "2026-12-04 14:00" -print0 | tar -cf /Volumes/PENDRIVE/raw_nuevo.tar --null -T -
   ```
   En el equipo de trabajo se extrae en una carpeta temporal y se usa como origen, así que el rsync (sin sobrescribir), la fusión del registro y la subida funcionan igual:
   ```bash
   mkdir -p ~/p4_traspaso && tar -xf /Volumes/PENDRIVE/raw_nuevo.tar -C ~/p4_traspaso
   ORIGEN_RAW_P4=~/p4_traspaso datalake/actualizar_raw.sh
   ```
   La fecha de `-newermt` es la de la última captura sincronizada (la da `medir_huecos.py` en su primera línea, en UTC). En el Mac mini no hace falta filtrar la primera vez, porque todo lo que tiene es posterior al 9/12. `-newermt` la interpreta en **hora local**, así que, si se pone la hora UTC tal cual, se cuela una hora de más (dos en verano). No pasa nada: lo que ya existe no se sobrescribe y el registro se fusiona sin duplicar.
   *Probado en el equipo de trabajo (5/12/2026) con sus propios datos:* el `tar` de lo posterior al 4/12 10:00 (44 ficheros, registro incluido, 4 MB) tardó 0,05 s. Al extraerlo y lanzar `actualizar_raw.sh` con esa carpeta como origen: 0 ficheros traídos, «Registro sin cambios: 7023 ejecuciones», 0 nuevos en MinIO, fin OK. Era lo esperado, porque esos datos ya estaban.

#### Huecos de la recogida

[`datalake/medir_huecos.py`](datalake/medir_huecos.py) lee `raw/urbano/_registro/ejecuciones.csv` **desde MinIO** con pandas y cuenta, por fuente y día UTC (el mismo día que la partición `fecha=`), las ejecuciones correctas (`ok = 1`) frente a las esperadas: 24 al día para espiras, tramos, aire y meteo; 96 para estado; 4 para AEMET. Escribe [`docs/huecos_p4.md`](docs/huecos_p4.md), con la tabla `fuente | día | correctas | esperadas | % | completo` y la lista de fallos, y [`docs/huecos_p4.csv`](docs/huecos_p4.csv). Como validación, comprueba que las correctas de cada fuente y día coinciden con los Parquet de su partición en el bucket.

**Resultado del 13/12/2026** (registro del 29/10 18:49 al 13/12 13:45 UTC; las tres máquinas):

- 8.786 ejecuciones: **8.754 correctas y 32 fallidas**.
- 276 combinaciones fuente × día: **236 completas**, 12 parciales (primer y último día) y **28 con huecos**.
- De los 44 días enteros (del 30/10 al 12/12), **35 están completos en las 6 fuentes**.
- Validación: las 276 particiones `fecha=` del bucket tienen exactamente tantos Parquet como capturas correctas hay en el registro (8.754).

La tabla completa, con los 46 días, está en [`docs/huecos_p4.md`](docs/huecos_p4.md). Aquí van solo los días que **no** están completos. Los 35 restantes tienen 24/24, 96/96 y 4/4 en todas las fuentes. El 9/12, día del relevo al Mac mini, sale completo: la captura de `estado` de las 12:30 UTC se perdió, pero la manual de las 12:38 completa las 96.

| día (UTC) | espiras | tramos | aire | meteo | estado | aemet | tipo |
|---|---|---|---|---|---|---|---|
| jue 2026-10-29 | 5/24 | 6/24 | 5/24 | 11/24 | 19/96 | 2/4 | parcial: arranque a las 18:49 UTC |
| sáb 2026-10-31 | **23/24** | **23/24** | **23/24** | **23/24** | 96/96 | 4/4 | **hueco**: 23:05 UTC, 400 del Geoportal |
| sáb 2026-11-07 | **23/24** | **23/24** | **23/24** | **23/24** | 96/96 | 4/4 | **hueco**: 23:05 UTC, 400 del Geoportal |
| mié 2026-11-11 | 24/24 | 24/24 | 24/24 | 24/24 | **91/96** | 4/4 | **hueco**: `estado` 09:45, 11:30, 13:15, 13:30 y 13:45 UTC |
| sáb 2026-11-14 | **23/24** | **23/24** | **23/24** | **23/24** | 96/96 | 4/4 | **hueco**: 23:05 UTC, 400 del Geoportal |
| sáb 2026-11-21 | **23/24** | **23/24** | **23/24** | **23/24** | 96/96 | 4/4 | **hueco**: 23:05 UTC, 400 del Geoportal |
| dom 2026-11-22 | **23/24** | **23/24** | **23/24** | **23/24** | 96/96 | 4/4 | **hueco**: 16:05 UTC, 400 del Geoportal |
| mié 2026-11-25 | 24/24 | 24/24 | 24/24 | 24/24 | **95/96** | 4/4 | **hueco**: `estado` 20:45 UTC, sin conexión |
| sáb 2026-12-05 | **23/24** | **23/24** | 24/24 | 24/24 | 96/96 | 4/4 | **hueco**: 23:05 UTC, 400 del Geoportal (solo tráfico) |
| sáb 2026-12-12 | **23/24** | **23/24** | **23/24** | **23/24** | 96/96 | 4/4 | **hueco**: 23:05 UTC, 400 del Geoportal |
| dom 2026-12-13 | 14/24 | 14/24 | 14/24 | 14/24 | 56/96 | 2/4 | parcial: datos sincronizados hasta las 13:45 UTC |

**Huecos irrecuperables (para el Bloque 4).** Son **32 capturas** que ya no se pueden recuperar, porque no hay histórico público de tráfico ni de calidad del aire horaria:

| Cuándo (UTC) | Fuentes | Error registrado |
|---|---|---|
| 31/10, 7/11, 14/11, 21/11 y 12/12 (sábados) a las 23:05 | `espiras`, `tramos`, `aire`, `meteo` | `400 Failed to execute query` (ArcGIS) |
| 22/11 (domingo) a las 16:05 | `espiras`, `tramos`, `aire`, `meteo` | `400 Failed to execute query` (ArcGIS) |
| 5/12 (sábado) a las 23:05 | `espiras`, `tramos` | `400 Failed to execute query` (ArcGIS) |
| 11/11 a las 09:45, 11:30 y 13:45 | `estado` | `500 Error performing query operation` (ArcGIS) |
| 11/11 a las 13:15 y 13:30 | `estado` | `ConnectionError`: el servidor cerró la conexión sin responder |
| 25/11 a las 20:45 | `estado` | `ConnectionError`: no se pudo conectar con `geoportal.valencia.es` |

- **Todos son fallos de la fuente.** No hay ninguna ejecución perdida por paradas del equipo: en cada hora del crontab hay una fila en el registro, con `ok=1` o con `ok=0` y el error. Cada fallo afectó solo a su fuente: el resto de fuentes de la misma hora se capturaron bien.
- Los fallos de las 23:05 UTC de los sábados se repiten cada semana a la misma hora (00:05 en Valencia), lo que apunta a una tarea de mantenimiento del Geoportal (ver [Incidencias con las fuentes](#incidencias-con-las-fuentes)).
- **Cómo tratarlos en el Bloque 4:** son horas sueltas. Se pueden dejar como nulas o interpolar con la hora anterior y la siguiente, y al calcular agregados diarios hay que tener en cuenta que esos días tienen 23 horas de datos (91 o 95 cuartos de hora en `estado`). Si un modelo necesita días completos, hay 35.
- El primer día y el último se marcan como **parciales**, no como huecos: el recolector arrancó el 29/10 a las 18:49 UTC, y la última sincronización (13/12) llega hasta las 13:45 UTC de ese día. El 29/10 tiene más capturas de `meteo` y `tramos` que horas por las pruebas de cron del Bloque 1.
- La tabla se regenera tras cada `actualizar_raw.sh`. La recogida continúa hasta el final del curso, porque los Bloques 7, 9 y 11 siguen usando estos datos.

![medir_huecos.py: huecos por fuente y día y validación contra el bucket](docs/img/b3-medir-huecos.png)

En la captura se han filtrado las 32 líneas «Fallida» (`| grep -v Fallida`) para que quepa en pantalla. Esas mismas ejecuciones son las de la tabla de arriba.

#### Zonas trusted y refined del P4

En el Bloque 3 el P4 solo tenía zona raw. Las zonas trusted y refined las crea el ETL del [Bloque 4](#bloque-4--etl-del-p4-con-python-práctica-15), con pandas.

La práctica 07 no pide trusted para el P4: la zona raw ya está en Parquet, y la limpieza (duplicados entre capturas, formatos de hora del histórico, solape de 2021, valores imposibles y huecos) se deja para el Bloque 4. La solución de referencia (`Proyecto4.md`) usa las capas `bruto`, `procesado` y `consolidado`, que equivalen a `raw`, `trusted` y `refined`.

En el P1 sí hay zona trusted: allí se pasa de JSON a Parquet y se compara el tamaño (29,0 MB → 0,68 MB, −97,6 %). Esa comparativa y la justificación de `anyo` están en el [README del P1, Bloque 3](https://github.com/DCast-Alu/bigdata-p1-itaca#bloque-3--data-lake-en-minio-apartado-05-práctica-06-y-práctica-07-parte-a). En el P4 no tiene sentido repetirla, porque el recolector ya guarda en Parquet desde el primer día.

#### Estructura del Data Lake

El árbol completo (`docker compose run --rm mc tree local/datalake`) no cabe en una captura, porque `raw/urbano` tiene una partición por día en cada fuente (46 × 6). Se muestra en dos niveles (capturas del 17/12/2026).

**1. Todo el bucket, hasta el segundo nivel** (`mc tree --depth 2 local/datalake`). Se ven las zonas `raw`, `trusted`, `refined` y `lakehouse`, y dentro de cada una el prefijo de cada proyecto: `urbano` (P4), `itaca` (P1) e `itaca-bd` (P2). El P4 tiene `raw`, `trusted` y `refined`. Las líneas verdes del principio son el mensaje de `mc` al crear su configuración en un contenedor nuevo (`--rm`); no son un error.

![mc tree --depth 2 del bucket datalake](docs/img/b3-mc-tree-datalake.png)

**2. `raw/urbano` completo, con sus particiones** (`mc tree local/datalake/raw/urbano`). Para que quepa, un `awk` deja de cada fuente el primer día (`fecha=2026-10-29`) y el último (`fecha=2026-12-13`) y sustituye los 44 intermedios por «… 44 días más …». No falta ningún día: en las 6 fuentes están las 46 particiones, como se ve en la tabla de `mc du` de arriba. El histórico de aire está bajo `calidad_aire/historico/` con sus dos `origen=`, y el registro en `_registro/`.

![mc tree de raw/urbano con las particiones fecha= y origen=](docs/img/b3-mc-tree-p4.png)

#### Adaptaciones respecto al enunciado

Las del despliegue (imagen `pgsty/minio`, `mc` como servicio del compose y no levantar `minio` desde el P4 si ya está en marcha) están en la tabla de [Despliegue](#despliegue-práctica-06). El resto:

| Enunciado | Implementación | Motivo |
|---|---|---|
| Subir `data/raw/` a `raw/urbano/` | Se excluye `data/raw/nifi/` salvo con `--incluir-nifi` | Son los 1.211 JSON de la ampliación NiFi del Bloque 1. No forman parte de la estructura del recolector que fija el enunciado y repiten una captura de espiras que ya está en Parquet. |
| La zona raw nunca se sobrescribe | `_registro/ejecuciones.csv` se reemplaza, pero solo si el local contiene todas las filas que ya hay en el bucket | Es un log que crece. Si se tratara como inmutable, el bucket se quedaría con el registro de la primera subida. La comprobación garantiza que nunca se pierde una ejecución registrada. |
| (No lo fija el enunciado) Alternativa para el registro: activar el versionado del bucket | Versionado del bucket **desactivado** | El bucket `datalake` es compartido con el P1 y el P2: el versionado guardaría también todas las versiones de lo que ellos regeneran en `trusted/` y `lakehouse/`. |
| `rsync` desde el servidor del recolector | Origen configurable en `.env` (`ORIGEN_RAW_P4`): SSH al equipo recolector (Mac mini desde el 9/12) o una carpeta local (pendrive). Vacío = sin rsync | El «servidor» es un Mac doméstico y el equipo de trabajo está en clase, en otra red: no siempre hay SSH entre los dos. |
| `actualizar_raw.sh`: rsync + `subir_raw.py` | Paso intermedio: copia aparte del `ejecuciones.csv` del servidor y **fusión** con `fusionar_registro.py` | El registro local tiene ejecuciones que el del servidor no tiene (las del Mac principal hasta el 2/11). Copiarlo encima las perdería. |
| Zona trusted | No se genera en el Bloque 3 | La práctica 07 lo indica así. La limpieza se hace en el Bloque 4. |
| Capas de `Proyecto4.md`: `bruto`, `procesado`, `consolidado` (en local) | `raw`, `trusted`, `refined` en MinIO | Son las mismas capas con los nombres del apartado 05. En el Bloque 3 solo existía `raw/urbano/`; las otras dos llegan en el Bloque 4. |

#### Validación y tolerancia a errores

Pruebas del 2/12/2026. Las que modifican datos se hicieron sobre una **copia**: 25 ficheros en una carpeta temporal (24 Parquet de meteo del 30/10 y el registro) y el prefijo temporal `pruebas/p4/` en el bucket, borrado después (26 objetos). Para eso se usó un envoltorio que importa `subir_raw` y `medir_huecos` y cambia la carpeta de origen, el prefijo y la clave del registro. **(S)** = fallo simulado sustituyendo una función, porque no se puede provocar de verdad sin romper MinIO. Los datos reales quedaron intactos.

| Caso | Cómo se provocó | Resultado |
|---|---|---|
| Falta la contraseña | `MINIO_PASSWORD= python datalake/verificar_conexion.py` | «Falta MINIO_PASSWORD. Añádela a …/.env (ver .env.example…)», código 1 |
| Contraseña incorrecta | `MINIO_PASSWORD=incorrecta123 python datalake/verificar_conexion.py` | «MinIO rechaza las credenciales: revisa MINIO_PASSWORD en .env…», código 1 |
| MinIO inaccesible | `MINIO_ENDPOINT=http://localhost:9999` con `verificar_conexion.py` y `subir_raw.py` | «No se puede conectar con MinIO en http://localhost:9999. ¿Está arrancado? → docker compose up -d minio», código 1 |
| MinIO parado | `docker stop bigdata-minio`, después `subir_raw.py` y `medir_huecos.py`, y `docker start bigdata-minio` | El mismo mensaje en los dos scripts, código 1; `docs/` sin tocar |
| Primera subida a un prefijo vacío | Copia → `pruebas/p4/` | 25 nuevos (24 capturas + registro), validación de 25 objetos, código 0 |
| Repetición | Segunda ejecución sobre la copia y sobre los datos reales | Copia: 0 nuevos / 25 ya existentes. Real: 0 nuevos / 713 ya existentes / 0 errores. Código 0 |
| Captura modificada con el mismo nombre | Se añade un byte a un Parquet de la copia | «Ya existe y es DISTINTO, no se sobrescribe (raw es inmutable)», código 1; el objeto del bucket tiene el mismo ETag y tamaño antes y después |
| Fichero fuera de la estructura | `meteo/municipal/notas.txt` y un `aire_*.parquet` dentro de `meteo/municipal/` | Los dos «Ignorado» con aviso (fuera de la estructura / fuente que no corresponde a la ruta), código 0 |
| Registro con menos filas que el del bucket | Se quita la última fila del registro de la copia | «El registro local no contiene 1 ejecuciones que ya están en el Data Lake; NO se reemplaza. Fusiona antes…», código 1; el del bucket no cambia |
| Registro que crece | Se añade una fila al registro de la copia | «Registro reemplazado (716 → 717 ejecuciones)», código 0 |
| Subida que falla a mitad **(S)** | `upload_file` sustituido por una función que lanza `S3UploadFailedError` | Error en ese fichero, sigue con el resto, la validación indica lo que falta, código 1; 0 objetos escritos en esa partición |
| Ctrl+C **(S)** | `upload_file` que lanza `KeyboardInterrupt` | «Interrumpido por el usuario: lo subido se queda…», código 130; la ejecución siguiente sube solo esa captura |
| Registro vacío en el bucket | CSV vacío en `pruebas/p4/_registro/` + `medir_huecos.py` | «no tiene el formato esperado: No columns to parse from file», código 1 |
| Registro con columnas incorrectas | CSV con columnas `fecha,fuente` | «El registro tiene columnas ['fecha', 'fuente'], se esperaban […]», código 1 |
| Registro con una captura que no está en el bucket | Registro de prueba con una fila inventada | Validación: «meteo 2026-12-02 tiene 1 correctas en el registro y 0 Parquet en el bucket», código 1 |
| Fusión: fichero inexistente / columnas incorrectas | `fusionar_registro.py /no/existe.csv` / un CSV `a,b` | «No se puede leer …» / «columnas ['a','b'], se esperaban …», código 1 |
| Fusión con 1 fila nueva y repetición | Copia del registro con 1 fila más como «servidor» | «716 locales + 717 del servidor → 717 (1 nuevas, 0 conflictos)»; al repetir, «sin cambios», código 0 |
| Origen del rsync inexistente | `ORIGEN_RAW_P4=/no/existe datalake/actualizar_raw.sh` | rsync «No such file or directory»; el script registra «ERROR: ha fallado el último paso… Se para» y sale con código 23, sin llegar a la fusión ni a la subida |

- **Repetibilidad:** dos ejecuciones seguidas de `subir_raw.py` dan 0 nuevos en la segunda, tanto el 2/12 (735 objetos) como el 5/12 (7.020 objetos).
- **Validación del resultado:** `subir_raw.py` comprueba al final que todo lo que debía subir está en el bucket. `medir_huecos.py` comprueba que cada partición tiene tantos Parquet como capturas correctas hay en el registro (222/222 el 5/12). Ningún objeto se ha sobrescrito: las 712 capturas del 2/12 siguen ahí y no se han vuelto a subir.
- **Cadena completa:** `actualizar_raw.sh` (fusión + subida) → `subir_raw.py` repetido → `medir_huecos.py`, ejecutada el 5/12/2026 con los datos reales, con código 0 en los tres pasos.
- **Entorno limpio:** `requirements.txt` instalado en un venv nuevo con Python 3.9.6: `pip install -r requirements.txt` y `pip check` sin errores, y `import boto3, pandas, pyarrow, requests, dotenv` correcto.
- **Migración a Python 3.12 (13/12/2026):** se rehízo el `.venv` con Python 3.12, con exactamente las mismas versiones (`pip freeze` idéntico y `pip check` sin errores). Se lanzaron las mismas pruebas antes y después, con resultados idénticos: pyflakes sin avisos; imports de todos los scripts; `verificar_conexion.py` correcto; `subir_raw.py` con 0 nuevos y 0 errores (7.987 objetos); `fusionar_registro.py` con el registro sin cambios; `medir_huecos.py` con 252/252 particiones validadas y los mismos `docs/huecos_p4.*` (igual MD5); y el recolector (`meteo`, `espiras` y `aemet`) escribiendo en una carpeta temporal, con 5, 1.208 y 12 filas.
- **Calidad del código:** los scripts de `datalake/` usan `logging` (no hay ningún `print`), capturan excepciones concretas (no hay ningún `except Exception`), devuelven 0, 1 o 130, y pyflakes no da avisos.

### Bloque 4 · ETL del P4 con Python (práctica 15)

Enunciado: [15. Práctica — ETL del Proyecto 4 con Python, sin Spark](https://luisgarciabonifaz.github.io/BigData/bloque-04-spark/15-practica-etl-p4-python/). Es la vía batch del P4 con pandas y pyarrow, sin clúster: limpieza (raw → trusted) e indicadores (trusted → refined), leyendo y escribiendo directamente en MinIO con `pyarrow.fs.S3FileSystem`.

#### Script de la práctica: `etl_urbano_pandas_s3.py`

El enunciado se actualizó después de la primera versión y ahora pide un solo script con todas las etapas. Es [`etl/etl_urbano_pandas_s3.py`](etl/etl_urbano_pandas_s3.py) y **es la entrega de la práctica 15**. Los cuatro jobs que se describen a partir del [diagrama del ETL](#diagrama-del-etl) siguen el enunciado anterior y se conservan como ampliación, porque limpian además el histórico y dejan las tablas que usarán los bloques siguientes.

```bash
python -m etl.etl_urbano_pandas_s3      # desde la raíz; no necesita que se ejecute antes ningún otro job
METEO_CSV=ruta/aemet.csv python -m etl.etl_urbano_pandas_s3    # opcional: la meteo desde un CSV
```

```mermaid
flowchart LR
    A[("raw/urbano/trafico/espiras")] --> L1["limpiar_espiras"] --> H1["trafico_por_hora"]
    B[("raw/urbano/calidad_aire/estaciones")] --> L2["limpiar_calidad_aire"] --> H2["calidad_aire_por_hora"]
    C[("raw/urbano/meteo/aemet")] --> P["preparar_meteo"]
    H1 --> X["combinar (left join)"]
    H2 --> X
    P --> X
    X --> I1[("refined/urbano/<br/>trafico_vs_calidad_aire")]
    X --> I2[("refined/urbano/<br/>resumen_diario (fecha=)")]
```

**Limpieza y agregación**

| Fuente | Pasos |
|---|---|
| Espiras | Renombrar `idpm`, `ih` y `fecha_actualizacion` y convertir tipos; descartar, en este orden, fecha ilegible, lectura de más de 2 h, duplicada (mismo punto y misma marca de la fuente) e intensidad `-1` o nula; pasar a `hora_utc`; media y máximo de la ciudad por hora |
| Calidad del aire | Código de estación desde `fiwareid`; deduplicar por estación y marca; NO₂ y PM10 a número y fuera de rango a nulo; media de las estaciones por hora |
| Meteo (AEMET) | Deduplicar por `fint`; fuera de rango a nulo; por día local, temperatura máxima y mínima y milímetros de lluvia |

**Resultado** (datos del 29/10 al 13/12/2026, 1.045 horas de tráfico)

| Fuente | Leídas | Descartadas | Limpias |
|---|---|---|---|
| Espiras | 1.291.482 | 230.520 sin fecha, 15.036 caducadas, 3.050 duplicadas, 47.052 sin dato | 995.824 |
| Calidad del aire | 11.759 | 1.055 duplicadas | 10.704 |
| Meteo | 2.161 | 1.076 duplicadas | 1.085 horas |

| Nivel de tráfico | NO₂ medio (µg/m³) | PM10 medio (µg/m³) | Horas |
|---|---|---|---|
| Bajo (< 400) | 17,5 | 20,6 | 467 |
| Medio (≥ 400) | 25,2 | 20,8 | 489 |
| Alto (≥ 800) | 28,0 | 20,0 | 89 |

El NO₂ sube con el tráfico y el PM10 no cambia. Es una relación descriptiva: el nivel de tráfico también separa la noche del día.

**Decisiones y por qué**

| Decisión | Justificación |
|---|---|
| Leer de `raw` y no de `trusted` | El enunciado pide limpiar los nombres del Geoportal, los `-1`, los nulos y los duplicados, y esos datos sin limpiar están en `raw`. Así el script no depende de otros jobs. |
| Redondear la hora de la espira antes de restar 1 (no truncar) | La fuente publica a veces unos minutos antes de la hora (hh:48–hh:59) la lectura de la hora siguiente. Truncando caen 985.652 horas-punto distintas y redondeando 994.811. |
| Promediar primero por punto y hora | Tras deduplicar por la marca de la fuente quedan 1.013 lecturas de más en la misma hora. Sin este paso, esos puntos pesarían doble. |
| Restar 1 h al aire y a AEMET | `fecha_carg` y `fint` marcan el final de la hora (ver [Convención horaria](#convención-horaria)). |
| Cruzar por `hora_utc` y calcular después fecha y hora local | Equivale a cruzar por fecha y hora, pero en el cambio de hora de octubre no junta dos horas distintas. |
| `ZONA_HORARIA` = `Europe/Madrid` por defecto | El día de la meteo y del resumen es el día en Valencia. Se puede cambiar con la variable. |
| La meteo admite Parquet o CSV (`METEO_CSV`) | El ETL no depende de cómo se hayan extraído las observaciones de AEMET: basta con que traigan las columnas `fint`, `ta` y `prec`. Por defecto usa los Parquet del recolector. |
| Lluvia en milímetros, no probabilidad de precipitación | AEMET da observaciones. El enunciado menciona la probabilidad por error (confirmado por el profesor). |
| Meteo calculada desde las observaciones horarias | Es lo que recoge el recolector. La máxima y la mínima son las de las temperaturas horarias del día; `horas_meteo` indica cuántas hay (los días 29/10 y 13/12 están incompletos). |
| Mantener los umbrales 800 y 400 | La media de la ciudad va de 0 a 944 (mediana 492) y quedan horas en los tres niveles. |
| Variables `MINIO_*` y `comun/`, no `S3_*` y `AWS_*` | Es la configuración que ya usa el resto del proyecto, y aporta los mensajes de error con solución y los códigos de salida 0/1/130. |
| `logging` en lugar de `print` | Cada línea lleva hora y nivel, y la salida se guarda como evidencia. |
| Ficheros `datos.parquet` y `part-0.parquet` | Es el nombre que pone la función de escritura común, que borra el destino antes de escribir (repetir no duplica). |
| El script está en `etl/` | Mantiene la estructura del repositorio. |

Tarda entre 30 y 35 s y usa unos 1,5 GiB de memoria como máximo ([salida](docs/etl_p15/salida_etl_urbano.txt), [medida](docs/etl_p15/time_etl_urbano.txt)). Repetirlo da las mismas dos tablas. La estimación de [cuándo haría falta Spark](#cuándo-haría-falta-spark) es la misma.

**Pruebas de fallo del script** (17/12/2026), sobre una copia en `datalake/pruebas/p4etl/` (espiras y aire del 10 al 12/11 y todo AEMET) con `ETL_PREFIJO_PRUEBAS`. La copia se borró después y las tablas reales no cambiaron.

| # | Caso | Cómo se provocó | Resultado |
|---|---|---|---|
| 0 | Caso base | Script sobre la copia | Código 0; 68.314 lecturas de espiras limpias |
| 1 | MinIO inaccesible | `MINIO_ENDPOINT=localhost:9999` (sin parar el contenedor, que usa también el P1) | «No se puede conectar con MinIO… → docker compose up -d minio», código 1 |
| 2 | Contraseña incorrecta | `MINIO_PASSWORD=incorrecta123` | «MinIO rechaza las credenciales: revisa MINIO_PASSWORD en .env», código 1 |
| 3 | Falta la contraseña | `MINIO_PASSWORD=` vacía | «Falta MINIO_PASSWORD. Añádela al fichero .env», código 1 |
| 4 | Fuente sin datos | Apartar el aire de la copia | «Falta s3://…/calidad_aire/estaciones… actualizar_raw.sh», código 1 |
| 5 | Parquet truncado | Un Parquet de espiras cortado a la mitad | Nombra el fichero, lo salta, escribe los resultados con el resto (67.342 lecturas) y sale con código 1 |
| 6 | Parquet sin una columna | AEMET de la copia sin `fint` | «Falta la columna 'fint'», código 1 |
| 7 | CSV sin una columna | `METEO_CSV` sin `ta` | «Falta la columna 'ta'», código 1 |
| 8 | CSV mal formado | Comillas sin cerrar | «Datos no válidos: Error tokenizing data», código 1 |
| 9 | CSV vacío | Fichero de 0 bytes | «Datos no válidos: No columns to parse from file», código 1 |
| 10 | CSV inexistente | Ruta que no existe | «No such file or directory» con la ruta, código 1 |
| 11 | Ctrl+C | Señal SIGINT durante la lectura | «Interrumpido por el usuario», código 130 |
| 12 | Repetición | Dos ejecuciones seguidas | Código 0 las dos veces; mismos ficheros y mismo contenido |

Ningún caso deja una traza de Python. En el caso 5 los resultados quedan escritos sin ese fichero: el código 1 avisa de que hay que arreglarlo y repetir.

**Evidencias** (17/12/2026)

Ejecución completa sobre los datos reales, con las validaciones y los dos indicadores:

![Ejecución de etl_urbano_pandas_s3 con validaciones e indicadores](docs/img/b4-ejecucion.png)

Resultados en `refined/urbano/`: el indicador en un fichero y el resumen diario con una carpeta por fecha (46). La entrada sin nombre de `mc` es el marcador de carpeta de 0 bytes que crea `pyarrow` al escribir; no es un dato.

![Las dos tablas de refined en MinIO](docs/img/b4-mc-tree.png)

Fallo provocado: contraseña incorrecta (caso 2 de la tabla).

![Error de credenciales sin traza](docs/img/b4-fallo.png)

#### Diagrama del ETL

```mermaid
flowchart LR
    RAW[("raw/urbano/<br/>Parquet del recolector<br/>e histórico CKAN")]

    RAW --> H["limpiar_aire_historico"]
    RAW --> C["limpiar_capturas"]
    RAW --> A["limpiar_aemet"]

    H --> T1[("trusted/urbano/<br/>calidad_aire_historico<br/>(anio=)")]
    C --> T2[("trusted/urbano/<br/>espiras · aire_estaciones ·<br/>meteo_municipal (fecha=)")]
    A --> T3[("trusted/urbano/<br/>meteo_aemet (fecha=)")]

    T1 --> I["indicadores"]
    T2 --> I
    T3 --> I

    I --> REF[("trusted/urbano/<br/>referencia_punto_estacion ·<br/>referencia_punto_meteo")]
    I --> R1[("refined/urbano/<br/>aire_perfil_horario · aire_superaciones_no2 ·<br/>aire_medias_mensuales · aire_dias_pm10")]
    I --> R2[("refined/urbano/<br/>trafico_aire_meteo_horario · trafico_por_franja ·<br/>trafico_no2_por_tramo · trafico_lluvia")]

    H -.->|métricas| Q[("refined/urbano/<br/>calidad_datos/fuente=…")]
    C -.-> Q
    A -.-> Q

    classDef job fill:#4f6bed,stroke:#2b3fa8,stroke-width:2px,color:#ffffff
    classDef raw fill:#f5a524,stroke:#b5730a,stroke-width:2px,color:#1f1f1f
    classDef trusted fill:#d7f0dd,stroke:#2f8f4e,stroke-width:2px,color:#1f1f1f
    classDef refined fill:#2f8f4e,stroke:#1d5e32,stroke-width:3px,color:#ffffff

    class H,C,A,I job
    class RAW raw
    class T1,T2,T3,REF trusted
    class R1,R2,Q refined
```

- **Orden:** los tres jobs de limpieza no dependen entre sí; `indicadores` necesita los tres. En el Bloque 7 será un DAG de Airflow.
- **Idempotencia:** `comun/datalake.escribir` borra el destino antes de escribir (el equivalente a `mode("overwrite")` de Spark). Repetir un job deja exactamente el mismo resultado.
- **Ejecución:** desde la raíz, `python -m etl.<job>` (ver [Puesta en marcha](#puesta-en-marcha)). La salida completa de la ejecución del 13/12/2026 está en [`docs/etl_p15/`](docs/etl_p15/) (`salida_*.txt`, `time_*.txt` y [`resumen.md`](docs/etl_p15/resumen.md)).

#### Convención horaria

**`hora_utc` es siempre el INICIO del intervalo de una hora, en UTC.** Solo se pasa a hora local (Europe/Madrid) para agrupar por hora del día, franja o día de la semana. Cada fuente marca el tiempo de una manera, así que cada job traduce su marca a esa convención:

| Fuente | Marca de la fuente | `hora_utc` | ¿Supuesto del enunciado? | Evidencia con nuestros datos |
|---|---|---|---|---|
| Histórico de aire | `fecha` + `hora` en hora local | hora − 1 h | Sí | NO₂ por día de la semana: L–V 24,4–26,8, sábado 20,0 y domingo 16,1 µg/m³ (lo esperado). Con los datos no se puede saber si la hora es local o UTC: se sigue el enunciado |
| Espiras | `fecha_actualizacion` (epoch ms UTC), a hh:03 en el 91,9 % | **redondeo** a la hora − 1 h | **No: revisado** (el enunciado trunca) | Ver abajo. Perfil por hora local: mínimo a las 2–3 h y picos a las 7–8 h y a las 16–18 h (de lunes a viernes, 855 a las 7 h) |
| Aire en tiempo real (capa 156) | `fecha_carg` (epoch ms UTC, en punto) | `fecha_carg` **− 1 h** | **No: revisado** (el enunciado toma el inicio) | Ver abajo. Perfil de NO₂ frente al histórico de noviembre: correlación 0,994 |
| Meteo municipal (capa 157) | `fecha_carg` (a hh:50 en el 71 %) | hora truncada; última lectura de la hora | Sí | Temperatura frente a AEMET hora a hora: correlación 0,992 sin desfase (0,977 con ±1 h); error medio de 0,52 °C |
| AEMET 8416 | `fint` = FINAL del periodo | `fint` − 1 h | Sí | Coincide con meteo municipal (fila de arriba) |

**Supuestos revisados** (el enunciado pide revisarlos; el detalle está en `IA/practica15/validacion-horas.md`):

1. **Espiras: redondear en lugar de truncar.** A veces la fuente publica antes de tiempo, a hh:48–hh:59 (sobre todo a las 13:58 y 05:58 UTC). Esa lectura es la de la hora siguiente: de 7.227 lecturas así, solo 14 tienen además su propia lectura a hh+1:03. Truncando (`floor`), la de las 13:58 caía en la misma hora que la de las 13:03, se descartaba como duplicado y la hora siguiente quedaba vacía. Con `round` las dos se reparten bien: se recuperan 7.213 horas-punto, los duplicados bajan de 10.202 a 2.989 y las horas sin ningún dato de 23 a 16 (cifras del 9/12).
2. **Aire en tiempo real: `fecha_carg` es el final del intervalo.** Con `hora_utc = fecha_carg`, el perfil medio de NO₂ por hora local iba una hora por detrás del histórico (picos a las 9–10 h y a las 21 h). Para quitar el efecto de la época del año se comparó solo con los noviembres de 2016–2022: correlación 0,881 sin desfase y **0,994 restando 1 h**. Tras el cambio, los picos caen a las 8 h y a las 20 h, como en el histórico. Es la sospecha del propio enunciado («a las 08:26 ya está la de las 08:00»). Que en la captura de las 20:05 lo más reciente sea 19:00 no lo contradice: capturamos a hh:05, así que la hora se publica en algún momento entre H+5 y H+65 min.

#### Problemas de los datos y métricas de calidad

Cifras propias de `refined/urbano/calidad_datos/` (ejecución del 13/12/2026, capturas del 29/10 al 13/12/2026). En todas las fuentes se cumple **leídas − sin dato − caducadas − duplicados = limpias**.

| Fuente | Leídas | Problema y tratamiento | Limpias |
|---|---|---|---|
| Histórico de aire | 650.506 | **234.960** fechas con día y mes intercambiados (se elige la interpretación que cuadra con `dia_de_la_semana` y `dia_del_mes`); hora en 4 formatos (`6:00`, `6:00:00`…); 17 nombres de estación con variantes de tilde → 13 códigos; **96.360** duplicados por el solape de 2021 entre los dos ficheros (gana el más reciente); **388** valores fuera del rango físico (se anula el valor, no la fila) | **554.146** (una por estación y hora) |
| Espiras | 1.291.482 | **278.230** sin dato (21,5 %: `ih = -1` o sin `fecha_actualizacion`; el `ih` nulo coincide siempre con la fecha nula); **14.468** caducadas (la captura es más de 2 h posterior a la última actualización del punto); **3.973** duplicados (la misma lectura en capturas seguidas); 30 horas sin ningún dato | **994.811** |
| Aire en tiempo real | 11.759 | **1.055** duplicados (la misma hora en varias capturas, siempre con los mismos valores); 0 valores fuera de rango | **10.704** |
| Meteo municipal | 5.375 | **432** duplicados; una lectura por estación y hora en el 99,7 % de los casos (el enunciado esperaba una cada 10 min); 0 fuera de rango | **4.943** |
| AEMET 8416 | 2.161 | **1.076** filas solapadas (cada llamada trae las últimas 12 h, no 24 como dice el enunciado, y se pide cada 6 h); calendario completo: **1.085 horas observadas, 0 interpoladas y 0 huecos** | **1.085** |

- AEMET no tiene huecos en este periodo, así que la regla de interpolar solo los huecos de temperatura de 3 h o menos se probó con una serie inventada: un hueco de 2 h se interpola y uno de 5 h se queda como `hueco`. `interpolate(limit=3)` habría rellenado las 3 primeras horas del de 5 h.
- Los `idpm` 125 y 4122 cambiaron de coordenadas entre capturas (180 m y 0,75 m): se usa la coordenada más reciente.

#### Cruce tráfico × aire × meteo

- **Coordenadas:** el recolector pide `outSR=4326`, así que guarda `longitud`/`latitud` en grados, y el cruce del enunciado calcula distancias en metros (EPSG:25830). No se ha vuelto a recoger nada: [`comun/geo.py`](comun/geo.py) convierte con las fórmulas de Transverse Mercator (UTM 30N, GRS80). Comparada con las coordenadas nativas del Geoportal (capa 208 sin `outSR`), el error máximo en 1.207 puntos es de 0,00004 m.
- Cada espira se asigna a su estación de aire más cercana (mediana de 845 m, máxima de 2.732 m) y a su estación meteo más cercana (mediana de 1.808 m, máxima de 4.582 m). Las coordenadas de la meteo municipal solo traen 2 decimales (~1 km), así que esa asignación es aproximada.
- **Respaldo:** 1.045 horas de tráfico en 46 días; 976 con NO₂ y 1.042 con meteo observada.
- **Lo que se ve (con prudencia: son 6 semanas de otoño):** en las 11 zonas, el NO₂ medio en las horas del cuartil de tráfico más alto supera al del más bajo (por ejemplo, A10: de 16,5 a 46,0 µg/m³). El salto grande se da del primer al segundo cuartil, que separa sobre todo la noche del día; a partir de ahí se estabiliza, así que no se puede atribuir todo al tráfico. Con lluvia, la intensidad media baja en las franjas de día (mediodía: de 55.161 a 27.327), pero solo hay 88–121 horas con lluvia por franja. Entre 2016 y 2022 solo hubo 5 horas por encima de 200 µg/m³ de NO₂ (A01 en 2016 y A02 en 2019).

#### Tiempo y memoria

`/usr/bin/time -l -o docs/etl_p15/time_<job>.txt` (en macOS `-l` equivale al `-v` del enunciado), MacBook de trabajo con 16 GiB de RAM, Python 3.12, versión definitiva de los jobs y datos hasta el 13/12/2026. Entre paréntesis, la primera medida del mismo día con la versión del enunciado (`print`, sin control de errores):

| Job | Tiempo real (CPU) | Memoria máxima (RSS) | Filas escritas |
|---|---|---|---|
| `limpiar_aire_historico` | 5,1 s (4,9 s) · antes 6,6 s | 1.437 MiB · antes 1.138 MiB | 554.146 |
| `limpiar_capturas` | 50,1 s (24,7 s) · antes 24,6 s | 1.633 MiB · antes 1.210 MiB | 994.811 + 10.704 + 4.943 |
| `limpiar_aemet` | 3,5 s (1,8 s) · antes 1,8 s | 589 MiB · antes 588 MiB | 1.085 |
| `indicadores` | 5,0 s (3,4 s) · antes 4,2 s | 731 MiB · antes 563 MiB | 11.465 (cruce horario) y el resto de tablas |
| **Total** | **63,7 s** · antes 37,1 s | | |

- **El tiempo depende de MinIO, no del código.** `limpiar_capturas` lee unos 1.070 Parquet pequeños por fuente, uno a uno. En la segunda medida, MinIO (en Docker Desktop) tardaba ~15 ms por fichero: ~17 s por fuente, con el CPU parado la mitad del tiempo (50 s reales frente a 25 s de CPU, casi los mismos que antes). Un cliente S3 sin opciones, como el del enunciado, tarda lo mismo (14,9 s para las espiras, frente a 13,1 s con el de `comun/`).
- **La memoria varía de una ejecución a otra con el mismo código.** El histórico dio 1.437, 1.567 y 1.438 MiB en tres ejecuciones seguidas (antes, 1.138). Las validaciones nuevas solo cuentan duplicados; la diferencia es la reserva de memoria de pyarrow y pandas. En cualquier caso, el histórico pasa del «menos de 1 GB» del enunciado. Unos 600 MiB son la base de cualquier job (Python, pandas, pyarrow y el cliente S3): es lo que ocupa `limpiar_aemet` con solo 2.161 filas.
- La salida completa y las medidas están en [`docs/etl_p15/`](docs/etl_p15/) ([`resumen.md`](docs/etl_p15/resumen.md)).

**Repetición (idempotencia):** se lanzó la cadena completa dos veces y se compararon las 16 tablas de `trusted/urbano/` y `refined/urbano/`: mismos objetos, mismas filas y misma huella del contenido. La única diferencia es la columna `calculado_utc` de `calidad_datos`, que guarda el momento del cálculo; los valores de las métricas son idénticos.

#### ¿Cuándo haría falta Spark?

- Lo que crece es la tabla de espiras: **28.076 filas al día** (2,0 MB al día de Parquet raw). Con la medida más desfavorable, por encima de la base de unos 600 MiB, `limpiar_capturas` usa unos 1.030 MiB para 1,29 millones de filas de espiras, es decir, **~0,8 KiB por fila**, unos **23 MiB por día de capturas** (~700 MiB al mes). Con la medida más favorable (1.210 MiB) saldría la mitad.
- Si se reserva la mitad de la RAM para el job (8 GiB de los 16 del portátil), caben unos **11 meses** de capturas en el caso desfavorable (unos 18 en el favorable). En el Mac mini (4 GiB, 2 GiB para el job) serían **unos 2 meses**. Es una extrapolación lineal, no una medida.
- Antes de pasar a Spark hay dos mejoras baratas: leer de raw solo las columnas necesarias (las espiras traen 16 y el job usa 5) y procesar solo los días nuevos (la ampliación incremental que propone el enunciado). Spark compensa cuando los datos no caben en la memoria de una máquina: con este volumen, el P4 cabe de sobra en pandas durante el curso.

#### Adaptaciones respecto al enunciado

| Enunciado | En este proyecto | Motivo |
|---|---|---|
| Proyecto `bigdata-p4-urbano/` | `bigdata-p4-valencia/` | Nombre del repositorio desde el Bloque 1 |
| Python ≥ 3.10 | Python 3.12 (`.venv` rehecho el 13/12/2026 con las mismas versiones) | Antes era el 3.9.6 del sistema: `str \| None` en `comun/datalake.py` no funciona en 3.9 |
| `MINIO_ENDPOINT` sin esquema y `load_dotenv()` | Acepta `localhost:9000` y `http://localhost:9000`; `.env` con ruta explícita | Compatibilidad con `datalake/comun.py` del Bloque 3; los jobs funcionan se lancen desde donde se lancen |
| `x`/`y` en EPSG:25830 en raw | `longitud`/`latitud` en raw y conversión en [`comun/geo.py`](comun/geo.py) | El recolector pide `outSR=4326` desde el Bloque 1; no hace falta volver a recoger |
| Espiras: `floor("h") − 1 h` | `round("h") − 1 h` | Supuesto revisado (ver «Convención horaria») |
| Aire en tiempo real: `hora_utc = fecha_carg` | `fecha_carg − 1 h` | Supuesto revisado (ver «Convención horaria») |
| `/usr/bin/time -v` | `/usr/bin/time -l -o fichero` | macOS. Con `-o` la medida no se mezcla con el log, que va a stderr |
| `print` y sin control de errores | `logging`, errores con solución, Ctrl+C, códigos 0/1/130, validaciones y `ETL_PREFIJO_PRUEBAS` | Exigencias del tutor para todos los scripts (ver «Validación y tolerancia a errores») |
| Referencias en `trusted/` | Igual (`trusted/urbano/referencia_punto_*`) | — |

#### Validación y tolerancia a errores

El código del enunciado usa `print` y no controla errores. Los jobs siguen el mismo patrón que los scripts del Bloque 3 ([`datalake/`](datalake/)), con un módulo común, [`comun/ejecucion.py`](comun/ejecucion.py):

- **`logging`**, sin ningún `print`: hora, nivel y módulo, y mensajes con qué se procesa y cuántos registros (`Leídos 1068 fichero(s) de s3://datalake/raw/urbano/trafico/espiras: 1291482 filas`).
- **`ejecutar(main)`** envuelve cada job: traduce cada error a un mensaje con la solución, controla Ctrl+C y sale con **0** (todo bien), **1** (cualquier error o validación fallida) o **130** (Ctrl+C). Captura excepciones concretas (`ErrorETL`, `FileNotFoundError`, `KeyError`, `ValueError`, `OSError`); no hay ningún `except Exception`.
- **Errores de MinIO:** pyarrow lanza `OSError` tanto si el servicio no responde como si rechaza la contraseña. `comun/datalake.py` mira el texto del error y lo convierte en «No se puede conectar con MinIO en localhost:9000. ¿Está arrancado? → docker compose up -d minio» o en «MinIO rechaza las credenciales: revisa MINIO_PASSWORD en .env». El cliente S3 se crea al primer uso, con un tiempo de espera de conexión de 5 s, para que un fallo de configuración salga por `logging` y no como traza al importar.
- **Dependencias entre pasos:** si falta la entrada de un job, se para diciendo qué hay que lanzar antes (`Falta s3://datalake/trusted/urbano/meteo_aemet … Lanza antes python -m etl.limpiar_aemet`). Para el raw remite a `datalake/actualizar_raw.sh`.
- **Un fichero dañado no para el job:** si un Parquet no se puede leer (`pyarrow.ArrowInvalid`), se registra qué fichero es, se sigue con el resto y el job termina con código 1. En `limpiar_capturas` las tres fuentes son independientes: si falla una, se procesan las otras dos y se avisa al final.
- **Validaciones explícitas del resultado**, registradas con `logging` antes de escribir (si alguna falla: ERROR y código 1):
  - la ecuación **leídas − sin dato − caducadas − duplicados = limpias** en las 5 fuentes;
  - ningún duplicado por (clave, `hora_utc`) en lo que se escribe en trusted;
  - ninguna estación del histórico sin código (si aparece una nueva, el error dice cuál y dónde añadirla);
  - el calendario de AEMET sin saltos horarios;
  - toda espira de `referencia_punto_*` existe en `trusted/urbano/espiras` y tiene estación asignada.
- **Copia aislada para probar:** con `ETL_PREFIJO_PRUEBAS=pruebas/p4etl`, todas las rutas que leen y escriben los jobs pasan a `datalake/pruebas/p4etl/…`, y el log lo avisa con un WARNING. Así la cadena entera se puede probar sobre una copia sin tocar los datos reales.

**Comprobación de que no cambia ningún resultado:** después de añadir todo esto, la cadena completa da las mismas 16 tablas (objetos, filas y huella del contenido) que la versión del enunciado. Solo cambia `calculado_utc` en `calidad_datos`.

**Pruebas provocando los fallos** (13/12/2026), sobre una copia en `datalake/pruebas/p4etl/` (histórico, aire, meteo y AEMET enteros, y 3 días de espiras), borrada después. (S) = simulada.

| # | Caso | Cómo se provocó | Resultado |
|---|---|---|---|
| 0 | Caso base | Cadena completa sobre la copia | Los 4 jobs con código 0 |
| 1 | MinIO inaccesible | `MINIO_ENDPOINT=localhost:9999` con `limpiar_aemet` (sin parar el contenedor, que usa también el P1) | «No se puede conectar con MinIO en localhost:9999. ¿Está arrancado? → docker compose up -d minio», código 1 |
| 2 | Contraseña incorrecta | `MINIO_PASSWORD=incorrecta123` con `limpiar_capturas` | «MinIO rechaza las credenciales: revisa MINIO_PASSWORD en .env…», código 1. Se para entero: sin conexión no puede seguir ninguna fuente |
| 3 | Falta la contraseña | `MINIO_PASSWORD=` vacía | «Falta MINIO_PASSWORD. Añádela al fichero .env de la raíz del proyecto…», código 1, sin traza |
| 4 | Falta un paso anterior | Borrar `trusted/urbano/meteo_aemet` de la copia y lanzar `indicadores` | «Falta s3://…/trusted/urbano/meteo_aemet… Lanza antes python -m etl.limpiar_aemet…», código 1 |
| 5 | Una fuente sin datos | Borrar `raw/urbano/meteo/municipal` de la copia y lanzar `limpiar_capturas` | «Fuente 'meteo_municipal' omitida: Falta … Sube antes los datos con datalake/actualizar_raw.sh» y «Terminado con 1 problema(s)», código 1. Espiras y aire sí se escriben |
| 6 | Parquet truncado | Un Parquet de espiras cortado a la mitad con `head -c` | «Parquet ilegible, se salta: …/espiras_20261210T000503Z.parquet (Parquet magic bytes not found in footer)». Lee 70 de 71 ficheros (84.560 filas = 85.768 − 1.208), sigue y sale con 1 |
| 7 | Fichero que no es Parquet | Texto plano llamado `aemet_falso.parquet` en `meteo/aemet` | Se salta con el mismo aviso; el resto se procesa igual que en el caso base (2.161 filas leídas, 1.085 escritas), código 1 |
| 8 | Falta una columna | AEMET de la copia sustituido por un Parquet sin `fint` | «Falta la columna ['fint'] (raw/urbano/meteo/aemet) en los datos de entrada (¿ha cambiado el esquema?)», código 1 |
| 9 | Estación desconocida | Una fila del histórico renombrada a «Estacion Inventada» | «Estaciones sin código: ['Estacion Inventada']. Añádelas a EQUIVALENCIAS en comun/estaciones.py», código 1 |
| 10 | Validación que falla (S) | `validar_ecuacion` y `validar_sin_duplicados` con datos que no cuadran, dentro de `ejecutar` | «Validación fallida: espiras: leídas 10 − sin_dato 2 − duplicados 1 = 7, pero hay 9 limpias» y «1 filas duplicadas por ['idpm', 'hora_utc']», código 1 |
| 11 | Ctrl+C | `kill -INT` a los ~2 s de lanzar `limpiar_capturas` | «Interrumpido por el usuario», código 130. Lo ya escrito (espiras) se queda; al repetir, se sobrescribe |
| 12 | Repetición | Cadena completa dos veces seguidas sobre la copia | Los 4 jobs con 0 las dos veces y recuentos idénticos (148 objetos y 627.665 filas en trusted; 13 objetos y 3.732 filas en refined) |

Después de las pruebas se borró la copia (`mc ls local/datalake/` ya no muestra `pruebas/`) y se comprobó que las 16 tablas reales seguían iguales.

#### Limitaciones conocidas

- **Hora del histórico sin verificar.** Se sigue el supuesto del enunciado (la hora del fichero menos 1 h, siempre). Con los datos no se puede saber si son horas locales (con horario de verano) o UTC. Si fueran locales, los meses de verano estarían desplazados 1 h.
- **Pocos datos para el cruce.** Son 46 días de otoño (del 29/10 al 13/12/2026). Las relaciones entre tráfico, NO₂ y lluvia son descriptivas; separar el efecto del tráfico del de la hora del día necesitaría más meses y un modelo.
- **Asignación aproximada a meteo.** Las coordenadas de la meteo municipal traen solo 2 decimales (~1 km), así que la estación meteo más cercana de cada espira es aproximada.
- **`leer` carga todo y no es incremental.** Lee todas las columnas de todos los ficheros en cada ejecución. Es lo que más memoria gasta (ver «¿Cuándo haría falta Spark?») y lo que más tarda cuando MinIO va lento (un acceso por fichero).
- **Memoria por encima de lo que dice el enunciado** (1,1–1,6 GiB en el histórico frente a «menos de 1 GB»), y variable de una ejecución a otra.
- **Huecos de la fuente.** Las capturas perdidas (ver «Huecos de la recogida») no se rellenan; las horas sin dato de espiras se cuentan en `horas_sin_dato`. Solo la temperatura de AEMET se interpola, y únicamente en huecos de 3 h o menos.
- **Errores de MinIO reconocidos por texto.** pyarrow lanza el mismo `OSError` para cosas distintas, así que conexión y credenciales se distinguen por el texto del mensaje. Si una versión nueva de pyarrow lo cambia, el error saldría igualmente con código 1, pero sin la solución sugerida.
