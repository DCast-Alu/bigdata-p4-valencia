# Ejecución final del ETL de la práctica 15

- **Fecha de ejecución:** 13/12/2026. La primera, a las 14:53 (hora local), con la versión del enunciado (`print`). Los ficheros `salida_*.txt` y `time_*.txt` se volvieron a generar a las 16:55 con la versión definitiva (`logging`, control de errores y validaciones), sobre los mismos datos. Las tablas resultantes son idénticas (ver «Inventario»).
- **Rango de datos (espiras en trusted):** `hora_utc` desde 2026-10-29 18:00 UTC hasta 2026-12-13 12:00 UTC (46 días).
- **Resultado:** los 4 jobs terminan con código 0 (`limpiar_aire_historico`, `limpiar_capturas`, `limpiar_aemet`, `indicadores`), con todas las validaciones correctas y sin ningún WARNING ni ERROR en el log.
- **Cómo se generó:** `for job in …; do /usr/bin/time -l -o docs/etl_p15/time_$job.txt .venv/bin/python -m etl.$job > docs/etl_p15/salida_$job.txt 2>&1; done` (el log va a stderr; `-o` separa la medida de `time`).

## Tiempos y memoria por job

Memoria: «maximum resident set size» de `/usr/bin/time -l`, convertido a MiB (bytes / 1 048 576).

| Job | Segundos (real), versión definitiva | RSS máximo (MiB), versión definitiva | Segundos / RSS (MiB) a las 14:53 | Filas escritas (principales) |
|---|---|---|---|---|
| limpiar_aire_historico | 5,1 (CPU 4,9) | 1.437 | 6,6 / 1.138 | calidad_aire_historico: 554 146 (+ 6 métricas) |
| limpiar_capturas | 50,1 (CPU 24,7) | 1.633 | 24,6 / 1.210 | espiras: 994 811; aire_estaciones: 10 704; meteo_municipal: 4 943 (+ 14 métricas) |
| limpiar_aemet | 3,5 (CPU 1,8) | 589 | 1,8 / 588 | meteo_aemet: 1 085 (+ 5 métricas) |
| indicadores | 5,0 (CPU 3,4) | 731 | 4,2 / 563 | perfil_horario 2 184; medias_mensuales 759; trafico_aire_meteo_horario 11 465; resto de tablas refined y referencias (988 + 988) |
| **Total** | **63,7** | | **37,1** | |

**Por qué cambian las cifras entre ejecuciones con los mismos datos:**
- **Tiempo:** `limpiar_capturas` lee ~1.070 Parquet pequeños por fuente, uno a uno. A las 16:55, MinIO (en Docker Desktop) respondía a ~15 ms por fichero: ~17 s por fuente, con el CPU parado la mitad del tiempo (50 s reales frente a 25 s de CPU). Un cliente S3 sin opciones, como el del enunciado, tarda lo mismo (14,9 s para leer las espiras, frente a 13,1 s con el de `comun/`), así que es la latencia del servicio y no el código. El CPU (`user`) es casi el mismo que a las 14:53.
- **Memoria:** con el mismo código, el RSS del histórico salió 1.437, 1.567 y 1.438 MiB en tres ejecuciones seguidas (antes, 1.138). La lógica no ha cambiado: las validaciones solo cuentan duplicados. Es la reserva de memoria de pyarrow y pandas, que varía de una ejecución a otra. Para estimar el volumen se toma el caso más desfavorable.

RAM total del Mac: 16 GiB (17 179 869 184 bytes).

## Inventario de tablas (trusted/urbano y refined/urbano)

Se listan 16 tablas. Ignoradas las rutas con `itaca`.

| Tabla | Objetos | Filas | Idempotencia (2.ª ejecución) |
|---|---|---|---|
| trusted/urbano/espiras | 46 | 994 811 | igual |
| trusted/urbano/calidad_aire_historico | 8 | 554 146 | igual |
| trusted/urbano/aire_estaciones | 44 | 10 704 | igual |
| trusted/urbano/meteo_municipal | 44 | 4 943 | igual |
| trusted/urbano/meteo_aemet | 46 | 1 085 | igual |
| trusted/urbano/referencia_punto_estacion | 1 | 988 | igual |
| trusted/urbano/referencia_punto_meteo | 1 | 988 | igual |
| refined/urbano/aire_perfil_horario | 1 | 2 184 | igual |
| refined/urbano/aire_superaciones_no2 | 1 | 2 | igual |
| refined/urbano/aire_medias_mensuales | 1 | 759 | igual |
| refined/urbano/aire_dias_pm10 | 1 | 31 | igual |
| refined/urbano/trafico_aire_meteo_horario | 1 | 11 465 | igual |
| refined/urbano/trafico_por_franja | 1 | 55 | igual |
| refined/urbano/trafico_no2_por_tramo | 1 | 44 | igual |
| refined/urbano/trafico_lluvia | 1 | 10 | igual |
| refined/urbano/calidad_datos | 5 | 25 | objetos y filas iguales; huella distinta (ver nota) |

**Idempotencia:** 15 de 16 tablas son idénticas en objetos, filas y huella (hash de pandas y MD5 de CSV ordenado).

**Nota sobre `calidad_datos`:** la única diferencia es la columna `calculado_utc`, que `guardar_metricas` rellena con la hora de cada ejecución. Los valores de todas las métricas (`filas_leidas`, `duplicados`, `sin_dato`, etc.) coinciden con la primera ejecución.

## Métricas de calidad por fuente

Filas de `refined/urbano/calidad_datos`, con una columna por métrica (vacío = la fuente no calcula esa métrica).

| Fuente | filas_leidas | filas_limpias | duplicados | valores_anulados | Otras métricas |
|---|---|---|---|---|---|
| calidad_aire_historico | 650 506 | 554 146 | 96 360 (14.8 %) | 388 | fechas_corregidas 234 960; fechas_invalidas 0 |
| espiras | 1 291 482 | 994 811 | 3 973 (0.3 %) | — | sin_dato 278 230 (21.5 %); caducadas 14 468; horas_sin_dato 30 |
| aire_estaciones | 11 759 | 10 704 | 1 055 (9.0 %) | 0 | — |
| meteo_municipal | 5 375 | 4 943 | 432 (8.0 %) | 0 | — |
| meteo_aemet | 2 161 | 1 085 | 1 076 (49.8 %) | 0 | horas_observada 1 085 |

## Volumen (estimación para decidir cuándo hace falta Spark)

Raw de capturas, 46 días distintos (`fecha=` desde 2026-10-29 a 2026-12-13):

| Fuente raw | Ficheros | MB | Filas | MB/día | Filas/día |
|---|---|---|---|---|---|
| raw/urbano/trafico/espiras | 1 068 | 93.61 | 1 291 482 | 2.04 | 28 076 |
| raw/urbano/calidad_aire/estaciones | 1 069 | 10.12 | 11 759 | 0.22 | 256 |
| raw/urbano/meteo/municipal | 1 075 | 6.16 | 5 375 | 0.13 | 117 |
| raw/urbano/meteo/aemet | 180 | 1.46 | 2 161 | 0.03 | 47 |

- **Espiras domina el volumen:** unos 2.04 MB/día y 28 076 filas/día en raw (≈ 21 600 filas/día en trusted tras limpiar).
- Total raw de las cuatro fuentes: 111.4 MB en 46 días, es decir, unos 2.4 MB/día.
- RSS de `limpiar_capturas` (el job más pesado): 1.210–1.633 MiB para 46 días de espiras en memoria con pandas, sobre 16 GiB de RAM.
- Estimación conservadora: base de ~600 MiB (lo que ocupa `limpiar_aemet` con 2.161 filas) y ~1.030 MiB para 1,29 M filas de espiras → ~0,8 KiB por fila → ~23 MiB por día de capturas (~700 MiB al mes). Con la mitad de la RAM para el job (8 GiB), caben unos **10–11 meses**; en el Mac mini (2 GiB para el job), **unos 2 meses**. Es una extrapolación lineal, no una medida. Spark hace falta cuando el RSS se acerca a la RAM disponible.

## Ficheros creados

- `docs/etl_p15/salida_<job>.txt` (4 ficheros), `docs/etl_p15/time_<job>.txt` (4 ficheros) y este `docs/etl_p15/resumen.md`.
- El script de inventario y los inventarios de referencia (`inventario.py`, `inv_2.json`, `inv_robusto.json`) están en la carpeta local `IA/practica15/referencia/` (fuera de Git).
