"""Práctica 15: ETL urbano (tráfico, calidad del aire y meteorología) → dos indicadores en refined.

Un solo script con todas las etapas del enunciado. Lee las capturas sin limpiar (no depende de otros jobs):
  raw/urbano/trafico/espiras          intensidad por punto de medida
  raw/urbano/calidad_aire/estaciones  NO2 y PM10 por estación
  raw/urbano/meteo/aemet              observación horaria; aquí se resume por día
                                      (o un CSV local con las mismas columnas: METEO_CSV=ruta)

Tráfico y aire se cruzan por `hora_utc` (INICIO de la hora, en UTC). La fecha y la hora locales se calculan
después, así el cambio de hora no junta dos horas distintas. Las decisiones se justifican en el README.

Uso, desde la raíz del proyecto:  python -m etl.etl_urbano_pandas_s3
"""
import logging
import os

import numpy as np
import pandas as pd

from comun.calidad import anular_fuera_de_rango, validar_ecuacion, validar_sin_duplicados
from comun.datalake import escribir as guardar, leer
from comun.ejecucion import ejecutar, validar
from comun.estaciones import codigo_desde_fiwareid

logger = logging.getLogger("etl.urbano")

ZONA = os.getenv("ZONA_HORARIA", "Europe/Madrid")
HORAS_MAX_LECTURA = 2   # una lectura de espira más antigua que esto respecto a su captura se descarta
METEO_CSV = os.getenv("METEO_CSV", "").strip()   # opcional: AEMET desde un CSV local en lugar del Data Lake
UMBRAL_ALTO, UMBRAL_MEDIO = 800, 400   # vehículos/hora (media de la ciudad)
COLUMNAS_ESPIRAS = {"idpm": "punto_medida", "ih": "intensidad", "fecha_actualizacion": "timestamp"}


def a_numero(serie: pd.Series) -> pd.Series:
    """Convierte a número; lo que no se puede convertir queda como nulo."""
    return pd.to_numeric(serie, errors="coerce")


def a_fecha_utc(serie: pd.Series) -> pd.Series:
    """Epoch en milisegundos (como lo da ArcGIS), texto o timestamp → fecha UTC."""
    if pd.api.types.is_numeric_dtype(serie):
        return pd.to_datetime(serie, unit="ms", utc=True, errors="coerce")
    return pd.to_datetime(serie, utc=True, errors="coerce")


def leer_meteo() -> pd.DataFrame:
    """Observaciones de AEMET: los Parquet del recolector o, si se define METEO_CSV, un CSV con las mismas columnas."""
    if not METEO_CSV:
        return leer("raw/urbano/meteo/aemet/")
    df = pd.read_csv(METEO_CSV)
    logger.info("Leídas %d filas de %s", len(df), METEO_CSV)
    return df


def anadir_fecha_hora(df: pd.DataFrame) -> pd.DataFrame:
    """Crea las columnas 'fecha' y 'hora' (en ZONA) a partir de 'hora_utc'."""
    local = df["hora_utc"].dt.tz_convert(ZONA)
    return df.assign(fecha=local.dt.strftime("%Y-%m-%d"), hora=local.dt.hour)


def normalizar_espiras(df: pd.DataFrame) -> pd.DataFrame:
    """Nombres del ETL y tipos; lo que no se puede convertir queda como nulo."""
    df = df.rename(columns=COLUMNAS_ESPIRAS)
    return df.assign(intensidad=a_numero(df["intensidad"]), timestamp=a_fecha_utc(df["timestamp"]),
                     captura_utc=a_fecha_utc(df["captura_utc"]))


def limpiar_espiras(df: pd.DataFrame) -> pd.DataFrame:
    """Comprobaciones en el orden del enunciado: fecha legible, no caducada, no duplicada e intensidad >= 0."""
    leidas = len(df)
    df = normalizar_espiras(df)

    df = df[df["timestamp"].notna()]
    sin_fecha = leidas - len(df)

    antes = len(df)
    df = df[df["captura_utc"] - df["timestamp"] <= pd.Timedelta(hours=HORAS_MAX_LECTURA)]
    caducadas = antes - len(df)

    antes = len(df)
    df = df.sort_values("captura_utc").drop_duplicates(["punto_medida", "timestamp"])   # marca de la fuente
    duplicadas = antes - len(df)

    antes = len(df)
    df = df[df["intensidad"] >= 0].copy()   # descarta el centinela -1 y los nulos
    sin_dato = antes - len(df)

    # Se redondea (no se trunca) antes de restar la hora
    df["hora_utc"] = df["timestamp"].dt.round("h") - pd.Timedelta(hours=1)
    validar_ecuacion("espiras", leidas, {"sin_fecha": sin_fecha, "caducadas": caducadas,
                                         "duplicadas": duplicadas, "sin_dato": sin_dato}, len(df))
    return df[["punto_medida", "hora_utc", "intensidad"]]


def limpiar_calidad_aire(df: pd.DataFrame) -> pd.DataFrame:
    """Una fila por estación y hora, con NO2 y PM10 numéricos. Los nulos se conservan."""
    leidas = len(df)
    df = df.assign(estacion=codigo_desde_fiwareid(df["fiwareid"]), timestamp=a_fecha_utc(df["fecha_carg"]),
                   no2=a_numero(df["no2"]), pm10=a_numero(df["pm10"]))
    df = df[df["timestamp"].notna()]
    sin_fecha = leidas - len(df)

    antes = len(df)
    df = df.sort_values("captura_utc").drop_duplicates(["estacion", "timestamp"])
    duplicadas = antes - len(df)

    df = df[["estacion", "timestamp", "no2", "pm10"]].copy()
    anulados = anular_fuera_de_rango(df)
    df["hora_utc"] = df["timestamp"] - pd.Timedelta(hours=1)   # fecha_carg es el final de la hora
    validar_sin_duplicados(df, ["estacion", "hora_utc"], "calidad_aire")
    validar_ecuacion("calidad_aire", leidas, {"sin_fecha": sin_fecha, "duplicadas": duplicadas}, len(df))
    logger.info("Calidad del aire: %d valores fuera de rango anulados", anulados)
    return df


def trafico_por_hora(df: pd.DataFrame) -> pd.DataFrame:
    """Primero una cifra por punto y hora, para que un punto con dos lecturas no pese doble."""
    puntos = df.groupby(["hora_utc", "punto_medida"], as_index=False)["intensidad"].mean()
    return puntos.groupby("hora_utc", as_index=False).agg(
        intensidad_media=("intensidad", "mean"), intensidad_maxima=("intensidad", "max"),
        puntos_con_dato=("punto_medida", "count"))


def calidad_aire_por_hora(df: pd.DataFrame) -> pd.DataFrame:
    return df.groupby("hora_utc", as_index=False)[["no2", "pm10"]].mean()


def preparar_meteo(df: pd.DataFrame) -> pd.DataFrame:
    """Observación horaria -> una fila por día local, con temperatura máxima y mínima y lluvia medida (mm)."""
    leidas = len(df)
    df = df.assign(fint=a_fecha_utc(df["fint"]), temperatura=a_numero(df["ta"]), precipitacion=a_numero(df["prec"]))
    df = df[df["fint"].notna()]
    sin_fecha = leidas - len(df)

    antes = len(df)
    if "captura_utc" in df:   # un CSV no tiene por qué traerla
        df = df.sort_values("captura_utc")
    df = df.drop_duplicates("fint", keep="last")   # las capturas se solapan
    duplicadas = antes - len(df)

    df = df[["fint", "temperatura", "precipitacion"]].copy()
    anulados = anular_fuera_de_rango(df)
    df["hora_utc"] = df["fint"] - pd.Timedelta(hours=1)   # fint es el final del periodo
    validar_ecuacion("meteo", leidas, {"sin_fecha": sin_fecha, "duplicadas": duplicadas}, len(df))
    logger.info("Meteo: %d valores fuera de rango anulados", anulados)
    return anadir_fecha_hora(df).groupby("fecha", as_index=False).agg(
        temperatura_maxima=("temperatura", "max"), temperatura_minima=("temperatura", "min"),
        precipitacion_mm=("precipitacion", lambda s: s.sum(min_count=1)), horas_meteo=("temperatura", "count"))


def combinar(trafico: pd.DataFrame, aire: pd.DataFrame, meteo: pd.DataFrame) -> pd.DataFrame:
    """Parte del tráfico: el aire se une por hora y la meteo por fecha local (se repite en todas sus horas)."""
    return (anadir_fecha_hora(trafico).merge(aire, on="hora_utc", how="left", validate="one_to_one")
            .merge(meteo, on="fecha", how="left", validate="many_to_one"))


def indicador_trafico_calidad(df: pd.DataFrame) -> pd.DataFrame:
    nivel = np.select([df["intensidad_media"] >= UMBRAL_ALTO, df["intensidad_media"] >= UMBRAL_MEDIO],
                      ["Alto", "Medio"], default="Bajo")
    return df.assign(nivel_trafico=nivel).groupby("nivel_trafico", as_index=False).agg(
        no2_medio=("no2", "mean"), pm10_medio=("pm10", "mean"), horas=("hora_utc", "count"),
        horas_con_no2=("no2", "count"))


def resumen_diario(df: pd.DataFrame) -> pd.DataFrame:
    return df.groupby("fecha", as_index=False).agg(
        intensidad_media=("intensidad_media", "mean"), no2_medio=("no2", "mean"), pm10_medio=("pm10", "mean"),
        temperatura_maxima=("temperatura_maxima", "first"), temperatura_minima=("temperatura_minima", "first"),
        precipitacion_mm=("precipitacion_mm", "first"), horas_trafico=("hora_utc", "count"),
        horas_meteo=("horas_meteo", "first"))


def main() -> None:
    # --- Extracción ---
    df_trafico = leer("raw/urbano/trafico/espiras/")
    df_aire = leer("raw/urbano/calidad_aire/estaciones/")
    df_meteo = leer_meteo()

    # --- Transformación ---
    trafico = trafico_por_hora(limpiar_espiras(df_trafico))
    combinado = combinar(trafico, calidad_aire_por_hora(limpiar_calidad_aire(df_aire)), preparar_meteo(df_meteo))
    validar(len(combinado) == len(trafico), f"el cruce conserva las {len(trafico)} horas de tráfico",
            "el cruce ha cambiado el número de horas de tráfico")
    logger.info("Distribución de intensidad_media:\n%s", combinado["intensidad_media"].describe().round(1).to_string())
    indicador = indicador_trafico_calidad(combinado)
    resumen = resumen_diario(combinado)
    validar(int(indicador["horas"].sum()) == len(trafico) == int(resumen["horas_trafico"].sum()),
            "los dos indicadores suman todas las horas", "alguna hora se ha perdido en los indicadores")
    logger.info("Tráfico frente a calidad del aire:\n%s", indicador.round(1).to_string(index=False))
    logger.info("Resumen diario (20 primeras filas):\n%s", resumen.head(20).round(1).to_string(index=False))

    # --- Carga ---
    guardar(indicador, "refined/urbano/trafico_vs_calidad_aire")
    guardar(resumen, "refined/urbano/resumen_diario", particion="fecha")


if __name__ == "__main__":
    ejecutar(main)
