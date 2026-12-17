"""Histórico de calidad del aire 2016–2022: raw → trusted."""
import logging

import pandas as pd

from comun.calidad import (RANGOS, anular_fuera_de_rango, guardar_metricas, validar_ecuacion,
                           validar_sin_duplicados)
from comun.datalake import escribir, leer
from comun.ejecucion import ejecutar, validar
from comun.estaciones import codigo_estacion, sin_tildes

logger = logging.getLogger("etl.aire_historico")

DIAS = {"lunes": 0, "martes": 1, "miercoles": 2, "jueves": 3, "viernes": 4, "sabado": 5, "domingo": 6}


def corregir_fecha(df: pd.DataFrame) -> pd.DataFrame:
    """Elige, fila a fila, entre la fecha tal cual y la fecha con día y mes intercambiados."""
    texto = df["fecha"].str[:10]                                      # '2020-01-01T00:00:00' o '2021-03-07'
    tal_cual = pd.to_datetime(texto, format="%Y-%m-%d", errors="coerce")
    intercambiada = pd.to_datetime(texto, format="%Y-%d-%m", errors="coerce")   # NaT si no existe
    dia_semana = df["dia_de_la_semana"].map(sin_tildes).map(DIAS)
    dia_mes = pd.to_numeric(df["dia_del_mes"], errors="coerce")

    def puntos(fecha: pd.Series) -> pd.Series:
        # 2 puntos si cuadra el día de la semana, 1 si cuadra el día del mes, -1 si la fecha no existe
        p = (fecha.dt.day_of_week == dia_semana).astype(int) * 2 + (fecha.dt.day == dia_mes).astype(int)
        return p.where(fecha.notna(), -1)

    usar_intercambiada = puntos(intercambiada) > puntos(tal_cual)
    df["fecha_corregida"] = usar_intercambiada
    df["fecha"] = intercambiada.where(usar_intercambiada, tal_cual)
    return df


def main() -> None:
    logger.info("Limpieza del histórico de aire")
    df = leer("raw/urbano/calidad_aire/historico/")
    columnas = {"fecha", "dia_de_la_semana", "dia_del_mes", "hora", "estacion"}
    if not columnas <= set(df.columns):
        raise KeyError(f"{sorted(columnas - set(df.columns))} (raw/urbano/calidad_aire/historico)")
    metricas = {"filas_leidas": len(df)}

    # 1. Fecha: día y mes intercambiados en parte de las filas
    df = corregir_fecha(df)
    metricas["fechas_corregidas"] = int(df["fecha_corregida"].sum())
    metricas["fechas_invalidas"] = int(df["fecha"].isna().sum())
    df = df.dropna(subset=["fecha"])

    # 2. Hora: '0:00:00', '6:00' o '6:00:00'. La etiqueta h es el FINAL del intervalo: guardamos el INICIO, en UTC.
    #    Supuesto del enunciado: la hora del fichero se trata como UTC (sin conversión desde Europe/Madrid).
    #    Solo se usa la parte antes de ':', así valen todos los formatos.
    h = df["hora"].str.split(":").str[0].astype(int)
    df["hora_utc"] = (df["fecha"] + pd.to_timedelta(h - 1, unit="h")).dt.tz_localize("UTC")

    # 3. Estación: nombre (con variantes) -> código común. Falla si aparece una estación nueva
    df["estacion_codigo"] = codigo_estacion(df["estacion"])

    # 4. Medidas: texto -> número, y fuera de rango físico -> nulo.
    #    Solo se tratan las columnas de RANGOS; el resto (_id, id, fecha_creacion, fecha_baja, c6h6, nh3...)
    #    no se guarda en trusted porque no tiene rango físico definido.
    medidas = [c for c in RANGOS if c in df.columns]
    for columna in medidas:
        df[columna] = pd.to_numeric(df[columna], errors="coerce")
    metricas["valores_anulados"] = anular_fuera_de_rango(df)

    # 5. Duplicados: los dos ficheros repiten 2021. Si una hora está dos veces, gana el fichero más reciente
    antes = len(df)
    df = df.sort_values("origen", ascending=False).drop_duplicates(["estacion_codigo", "hora_utc"])
    metricas["duplicados"] = antes - len(df)

    df["anio"] = df["hora_utc"].dt.year
    df = df[["estacion_codigo", "hora_utc", "anio", "fecha_corregida", *medidas]].sort_values(
        ["estacion_codigo", "hora_utc"])

    # Validaciones del resultado (antes de escribir)
    validar(df["estacion_codigo"].notna().all(), "todas las estaciones tienen código",
            "hay estaciones sin código")
    validar_sin_duplicados(df, ["estacion_codigo", "hora_utc"], "calidad_aire_historico")
    validar_ecuacion("calidad_aire_historico", metricas["filas_leidas"],
                     {"fechas inválidas": metricas["fechas_invalidas"], "duplicados": metricas["duplicados"]}, len(df))
    escribir(df, "trusted/urbano/calidad_aire_historico", particion="anio")

    metricas["filas_limpias"] = len(df)
    guardar_metricas("calidad_aire_historico", metricas)
    logger.info("Histórico: %d filas, %d fechas corregidas, %d duplicados", len(df),
                metricas["fechas_corregidas"], metricas["duplicados"])


if __name__ == "__main__":
    ejecutar(main)
