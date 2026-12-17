"""Indicadores del Proyecto 4: trusted → refined."""
import logging

import numpy as np
import pandas as pd

from comun.datalake import escribir, leer
from comun.ejecucion import ejecutar, validar
from comun.geo import a_utm30n

logger = logging.getLogger("etl.indicadores")

ZONA = "Europe/Madrid"   # solo para agrupar por hora o día local; los datos siguen en UTC
FRANJAS = {"madrugada": range(0, 6), "punta_manana": range(6, 10), "mediodia": range(10, 16),
           "punta_tarde": range(16, 20), "noche": range(20, 24)}


def franja(hora_local: pd.Series) -> pd.Series:
    return hora_local.map({h: nombre for nombre, horas in FRANJAS.items() for h in horas})


def con_xy(df: pd.DataFrame) -> pd.DataFrame:
    """ADAPTACIÓN: nuestras tablas guardan longitud/latitud (WGS84); se reproyectan a x/y en EPSG:25830 (metros)."""
    df = df.copy()
    df["x"], df["y"] = a_utm30n(df["longitud"], df["latitud"])
    return df


def indicadores_aire_historico() -> None:
    logger.info("Indicadores del histórico de aire")
    aire = leer("trusted/urbano/calidad_aire_historico/")
    local = aire["hora_utc"].dt.tz_convert(ZONA)
    aire["hora_local"] = local.dt.hour
    aire["dia_semana"] = local.dt.day_of_week         # 0 = lunes … 6 = domingo
    aire["mes"] = local.dt.strftime("%Y-%m")
    aire["dia"] = local.dt.date
    aire["anio"] = aire["hora_utc"].dt.year

    perfil = aire.groupby(["estacion_codigo", "hora_local", "dia_semana"], as_index=False).agg(
        no2_medio=("no2", "mean"), pm10_medio=("pm10", "mean"))
    escribir(perfil, "refined/urbano/aire_perfil_horario")

    # Superaciones del valor límite horario de NO2 (200 µg/m³)
    superaciones = (aire[aire["no2"] > 200].groupby(["estacion_codigo", "anio"])
                    .size().reset_index(name="horas_por_encima_200"))
    escribir(superaciones, "refined/urbano/aire_superaciones_no2")

    mensual = aire.groupby(["estacion_codigo", "mes"], as_index=False).agg(
        no2_medio=("no2", "mean"), pm10_medio=("pm10", "mean"), horas_con_no2=("no2", "count"))
    escribir(mensual, "refined/urbano/aire_medias_mensuales")

    # Días con PM10 medio diario por encima de 50 µg/m³
    diario = aire.groupby(["estacion_codigo", "dia"], as_index=False)["pm10"].mean()
    diario["anio"] = pd.to_datetime(diario["dia"]).dt.year
    dias_pm10 = (diario[diario["pm10"] > 50].groupby(["estacion_codigo", "anio"])
                 .size().reset_index(name="dias_pm10_mayor_50"))
    escribir(dias_pm10, "refined/urbano/aire_dias_pm10")

    # Comprobación rápida: con las fechas bien corregidas, el domingo tiene menos NO2
    logger.info("NO2 medio por día de la semana (0 = lunes): %s",
                aire.groupby("dia_semana")["no2"].mean().round(1).to_dict())


def mas_cercana(puntos: pd.DataFrame, estaciones: pd.DataFrame) -> pd.DataFrame:
    """Para cada punto (idpm, x, y), la estación más cercana. Todo en EPSG:25830 (metros)."""
    pares = puntos.merge(estaciones.rename(columns={"x": "ex", "y": "ey"}), how="cross")
    pares["distancia_m"] = np.hypot(pares["x"] - pares["ex"], pares["y"] - pares["ey"])
    return pares.loc[pares.groupby("idpm")["distancia_m"].idxmin(), ["idpm", "estacion_codigo", "distancia_m"]]


def cruce_trafico_aire_meteo() -> None:
    logger.info("Cruce tráfico × aire × meteo")
    espiras = leer("trusted/urbano/espiras/")
    aire_rt = leer("trusted/urbano/aire_estaciones/")
    meteo_mun = leer("trusted/urbano/meteo_municipal/")
    aemet = leer("trusted/urbano/meteo_aemet/")

    # ADAPTACIÓN: x/y se obtienen reproyectando longitud/latitud. Si una espira cambió de coordenadas
    # entre capturas (pasa con 2 idpm), se usa la de la lectura más reciente.
    puntos = con_xy(espiras.sort_values("hora_utc").drop_duplicates("idpm", keep="last")[
        ["idpm", "longitud", "latitud"]])[["idpm", "x", "y"]]
    est_aire = con_xy(aire_rt.sort_values("hora_utc").drop_duplicates("estacion_codigo", keep="last")[
        ["estacion_codigo", "longitud", "latitud"]])[["estacion_codigo", "x", "y"]]
    est_meteo = con_xy(meteo_mun.sort_values("hora_utc").drop_duplicates("estacion_codigo", keep="last")[
        ["estacion_codigo", "longitud", "latitud"]])[["estacion_codigo", "x", "y"]]

    # Tablas de referencia (espira -> estación más cercana): se calculan una vez y se guardan en trusted/,
    # como en el enunciado, porque son datos maestros y no indicadores.
    ref_aire = mas_cercana(puntos, est_aire)
    ref_meteo = mas_cercana(puntos, est_meteo)
    escribir(ref_aire, "trusted/urbano/referencia_punto_estacion")
    escribir(ref_meteo, "trusted/urbano/referencia_punto_meteo")
    # Validación: toda espira de las referencias existe en trusted/urbano/espiras y tiene estación asignada
    espiras_trusted = set(espiras["idpm"])
    for nombre in ("estacion", "meteo"):
        ref = leer(f"trusted/urbano/referencia_punto_{nombre}")
        validar(set(ref["idpm"]) <= espiras_trusted and ref["estacion_codigo"].notna().all(),
                f"referencia_punto_{nombre}: {ref['idpm'].nunique()} espiras, todas en trusted/urbano/espiras y con estación",
                f"referencia_punto_{nombre}: hay espiras que no están en trusted/urbano/espiras o sin estación asignada")
    validar(ref_aire["idpm"].nunique() == len(puntos) == ref_meteo["idpm"].nunique(),
            f"las {len(puntos)} espiras tienen estación de aire y de meteo",
            "alguna espira se ha quedado sin estación de aire o de meteo")

    trafico_zona = (espiras.merge(ref_aire, on="idpm")
                    .groupby(["estacion_codigo", "hora_utc"], as_index=False)
                    .agg(intensidad_total=("intensidad", "sum"), puntos_con_dato=("idpm", "count")))

    cruce = (trafico_zona
             .merge(aire_rt[["estacion_codigo", "hora_utc", "no2", "pm10"]], on=["estacion_codigo", "hora_utc"],
                    how="left")
             .merge(aemet[["hora_utc", "temperatura", "precipitacion", "estado"]].rename(
                 columns={"estado": "estado_meteo"}), on="hora_utc", how="left"))
    cruce["franja"] = franja(cruce["hora_utc"].dt.tz_convert(ZONA).dt.hour)
    escribir(cruce, "refined/urbano/trafico_aire_meteo_horario")

    # Intensidad por franja horaria y zona
    por_franja = cruce.groupby(["estacion_codigo", "franja"], as_index=False).agg(
        intensidad_media=("intensidad_total", "mean"), horas=("hora_utc", "count"))
    escribir(por_franja, "refined/urbano/trafico_por_franja")

    # Relación tráfico–NO2: NO2 medio por cuartil de intensidad en cada zona
    con_no2 = cruce.dropna(subset=["no2"]).copy()
    if len(con_no2):
        # Cuartil 1 (menos tráfico) … 4 (más tráfico) dentro de cada zona
        percentil = con_no2.groupby("estacion_codigo")["intensidad_total"].rank(pct=True)
        con_no2["cuartil_intensidad"] = np.ceil(percentil * 4).astype(int)
        tramos = con_no2.groupby(["estacion_codigo", "cuartil_intensidad"], as_index=False).agg(
            no2_medio=("no2", "mean"), horas=("hora_utc", "count"))
        escribir(tramos, "refined/urbano/trafico_no2_por_tramo")
    else:
        logger.warning("Aún no hay horas con tráfico y NO2 a la vez: se omite trafico_no2_por_tramo")

    # Efecto de la lluvia: misma franja, con y sin precipitación (solo horas de meteo observada)
    observadas = cruce[cruce["estado_meteo"] == "observada"].copy()
    observadas["llueve"] = observadas["precipitacion"] > 0
    lluvia = observadas.groupby(["franja", "llueve"], as_index=False).agg(
        intensidad_media=("intensidad_total", "mean"), horas=("hora_utc", "count"))
    escribir(lluvia, "refined/urbano/trafico_lluvia")

    logger.info("Horas de tráfico en el cruce: %d (con NO2: %d, con meteo observada: %d)",
                cruce["hora_utc"].nunique(), con_no2["hora_utc"].nunique(), observadas["hora_utc"].nunique())
    logger.info("Días de tráfico en el cruce: %d", cruce["hora_utc"].dt.tz_convert(ZONA).dt.date.nunique())
    for nombre, ref in (("aire", ref_aire), ("meteo", ref_meteo)):
        logger.info("Distancia espira→estación de %s: mediana %.0f m, máxima %.0f m; espiras asignadas %d/%d",
                    nombre, ref["distancia_m"].median(), ref["distancia_m"].max(), ref["idpm"].nunique(), len(puntos))


def main() -> None:
    """Los dos bloques leen trusted: si falta una tabla el job se para y dice qué job la produce."""
    indicadores_aire_historico()
    cruce_trafico_aire_meteo()


if __name__ == "__main__":
    ejecutar(main)
