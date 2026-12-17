"""Capturas del recolector (espiras, aire y meteo municipal): raw → trusted."""
import logging

import pandas as pd

from comun.calidad import (anular_fuera_de_rango, guardar_metricas, horas_sin_dato, validar_ecuacion,
                           validar_sin_duplicados)
from comun.datalake import escribir, leer
from comun.ejecucion import ejecutar, ejecutar_fuente
from comun.estaciones import codigo_desde_fiwareid

logger = logging.getLogger("etl.capturas")


def en_utc(serie: pd.Series) -> pd.Series:
    """Epoch en milisegundos (como lo devuelve ArcGIS) o timestamp -> timestamp UTC."""
    if pd.api.types.is_numeric_dtype(serie):
        return pd.to_datetime(serie, unit="ms", utc=True)
    return pd.to_datetime(serie, utc=True)


def espiras() -> None:
    logger.info("Limpieza de espiras")
    df = leer("raw/urbano/trafico/espiras/")
    metricas = {"filas_leidas": len(df)}
    df["fecha_actualizacion"] = en_utc(df["fecha_actualizacion"])   # los nulos pasan a NaT
    df["captura_utc"] = en_utc(df["captura_utc"])

    # Sin dato: ih = -1, ih nulo o sin fecha de actualización. En nuestros datos el ih nulo coincide con la
    # fecha nula. Se pide ih notna() de forma explícita; cada fila se cuenta una sola vez en ~validas.
    validas = df["ih"].notna() & (df["ih"] >= 0) & df["fecha_actualizacion"].notna()
    metricas["sin_dato"] = int((~validas).sum())
    df = df[validas].copy()

    # Lecturas caducadas: el punto no se ha actualizado en las 2 h previas a la captura
    caducadas = df["captura_utc"] - df["fecha_actualizacion"] > pd.Timedelta(hours=2)
    metricas["caducadas"] = int(caducadas.sum())
    df = df[~caducadas].copy()

    # Supuesto: se publica cerca de la hora en punto con la intensidad de la hora anterior. En nuestros datos
    # fecha_actualizacion cae en hh:03 en el 91,9 % de las filas, pero a veces la publicación se adelanta a
    # hh:48–hh:59 (sobre todo a las 13:58 y 05:58 UTC). Revisado con los datos (13/12/2026): esas lecturas
    # tempranas son la de la hora SIGUIENTE (solo 14 de 7.227 tienen además su propia lectura a hh+1:03).
    # Por eso se REDONDEA a la hora más cercana en lugar de truncar (floor, como en el enunciado):
    # 14:03 y 13:58 -> 14:00 -> hora_utc 13:00. Con floor, 13:58 chocaba con 13:03, se descartaba como
    # duplicado y la hora 13:00 quedaba vacía: round recupera 7.213 horas-punto (8.223 -> 1.010 lecturas
    # distintas en la misma hora; las que quedan son sobre todo publicaciones sueltas a hh:21).
    df["hora_utc"] = df["fecha_actualizacion"].dt.round("h") - pd.Timedelta(hours=1)

    # Deduplicar por la marca de tiempo de la FUENTE, no por captura_utc (nos quedamos con la primera captura)
    antes = len(df)
    df = df.sort_values("captura_utc").drop_duplicates(["idpm", "hora_utc"])
    metricas["duplicados"] = antes - len(df)

    df["intensidad"] = df["ih"].astype(int)
    df["fecha"] = df["hora_utc"].dt.strftime("%Y-%m-%d")
    # Adaptación: nuestro recolector guarda longitud/latitud (WGS84), no x/y en EPSG:25830.
    # Se conservan tal cual; la reproyección a metros se hará en indicadores.py.
    df = df[["idpm", "hora_utc", "intensidad", "longitud", "latitud", "fecha"]]
    validar_sin_duplicados(df, ["idpm", "hora_utc"], "espiras")
    validar_ecuacion("espiras", metricas["filas_leidas"], {k: metricas[k] for k in ("sin_dato", "caducadas", "duplicados")}, len(df))
    escribir(df, "trusted/urbano/espiras", particion="fecha")

    metricas["filas_limpias"] = len(df)
    metricas["horas_sin_dato"] = horas_sin_dato(df["hora_utc"])
    guardar_metricas("espiras", metricas)


def aire_estaciones() -> None:
    logger.info("Limpieza de aire en tiempo real (capa 156)")
    df = leer("raw/urbano/calidad_aire/estaciones/")
    metricas = {"filas_leidas": len(df)}

    # Supuesto REVISADO con nuestros datos (13/12/2026): fecha_carg es el FINAL del intervalo, así que
    # hora_utc = fecha_carg - 1 h (como fint en AEMET). El enunciado lo deja abierto («a las 08:26 ya está la de
    # las 08:00»). Evidencia: el perfil medio de NO2 por hora local frente al histórico de noviembre de 2016-2022
    # correlaciona 0,881 con hora_utc = fecha_carg y 0,994 restando 1 h (los picos pasan de 9-10 h y 21 h a 8 h y
    # 20 h, como en el histórico). Que en la captura de las 20:05 lo más reciente sea 19:00 no lo contradice:
    # capturamos a hh:05, así que la hora H se publica en algún momento entre H+5 y H+65 min.
    df["hora_utc"] = en_utc(df["fecha_carg"]) - pd.Timedelta(hours=1)
    df["estacion_codigo"] = codigo_desde_fiwareid(df["fiwareid"])   # 'A08_DR_LLUCH_60m' -> 'A08'
    df = df.rename(columns={"pm25": "pm2_5"})

    antes = len(df)
    df = df.sort_values("captura_utc").drop_duplicates(["estacion_codigo", "hora_utc"])
    metricas["duplicados"] = antes - len(df)
    metricas["valores_anulados"] = anular_fuera_de_rango(df)

    df["fecha"] = df["hora_utc"].dt.strftime("%Y-%m-%d")
    # Adaptación: longitud/latitud en lugar de x/y (ver espiras)
    validar_sin_duplicados(df, ["estacion_codigo", "hora_utc"], "aire_estaciones")
    validar_ecuacion("aire_estaciones", metricas["filas_leidas"], {"duplicados": metricas["duplicados"]}, len(df))
    escribir(df[["estacion_codigo", "nombre", "hora_utc", "no2", "pm10", "pm2_5", "o3", "longitud", "latitud", "fecha"]],
             "trusted/urbano/aire_estaciones", particion="fecha")

    metricas["filas_limpias"] = len(df)
    guardar_metricas("aire_estaciones", metricas)


def meteo_municipal() -> None:
    logger.info("Limpieza de meteo municipal (capa 157)")
    df = leer("raw/urbano/meteo/municipal/")
    metricas = {"filas_leidas": len(df)}

    # Las columnas vienen truncadas por el servicio: mismos nombres que en el histórico y en RANGOS
    df = df.rename(columns={"temperatur": "temperatura", "humedad_re": "humedad_relativa", "presion_ba": "presion",
                            "precipitac": "precipitacion", "viento_vel": "velocidad_del_viento",
                            "viento_dir": "direccion_del_viento"})
    df["estacion_codigo"] = codigo_desde_fiwareid(df["fiwareid"])     # 'W01_AVFRANCIA_10m' -> 'W01'

    # Regla del enunciado: nos quedamos con la última lectura de cada hora. Lo observado en nuestros datos:
    # no hay una lectura cada 10 min, sino 1 fecha_carg por estación y hora en el 99,7 % de los casos,
    # con minutos irregulares (sobre todo :50). Por eso hora_utc = floor(fecha_carg) y keep="last" casi
    # nunca descarta nada más que repeticiones entre capturas consecutivas.
    df["fecha_carg"] = en_utc(df["fecha_carg"])
    df["hora_utc"] = df["fecha_carg"].dt.floor("h")
    antes = len(df)
    df = df.sort_values(["fecha_carg", "captura_utc"]).drop_duplicates(["estacion_codigo", "hora_utc"], keep="last")
    metricas["duplicados"] = antes - len(df)
    metricas["valores_anulados"] = anular_fuera_de_rango(df)

    df["fecha"] = df["hora_utc"].dt.strftime("%Y-%m-%d")
    # Adaptación: longitud/latitud en lugar de x/y (ver espiras)
    validar_sin_duplicados(df, ["estacion_codigo", "hora_utc"], "meteo_municipal")
    validar_ecuacion("meteo_municipal", metricas["filas_leidas"], {"duplicados": metricas["duplicados"]}, len(df))
    escribir(df[["estacion_codigo", "nombre", "hora_utc", "temperatura", "humedad_relativa", "presion",
                 "precipitacion", "velocidad_del_viento", "direccion_del_viento", "longitud", "latitud", "fecha"]],
             "trusted/urbano/meteo_municipal", particion="fecha")

    metricas["filas_limpias"] = len(df)
    guardar_metricas("meteo_municipal", metricas)


def main() -> None:
    """Tres fuentes independientes: si una falla se registra y se sigue con las otras (código de salida 1)."""
    for nombre, funcion in (("espiras", espiras), ("aire_estaciones", aire_estaciones),
                            ("meteo_municipal", meteo_municipal)):
        ejecutar_fuente(nombre, funcion)


if __name__ == "__main__":
    ejecutar(main)
