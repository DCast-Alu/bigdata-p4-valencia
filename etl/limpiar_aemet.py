"""AEMET 8416 (observación horaria): raw → trusted, con calendario horario completo."""
import logging

import pandas as pd

from comun.calidad import anular_fuera_de_rango, guardar_metricas, validar_ecuacion, validar_sin_duplicados
from comun.datalake import escribir, leer
from comun.ejecucion import ejecutar, validar

logger = logging.getLogger("etl.aemet")

# Nombre en la fuente -> nombre en trusted
NOMBRES = {"ta": "temperatura", "prec": "precipitacion", "hr": "humedad_relativa",
           "vv": "velocidad_del_viento", "dv": "direccion_del_viento", "pres": "presion"}
MAX_HUECO_INTERPOLABLE = 3   # horas


def interpolar_huecos_cortos(serie: pd.Series, maximo: int) -> tuple[pd.Series, pd.Series]:
    """Interpola linealmente solo los huecos de `maximo` horas o menos. Devuelve (serie, máscara de interpoladas)."""
    hueco = serie.isna()
    # Cada hueco comparte número de bloque con la medida válida que lo precede
    bloque = serie.notna().cumsum()
    # Longitud total de cada hueco (horas seguidas sin dato)
    longitud = hueco.groupby(bloque).transform("sum")
    corto = hueco & (longitud <= maximo)
    # limit_area="inside": nunca extrapola por los extremos de la serie
    interpolada = serie.interpolate(limit_area="inside")
    rellenar = corto & interpolada.notna()
    return serie.where(~rellenar, interpolada), rellenar


def main() -> None:
    logger.info("Limpieza de AEMET 8416")
    df = leer("raw/urbano/meteo/aemet/")
    faltan = {"fint", "captura_utc", *NOMBRES} - set(df.columns)
    if faltan:
        raise KeyError(f"{sorted(faltan)} (raw/urbano/meteo/aemet)")
    metricas = {"filas_leidas": len(df)}

    # Cada captura trae las últimas horas: deduplicar por la marca de la fuente (fint).
    # Como los valores no cambian entre capturas, da igual cuál se quede; se toma la última captura.
    df["fint"] = pd.to_datetime(df["fint"], utc=True)
    antes = len(df)
    df = df.sort_values("captura_utc").drop_duplicates("fint", keep="last")
    metricas["duplicados"] = antes - len(df)
    con_fila = len(df)   # horas con fila en la fuente, antes de completar el calendario

    # fint es el FINAL del periodo: hora_utc = inicio del intervalo (UTC)
    df["hora_utc"] = df["fint"] - pd.Timedelta(hours=1)
    df = df.rename(columns=NOMBRES)
    metricas["valores_anulados"] = anular_fuera_de_rango(df)

    # Calendario horario completo: las horas sin dato aparecen como filas vacías, no como ausencias
    calendario = pd.DataFrame({"hora_utc": pd.date_range(df["hora_utc"].min(), df["hora_utc"].max(), freq="h")})
    df = calendario.merge(df[["hora_utc", *NOMBRES.values()]], on="hora_utc", how="left")
    # Estado provisional: observada si hay temperatura, hueco si no
    df["estado"] = df["temperatura"].notna().map({True: "observada", False: "hueco"})

    # Solo se interpolan huecos cortos de temperatura. El resto de huecos no se rellena
    df["temperatura"], interpoladas = interpolar_huecos_cortos(df["temperatura"], MAX_HUECO_INTERPOLABLE)
    df.loc[interpoladas, "estado"] = "interpolada"

    df["fecha"] = df["hora_utc"].dt.strftime("%Y-%m-%d")

    # Validaciones del resultado (antes de escribir)
    validar_ecuacion("meteo_aemet", metricas["filas_leidas"], {"duplicados": metricas["duplicados"]}, con_fila)
    validar_sin_duplicados(df, ["hora_utc"], "meteo_aemet")
    saltos = int((df["hora_utc"].diff().dropna() != pd.Timedelta(hours=1)).sum())
    validar(saltos == 0, "calendario horario sin saltos", f"meteo_aemet: {saltos} saltos en el calendario horario")
    escribir(df, "trusted/urbano/meteo_aemet", particion="fecha")

    for estado, n in df["estado"].value_counts().items():
        metricas[f"horas_{estado}"] = n
    metricas["filas_limpias"] = len(df)
    guardar_metricas("meteo_aemet", metricas)


if __name__ == "__main__":
    ejecutar(main)
