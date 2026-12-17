"""Reglas de calidad comunes: rangos físicos válidos y métricas de cada fuente."""
import logging
from datetime import datetime, timezone

import pandas as pd

from comun.datalake import escribir
from comun.ejecucion import validar

logger = logging.getLogger("etl.calidad")

# Rango físico válido de cada medida: fuera de él, el valor se anula (no se borra la fila)
RANGOS = {
    "no": (0, 1000), "no2": (0, 1000), "nox": (0, 2000), "o3": (0, 1000), "so2": (0, 1000),
    "co": (0, 50), "pm1": (0, 1000), "pm2_5": (0, 1000), "pm10": (0, 1000),
    "temperatura": (-15, 50), "humedad_relativa": (0, 100), "presion": (900, 1100),
    "radiacion": (0, 1400), "precipitacion": (0, 150), "velocidad_del_viento": (0, 60),
    "velocidad_maxima_del_viento": (0, 80), "direccion_del_viento": (0, 360), "ruido": (0, 150),
}


def anular_fuera_de_rango(df: pd.DataFrame) -> int:
    """Pone a nulo los valores imposibles de las columnas de RANGOS. Devuelve cuántos ha anulado."""
    anulados = 0
    for columna, (minimo, maximo) in RANGOS.items():
        if columna in df:
            fuera = df[columna].notna() & ~df[columna].between(minimo, maximo)
            df.loc[fuera, columna] = None
            anulados += int(fuera.sum())
    return anulados


def horas_sin_dato(horas: pd.Series) -> int:
    """Horas entre la primera y la última medida en las que no hay ningún dato."""
    calendario = pd.date_range(horas.min(), horas.max(), freq="h")
    return len(calendario) - horas.nunique()


def guardar_metricas(fuente: str, metricas: dict) -> None:
    """Guarda las métricas de calidad de una fuente en refined/urbano/calidad_datos/fuente=<fuente>/."""
    ahora = datetime.now(timezone.utc)
    filas = [{"metrica": nombre, "valor": float(valor), "calculado_utc": ahora} for nombre, valor in metricas.items()]
    logger.info("Métricas %s: %s", fuente, metricas)
    escribir(pd.DataFrame(filas), f"refined/urbano/calidad_datos/fuente={fuente}")



def validar_ecuacion(fuente: str, leidas: int, restas: dict, limpias: int) -> bool:
    """Comprueba leídas − (sin dato, caducadas, duplicados…) = limpias. `restas` es {nombre: cantidad}."""
    esperadas = leidas - sum(restas.values())
    detalle = " − ".join(f"{n} {v}" for n, v in restas.items())
    return validar(esperadas == limpias,
                   f"{fuente}: leídas {leidas} − {detalle} = {limpias} limpias",
                   f"{fuente}: leídas {leidas} − {detalle} = {esperadas}, pero hay {limpias} limpias")


def validar_sin_duplicados(df: pd.DataFrame, claves: list[str], nombre: str) -> bool:
    """Comprueba que no hay dos filas con la misma clave (p. ej. estación + hora_utc) en lo que se escribe."""
    repetidas = int(df.duplicated(claves).sum())
    return validar(repetidas == 0, f"{nombre}: sin duplicados por {claves}",
                   f"{nombre}: {repetidas} filas duplicadas por {claves}")
