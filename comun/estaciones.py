"""Códigos comunes de estación para el histórico y para los datos en tiempo real."""
import unicodedata

import pandas as pd


def sin_tildes(texto) -> str:
    """'Molí del Sol ' -> 'moli del sol'"""
    return unicodedata.normalize("NFKD", str(texto)).encode("ascii", "ignore").decode().lower().strip()


# Nombre de estación en el histórico (sin tildes, en minúsculas) -> código común.
# Los códigos A01…A11 son los mismos que usa el fiwareid de la capa en tiempo real (A01_AVFRANCIA_60m…);
# H01…H05 son estaciones que solo aparecen en el histórico.
EQUIVALENCIAS = {
    "avda. francia": "A01",
    "bulevard sud": "A02",
    "moli del sol": "A03",
    "pista silla": "A04",
    "politecnico": "A05",
    "viveros": "A06",
    "valencia centro": "A07",
    "valencia olivereta": "A10",
    "conselleria meteo": "H01",
    "nazaret meteo": "H02",
    "puerto valencia": "H03",
    "puerto moll trans. ponent": "H04",
    "puerto llit antic turia": "H05",
}


def codigo_estacion(nombres: pd.Series) -> pd.Series:
    """Traduce nombres del histórico a código. Falla si aparece un nombre que no está en la tabla."""
    codigos = nombres.map(sin_tildes).map(EQUIVALENCIAS)
    desconocidas = sorted(nombres[codigos.isna()].unique())
    if desconocidas:
        raise ValueError(f"Estaciones sin código: {desconocidas}. Añádelas a EQUIVALENCIAS en comun/estaciones.py")
    return codigos


def codigo_desde_fiwareid(fiwareid: pd.Series) -> pd.Series:
    """'A08_DR_LLUCH_60m' -> 'A08' · 'W01_AVFRANCIA_10m' -> 'W01'"""
    return fiwareid.str.split("_").str[0]

