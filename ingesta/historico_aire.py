"""Carga única del histórico horario de calidad del aire 2016–2022 (CKAN, datastore_search).

Uso:  python ingesta/historico_aire.py [--forzar]

Cada recurso se guarda en Parquet en
    data/raw/calidad_aire/historico/origen=<origen>/part-NNNNN.parquet
con todos los valores como texto, tal cual vienen de CKAN (fechas incluidas:
los dos recursos usan formatos distintos y hay días y meses intercambiados;
eso se arregla en el Bloque 4). Solo se normalizan los nombres de columna.

Si un origen ya está descargado se salta, salvo con --forzar.
"""
import logging
import os
import re
import shutil
import sys
import time
import unicodedata
import warnings
from pathlib import Path

# El Python 3.9 del sistema usa LibreSSL y urllib3 lo avisa en cada import: es inofensivo
warnings.filterwarnings("ignore", message="urllib3 v2 only supports OpenSSL")

import pyarrow as pa
import pyarrow.parquet as pq
import requests

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = Path(os.getenv("RECOLECTOR_DATA_DIR", BASE_DIR.parent / "data" / "raw"))
DESTINO = DATA_DIR / "calidad_aire" / "historico"

CKAN_URL = "https://opendata.vlci.valencia.es/api/3/action/datastore_search"
HEADERS = {"User-Agent": "recolector-p4-valencia/1.0"}
FILAS_POR_PAGINA = 32000  # máximo que devuelve CKAN por petición

RECURSOS = {
    "2016_2021": "4be7248b-9597-4017-89af-82a9b6e2382f",  # ~449.000 filas
    "2021_2022": "19b5a1a7-5888-4d3e-b69b-3c1436d64e6e",  # ~201.000 filas
}

log = logging.getLogger("historico_aire")


# ---------------------------------------------------------------- Descarga
def get_con_reintentos(url, params=None, reintentos=3):
    """GET con reintentos ante errores de red, 429 y 5xx (espera 10 s, 20 s...)."""
    for intento in range(reintentos):
        try:
            r = requests.get(url, params=params, headers=HEADERS, timeout=120)
            if r.status_code == 429 or r.status_code >= 500:
                raise requests.HTTPError(f"HTTP {r.status_code} en {url}")
            r.raise_for_status()
            return r
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as e:
            if intento == reintentos - 1:
                raise
            log.warning("Intento %d fallido (%s); reintento", intento + 1, e)
            time.sleep(10 * (intento + 1))


def pagina_ckan(recurso: str, offset: int) -> dict:
    """Una página de datastore_search, ordenada por _id para que la paginación sea estable."""
    params = {"resource_id": recurso, "limit": FILAS_POR_PAGINA, "offset": offset, "sort": "_id asc"}
    cuerpo = get_con_reintentos(CKAN_URL, params).json()
    if not cuerpo.get("success"):  # CKAN indica sus errores dentro del JSON
        raise RuntimeError(f"CKAN {recurso}: {cuerpo.get('error')}")
    return cuerpo["result"]


# ---------------------------------------------------------------- Nombres de columna
def normalizar(nombre: str) -> str:
    """Minúsculas, sin tildes ni espacios: 'PM2.5' -> 'pm2_5', 'Dirección' -> 'direccion'.

    Se conserva el '_' inicial de '_id' (id de fila de CKAN) para no chocar con 'Id'.
    """
    sin_tildes = unicodedata.normalize("NFKD", nombre).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "_", sin_tildes.strip().lower()).rstrip("_")


# ---------------------------------------------------------------- Carga de un origen
def cargar(origen: str, recurso: str, forzar: bool) -> int:
    """Descarga un recurso completo a origen=<origen>/. Devuelve las filas guardadas."""
    carpeta = DESTINO / f"origen={origen}"
    if carpeta.exists() and not forzar:
        log.info("%s ya existe; se salta (usa --forzar para repetir)", carpeta)
        return 0

    # Se escribe en una carpeta oculta y se renombra al final: una descarga cortada
    # nunca deja un origen=<origen>/ a medias que luego se daría por bueno
    temporal = DESTINO / f".origen={origen}.tmp"
    shutil.rmtree(temporal, ignore_errors=True)
    temporal.mkdir(parents=True)

    resultado = pagina_ckan(recurso, 0)
    total = resultado["total"]
    originales = [c["id"] for c in resultado["fields"]]
    columnas = [normalizar(c) for c in originales]
    if len(set(columnas)) != len(columnas):
        raise RuntimeError(f"Nombres de columna repetidos tras normalizar: {columnas}")
    esquema = pa.schema([(c, pa.string()) for c in columnas])
    log.info("%s: %d filas, %d columnas", origen, total, len(columnas))

    filas, parte = 0, 0
    while resultado["records"]:
        registros = resultado["records"]
        datos = {
            nuevo: [None if r.get(viejo) is None else str(r[viejo]) for r in registros]
            for viejo, nuevo in zip(originales, columnas)
        }
        pq.write_table(pa.table(datos, schema=esquema), temporal / f"part-{parte:05d}.parquet",
                       compression="snappy")
        filas += len(registros)
        parte += 1
        log.info("%s: %d/%d filas", origen, filas, total)
        if filas >= total:
            break
        resultado = pagina_ckan(recurso, filas)

    if filas != total:
        raise RuntimeError(f"{origen}: se esperaban {total} filas y se han descargado {filas}")
    shutil.rmtree(carpeta, ignore_errors=True)
    temporal.rename(carpeta)
    log.info("%s: %d filas -> %s", origen, filas, carpeta)
    return filas


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    forzar = "--forzar" in sys.argv[1:]
    for origen, recurso in RECURSOS.items():
        cargar(origen, recurso, forzar)
