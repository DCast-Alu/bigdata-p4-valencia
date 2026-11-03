"""Recolector de fotos periódicas del Geoportal de Valencia y de AEMET.

Uso:  python recolector.py espiras tramos estado aire meteo aemet

Cada fuente se guarda en Parquet en
    data/raw/<ruta>/fecha=AAAA-MM-DD/<fuente>_AAAAMMDDTHHMMSSZ.parquet
y cada ejecución se apunta en data/raw/_registro/ejecuciones.csv.

Es autónomo (solo requests y pyarrow): no importa nada del resto del proyecto,
para poder copiarlo tal cual a un servidor.
"""
import csv
import json
import logging
import os
import sys
import time
import warnings
from datetime import datetime, timezone
from pathlib import Path

# El Python 3.9 del sistema usa LibreSSL y urllib3 lo avisa en cada import: es inofensivo y ensucia el log
warnings.filterwarnings("ignore", message="urllib3 v2 only supports OpenSSL")

import pyarrow as pa
import pyarrow.parquet as pq
import requests

BASE_DIR = Path(__file__).resolve().parent
# Rutas absolutas: cron ejecuta desde $HOME, no desde la carpeta del proyecto
DATA_DIR = Path(os.getenv("RECOLECTOR_DATA_DIR", BASE_DIR.parent / "data" / "raw"))

GEOPORTAL = "https://geoportal.valencia.es/server/rest/services/OPENDATA"
AEMET_URL = "https://opendata.aemet.es/opendata/api/observacion/convencional/datos/estacion/{idema}"
AEMET_ESTACION = "8416"  # Valencia, observación convencional (últimas ~24 h)
HEADERS = {"User-Agent": "recolector-p4-valencia/1.0"}

FUENTES = {
    "espiras": {"capa": "Trafico/MapServer/208", "ruta": "trafico/espiras"},
    "tramos": {"capa": "Trafico/MapServer/188", "ruta": "trafico/tramos"},
    "estado": {"capa": "Trafico/MapServer/192", "ruta": "trafico/estado"},
    "aire": {"capa": "MedioAmbiente/MapServer/156", "ruta": "calidad_aire/estaciones"},
    "meteo": {"capa": "MedioAmbiente/MapServer/157", "ruta": "meteo/municipal"},
    "aemet": {"ruta": "meteo/aemet"},
}

log = logging.getLogger("recolector")


# ---------------------------------------------------------------- Descarga
def get_con_reintentos(url, params=None, headers=None, reintentos=3):
    """GET con reintentos ante errores de red, 429 y 5xx (espera 10 s, 20 s...)."""
    for intento in range(reintentos):
        try:
            r = requests.get(url, params=params, headers={**HEADERS, **(headers or {})}, timeout=60)
            if r.status_code == 429 or r.status_code >= 500:
                raise requests.HTTPError(f"HTTP {r.status_code} en {url}")
            r.raise_for_status()
            return r
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as e:
            if intento == reintentos - 1:
                raise
            log.warning("Intento %d fallido (%s); reintento", intento + 1, e)
            time.sleep(10 * (intento + 1))


def _json(r: requests.Response):
    """AEMET a veces responde en ISO-8859-15; probamos UTF-8 y, si falla, latin-1."""
    try:
        return json.loads(r.content.decode("utf-8"))
    except UnicodeDecodeError:
        return json.loads(r.content.decode("latin-1"))


def _aplanar(feature: dict) -> dict:
    """Atributos + geometría: longitud/latitud si es un punto, JSON de la línea si no."""
    registro = dict(feature["attributes"])
    geom = feature.get("geometry") or {}
    if "x" in geom:
        registro["longitud"], registro["latitud"] = geom["x"], geom["y"]
    elif geom:
        registro["geometria"] = json.dumps(geom)
    return registro


def descargar_capa(capa: str) -> list:
    """Devuelve todos los registros de una capa ArcGIS (con paginación)."""
    url = f"{GEOPORTAL}/{capa}/query"
    params = {"where": "1=1", "outFields": "*", "outSR": 4326, "f": "json", "resultOffset": 0}
    registros = []
    while True:
        datos = _json(get_con_reintentos(url, params))
        if "error" in datos:  # ArcGIS devuelve los errores con HTTP 200
            raise RuntimeError(f"ArcGIS {capa}: {datos['error']}")
        registros += [_aplanar(f) for f in datos["features"]]
        if not datos.get("exceededTransferLimit") or not datos["features"]:
            return registros
        params["resultOffset"] = len(registros)


def _leer_env(clave: str):
    """Lee una variable del entorno o, si no está, del .env (junto al script o en la raíz)."""
    if os.getenv(clave):
        return os.getenv(clave)
    for env in (BASE_DIR / ".env", BASE_DIR.parent / ".env"):
        if env.exists():
            for linea in env.read_text().splitlines():
                nombre, _, valor = linea.partition("=")
                if nombre.strip() == clave:
                    return valor.strip().strip("'\"")
    return None


def descargar_aemet(idema: str = AEMET_ESTACION) -> list:
    """AEMET en dos pasos: la 1.ª respuesta trae en 'datos' la URL de los datos reales."""
    api_key = _leer_env("AEMET_API_KEY")
    if not api_key:
        raise RuntimeError("Falta AEMET_API_KEY en el entorno o en .env")
    meta = _json(get_con_reintentos(AEMET_URL.format(idema=idema), headers={"api_key": api_key}))
    if meta.get("estado") != 200:  # AEMET también indica sus errores dentro del JSON
        raise RuntimeError(f"AEMET {meta.get('estado')}: {meta.get('descripcion')}")
    return _json(get_con_reintentos(meta["datos"]))


# ---------------------------------------------------------------- Guardado
def guardar_parquet(registros: list, ruta: str, nombre: str, captura: datetime) -> Path:
    """Escribe <DATA_DIR>/<ruta>/fecha=AAAA-MM-DD/<nombre>_AAAAMMDDTHHMMSSZ.parquet."""
    tabla = pa.Table.from_pylist(registros)
    tabla = tabla.append_column("captura_utc", pa.array([captura] * tabla.num_rows))
    carpeta = DATA_DIR / ruta / f"fecha={captura:%Y-%m-%d}"
    carpeta.mkdir(parents=True, exist_ok=True)
    destino = carpeta / f"{nombre}_{captura:%Y%m%dT%H%M%SZ}.parquet"
    pq.write_table(tabla, destino, compression="snappy")
    return destino


def registrar(captura: datetime, fuente: str, ok: bool, filas: int, error: str = "") -> None:
    """Añade una línea a _registro/ejecuciones.csv."""
    fichero = DATA_DIR / "_registro" / "ejecuciones.csv"
    fichero.parent.mkdir(parents=True, exist_ok=True)
    nuevo = not fichero.exists()
    with fichero.open("a", newline="") as f:
        w = csv.writer(f)
        if nuevo:
            w.writerow(["captura_utc", "fuente", "ok", "filas", "error"])
        w.writerow([captura.isoformat(), fuente, int(ok), filas, error[:300]])


# ---------------------------------------------------------------- Punto de entrada
def recoger(nombre: str) -> bool:
    """Recoge una fuente. Cualquier fallo se registra y no se propaga."""
    captura = datetime.now(timezone.utc)
    try:
        if nombre not in FUENTES:
            raise ValueError(f"Fuente desconocida '{nombre}'. Válidas: {', '.join(FUENTES)}")
        if nombre == "aemet":
            registros = descargar_aemet()
        else:
            registros = descargar_capa(FUENTES[nombre]["capa"])
        if not registros:
            raise RuntimeError("La fuente no devolvió registros")
        destino = guardar_parquet(registros, FUENTES[nombre]["ruta"], nombre, captura)
        registrar(captura, nombre, True, len(registros))
        log.info("%s: %d filas -> %s", nombre, len(registros), destino)
        return True
    except Exception as e:
        registrar(captura, nombre, False, 0, f"{type(e).__name__}: {e}")
        log.exception("Fallo en %s", nombre)
        return False


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if len(sys.argv) < 2:
        sys.exit(f"Uso: python {sys.argv[0]} <fuente> [<fuente>...]  ({', '.join(FUENTES)})")
    resultados = [recoger(fuente) for fuente in sys.argv[1:]]
    sys.exit(0 if all(resultados) else 1)  # código ≠ 0 si alguna fuente falló
