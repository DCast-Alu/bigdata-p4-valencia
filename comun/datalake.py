"""Lectura y escritura en el Data Lake (MinIO) con pyarrow, sin Spark."""
import logging
import os
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from pyarrow import fs

from comun.ejecucion import ErrorETL, registrar_problema

logger = logging.getLogger("etl.datalake")

# El .env está en la raíz del proyecto, se lance el job desde donde se lance
load_dotenv(Path(__file__).resolve().parent.parent / ".env")

BUCKET = "datalake"


def _endpoint() -> tuple[str, str]:
    """Devuelve (host:puerto, scheme). Acepta 'localhost:9000' y 'http://localhost:9000' (como datalake/comun.py)."""
    endpoint = os.getenv("MINIO_ENDPOINT", "localhost:9000").strip()
    scheme = "http"
    for esquema in ("http", "https"):
        if endpoint.startswith(f"{esquema}://"):
            scheme, endpoint = esquema, endpoint[len(esquema) + 3:]
    return endpoint.rstrip("/"), scheme


# Prefijo opcional para probar fallos sobre una copia del lago sin tocar los datos reales:
# ETL_PREFIJO_PRUEBAS=pruebas/p4etl -> raw/urbano/... pasa a ser pruebas/p4etl/raw/urbano/...
VARIABLE_PREFIJO = "ETL_PREFIJO_PRUEBAS"

# De qué job sale cada tabla de entrada: sirve para decir qué lanzar antes si falta
PRODUCIDA_POR = {
    "trusted/urbano/calidad_aire_historico": "python -m etl.limpiar_aire_historico",
    "trusted/urbano/espiras": "python -m etl.limpiar_capturas",
    "trusted/urbano/aire_estaciones": "python -m etl.limpiar_capturas",
    "trusted/urbano/meteo_municipal": "python -m etl.limpiar_capturas",
    "trusted/urbano/meteo_aemet": "python -m etl.limpiar_aemet",
}

_cliente: fs.S3FileSystem | None = None


def _prefijo() -> str:
    return os.getenv(VARIABLE_PREFIJO, "").strip().strip("/")


def _ruta_lago(ruta: str) -> str:
    """datalake/[prefijo de pruebas/]<ruta>"""
    ruta = ruta.strip("/")
    prefijo = _prefijo()
    return f"{BUCKET}/{prefijo}/{ruta}" if prefijo else f"{BUCKET}/{ruta}"


def _crear_cliente() -> fs.S3FileSystem:
    password = os.getenv("MINIO_PASSWORD")
    if not password:
        raise ErrorETL("Falta MINIO_PASSWORD. Añádela al fichero .env de la raíz del proyecto "
                       "(ver .env.example; es la misma que en el P1).")
    host, scheme = _endpoint()
    if _prefijo():
        logger.warning("MODO PRUEBAS: %s=%s. Todo se lee y escribe bajo datalake/%s/ y no se toca el resto del lago.",
                       VARIABLE_PREFIJO, _prefijo(), _prefijo())
    return fs.S3FileSystem(access_key="admin", secret_key=password, endpoint_override=host, scheme=scheme,
                           connect_timeout=5,
                           retry_strategy=fs.AwsStandardS3RetryStrategy(max_attempts=2))


def _s3() -> fs.S3FileSystem:
    """Cliente S3 perezoso: se crea al primer uso, así un fallo de configuración sale por logging y no al importar."""
    global _cliente
    if _cliente is None:
        _cliente = _crear_cliente()
    return _cliente


def _traducir_error_servicio(exc: OSError) -> None:
    """Si el OSError de pyarrow es de conexión o de credenciales, lanza ErrorETL con la solución; si no, vuelve."""
    texto = str(exc)
    host, _ = _endpoint()
    if "NETWORK_CONNECTION" in texto or "Couldn't connect" in texto or "curlCode" in texto:
        raise ErrorETL(f"No se puede conectar con MinIO en {host}. ¿Está arrancado? "
                       "→ docker compose up -d minio (o desde el P1)") from exc
    if any(c in texto for c in ("SIGNATURE_DOES_NOT_MATCH", "ACCESS_DENIED", "INVALID_ACCESS_KEY_ID")):
        raise ErrorETL("MinIO rechaza las credenciales: revisa MINIO_PASSWORD en .env "
                       "(tiene que ser la del contenedor bigdata-minio).") from exc


def _sugerencia(ruta: str) -> str:
    ruta = ruta.strip("/")
    if ruta.startswith("raw/"):
        return "Sube antes los datos con datalake/actualizar_raw.sh."
    for tabla, orden in PRODUCIDA_POR.items():
        if ruta.startswith(tabla):
            return f"Lanza antes {orden}: este paso depende de su resultado y no puede continuar sin él."
    return "Comprueba que el paso anterior de la cadena se ha ejecutado."


def leer(ruta: str) -> pd.DataFrame:
    """Lee todos los Parquet que hay bajo datalake/<ruta> y añade las columnas de partición (clave=valor).

    Un Parquet ilegible se registra (con su nombre) y se salta; el job terminará con código 1.
    """
    base = _ruta_lago(ruta)
    selector = fs.FileSelector(base, recursive=True, allow_not_found=True)
    try:
        ficheros = sorted(f.path for f in _s3().get_file_info(selector)
                          if f.type == fs.FileType.File and f.path.endswith(".parquet"))
    except OSError as exc:
        _traducir_error_servicio(exc)
        raise
    if not ficheros:
        raise FileNotFoundError(f"Falta s3://{base} (no hay ficheros Parquet). {_sugerencia(ruta)}")

    trozos = []
    for fichero in ficheros:
        try:
            df = pq.read_table(fichero, filesystem=_s3()).to_pandas()
        except (pa.ArrowInvalid, OSError) as exc:
            if isinstance(exc, OSError):
                _traducir_error_servicio(exc)
            registrar_problema(f"Parquet ilegible, se salta: s3://{fichero} ({exc})")
            continue
        # '.../fecha=2026-09-29/espiras_....parquet' -> columna fecha = '2026-09-29'
        for carpeta in fichero[len(base):].split("/"):
            if "=" in carpeta:
                clave, valor = carpeta.split("=", 1)
                df[clave] = valor
        trozos.append(df)
    if not trozos:
        raise ErrorETL(f"Ningún Parquet de s3://{base} se puede leer: {len(ficheros)} ficheros dañados.")
    logger.info("Leídos %d fichero(s) de s3://%s: %d filas", len(trozos), base, sum(len(t) for t in trozos))
    return pd.concat(trozos, ignore_index=True)


def escribir(df: pd.DataFrame, ruta: str, particion: str | None = None) -> None:
    """Sobrescribe datalake/<ruta> con el DataFrame (así el job es idempotente)."""
    base = _ruta_lago(ruta)
    try:
        _s3().delete_dir_contents(base, missing_dir_ok=True)
        tabla = pa.Table.from_pandas(df, preserve_index=False)
        if particion:
            pq.write_to_dataset(tabla, base, partition_cols=[particion], filesystem=_s3(),
                                basename_template="part-{i}.parquet")
        else:
            pq.write_table(tabla, f"{base}/datos.parquet", filesystem=_s3())
    except OSError as exc:
        _traducir_error_servicio(exc)
        raise ErrorETL(f"No se puede escribir en s3://{base}: {exc}") from exc
    logger.info("-> s3://%s (%d filas)", base, len(df))


def __getattr__(nombre: str):
    """Compatibilidad: `from comun.datalake import S3` sigue funcionando, con cliente perezoso."""
    if nombre == "S3":
        return _s3()
    raise AttributeError(nombre)
