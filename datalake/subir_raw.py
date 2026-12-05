#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Sube la zona raw del P4 (urbano) al Data Lake de MinIO (Bloque 3, práctica 07, parte B, paso 1).

Origen: ``data/raw/``, tal como lo deja el recolector (y lo trae el rsync desde el servidor):
    <ruta>/fecha=AAAA-MM-DD/<fuente>_AAAAMMDDTHHMMSSZ.parquet       capturas (UTC)
    calidad_aire/historico/origen=<origen>/part-NNNNN.parquet        histórico de aire (carga única)
    _registro/ejecuciones.csv                                        registro de ejecuciones
    nifi/fecha=AAAA-MM-DD/espiras_*.json                             ampliación NiFi (excluida por defecto)

Destino: ``s3://datalake/raw/urbano/<misma ruta relativa>``. Se respetan las particiones
``fecha=`` y ``origen=`` y los ficheros se suben tal cual (``upload_file``), sin tocarlos.

La zona raw es inmutable y solo crece:
  - Al empezar se listan UNA vez (con paginación) los objetos que ya hay bajo
    ``raw/urbano/``. Solo se sube lo que falta.
  - Si un objeto ya existe y es idéntico (mismo tamaño y MD5 = ETag), se salta.
    Si existe pero es distinto, NO se sobrescribe: se registra como error.
  - Histórico de aire: si ya hay objetos bajo ``historico/origen=X/``, ese origen se
    ignora entero (se sube una sola vez).
  - ``_registro/ejecuciones.csv`` es la única excepción: es un log que crece (se fusiona
    con el del servidor, ver ``fusionar_registro.py``). Se reemplaza en el bucket, pero
    solo si el local contiene TODAS las filas que ya había en el bucket, así que nunca
    se pierde una ejecución registrada. Se sube el último, cuando ya están los datos.
  - ``nifi/`` no forma parte de la estructura del recolector y duplica las espiras:
    solo se sube con ``--incluir-nifi``.

Uso:
    python datalake/subir_raw.py                  # sube lo que falta
    python datalake/subir_raw.py --dry-run        # solo muestra qué haría
    python datalake/subir_raw.py --incluir-nifi   # incluye también data/raw/nifi/

Termina con código 0 si todo va bien y 1 si hubo algún error.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import logging
import re
import sys
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from boto3.exceptions import S3UploadFailedError
from boto3.s3.transfer import TransferConfig
from botocore.client import BaseClient
from botocore.exceptions import BotoCoreError, ClientError

from comun import (BUCKET, PROYECTO, RAIZ_PROYECTO, RUTAS_RECOLECTOR, ErrorDataLake,
                   comprobar_bucket, configurar_logging, crear_cliente)

DIRECTORIO_RAW = RAIZ_PROYECTO / "data" / "raw"
PREFIJO = f"raw/{PROYECTO}/"                      # raw/urbano/

PATRON_CAPTURA = re.compile(
    r"^(?P<ruta>[a-z_]+/[a-z_]+)/fecha=(?P<fecha>\d{4}-\d{2}-\d{2})/"
    r"(?P<fuente>[a-z]+)_(?P<ts>\d{8})T\d{6}Z\.parquet$")
PATRON_HISTORICO = re.compile(
    r"^calidad_aire/historico/(?P<origen>origen=\d{4}_\d{4})/part-\d{5}\.parquet$")
PATRON_NIFI = re.compile(r"^nifi/fecha=\d{4}-\d{2}-\d{2}/[^/]+\.json$")
REGISTRO = "_registro/ejecuciones.csv"

# Subida en una sola petición (sin multipart) para que el ETag sea el MD5 del fichero
# y se pueda comparar al repetir. Los ficheros del P4 no pasan de ~2 MB.
TRANSFERENCIA = TransferConfig(multipart_threshold=256 * 1024 * 1024)

logger = logging.getLogger("subir_raw")


@dataclass
class Resumen:
    """Contadores de la ejecución."""
    nuevos: int = 0
    ya_existentes: int = 0
    ignorados: int = 0
    errores: int = 0
    bytes_subidos: int = 0
    nuevos_por_tipo: Counter = field(default_factory=Counter)


def md5_fichero(ruta: Path) -> str:
    """MD5 en hexadecimal del fichero, para compararlo con el ETag de MinIO."""
    h = hashlib.md5()
    with ruta.open("rb") as fh:
        for bloque in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(bloque)
    return h.hexdigest()


def listar_existentes(s3: BaseClient) -> Dict[str, Tuple[int, str]]:
    """Objetos ya presentes bajo raw/urbano/: clave -> (tamaño, ETag sin comillas)."""
    existentes: Dict[str, Tuple[int, str]] = {}
    paginador = s3.get_paginator("list_objects_v2")
    for pagina in paginador.paginate(Bucket=BUCKET, Prefix=PREFIJO):
        for obj in pagina.get("Contents", []):
            existentes[obj["Key"]] = (obj["Size"], obj["ETag"].strip('"'))
    return existentes


def clasificar(relativa: str, incluir_nifi: bool) -> Optional[str]:
    """Tipo de fichero según su ruta relativa a data/raw/, o None si no se sube.

    Tipos: 'captura', 'historico', 'registro', 'nifi'.
    """
    m = PATRON_CAPTURA.match(relativa)
    if m:
        if RUTAS_RECOLECTOR.get(m["ruta"]) != m["fuente"]:
            logger.warning("Ignorado (la fuente %r no corresponde a la ruta %s): %s",
                           m["fuente"], m["ruta"], relativa)
            return None
        if m["ts"] != m["fecha"].replace("-", ""):
            # No debería pasar (fecha y timestamp salen del mismo instante UTC); se avisa
            # pero se sube igual: raw es copia fiel de lo recogido.
            logger.warning("La fecha del nombre no coincide con la partición: %s", relativa)
        return "captura"
    if PATRON_HISTORICO.match(relativa):
        return "historico"
    if relativa == REGISTRO:
        return "registro"
    if PATRON_NIFI.match(relativa):
        return "nifi" if incluir_nifi else None
    logger.warning("Ignorado (no sigue la estructura del recolector): %s", relativa)
    return None


def recorrer_raw(incluir_nifi: bool, resumen: Resumen) -> List[Tuple[str, str, Path]]:
    """Ficheros de data/raw/ que se suben: lista de (tipo, ruta relativa, ruta local)."""
    ficheros = []
    nifi_excluidos = 0
    for ruta in sorted(DIRECTORIO_RAW.rglob("*")):
        if not ruta.is_file() or ruta.name.startswith("."):
            continue                                   # .DS_Store y similares
        relativa = ruta.relative_to(DIRECTORIO_RAW).as_posix()
        tipo = clasificar(relativa, incluir_nifi)
        if tipo is None:
            if relativa.startswith("nifi/"):
                nifi_excluidos += 1
            resumen.ignorados += 1
            continue
        ficheros.append((tipo, relativa, ruta))
    if nifi_excluidos:
        logger.info("nifi/: %d ficheros excluidos (usa --incluir-nifi para subirlos)",
                    nifi_excluidos)
    return ficheros


def origenes_historico_subidos(existentes: Dict[str, Tuple[int, str]]) -> set:
    """Particiones origen=... del histórico que ya tienen algún objeto en el bucket."""
    subidos = set()
    for clave in existentes:
        m = PATRON_HISTORICO.match(clave[len(PREFIJO):])
        if m:
            subidos.add(m["origen"])
    return subidos


def subir_fichero(s3: BaseClient, tipo: str, relativa: str, ruta: Path,
                  existentes: Dict[str, Tuple[int, str]], dry_run: bool,
                  resumen: Resumen) -> None:
    """Sube un fichero si falta; si ya existe comprueba que es idéntico."""
    clave = PREFIJO + relativa
    try:
        if clave in existentes:
            tamano, etag = existentes[clave]
            if tamano == ruta.stat().st_size and etag == md5_fichero(ruta):
                resumen.ya_existentes += 1
            else:
                logger.error("Ya existe y es DISTINTO, no se sobrescribe (raw es inmutable): "
                             "s3://%s/%s", BUCKET, clave)
                resumen.errores += 1
            return
        if dry_run:
            logger.info("[dry-run] Subiría %s", clave)
        else:
            s3.upload_file(str(ruta), BUCKET, clave, Config=TRANSFERENCIA)
            logger.debug("Subido %s", clave)
        resumen.nuevos += 1
        resumen.nuevos_por_tipo[tipo] += 1
        resumen.bytes_subidos += ruta.stat().st_size
    except OSError as exc:
        logger.error("No se puede leer %s: %s", ruta, exc)
        resumen.errores += 1
    except (ClientError, BotoCoreError, S3UploadFailedError) as exc:
        # S3UploadFailedError (de boto3) no es un ClientError: llega si upload_file falla a mitad
        logger.error("Error de MinIO al subir %s: %s", clave, exc)
        resumen.errores += 1


def leer_filas_csv(texto: str) -> List[Tuple[str, ...]]:
    """Filas de datos (sin cabecera) del registro, como tuplas."""
    filas = list(csv.reader(io.StringIO(texto)))
    return [tuple(f) for f in filas[1:] if f]


def subir_registro(s3: BaseClient, ruta: Path, existentes: Dict[str, Tuple[int, str]],
                   dry_run: bool, resumen: Resumen) -> None:
    """Sube o reemplaza el registro, solo si no se pierde ninguna fila del bucket."""
    clave = PREFIJO + REGISTRO
    try:
        local = ruta.read_bytes()
        filas_local = leer_filas_csv(local.decode("utf-8"))
        if clave in existentes:
            remoto = s3.get_object(Bucket=BUCKET, Key=clave)["Body"].read()
            if remoto == local:
                resumen.ya_existentes += 1
                logger.info("Registro sin cambios (%d ejecuciones)", len(filas_local))
                return
            filas_remoto = leer_filas_csv(remoto.decode("utf-8"))
            faltan = set(filas_remoto) - set(filas_local)
            if faltan:
                logger.error("El registro local no contiene %d ejecuciones que ya están en el "
                             "Data Lake; NO se reemplaza. Fusiona antes con "
                             "datalake/fusionar_registro.py", len(faltan))
                resumen.errores += 1
                return
            accion = f"reemplazado ({len(filas_remoto)} → {len(filas_local)} ejecuciones)"
        else:
            accion = f"subido ({len(filas_local)} ejecuciones)"
        if dry_run:
            logger.info("[dry-run] Registro: se habría %s", accion)
        else:
            s3.put_object(Bucket=BUCKET, Key=clave, Body=local, ContentType="text/csv")
            logger.info("Registro %s", accion)
        resumen.nuevos += 1
        resumen.nuevos_por_tipo["registro"] += 1
        resumen.bytes_subidos += len(local)
    except (OSError, UnicodeDecodeError, csv.Error) as exc:
        logger.error("No se puede leer el registro %s: %s", ruta, exc)
        resumen.errores += 1
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error de MinIO con el registro %s: %s", clave, exc)
        resumen.errores += 1


def validar(s3: BaseClient, ficheros: List[Tuple[str, str, Path]],
            historico_ignorado: set) -> int:
    """Comprueba que todo lo que debía estar en el bucket está. Devuelve los que faltan."""
    existentes = listar_existentes(s3)
    faltan = [rel for tipo, rel, _ in ficheros
              if PREFIJO + rel not in existentes
              and not (tipo == "historico" and PATRON_HISTORICO.match(rel)["origen"]
                       in historico_ignorado)]
    for rel in faltan[:10]:
        logger.error("Validación: falta en el bucket %s%s", PREFIJO, rel)
    por_zona = Counter(k[len(PREFIJO):].split("/fecha=")[0].split("/origen=")[0]
                       for k in existentes)
    logger.info("Validación: %d objetos bajo s3://%s/%s (%.1f MB)", len(existentes), BUCKET,
                PREFIJO, sum(t for t, _ in existentes.values()) / 1e6)
    for ruta, n in sorted(por_zona.items()):
        logger.info("   %-32s %5d", ruta, n)
    return len(faltan)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--dry-run", action="store_true",
                        help="no sube nada; solo muestra lo que haría")
    parser.add_argument("--incluir-nifi", action="store_true",
                        help="sube también data/raw/nifi/ (JSON de la ampliación NiFi)")
    args = parser.parse_args()
    configurar_logging()

    resumen = Resumen()
    try:
        if not DIRECTORIO_RAW.is_dir():
            logger.error("No existe %s: ¿has traído los datos del servidor (rsync)?",
                         DIRECTORIO_RAW)
            return 1
        s3 = crear_cliente()
        comprobar_bucket(s3)

        existentes = listar_existentes(s3)
        logger.info("Ya hay %d objetos bajo s3://%s/%s", len(existentes), BUCKET, PREFIJO)

        ficheros = recorrer_raw(args.incluir_nifi, resumen)
        logger.info("%d ficheros candidatos en %s", len(ficheros), DIRECTORIO_RAW)

        historico_subido = origenes_historico_subidos(existentes)
        for origen in sorted(historico_subido):
            logger.info("Histórico %s ya está en el Data Lake: se ignora (carga única)", origen)

        registro: Optional[Path] = None
        for tipo, relativa, ruta in ficheros:
            if tipo == "registro":
                registro = ruta                          # se sube al final
                continue
            if tipo == "historico" and PATRON_HISTORICO.match(relativa)["origen"] in historico_subido:
                resumen.ignorados += 1
                continue
            subir_fichero(s3, tipo, relativa, ruta, existentes, args.dry_run, resumen)

        if registro is None:
            logger.warning("No hay %s en %s", REGISTRO, DIRECTORIO_RAW)
        else:
            subir_registro(s3, registro, existentes, args.dry_run, resumen)

        logger.info("Resumen%s: %d nuevos (%s, %.1f MB), %d ya existentes, %d ignorados, "
                    "%d errores", " [dry-run]" if args.dry_run else "", resumen.nuevos,
                    dict(resumen.nuevos_por_tipo) or "-", resumen.bytes_subidos / 1e6,
                    resumen.ya_existentes, resumen.ignorados, resumen.errores)

        if not args.dry_run and validar(s3, ficheros, historico_subido):
            resumen.errores += 1
    except ErrorDataLake as exc:
        logger.error("%s", exc)
        return 1
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error de MinIO al listar s3://%s/%s: %s", BUCKET, PREFIJO, exc)
        return 1
    except KeyboardInterrupt:
        logger.warning("Interrumpido por el usuario: lo subido se queda; al repetir se "
                       "sube solo lo que falta")
        return 130
    return 1 if resumen.errores else 0


if __name__ == "__main__":
    sys.exit(main())
