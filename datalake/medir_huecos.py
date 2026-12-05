#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Mide los huecos de la recogida del P4 (Bloque 3, práctica 07, parte B, paso 3).

Lee ``raw/urbano/_registro/ejecuciones.csv`` DESDE MinIO y cuenta, por fuente y día, las
capturas correctas (``ok == 1``) frente a las esperadas según la programación de cron:

    espiras, tramos, aire, meteo   24 al día (minuto 5 de cada hora)
    estado                         96 al día (cada 15 minutos)
    aemet                           4 al día (10 */6)

El día es la fecha UTC de ``captura_utc``, igual que las particiones ``fecha=`` del
recolector (también en UTC), para que cada fila de la tabla sea una partición del Data Lake.

El primer día del registro (arranque del recolector) y el último (día en curso o último
día sincronizado) se marcan como «parcial»: no son huecos reales. Cualquier otro día por
debajo de lo esperado es un hueco irrecuperable que el Bloque 4 tendrá que tratar.

Validación: el número de capturas correctas de cada fuente y día se compara con el número
de Parquet que hay en su partición ``fecha=`` del bucket.

Salida:
    docs/huecos_p4.csv   tabla larga: fuente, dia, correctas, esperadas, pct, completo
    docs/huecos_p4.md    la misma tabla en Markdown (para el README), una vista por días
                         y la lista de ejecuciones fallidas (ok == 0) con su error

Uso:
    python datalake/medir_huecos.py

Termina con código 0 si todo va bien y 1 si hubo algún error.
"""

from __future__ import annotations

import argparse
import io
import logging
import sys
from collections import Counter
from pathlib import Path

import pandas as pd
from botocore.client import BaseClient
from botocore.exceptions import BotoCoreError, ClientError

from comun import (BUCKET, PROYECTO, RAIZ_PROYECTO, RUTAS_RECOLECTOR, ErrorDataLake,
                   comprobar_bucket, configurar_logging, crear_cliente)

CLAVE_REGISTRO = f"raw/{PROYECTO}/_registro/ejecuciones.csv"
ESPERADAS = {"espiras": 24, "tramos": 24, "aire": 24, "meteo": 24, "estado": 96, "aemet": 4}
COLUMNAS = ["captura_utc", "fuente", "ok", "filas", "error"]
DIRECTORIO_SALIDA = RAIZ_PROYECTO / "docs"

logger = logging.getLogger("medir_huecos")


def leer_registro(s3: BaseClient) -> pd.DataFrame:
    """Descarga el registro de MinIO y lo carga en un DataFrame con captura_utc en UTC."""
    try:
        cuerpo = s3.get_object(Bucket=BUCKET, Key=CLAVE_REGISTRO)["Body"].read()
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            raise ErrorDataLake(f"No existe s3://{BUCKET}/{CLAVE_REGISTRO}: sube antes la zona "
                                "raw con datalake/subir_raw.py") from exc
        raise
    df = pd.read_csv(io.BytesIO(cuerpo), dtype={"fuente": str, "error": str})
    if list(df.columns) != COLUMNAS:
        raise ErrorDataLake(f"El registro tiene columnas {list(df.columns)}, se esperaban {COLUMNAS}")
    df["captura_utc"] = pd.to_datetime(df["captura_utc"], utc=True, format="ISO8601")
    df["dia"] = df["captura_utc"].dt.strftime("%Y-%m-%d")
    desconocidas = sorted(set(df["fuente"]) - set(ESPERADAS))
    if desconocidas:
        logger.warning("Fuentes del registro sin frecuencia esperada (se ignoran): %s", desconocidas)
        df = df[df["fuente"].isin(ESPERADAS)]
    duplicadas = df.duplicated(["captura_utc", "fuente"]).sum()
    if duplicadas:
        logger.warning("%d ejecuciones duplicadas en el registro (se cuentan una vez)", duplicadas)
        df = df.drop_duplicates(["captura_utc", "fuente"])
    logger.info("Registro leído de s3://%s/%s: %d ejecuciones (%d correctas, %d fallidas), "
                "del %s al %s UTC", BUCKET, CLAVE_REGISTRO, len(df), (df["ok"] == 1).sum(),
                (df["ok"] == 0).sum(), df["captura_utc"].min().strftime("%Y-%m-%d %H:%M"),
                df["captura_utc"].max().strftime("%Y-%m-%d %H:%M"))
    return df


def calcular_huecos(df: pd.DataFrame) -> pd.DataFrame:
    """Tabla fuente × día (todos los días del periodo, también los que tienen 0 capturas)."""
    primero, ultimo = df["captura_utc"].min(), df["captura_utc"].max()
    dias = pd.date_range(primero.normalize(), ultimo.normalize(), freq="D").strftime("%Y-%m-%d")
    rejilla = pd.MultiIndex.from_product([list(ESPERADAS), dias], names=["fuente", "dia"])
    correctas = (df[df["ok"] == 1].groupby(["fuente", "dia"]).size()
                 .reindex(rejilla, fill_value=0).rename("correctas").reset_index())
    correctas["esperadas"] = correctas["fuente"].map(ESPERADAS)
    correctas["pct"] = (100 * correctas["correctas"] / correctas["esperadas"]).round(1)

    parciales = {
        dias[0]: f"parcial (arranque {primero:%H:%M} UTC)",
        dias[-1]: f"parcial (registro hasta {ultimo:%H:%M} UTC)",
    }

    def estado(fila) -> str:
        if fila["dia"] in parciales:
            return parciales[fila["dia"]]
        return "sí" if fila["correctas"] >= fila["esperadas"] else "no"

    correctas["completo"] = correctas.apply(estado, axis=1)
    return correctas


def validar_contra_bucket(s3: BaseClient, huecos: pd.DataFrame) -> int:
    """Compara las capturas correctas con los Parquet de cada partición. Devuelve discrepancias."""
    fuente_de_ruta = RUTAS_RECOLECTOR
    en_bucket: Counter = Counter()
    paginador = s3.get_paginator("list_objects_v2")
    for pagina in paginador.paginate(Bucket=BUCKET, Prefix=f"raw/{PROYECTO}/"):
        for obj in pagina.get("Contents", []):
            partes = obj["Key"].split("/")              # raw/urbano/<a>/<b>/fecha=X/fichero
            if len(partes) == 6 and partes[4].startswith("fecha="):
                fuente = fuente_de_ruta.get(f"{partes[2]}/{partes[3]}")
                if fuente:
                    en_bucket[(fuente, partes[4][len("fecha="):])] += 1
    discrepancias = 0
    for fila in huecos.itertuples():
        n = en_bucket.get((fila.fuente, fila.dia), 0)
        if n != fila.correctas:
            discrepancias += 1
            logger.warning("Validación: %s %s tiene %d correctas en el registro y %d Parquet "
                           "en el bucket", fila.fuente, fila.dia, fila.correctas, n)
    if discrepancias == 0:
        logger.info("Validación: las %d particiones (fuente, día) cuadran con el registro "
                    "(%d Parquet)", len(huecos), sum(en_bucket.values()))
    return discrepancias


def a_markdown(df: pd.DataFrame) -> str:
    """Tabla Markdown sencilla (sin depender de tabulate)."""
    cabecera = "| " + " | ".join(map(str, df.columns)) + " |"
    separador = "|" + "|".join("---" for _ in df.columns) + "|"
    filas = ["| " + " | ".join(map(str, f)) + " |" for f in df.itertuples(index=False)]
    return "\n".join([cabecera, separador, *filas])


def escribir_salida(huecos: pd.DataFrame, df: pd.DataFrame, directorio: Path) -> None:
    """Escribe docs/huecos_p4.csv y docs/huecos_p4.md."""
    directorio.mkdir(parents=True, exist_ok=True)
    huecos.to_csv(directorio / "huecos_p4.csv", index=False)

    tabla = huecos.rename(columns={"dia": "día", "pct": "%"})
    vista = huecos.assign(celda=huecos["correctas"].astype(str) + "/" + huecos["esperadas"].astype(str))
    vista = (vista.pivot(index="dia", columns="fuente", values="celda")[list(ESPERADAS)]
             .reset_index().rename(columns={"dia": "día (UTC)"}))
    fallos = df[df["ok"] == 0][["captura_utc", "fuente", "error"]].copy()
    fallos["captura_utc"] = fallos["captura_utc"].dt.strftime("%Y-%m-%d %H:%M:%S UTC")

    partes = [
        "# Huecos de la recogida del P4",
        "",
        f"Generado por `datalake/medir_huecos.py` a partir de `s3://{BUCKET}/{CLAVE_REGISTRO}`. "
        "Día = fecha UTC de `captura_utc` (igual que las particiones `fecha=`).",
        "",
        "## Capturas correctas / esperadas por día",
        "",
        a_markdown(vista),
        "",
        "## Tabla por fuente y día",
        "",
        a_markdown(tabla),
        "",
        "## Ejecuciones fallidas (ok = 0)",
        "",
        a_markdown(fallos) if len(fallos) else "Ninguna.",
        "",
    ]
    (directorio / "huecos_p4.md").write_text("\n".join(partes), encoding="utf-8")
    logger.info("Escritos %s y %s", directorio / "huecos_p4.csv", directorio / "huecos_p4.md")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--salida", type=Path, default=DIRECTORIO_SALIDA,
                        help=f"carpeta de salida (por defecto {DIRECTORIO_SALIDA})")
    args = parser.parse_args()
    configurar_logging()

    try:
        s3 = crear_cliente()
        comprobar_bucket(s3)
        df = leer_registro(s3)
        if df.empty:
            logger.error("El registro no tiene ejecuciones")
            return 1
        huecos = calcular_huecos(df)

        reales = huecos[huecos["completo"] == "no"]
        completos = huecos[huecos["completo"] == "sí"]
        logger.info("%d filas fuente×día: %d completas, %d parciales (primer y último día), "
                    "%d con huecos", len(huecos), len(completos),
                    huecos["completo"].str.startswith("parcial").sum(), len(reales))
        for fila in reales.itertuples():
            logger.warning("Hueco: %s %s → %d/%d capturas correctas", fila.fuente, fila.dia,
                           fila.correctas, fila.esperadas)
        for fila in df[df["ok"] == 0].itertuples():
            logger.info("Fallida: %s %s → %s", fila.captura_utc.strftime("%Y-%m-%d %H:%M UTC"),
                        fila.fuente, fila.error)

        discrepancias = validar_contra_bucket(s3, huecos)
        escribir_salida(huecos, df, args.salida)
        return 1 if discrepancias else 0
    except ErrorDataLake as exc:
        logger.error("%s", exc)
    except (ValueError, KeyError, UnicodeDecodeError, pd.errors.ParserError,
            pd.errors.EmptyDataError) as exc:
        logger.error("El registro de s3://%s/%s no tiene el formato esperado: %s",
                     BUCKET, CLAVE_REGISTRO, exc)
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error de MinIO: %s", exc)
    except OSError as exc:
        logger.error("No se puede escribir la salida en %s: %s", args.salida, exc)
    except KeyboardInterrupt:
        logger.warning("Interrumpido por el usuario")
        return 130
    return 1


if __name__ == "__main__":
    sys.exit(main())
