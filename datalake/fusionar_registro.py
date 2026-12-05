#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Fusiona el registro de ejecuciones del servidor con el local (Bloque 3, práctica 07, parte B).

El recolector corre en el servidor (el Mac dedicado) y apunta cada ejecución en su
``data/raw/_registro/ejecuciones.csv``. Al traer los datos con rsync, ese fichero NO se
copia encima del local (lo excluye ``actualizar_raw.sh``): se fusiona con este script,
porque el registro local puede tener ejecuciones que el del servidor no tiene (por
ejemplo, las del Mac principal del 29/10 al 2/11).

Fusión:
  - clave de cada ejecución: (captura_utc, fuente);
  - si una clave aparece en los dos ficheros con contenido distinto, se queda la del
    registro local y se avisa (no debería pasar);
  - el resultado se ordena por captura_utc y se escribe de forma atómica (fichero
    temporal + rename), así que un corte no deja el registro a medias.

Es idempotente: fusionar dos veces el mismo fichero no duplica filas.

Uso:
    python datalake/fusionar_registro.py /tmp/ejecuciones_servidor.csv
    python datalake/fusionar_registro.py ORIGEN --destino otra/ruta/ejecuciones.csv

Termina con código 0 si todo va bien y 1 si hubo algún error.
"""

from __future__ import annotations

import argparse
import csv
import logging
import os
import sys
import tempfile
from pathlib import Path
from typing import Dict, Tuple

from comun import RAIZ_PROYECTO, configurar_logging

COLUMNAS = ["captura_utc", "fuente", "ok", "filas", "error"]
DESTINO_POR_DEFECTO = RAIZ_PROYECTO / "data" / "raw" / "_registro" / "ejecuciones.csv"

Clave = Tuple[str, str]
logger = logging.getLogger("fusionar_registro")


class ErrorRegistro(Exception):
    """El fichero de registro no se puede leer o no tiene el formato esperado."""


def leer_registro(ruta: Path) -> Dict[Clave, Dict[str, str]]:
    """Lee un ejecuciones.csv y devuelve {(captura_utc, fuente): fila}."""
    try:
        with ruta.open(newline="", encoding="utf-8") as fh:
            lector = csv.DictReader(fh)
            if lector.fieldnames != COLUMNAS:
                raise ErrorRegistro(f"{ruta}: columnas {lector.fieldnames}, se esperaban {COLUMNAS}")
            filas: Dict[Clave, Dict[str, str]] = {}
            for n, fila in enumerate(lector, start=2):
                if not fila["captura_utc"] or not fila["fuente"]:
                    logger.warning("%s línea %d sin captura_utc o fuente: se descarta", ruta, n)
                    continue
                filas[(fila["captura_utc"], fila["fuente"])] = fila
            return filas
    except (OSError, UnicodeDecodeError, csv.Error) as exc:
        raise ErrorRegistro(f"No se puede leer {ruta}: {exc}") from exc


def escribir_registro(ruta: Path, filas: Dict[Clave, Dict[str, str]]) -> None:
    """Escribe el registro ordenado por captura_utc, de forma atómica."""
    ruta.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporal = tempfile.mkstemp(dir=ruta.parent, prefix=".ejecuciones_", suffix=".csv")
    try:
        with os.fdopen(descriptor, "w", newline="", encoding="utf-8") as fh:
            escritor = csv.DictWriter(fh, fieldnames=COLUMNAS)
            escritor.writeheader()
            escritor.writerows(filas[k] for k in sorted(filas))
        os.replace(temporal, ruta)
    except BaseException:
        Path(temporal).unlink(missing_ok=True)
        raise


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("origen", type=Path, help="ejecuciones.csv traído del servidor")
    parser.add_argument("--destino", type=Path, default=DESTINO_POR_DEFECTO,
                        help=f"registro local (por defecto {DESTINO_POR_DEFECTO})")
    args = parser.parse_args()
    configurar_logging()

    try:
        servidor = leer_registro(args.origen)
        local = leer_registro(args.destino) if args.destino.exists() else {}
        if not args.destino.exists():
            logger.warning("No existe %s: se crea con el registro del servidor", args.destino)

        conflictos = 0
        fusion = dict(servidor)
        for clave, fila in local.items():
            if clave in servidor and servidor[clave] != fila:
                conflictos += 1
                logger.warning("Ejecución %s %s distinta en los dos registros: se queda la local",
                               *clave)
            fusion[clave] = fila

        nuevas = len(fusion) - len(local)
        # Validación: no se pierde ninguna ejecución de ninguno de los dos registros.
        if not (set(local) | set(servidor)) <= set(fusion):
            logger.error("La fusión ha perdido ejecuciones: no se escribe nada")
            return 1

        if nuevas == 0 and not conflictos:
            logger.info("Registro sin cambios: %d ejecuciones (el del servidor no aporta nada nuevo)",
                        len(local))
            return 0
        escribir_registro(args.destino, fusion)
        logger.info("Registro fusionado: %d locales + %d del servidor → %d ejecuciones "
                    "(%d nuevas, %d conflictos)", len(local), len(servidor), len(fusion),
                    nuevas, conflictos)
        return 0
    except ErrorRegistro as exc:
        logger.error("%s", exc)
    except OSError as exc:
        logger.error("No se puede escribir %s: %s", args.destino, exc)
    except KeyboardInterrupt:
        logger.warning("Interrumpido por el usuario: el registro local no se ha tocado")
        return 130
    return 1


if __name__ == "__main__":
    sys.exit(main())
