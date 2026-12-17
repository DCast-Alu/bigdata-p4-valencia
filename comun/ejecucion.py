"""Ejecución común de los jobs del ETL: logging, errores con solución, validaciones y código de salida.

Mismo estilo que datalake/comun.py: el job no suelta trazas, dice qué falla y cómo arreglarlo.
Códigos de salida: 0 todo bien, 1 cualquier error o validación fallida, 130 Ctrl+C.
"""
import logging
import sys
from typing import Callable

logger = logging.getLogger("etl")

# Problemas que no paran el job (fichero saltado, fuente que falla, validación incumplida).
# Si al final hay alguno, el código de salida es 1.
PROBLEMAS: list[str] = []


class ErrorETL(Exception):
    """Error que para el job, con un mensaje pensado para el usuario (qué falla y cómo se arregla)."""


def configurar_logging() -> None:
    """Formato común a los jobs: hora, nivel y nombre del logger."""
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
                        datefmt="%H:%M:%S")


def registrar_problema(mensaje: str) -> None:
    """Registra un error que no impide seguir, pero hará que el job termine con código 1."""
    logger.error(mensaje)
    PROBLEMAS.append(mensaje)


def validar(condicion: bool, correcto: str, error: str) -> bool:
    """Validación explícita del resultado: INFO si se cumple; ERROR (y código 1 al final) si no."""
    if condicion:
        logger.info("Validación correcta: %s", correcto)
    else:
        registrar_problema(f"Validación fallida: {error}")
    return bool(condicion)


def ejecutar_fuente(nombre: str, funcion: Callable[[], None]) -> bool:
    """Ejecuta una fuente independiente: si falla por sus datos, se registra y el job sigue con las demás.

    Los errores de MinIO (ErrorETL) NO se capturan aquí: sin conexión no puede seguir ninguna fuente.
    """
    try:
        funcion()
    except FileNotFoundError as exc:
        registrar_problema(f"Fuente '{nombre}' omitida: {exc}")
    except KeyError as exc:
        registrar_problema(f"Fuente '{nombre}' omitida: falta la columna {exc} en los datos de entrada "
                           "(¿ha cambiado el esquema del raw?)")
    except ValueError as exc:
        registrar_problema(f"Fuente '{nombre}' omitida: datos no válidos: {exc}")
    else:
        return True
    return False


def ejecutar(main: Callable[[], None]) -> None:
    """Envoltorio de cada job: configura el logging, traduce los errores y sale con el código adecuado."""
    configurar_logging()
    try:
        main()
    except KeyboardInterrupt:
        logger.warning("Interrumpido por el usuario")
        sys.exit(130)
    except ErrorETL as exc:
        logger.error("%s", exc)
        sys.exit(1)
    except FileNotFoundError as exc:
        logger.error("%s", exc)
        sys.exit(1)
    except KeyError as exc:
        logger.error("Falta la columna %s en los datos de entrada (¿ha cambiado el esquema?)", exc)
        sys.exit(1)
    except ValueError as exc:
        logger.error("Datos no válidos: %s", exc)
        sys.exit(1)
    except OSError as exc:
        logger.error("Error de entrada/salida: %s", exc)
        sys.exit(1)
    if PROBLEMAS:
        logger.error("Terminado con %d problema(s):", len(PROBLEMAS))
        for problema in PROBLEMAS:
            logger.error("  - %s", problema)
        sys.exit(1)
    logger.info("Terminado correctamente")
    sys.exit(0)
