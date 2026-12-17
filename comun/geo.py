"""Reproyección WGS84 (grados) -> EPSG:25830 (ETRS89 / UTM 30N, metros), sin dependencias nuevas."""
import numpy as np

# Elipsoide GRS80 (ETRS89). Para WGS84 la diferencia es de menos de 1 mm en el semieje menor
A = 6378137.0
F = 1 / 298.257222101
K0 = 0.9996
LON0 = np.radians(-3.0)       # meridiano central de la zona 30
ESTE_FALSO = 500000.0


def a_utm30n(lon, lat):
    """Convierte lon/lat (grados) a (x, y) en metros, EPSG:25830. Acepta Series, arrays o escalares.

    Transverse Mercator con la serie de Snyder (precisa a milímetros dentro de la zona).
    ETRS89 y WGS84 se tratan como iguales (diferencia < 1 m).
    """
    indice = getattr(lon, "index", None)
    phi = np.radians(np.asarray(lat, dtype=float))
    lam = np.radians(np.asarray(lon, dtype=float))
    e2 = F * (2 - F)
    ep2 = e2 / (1 - e2)
    sin, cos, tan = np.sin(phi), np.cos(phi), np.tan(phi)
    n = A / np.sqrt(1 - e2 * sin ** 2)
    t, c, a = tan ** 2, ep2 * cos ** 2, (lam - LON0) * cos
    # Arco de meridiano desde el ecuador
    m = A * ((1 - e2 / 4 - 3 * e2 ** 2 / 64 - 5 * e2 ** 3 / 256) * phi
             - (3 * e2 / 8 + 3 * e2 ** 2 / 32 + 45 * e2 ** 3 / 1024) * np.sin(2 * phi)
             + (15 * e2 ** 2 / 256 + 45 * e2 ** 3 / 1024) * np.sin(4 * phi)
             - (35 * e2 ** 3 / 3072) * np.sin(6 * phi))
    x = ESTE_FALSO + K0 * n * (a + (1 - t + c) * a ** 3 / 6
                               + (5 - 18 * t + t ** 2 + 72 * c - 58 * ep2) * a ** 5 / 120)
    y = K0 * (m + n * tan * (a ** 2 / 2 + (5 - t + 9 * c + 4 * c ** 2) * a ** 4 / 24
                             + (61 - 58 * t + t ** 2 + 600 * c - 330 * ep2) * a ** 6 / 720))
    if indice is not None:
        import pandas as pd
        return pd.Series(x, index=indice), pd.Series(y, index=indice)
    return x, y
