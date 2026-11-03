import os
import json
import requests
from datetime import date
from dotenv import load_dotenv

load_dotenv()

BASE_URL = "https://opendata.aemet.es/opendata/api"
ENDPOINT = "/prediccion/especifica/municipio/diaria/{municipio}"
API_KEY = os.getenv("AEMET_API_KEY")
COD_VALENCIA = "46250"  # código INE del municipio de Valencia


def _decodificar(resp: requests.Response):
    """AEMET a veces responde en ISO-8859-15; probamos UTF-8 y, si falla, latin-1."""
    try:
        return json.loads(resp.content.decode("utf-8"))
    except UnicodeDecodeError:
        return json.loads(resp.content.decode("latin-1"))


def obtener_prediccion(municipio: str = COD_VALENCIA) -> list[dict]:
    """Obtiene la predicción diaria (7 días) de un municipio.

    AEMET funciona en dos pasos:
      1) La primera llamada devuelve una URL en el campo 'datos'.
      2) Una segunda llamada a esa URL devuelve la predicción real.
    """
    if not API_KEY:
        raise RuntimeError("Falta AEMET_API_KEY en el entorno / fichero .env")

    headers = {"api_key": API_KEY, "accept": "application/json"}

    # Paso 1: pedir la URL de los datos
    url = BASE_URL + ENDPOINT.format(municipio=municipio)
    resp = requests.get(url, headers=headers, timeout=30)
    resp.raise_for_status()
    meta = _decodificar(resp)

    if meta.get("estado") != 200:
        raise RuntimeError(f"Error de AEMET: {meta.get('estado')} - {meta.get('descripcion')}")

    # Paso 2: descargar los datos reales
    resp_datos = requests.get(meta["datos"], timeout=30)
    resp_datos.raise_for_status()
    return _decodificar(resp_datos)


def resumen(prediccion: list[dict]) -> None:
    """Imprime un resumen por día: temperaturas y probabilidad de precipitación."""
    info = prediccion[0]
    print(f"Predicción para {info['nombre']} ({info['provincia']})")
    for dia in info["prediccion"]["dia"]:
        fecha = dia["fecha"][:10]
        tmax = dia["temperatura"]["maxima"]
        tmin = dia["temperatura"]["minima"]
        probs = [p["value"] for p in dia.get("probPrecipitacion", []) if p.get("value") != ""]
        prob_max = max(int(p) for p in probs) if probs else "n/d"
        print(f"  {fecha}: {tmin}°C / {tmax}°C | prob. precipitación máx: {prob_max}%")


if __name__ == "__main__":
    prediccion = obtener_prediccion()
    fecha = date.today().isoformat()
    ruta_salida = f"data/exploracion/prediccion_valencia_{fecha}.json"
    os.makedirs("data/exploracion", exist_ok=True)
    with open(ruta_salida, "w", encoding="utf-8") as f:
        json.dump(prediccion, f, ensure_ascii=False, indent=2)
    print(f"Ingesta completada: predicción guardada en {ruta_salida}")
    resumen(prediccion)