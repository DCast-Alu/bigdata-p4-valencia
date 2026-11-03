import os
import sys
import json
import requests
from collections import Counter
from datetime import datetime

# Portal opendata.vlci.valencia.es (CKAN) + Geoportal del Ayuntamiento (ArcGIS REST). Sin API key.
#  - Calidad del aire: datastore de CKAN (datastore_search).
#  - Tráfico: capas del MapServer del geoportal (el portal CKAN solo enlaza a ellas).
CKAN_URL = "https://opendata.vlci.valencia.es/api/3/action"
ARCGIS_TRAFICO = "https://geoportal.valencia.es/server/rest/services/OPENDATA/Trafico/MapServer"
HEADERS = {"accept": "application/json", "User-Agent": "ingesta-vlc/3.0"}

FILAS_POR_PAGINA = 1000
MAX_FILAS = 5000          # tope de filas por recurso del datastore
MAX_RECURSOS_AUTO = 3     # tope de recursos de aire en modo automático

BUSQUEDAS_AIRE = ["calidad aire", "contaminacion atmosferica"]
RECURSOS_AIRE = []        # IDs de recursos fijados a mano (tras --listar); vacío = automático

# Capas de tráfico del MapServer (números de capa publicados por el Ayuntamiento)
CAPAS_TRAFICO = {
    "estado_trafico": 192,           # estado del tramo en tiempo real (cada 3 min)
    "intensidad_tramos": 188,        # intensidad de tráfico por tramos
    "espiras_puntos_medida": 208,    # puntos de medida (espiras electromagnéticas)
}
ESTADOS = {0: "Fluido", 1: "Denso", 2: "Congestionado", 3: "Cortado", 4: "Sin datos",
           5: "Paso inferior fluido", 6: "Paso inferior denso",
           7: "Paso inferior congestionado", 8: "Paso inferior cortado",
           9: "Sin datos (paso inferior)"}


def _decodificar(resp: requests.Response):
    """Probamos UTF-8 y, si falla, latin-1 (igual que en la ingesta de AEMET)."""
    try:
        return json.loads(resp.content.decode("utf-8"))
    except UnicodeDecodeError:
        return json.loads(resp.content.decode("latin-1"))


# ---------------------------------------------------------------- Calidad del aire (CKAN)
def ckan(accion: str, **params) -> dict:
    resp = requests.get(f"{CKAN_URL}/{accion}", params=params, headers=HEADERS, timeout=60)
    resp.raise_for_status()
    cuerpo = _decodificar(resp)
    if not cuerpo.get("success"):
        raise RuntimeError(f"Error de CKAN en {accion}: {cuerpo.get('error')}")
    return cuerpo["result"]


def buscar_paquetes(consultas: list[str]) -> list[dict]:
    vistos, paquetes = set(), []
    for consulta in consultas:
        for p in ckan("package_search", q=consulta, rows=20)["results"]:
            if p["id"] not in vistos:
                vistos.add(p["id"])
                paquetes.append(p)
    return paquetes


def listar() -> None:
    """Muestra los conjuntos de aire encontrados y las capas de tráfico configuradas."""
    print("=== calidad_aire (CKAN) ===")
    for p in buscar_paquetes(BUSQUEDAS_AIRE):
        print(f"\n- {p.get('title') or p['name']}")
        for r in p.get("resources", []):
            print(f"    id={r['id']} | {r.get('format', '?')} | datastore={r.get('datastore_active')}")
    print("\n=== trafico (ArcGIS) ===")
    for nombre, capa in CAPAS_TRAFICO.items():
        print(f"  {nombre}: {ARCGIS_TRAFICO}/{capa}")


def descargar_datastore(resource_id: str, max_filas: int = MAX_FILAS) -> dict:
    """Descarga filas del datastore paginando; pide primero las más recientes (_id desc)."""
    filas, offset, total = [], 0, None
    while total is None or (offset < total and len(filas) < max_filas):
        params = {"resource_id": resource_id, "limit": FILAS_POR_PAGINA, "offset": offset}
        try:
            res = ckan("datastore_search", sort="_id desc", **params)
        except requests.HTTPError:
            res = ckan("datastore_search", **params)
        total = res["total"]
        if not res["records"]:
            break
        filas.extend(res["records"])
        offset += FILAS_POR_PAGINA
    return {"resource_id": resource_id, "total_en_portal": total, "records": filas[:max_filas]}


def resolver_recursos_aire() -> list[tuple[str, str]]:
    if RECURSOS_AIRE:
        return [(rid, rid[:8]) for rid in RECURSOS_AIRE]
    encontrados = []
    for p in buscar_paquetes(BUSQUEDAS_AIRE):
        for r in p.get("resources", []):
            if r.get("datastore_active"):
                encontrados.append((r["id"], p["name"][:40]))
    return encontrados[:MAX_RECURSOS_AUTO]


def resumen_aire(datos: dict) -> None:
    filas = datos["records"]
    print(f"  {len(filas)} filas descargadas (de {datos['total_en_portal']} en el portal)")
    if filas:
        print(f"  columnas: {', '.join(k for k in filas[0] if k != '_id')}")


# ---------------------------------------------------------------- Tráfico (ArcGIS REST)
def descargar_capa(capa_id: int) -> dict:
    """Descarga una capa del MapServer como GeoJSON, paginando (el servidor recorta a ~2000)."""
    url = f"{ARCGIS_TRAFICO}/{capa_id}/query"
    features, offset = [], 0
    while True:
        params = {"where": "1=1", "outFields": "*", "outSR": 4326, "f": "geojson",
                  "resultOffset": offset, "resultRecordCount": FILAS_POR_PAGINA}
        resp = requests.get(url, params=params, headers=HEADERS, timeout=60)
        resp.raise_for_status()
        datos = _decodificar(resp)
        if "error" in datos:
            raise RuntimeError(f"Error de ArcGIS en capa {capa_id}: {datos['error']}")
        lote = datos.get("features", [])
        features.extend(lote)
        excedido = datos.get("exceededTransferLimit") or datos.get("properties", {}).get("exceededTransferLimit")
        if not lote or not (excedido or len(lote) >= FILAS_POR_PAGINA):
            break
        offset += len(lote)
    return {"type": "FeatureCollection", "features": features}


def resumen_capa(nombre: str, geojson: dict) -> None:
    feats = geojson["features"]
    print(f"  {nombre}: {len(feats)} elementos")
    if not feats:
        return
    props = feats[0].get("properties", {})
    print(f"  campos: {', '.join(props.keys())}")
    claves = {k.lower(): k for k in props}
    if "estado" in claves:  # distribución del estado del tráfico
        cuenta = Counter(f["properties"].get(claves["estado"]) for f in feats)
        for estado, n in sorted(cuenta.items(), key=lambda x: str(x[0])):
            try:
                etiqueta = ESTADOS.get(int(estado), estado)
            except (TypeError, ValueError):
                etiqueta = estado
            print(f"    estado {estado} ({etiqueta}): {n} tramos")
    for clave in ("ih", "intensidad"):  # estadísticas de intensidad si existe el campo
        if clave in claves:
            vals = []
            for f in feats:
                try:
                    vals.append(float(f["properties"][claves[clave]]))
                except (TypeError, ValueError):
                    pass
            if vals:
                print(f"    {claves[clave]}: media {sum(vals)/len(vals):.1f} | máx {max(vals):.0f}")


# ---------------------------------------------------------------- Utilidades
def guardar(datos, nombre: str, marca: str) -> str:
    os.makedirs("data/exploracion", exist_ok=True)
    ruta = f"data/exploracion/{nombre}_{marca}.json"
    with open(ruta, "w", encoding="utf-8") as f:
        json.dump(datos, f, ensure_ascii=False, indent=2)
    return ruta


if __name__ == "__main__":
    if "--listar" in sys.argv:
        listar()
        sys.exit(0)

    marca = datetime.now().strftime("%Y-%m-%d_%H%M")

    print("\n== calidad del aire ==")
    for rid, etiqueta in resolver_recursos_aire():
        try:
            datos = descargar_datastore(rid)
        except (requests.RequestException, RuntimeError) as e:
            print(f"  [aviso] Falló el recurso {rid}: {e}")
            continue
        print(f"Ingesta completada: {guardar(datos, f'calidad_aire_{etiqueta}', marca)}")
        resumen_aire(datos)

    print("\n== tráfico ==")
    for nombre, capa in CAPAS_TRAFICO.items():
        try:
            geojson = descargar_capa(capa)
        except (requests.RequestException, RuntimeError) as e:
            print(f"  [aviso] Falló la capa {nombre} ({capa}): {e}")
            continue
        print(f"Ingesta completada: {guardar(geojson, f'trafico_{nombre}', marca)}")
        resumen_capa(nombre, geojson)