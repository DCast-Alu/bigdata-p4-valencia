#!/usr/bin/env bash
# Actualiza la zona raw del P4 (Bloque 3, práctica 07, parte B, paso 2).
#
#   1. rsync de las capturas desde el servidor del recolector a data/raw/
#      (--ignore-existing: nunca pisa un fichero local; raw solo crece).
#   2. Copia aparte del registro del servidor y fusión con el local
#      (datalake/fusionar_registro.py): el registro se fusiona, no se sustituye.
#   3. Subida incremental a MinIO (datalake/subir_raw.py): solo lo que falta.
#
# El origen va en .env, en ORIGEN_RAW_P4 (ver .env.example). Puede ser:
#   - el servidor por SSH:  adminnuevo@nombre-mac.local:bigdata/bigdata-p4-valencia/data/raw
#   - una carpeta local, por ejemplo el pendrive:  /Volumes/PENDRIVE/raw
# Si está vacío se salta el rsync y solo se sube lo que ya hay en data/raw/.
#
# En el Bloque 7 será la primera tarea del DAG de Airflow.
# Salida: pantalla y logs/actualizar_raw.log. Código 0 si todo va bien.
set -euo pipefail
cd "$(dirname "$0")/.."

LOG=logs/actualizar_raw.log
mkdir -p logs
exec > >(tee -a "$LOG") 2>&1

log() { echo "$(date '+%Y-%m-%d %H:%M:%S') actualizar_raw: $*"; }
trap 'log "ERROR: ha fallado el último paso (ver arriba). Se para; lo ya subido se queda y al repetir sigue donde lo dejó"' ERR

# ORIGEN_RAW_P4 se toma del entorno o, si no está, del .env. Del .env solo se lee esa
# línea (no se hace "source": tiene contraseñas que podrían llevar caracteres especiales).
ORIGEN=${ORIGEN_RAW_P4:-}
if [[ -z "$ORIGEN" && -f .env ]]; then
    ORIGEN=$(grep -E '^ORIGEN_RAW_P4=' .env | tail -1 | cut -d= -f2- | sed -e 's/^"//' -e 's/"$//')
fi
ORIGEN=${ORIGEN%/}

log "=== Inicio ==="
if [[ -z "$ORIGEN" ]]; then
    log "AVISO: ORIGEN_RAW_P4 vacío en .env: se salta el rsync y se sube solo lo local"
else
    log "1/3 rsync desde $ORIGEN/ → data/raw/"
    CAMBIOS=$(mktemp -t rsync_p4)
    rsync -a --ignore-existing --itemize-changes \
          --exclude '_registro/' --exclude '.DS_Store' \
          "$ORIGEN/" data/raw/ > "$CAMBIOS"
    log "    $(grep -c '^>f' "$CAMBIOS" || true) ficheros nuevos traídos"
    rm -f "$CAMBIOS"

    log "2/3 fusión del registro de ejecuciones"
    TMP=$(mktemp -t ejecuciones_servidor)
    rsync -a "$ORIGEN/_registro/ejecuciones.csv" "$TMP"
    .venv/bin/python datalake/fusionar_registro.py "$TMP"
    rm -f "$TMP"
fi

log "3/3 subida incremental a MinIO"
.venv/bin/python datalake/subir_raw.py
log "=== Fin: OK ==="
