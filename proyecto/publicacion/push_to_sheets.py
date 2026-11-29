"""Publica en Google Sheets los JSON de indicadores producidos por Spark.

Una pestaña por resultado (se crea si no existe). Agrega la columna
publicado_utc para que en Looker se vea cuándo llegó cada actualización.
"""
import glob
import json
import os
from datetime import datetime, timezone

import gspread

SHEET_ID = os.environ["SHEET_ID"]
BASE = os.getenv("SALIDA", "output/indicadores")
CLAVE = os.getenv("SA_JSON", "credenciales/sa.json")
PESTANAS = ["ind1_velocidad", "ind2_dominios", "serie_ciclos", "calidad"]

gc = gspread.service_account(filename=CLAVE)
sh = gc.open_by_key(SHEET_ID)
marca = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

for pestana in PESTANAS:
    filas = []
    for archivo in sorted(glob.glob(f"{BASE}/{pestana}/part-*.json")):
        with open(archivo, encoding="utf-8") as fh:
            filas += [json.loads(linea) for linea in fh if linea.strip()]
    if not filas:
        print(f"{pestana}: sin datos, se omite")
        continue

    columnas = list(dict.fromkeys(k for r in filas for k in r)) + ["publicado_utc"]
    valores = [columnas] + [[r.get(c, "") for c in columnas[:-1]] + [marca] for r in filas]

    try:
        ws = sh.worksheet(pestana)
    except gspread.WorksheetNotFound:
        ws = sh.add_worksheet(title=pestana, rows=10, cols=10)
    ws.clear()
    ws.resize(rows=len(valores) + 5, cols=len(columnas))
    # RAW: los títulos se guardan tal cual (un título que empiece con '=' no se vuelve fórmula)
    ws.update(values=valores, range_name="A1", value_input_option="RAW")
    print(f"{pestana}: {len(filas)} filas publicadas")
