"""Convierte los part-*.json de cada indicador a CSV (para importarlos a mano en Google Sheets)."""
import csv, glob, json, os, sys

base = sys.argv[1] if len(sys.argv) > 1 else "output/indicadores"
os.makedirs("csv", exist_ok=True)
for carpeta in sorted(glob.glob(f"{base}/*/")):
    nombre = os.path.basename(carpeta.rstrip("/"))
    filas = [json.loads(l) for f in sorted(glob.glob(f"{carpeta}part-*.json"))
             for l in open(f, encoding="utf-8") if l.strip()]
    if not filas:
        continue
    columnas = list(dict.fromkeys(k for r in filas for k in r))
    with open(f"csv/{nombre}.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=columnas)
        w.writeheader()
        w.writerows(filas)
    print(f"csv/{nombre}.csv: {len(filas)} filas")
