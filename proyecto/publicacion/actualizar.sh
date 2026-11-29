#!/usr/bin/env bash
# Recalcula los indicadores en Spark y los publica en Google Sheets cada N segundos.
# Uso: SHEET_ID=<id> ./proyecto/publicacion/actualizar.sh [segundos]   (por defecto 300)
set -u
cd "$(dirname "$0")/../.."
ESPERA=${1:-300}
while true; do
  echo "$(date -u '+%F %T') recalculando indicadores en Spark..."
  if docker exec spark-master /spark/bin/spark-submit --master "local[1]" \
       /opt/app/indicadores_batch.py > /tmp/indicadores.log 2>&1; then
    .venv/bin/python proyecto/publicacion/push_to_sheets.py
  else
    echo "falló Spark (ver /tmp/indicadores.log); se reintenta en el próximo ciclo"
  fi
  sleep "$ESPERA"
done
