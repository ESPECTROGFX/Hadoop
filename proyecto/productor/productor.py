"""Productor Kafka: consulta el top de Hacker News y publica un evento por historia.

Cada ciclo (120 s por defecto) pide topstories.json, toma las TOP_N primeras,
descarga cada item en paralelo y publica un mensaje JSON por historia
en el tópico hn_top_stories, con key = id de la historia.
"""
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

BASE = "https://hacker-news.firebaseio.com/v0"
TOPICO = os.getenv("KAFKA_TOPIC", "hn_top_stories")
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
TOP_N = int(os.getenv("TOP_N", "100"))
INTERVALO = int(os.getenv("INTERVALO_S", "120"))
HILOS = 10
CAMPOS = ["id", "type", "by", "title", "url", "score", "descendants", "time", "deleted", "dead"]

sesion = requests.Session()
productor = KafkaProducer(
    bootstrap_servers=BROKER,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    acks="all",
    retries=3,
)


def obtener_item(item_id):
    """Descarga una historia; si falla devuelve None (se cuenta como fallida)."""
    try:
        r = sesion.get(f"{BASE}/item/{item_id}.json", timeout=10)
        r.raise_for_status()
        return r.json()
    except Exception as e:
        print(f"  item {item_id}: error {e!r}", flush=True)
        return None


def ciclo():
    ingest = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    r = sesion.get(f"{BASE}/topstories.json", timeout=15)
    r.raise_for_status()
    ids = r.json()[:TOP_N]

    with ThreadPoolExecutor(max_workers=HILOS) as pool:
        items = list(pool.map(obtener_item, ids))

    enviados, fallidos, ultimo = 0, 0, None
    for rank, (item_id, item) in enumerate(zip(ids, items), start=1):
        if not item:
            fallidos += 1
            continue
        evento = {c: item.get(c) for c in CAMPOS}
        evento["rank"] = rank
        evento["ingest_ts"] = ingest
        ultimo = productor.send(TOPICO, key=str(item_id), value=evento)
        enviados += 1
    productor.flush()

    if ultimo is not None:
        md = ultimo.get(timeout=10)
        print(f"{ingest} enviados={enviados} fallidos={fallidos} "
              f"ultimo: particion={md.partition} offset={md.offset}", flush=True)
    else:
        print(f"{ingest} sin envíos (fallidos={fallidos})", flush=True)


if __name__ == "__main__":
    print(f"Productor HN -> {BROKER} / {TOPICO}, top {TOP_N}, cada {INTERVALO}s", flush=True)
    while True:
        try:
            ciclo()
        except Exception as e:  # caída de la API o de Kafka: se registra y se sigue
            print("error en el ciclo:", repr(e), flush=True)
        time.sleep(INTERVALO)
